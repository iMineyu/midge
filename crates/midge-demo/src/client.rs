//! 游戏网关可复用 TCP 公共客户端（包装 `TcpEvents`、错峰心跳与零拷贝帧解码）。
//!
//! 全仓所有游戏长连接场景共用本客户端，避免在每个 `cases/*.rs` 中重复编写
//! 帧头解析、24 KiB 快照流式跳过、Protobuf 局部解码与心跳包发送逻辑。

use std::time::Duration;

use midge::events::{Deadline, Event, EventsConfig, TcpEvents};
use midge::metrics::MetricSlot;
use midge::pb_wire::{PbCursor, WireType};
use midge::{BotCtx, MidgeError, ParseDecision, Result, TcpHandle};

use crate::proto::{
    HEADER_LEN, OP_BIG_SNAPSHOT_PUSH, OP_HEARTBEAT_REQ, OP_HEARTBEAT_RESP, OP_LOGOUT_RESP,
    OP_PB_RPC_REQ, OP_PB_RPC_RESP, encode_frame, peek_frame_header,
};

/// 零拷贝拆包后提取出的轻量业务帧（不持有框架共享读缓冲引用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GamePacket {
    /// 服务端心跳应答。
    HeartbeatResp,
    /// Protobuf 业务 RPC 回包（仅提取关心的 `seq` 与 `hp` 字段）。
    PbRpcResp { seq: u64, hp: u32 },
    /// 服务端登出确认 ACK。
    LogoutResp,
}

/// 交付给业务场景脚本的高层事件（心跳收发由客户端内部统一消化）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameEvent {
    /// 收到业务 RPC 回包。
    PbRpcResp { seq: u64, hp: u32 },
    /// 错峰主动动作节拍到达。
    Action,
    /// 调用方传入的阶段/RPC 截止时间到达。
    Deadline,
    /// 框架进入优雅收尾或强停状态。
    Stopping,
}

/// 单连接级游戏客户端（跨阶段复用同一 `TcpEvents`，切阶段不丢失心跳相位与读进度）。
pub struct GameClient<'conn> {
    tcp: &'conn TcpHandle,
    io: TcpEvents<'conn>,
    slot_hb: MetricSlot,
    hb_seq: u64,
}

impl<'conn> GameClient<'conn> {
    /// 在登录完成后的 TCP 连接上构造游戏客户端。
    pub fn new(
        ctx: &BotCtx,
        tcp: &'conn TcpHandle,
        cfg: EventsConfig,
        slot_hb: MetricSlot,
    ) -> Result<Self> {
        Ok(Self {
            tcp,
            io: TcpEvents::new(ctx, tcp, cfg)?,
            slot_hb,
            hb_seq: 0,
        })
    }

    /// 跨阶段动态开启、调整或关闭主动动作节拍（保留原有心跳错峰相位）。
    pub fn set_action(&mut self, ctx: &BotCtx, interval: Option<Duration>) -> Result<()> {
        self.io.set_action(ctx, interval)
    }

    /// 发送一次业务 PB RPC 请求（可选每 4 次请求触发服务端推送 24 KiB 快照演练 `SkipStreaming`）。
    pub fn send_pb_rpc(&self, seq: u64, trigger_big_push: bool) -> Result<usize> {
        let flags = u16::from(trigger_big_push && (seq & 3 == 0));
        self.tcp
            .send_fast_with(|wb| encode_frame(wb, OP_PB_RPC_REQ, flags, &seq.to_be_bytes()))
    }

    /// 拉取下一条场景关心的事件；期间自动处理错峰心跳发包与心跳回包统计。
    pub async fn next(&mut self, ctx: &BotCtx, until: Option<Deadline>) -> Result<GameEvent> {
        loop {
            match self.io.next(ctx, until, decode_game_frame).await? {
                Event::Heartbeat => {
                    self.hb_seq = self.hb_seq.wrapping_add(1);
                    let body = self.hb_seq.to_be_bytes();
                    self.tcp
                        .send_fast_with(|wb| encode_frame(wb, OP_HEARTBEAT_REQ, 0, &body))?;
                    ctx.metrics().record_tx_packet(Some(self.slot_hb));
                }
                Event::Packet(GamePacket::HeartbeatResp) => {
                    ctx.metrics().record_rx_packet(Some(self.slot_hb));
                }
                Event::Packet(GamePacket::PbRpcResp { seq, hp }) => {
                    return Ok(GameEvent::PbRpcResp { seq, hp });
                }
                Event::Packet(GamePacket::LogoutResp) => {
                    return Err(MidgeError::protocol_static(
                        "unexpected OP_LOGOUT_RESP before logout request",
                    ));
                }
                Event::Action => return Ok(GameEvent::Action),
                Event::Deadline => return Ok(GameEvent::Deadline),
                Event::Stopping => return Ok(GameEvent::Stopping),
            }
        }
    }
}

/// 零拷贝业务帧解码器（供在线稳态与优雅登出共用）。
///
/// 24 KiB 广播快照（`OP_BIG_SNAPSHOT_PUSH`）不参与业务校验，明文包头长度可信，
/// 因此直接返回 `SkipStreaming` 在共享热缓冲中流式跳过，不借用 `BufPool`。
pub fn decode_game_frame(slice: &[u8]) -> Result<ParseDecision<GamePacket>> {
    let Some((body_len, opcode, _flags)) = peek_frame_header(slice) else {
        return Ok(ParseDecision::Incomplete);
    };
    if opcode == OP_BIG_SNAPSHOT_PUSH {
        return Ok(ParseDecision::SkipStreaming {
            header_bytes: HEADER_LEN,
            remaining_body_bytes: body_len,
        });
    }
    let frame_len = HEADER_LEN.saturating_add(body_len);
    if slice.len() < frame_len {
        return Ok(ParseDecision::Incomplete);
    }
    let body = &slice[HEADER_LEN..frame_len];
    match opcode {
        OP_HEARTBEAT_RESP => Ok(ParseDecision::Emit(frame_len, GamePacket::HeartbeatResp)),
        OP_PB_RPC_RESP => {
            let (seq, hp) = partial_decode_pb_rpc_resp(body)?;
            Ok(ParseDecision::Emit(
                frame_len,
                GamePacket::PbRpcResp { seq, hp },
            ))
        }
        OP_LOGOUT_RESP => Ok(ParseDecision::Emit(frame_len, GamePacket::LogoutResp)),
        // 其余完整到达的无关广播直接原地跳过。
        _ => Ok(ParseDecision::Skip(frame_len)),
    }
}

/// 零分配 Protobuf 局部解析：仅提取 field 1（`seq`）与 field 2（`hp`），跳过大噪音字段。
fn partial_decode_pb_rpc_resp(body: &[u8]) -> Result<(u64, u32)> {
    let mut cur = PbCursor::new(body);
    let mut seq = 0u64;
    let mut hp = 0u32;
    while let Some((field, wt)) = cur.next_field()? {
        match (field, wt) {
            (1, WireType::Varint) => seq = cur.read_u64()?,
            (2, WireType::Varint) => hp = cur.read_u32()?,
            _ => cur.skip_field(wt)?,
        }
    }
    Ok((seq, hp))
}
