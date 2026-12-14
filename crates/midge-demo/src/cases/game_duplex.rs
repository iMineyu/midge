//! 全双工游戏/IM 长连接黄金示例用例（`game_duplex`）。
//!
//! 测试目标：示范真实游戏/IM 协议接入的完整范式：
//! 1. 复用公共 `flows::login` 完成受限速 TCP 登录；
//! 2. 使用 `run_tcp_duplex` + 共享可变状态 `&mut GameState` 在同一条长连接上并发驱动：
//!    - 框架托管错峰心跳（`HeartbeatConfig`）；
//!    - 主动异步 RPC 发包（通过 `BoundedTtlMap<Seq, SendNs>` 精准统计异步 RTT，避免被穿插心跳覆盖）；
//!    - 零拷贝 `ParseDecision::SkipStreaming` 流式丢弃 24 KiB 超大广播快照（连 `BufPool` 都不借用）；
//!    - 零分配 `midge::pb_wire::PbCursor` 按需局部解码 Protobuf 响应（跳过无关大字段）；
//! 3. 收到停机信号（`ctx.is_draining()`）后在收尾窗口内发送优雅登出包并等待服务端确认。
//!
//! 依赖服务：`midge-bench-server` TCP 端口（支持 `OP_HEARTBEAT_REQ` / `OP_PB_RPC_REQ` / `OP_LOGOUT_REQ`）。
//! 单 Bot 行为节奏：登录 -> 全双工稳态（定时心跳 + 定时 PB RPC + 跳过超大快照广播）-> 优雅登出。

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use midge::data::{BoundedTtlMap, Resettable, ReusableBuf};
use midge::env::{EnvSchema, EnvValueType, ValidatedEnv};
use midge::metrics::{MetricRegistry, MetricSlot, StageSlot};
use midge::pb_wire::{PbCursor, WireType};
use midge::{
    BotCase, BotCtx, BotSession, CaseFactory, HeartbeatConfig, LoopControl, ParseDecision, Result,
    run_tcp_duplex,
};

use crate::flows::login::{LoginFlowParams, run_tcp_login};
use crate::proto::{
    HEADER_LEN, OP_BIG_SNAPSHOT_PUSH, OP_HEARTBEAT_REQ, OP_HEARTBEAT_RESP, OP_LOGOUT_REQ,
    OP_LOGOUT_RESP, OP_PB_RPC_REQ, OP_PB_RPC_RESP, encode_frame, peek_frame_header,
};

const LIMITER_GAME_LOGIN: &str = "game_duplex_login";

/// `game_duplex` 用例声明。
pub struct GameDuplexCase;

impl BotCase for GameDuplexCase {
    fn name(&self) -> &'static str {
        "game_duplex"
    }

    fn description(&self) -> &'static str {
        "全双工游戏客户端黄金模板：托管心跳 + 异步 PB RPC（TTL RTT）+ 24KiB 流式跳包 + 优雅登出"
    }

    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name())
            .required(
                "GAME_DUPLEX_TARGET_ADDR",
                EnvValueType::SocketAddr,
                "目标游戏网关 TCP 地址（支持 IP:PORT 或 HOST:PORT，例如 127.0.0.1:19001）",
            )
            .optional(
                "GAME_DUPLEX_ZONE_ID",
                EnvValueType::U32,
                "1",
                "登录目标区服编号",
            )
            .optional(
                "GAME_DUPLEX_HEARTBEAT_MS",
                EnvValueType::U64,
                "500",
                "框架托管错峰心跳间隔（毫秒）",
            )
            .optional(
                "GAME_DUPLEX_ACTION_MS",
                EnvValueType::U64,
                "200",
                "主动发送 Protobuf 业务 RPC 动作间隔（毫秒）",
            )
            .optional(
                "GAME_DUPLEX_TIMEOUT_MS",
                EnvValueType::U64,
                "3000",
                "建连、读静默与 RPC 在途超时时长（毫秒）",
            )
            .optional(
                "GAME_DUPLEX_LOGIN_RATE",
                EnvValueType::F64,
                "500",
                "单进程共享登录限速阈值（次/秒）",
            )
            .optional(
                "GAME_DUPLEX_TRIGGER_BIG_PUSH",
                EnvValueType::Bool,
                "true",
                "是否每 4 次 RPC 触发服务端下发 24 KiB 超大广播快照以演练 SkipStreaming",
            )
    }

    fn metric_whitelist(&self) -> &'static [&'static str] {
        &["login", "heartbeat", "pb_rpc", "pb_rpc_untracked", "logout"]
    }

    fn stage_names(&self) -> &'static [&'static str] {
        &["login", "steady", "logout"]
    }

    fn build_factory(
        &self,
        env: &ValidatedEnv,
        metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        let cfg = GameDuplexConfig {
            target_addr: env.get_addr("GAME_DUPLEX_TARGET_ADDR")?,
            zone_id: env.get_u32("GAME_DUPLEX_ZONE_ID")?,
            heartbeat_interval: Duration::from_millis(
                env.get_u64("GAME_DUPLEX_HEARTBEAT_MS")?.max(20),
            ),
            action_interval: Duration::from_millis(env.get_u64("GAME_DUPLEX_ACTION_MS")?.max(10)),
            timeout: Duration::from_millis(env.get_u64("GAME_DUPLEX_TIMEOUT_MS")?.max(100)),
            login_rate: env.get_f64("GAME_DUPLEX_LOGIN_RATE")?.max(1.0),
            trigger_big_push: env.get_bool("GAME_DUPLEX_TRIGGER_BIG_PUSH")?,
            slot_login: metrics.find_protocol_slot("login"),
            slot_hb: metrics.find_protocol_slot("heartbeat"),
            slot_rpc: metrics.find_protocol_slot("pb_rpc"),
            slot_rpc_untracked: metrics.find_protocol_slot("pb_rpc_untracked"),
            slot_logout: metrics.find_protocol_slot("logout"),
            stage_login: metrics.find_stage_slot("login"),
            stage_steady: metrics.find_stage_slot("steady"),
            stage_logout: metrics.find_stage_slot("logout"),
        };
        Ok(Box::new(GameDuplexFactory { cfg }))
    }
}

#[derive(Clone, Copy)]
struct GameDuplexConfig {
    target_addr: SocketAddr,
    zone_id: u32,
    heartbeat_interval: Duration,
    action_interval: Duration,
    timeout: Duration,
    login_rate: f64,
    trigger_big_push: bool,
    slot_login: Option<MetricSlot>,
    slot_hb: Option<MetricSlot>,
    slot_rpc: Option<MetricSlot>,
    slot_rpc_untracked: Option<MetricSlot>,
    slot_logout: Option<MetricSlot>,
    stage_login: Option<StageSlot>,
    stage_steady: Option<StageSlot>,
    stage_logout: Option<StageSlot>,
}

struct GameDuplexFactory {
    cfg: GameDuplexConfig,
}

impl CaseFactory for GameDuplexFactory {
    fn configure_limiters(&self, register: &mut dyn FnMut(&str, f64, u32)) {
        register(LIMITER_GAME_LOGIN, self.cfg.login_rate, 16);
    }

    fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
        Box::new(GameDuplexSession {
            cfg: self.cfg,
            scratch: ReusableBuf::with_capacity(512),
            state: GameDuplexState::new(),
        })
    }
}

/// 在 `run_tcp_duplex` 的心跳、拆包、收包、主动动作四个回调间直接共享的可变会话状态（零 `RefCell`）。
struct GameDuplexState {
    session_token: u64,
    rpc_seq: u64,
    hb_seq: u64,
    hp: u32,
    /// 全双工异步 RPC 在途耗时追踪表（`seq -> send_exact_ns`），避免被穿插心跳覆盖连接级时间戳。
    pending_rpcs: BoundedTtlMap<u64, u64>,
}

impl GameDuplexState {
    fn new() -> Self {
        Self {
            session_token: 0,
            rpc_seq: 0,
            hb_seq: 0,
            hp: 0,
            pending_rpcs: BoundedTtlMap::with_capacity(32),
        }
    }
}

impl Resettable for GameDuplexState {
    fn reset(&mut self) {
        self.session_token = 0;
        self.rpc_seq = 0;
        self.hb_seq = 0;
        self.hp = 0;
        self.pending_rpcs.reset();
    }
}

/// 局部解码后产出的零分配轻量事件（不把整个大包拷出拆包闭包）。
#[derive(Debug, Clone, Copy)]
enum GamePacket {
    HeartbeatResp,
    PbRpcResp { seq: u64, hp: u32 },
}

struct GameDuplexSession {
    cfg: GameDuplexConfig,
    scratch: ReusableBuf,
    state: GameDuplexState,
}

impl Resettable for GameDuplexSession {
    fn reset(&mut self) {
        self.scratch.clear();
        self.state.reset();
    }
}

/// 零分配 Protobuf 局部解析示范：仅提取 field 1 (`seq`) 与 field 2 (`hp`)，跳过 field 99 等大噪音字段。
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

impl BotSession for GameDuplexSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            let cfg = self.cfg;

            // 1. 阶段一：复用公共登录流建立连接并获取会话 token。
            ctx.set_stage(cfg.stage_login);
            let login_res = run_tcp_login(
                ctx,
                LoginFlowParams {
                    target_addr: cfg.target_addr,
                    zone_id: cfg.zone_id,
                    timeout: cfg.timeout,
                    limiter_name: Some(LIMITER_GAME_LOGIN),
                    login_metric_slot: cfg.slot_login,
                },
                &mut self.scratch,
            )
            .await?;
            self.state.session_token = login_res.session_token;
            let conn = login_res.conn;

            // 2. 阶段二：进入全双工稳态（被动收包 + 托管心跳 + 主动 PB RPC + 24 KiB 流式跳包）。
            ctx.set_stage(cfg.stage_steady);
            let rpc_ttl_ns = cfg.timeout.as_nanos().min(u128::from(u64::MAX)) as u64;

            run_tcp_duplex(
                ctx,
                &conn,
                &mut self.state,
                cfg.timeout,
                Some(HeartbeatConfig {
                    interval: cfg.heartbeat_interval,
                    jitter: Duration::ZERO,
                    metric_slot: cfg.slot_hb,
                    encode: |st: &mut GameDuplexState, wb: &mut ReusableBuf| {
                        st.hb_seq = st.hb_seq.wrapping_add(1);
                        encode_frame(wb, OP_HEARTBEAT_REQ, 0, &st.hb_seq.to_be_bytes())
                    },
                }),
                Some(cfg.action_interval),
                // 零拷贝拆包闭包：先只读 8B 包头，遇超大不关心广播直接走 SkipStreaming（0 BufPool 借用）。
                |_st, slice| {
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
                        OP_HEARTBEAT_RESP => {
                            Ok(ParseDecision::Emit(frame_len, GamePacket::HeartbeatResp))
                        }
                        OP_PB_RPC_RESP => {
                            let (seq, hp) = partial_decode_pb_rpc_resp(body)?;
                            Ok(ParseDecision::Emit(
                                frame_len,
                                GamePacket::PbRpcResp { seq, hp },
                            ))
                        }
                        // 其他完整到达的无关广播包直接原地跳过（严格满足 0 < frame_len <= slice.len()）。
                        _ => Ok(ParseDecision::Skip(frame_len)),
                    }
                },
                // 被动收包处理回调：精准从 BoundedTtlMap 取出对应 seq 的提交时刻计算异步提交到回包（submit-to-recv）RTT，
                // 并分别统计有效采样、超时淘汰与未登记/迟到回包。
                |st, c, pkt, _tcp| {
                    match pkt {
                        GamePacket::HeartbeatResp => {
                            c.metrics().record_rx_packet(cfg.slot_hb);
                        }
                        GamePacket::PbRpcResp { seq, hp } => {
                            st.hp = hp;
                            // 统一按收包完成时刻 `c.exact_now_ns()`（与提交时刻 `submit_ns = c.exact_now_ns()` 同源单调时钟）
                            // 执行 TTL 过期判定与 submit-to-recv 耗时计算，确保跨多段或单次合并读取中末字节超期的样本
                            // 绝不沿用首段到达的旧 poll_io 时间戳混入成功直方图。
                            let eval_ns = c.exact_now_ns();
                            let evicted_before = st.pending_rpcs.evicted_total();
                            let matched = st.pending_rpcs.remove(&seq, eval_ns);
                            let evicted_delta = st.pending_rpcs.evicted_total() - evicted_before;
                            if evicted_delta > 0 {
                                c.metrics().add_container_evictions(evicted_delta);
                                for _ in 0..evicted_delta {
                                    c.metrics()
                                        .record_error_kind(midge::error::ErrorKind::Timeout);
                                }
                            }
                            if let Some(submit_ns) = matched {
                                c.metrics().record_rx_packet(cfg.slot_rpc);
                                if let Some(slot) = cfg.slot_rpc {
                                    c.metrics()
                                        .record_latency_ns(slot, eval_ns.saturating_sub(submit_ns));
                                }
                            } else {
                                // 在途表已满未登记或已过期淘汰后才到达的迟到回包，单独归入 pb_rpc_untracked，不污染延迟分布。
                                c.metrics().record_rx_packet(cfg.slot_rpc_untracked);
                            }
                        }
                    }
                    Ok(LoopControl::Continue)
                },
                // 主动发包回调：发送 Protobuf RPC 并登记提交时刻（submit-to-recv 口径）到有界 TTL 表。
                |st, c, tcp| {
                    st.rpc_seq = st.rpc_seq.wrapping_add(1);
                    let flags = if cfg.trigger_big_push && (st.rpc_seq & 3 == 0) {
                        1
                    } else {
                        0
                    };
                    let submit_ns = c.exact_now_ns();
                    tcp.send_fast_with(|wb| {
                        encode_frame(wb, OP_PB_RPC_REQ, flags, &st.rpc_seq.to_be_bytes())
                    })?;

                    let evicted_before = st.pending_rpcs.evicted_total();
                    match st
                        .pending_rpcs
                        .insert(st.rpc_seq, submit_ns, submit_ns, rpc_ttl_ns)
                    {
                        Ok(_) => {
                            c.metrics().record_tx_packet(cfg.slot_rpc);
                        }
                        Err(err) => {
                            c.metrics().record_tx_packet(cfg.slot_rpc_untracked);
                            c.warn_throttled(
                                0,
                                "game_duplex",
                                format_args!("RPC 在途表已满（可能服务端积压）: {err}"),
                            );
                        }
                    }
                    let delta = st.pending_rpcs.evicted_total() - evicted_before;
                    if delta > 0 {
                        c.metrics().add_container_evictions(delta);
                        for _ in 0..delta {
                            c.metrics()
                                .record_error_kind(midge::error::ErrorKind::Timeout);
                        }
                    }
                    Ok(LoopControl::Continue)
                },
            )
            .await?;

            // 3. 阶段三：停机进入优雅收尾窗口（Draining）时发送登出包并严格等待服务端确认。
            if ctx.is_draining() {
                ctx.set_stage(cfg.stage_logout);
                let token_bytes = self.state.session_token.to_be_bytes();
                conn.send_fast_with(|wb| encode_frame(wb, OP_LOGOUT_REQ, 0, &token_bytes))?;
                ctx.metrics().record_tx_packet(cfg.slot_logout);
                let drain_timeout = Duration::from_millis(500);
                conn.flush_all_draining(drain_timeout).await?;
                conn.recv_decide_draining(drain_timeout, |slice| {
                    let Some((body_len, opcode, _)) = peek_frame_header(slice) else {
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
                    if opcode == OP_LOGOUT_RESP {
                        Ok(ParseDecision::Emit(frame_len, ()))
                    } else {
                        Ok(ParseDecision::Skip(frame_len))
                    }
                })
                .await?;
                ctx.metrics().record_rx_packet(cfg.slot_logout);
            }

            Ok(())
        })
    }
}
