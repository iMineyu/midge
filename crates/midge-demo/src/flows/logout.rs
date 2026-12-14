//! 公共 TCP 优雅登出子流程（供全双工长连接用例在 `Draining` 收尾窗口共用）。
//!
//! 在统一的 500ms 绝对截止时间内：
//! 1. 双向窗口承压时通过 `select2` 并发推进写队列排空与读端收包；
//! 2. 持续结算前序尚未收齐的在途 RPC 回包与心跳应答；
//! 3. 收到 `OP_LOGOUT_RESP` 后结束会话，剩余未完成请求交由 `RpcWindow::drop` 结算。

use std::time::Duration;

use midge::events::Deadline;
use midge::metrics::MetricSlot;
use midge::rpc::Window;
use midge::{BotCtx, Either2, MidgeError, Result, select2};

use crate::client::{GamePacket, decode_game_frame};
use crate::flows::login::LoginSession;
use crate::proto::{OP_LOGOUT_REQ, encode_frame};

/// 在统一收尾截止时间内发送登出包并等待服务端确认 ACK。
pub async fn run_tcp_logout(
    ctx: &BotCtx,
    login: &LoginSession,
    rpcs: &mut Window<'_, u64>,
    slot_hb: MetricSlot,
    slot_logout: MetricSlot,
) -> Result<()> {
    let tcp = &login.conn;
    // 整个登出握手共享单一 500ms 截止时间，避免收到快照或其他回包时无限延长收尾。
    let end = Deadline::after(ctx, Duration::from_millis(500));
    let mut sent = false;

    loop {
        let left = end.remaining(ctx)?;

        // 若写队列有旧数据积压，先排空再写登出帧，防止超过单连接写缓冲上限。
        if !sent && !tcp.has_pending_write() {
            let body = login.session_token.to_be_bytes();
            tcp.send_fast_with(|wb| encode_frame(wb, OP_LOGOUT_REQ, 0, &body))?;
            ctx.metrics().record_tx_packet(Some(slot_logout));
            sent = true;
            continue;
        }

        let packet = if tcp.has_pending_write() {
            let flush = tcp.flush_all_draining(left);
            let recv = tcp.recv_decide_draining(left, decode_game_frame);
            match select2(flush, recv).await {
                Either2::First(res) => {
                    res?;
                    continue;
                }
                Either2::Second(res) => res?,
            }
        } else {
            tcp.recv_decide_draining(left, decode_game_frame).await?
        };

        match packet {
            GamePacket::LogoutResp if sent => {
                ctx.metrics().record_rx_packet(Some(slot_logout));
                return Ok(());
            }
            GamePacket::LogoutResp => {
                return Err(MidgeError::protocol_static(
                    "received OP_LOGOUT_RESP before sending OP_LOGOUT_REQ",
                ));
            }
            // 收尾窗口内到达的在途 RPC 回包仍按原有 TTL 口径精准结算。
            GamePacket::PbRpcResp { seq, .. } => {
                let _ = rpcs.complete(seq);
            }
            GamePacket::HeartbeatResp => {
                ctx.metrics().record_rx_packet(Some(slot_hb));
            }
        }
    }
}
