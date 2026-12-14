//! 公共 TCP 登录子流程（供多个长连接压测用例直接复用）。
//!
//! 行为说明：
//! 1. 可选先经过共享限速器（防止万人同秒涌入登录服）；
//! 2. 建立 TCP 连接并发送 `OP_LOGIN_REQ`（携带 `bot_id` 与区服 `zone_id`）；
//! 3. 等待 `OP_LOGIN_RESP` 并提取会话 token，同时按 wire 时间戳记录精准登录 RTT。

use std::net::SocketAddr;
use std::time::Duration;

use midge::data::ReusableBuf;
use midge::metrics::MetricSlot;
use midge::{BotCtx, MidgeError, Result, TcpHandle};

use crate::proto::{OP_LOGIN_REQ, OP_LOGIN_RESP, encode_frame, try_decode_frame};

/// 登录子流程所需的最小参数集合（由具体用例从各自 `<CASE_NAME>_*` 环境变量组装传入）。
#[derive(Debug, Clone, Copy)]
pub struct LoginFlowParams {
    pub target_addr: SocketAddr,
    pub zone_id: u32,
    pub timeout: Duration,
    pub limiter_name: Option<&'static str>,
    pub login_metric_slot: Option<MetricSlot>,
}

/// 登录成功结果：返回已建立好的长连接资源与服务端下发的会话 token。
pub struct LoginSession {
    pub conn: TcpHandle,
    pub session_token: u64,
}

/// 执行通用 TCP 登录流程（零热路径堆分配，复用调用方 `scratch` 缓冲）。
pub async fn run_tcp_login(
    ctx: &BotCtx,
    params: LoginFlowParams,
    scratch: &mut ReusableBuf,
) -> Result<LoginSession> {
    if let Some(limiter) = params.limiter_name {
        ctx.acquire_rate_limit(limiter).await?;
    }

    let conn = ctx.connect_tcp(params.target_addr, params.timeout).await?;

    // 在复用的 scratch 缓冲中编码登录载荷：[bot_id: u64][zone_id: u32]，零临时分配。
    scratch.clear();
    scratch.try_put_u64_be(ctx.bot_id())?;
    scratch.try_put_u32_be(params.zone_id)?;

    let body_slice = scratch.as_slice();
    conn.send_with(|wb| encode_frame(wb, OP_LOGIN_REQ, 0, body_slice))?;
    // 登录探测需要精确 RTT：尽力立即冲刷写缓冲，由框架在真正写入内核时记录 last_wire_send_ns。
    let _ = conn.flush_now()?;
    ctx.metrics().record_tx_packet(params.login_metric_slot);

    let header = conn
        .recv_parse_with(params.timeout, try_decode_frame)
        .await?;
    if header.opcode != OP_LOGIN_RESP {
        return Err(MidgeError::protocol_static("登录回包 opcode 不匹配"));
    }
    if header.body_len < 8 {
        return Err(MidgeError::protocol_static(
            "登录回包体长度不足 8 字节，缺少有效 session_token",
        ));
    }

    ctx.metrics().record_rx_packet(params.login_metric_slot);
    if let Some(slot) = params.login_metric_slot
        && let Some(rtt_ns) = conn.last_wire_rtt_ns()
    {
        ctx.metrics().record_latency_ns(slot, rtt_ns);
    }

    Ok(LoginSession {
        conn,
        session_token: header.token_u64,
    })
}
