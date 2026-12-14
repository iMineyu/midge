//! 目标：验证单核轻量 HTTP/1.1 Keep-Alive 客户端、零分配响应缓冲复用与精准 TX/RX 计数。
//! 依赖：`midge-bench-server` HTTP 端口（19003，提供 `POST /login` 与 `GET /ping`）。
//! 节奏：建连后发一次 `POST /login`，随后在同一条 Keep-Alive 连接上按错峰间隔循环 `GET /ping`。
//! 副作用：仅有测试 HTTP 请求流量，不修改服务端持久化数据。

use std::net::SocketAddr;
use std::time::Duration;

use midge::{BotCase, BotCtx, MidgeError, Result, ReusableBuf, case_spec, script};

/// 注册 `http_login` HTTP/1.1 Keep-Alive 示例用例。
pub fn case() -> impl BotCase {
    script(run)
}

async fn run(ctx: &mut BotCtx, cfg: &Config) -> Result<()> {
    let m = cfg.metrics;
    let mut req_buf = ReusableBuf::with_capacity(512);
    let mut resp_buf = ReusableBuf::with_capacity(4096);
    let mut http = ctx.connect_http(cfg.target_addr, cfg.timeout_ms).await?;

    // 登录请求：JSON 载荷直接格式化写入复用的 req_buf（零临时 String 分配）。
    req_buf.try_write_fmt(format_args!("{{\"bot_id\":{}}}", ctx.bot_id()))?;
    let prev_send_ns = http.last_wire_send_ns();
    let login_res = http
        .request(
            "POST",
            "/login",
            Some("application/json"),
            req_buf.as_slice(),
            cfg.timeout_ms,
            &mut resp_buf,
        )
        .await;
    let login_send_ns = http.last_wire_send_ns();
    // 只要请求字节实际发往内核（含后续响应超时/断连），即如实计入 TX。
    if login_res.is_ok() || (login_send_ns > 0 && login_send_ns != prev_send_ns) {
        ctx.metrics().record_tx_packet(Some(m.http_login));
    }
    let meta = login_res?;
    ctx.metrics().record_rx_packet(Some(m.http_login));
    if meta.status != 200 {
        return Err(MidgeError::protocol_static(
            "HTTP /login returned non-200 status",
        ));
    }
    let login_recv_ns = http.last_wire_recv_ns();
    if login_send_ns > 0 && login_recv_ns >= login_send_ns {
        ctx.metrics()
            .record_latency_ns(m.http_login, login_recv_ns - login_send_ns);
    }
    if !http.is_reusable() {
        return Err(MidgeError::Closed);
    }

    // 稳态保活轮询：复用同一条 Keep-Alive 连接按错峰节奏循环 GET /ping。
    let mut ticker = ctx.staggered_ticker(cfg.interval_ms, Duration::ZERO);
    while !ctx.is_stopping() {
        ticker.tick().await?;
        let prev_ping_ns = http.last_wire_send_ns();
        let ping_res = http
            .request("GET", "/ping", None, &[], cfg.timeout_ms, &mut resp_buf)
            .await;
        let ping_send_ns = http.last_wire_send_ns();
        if ping_res.is_ok() || (ping_send_ns > 0 && ping_send_ns != prev_ping_ns) {
            ctx.metrics().record_tx_packet(Some(m.http_ping));
        }
        let ping_meta = ping_res?;
        ctx.metrics().record_rx_packet(Some(m.http_ping));
        if ping_meta.status != 200 {
            return Err(MidgeError::protocol_static(
                "HTTP /ping returned non-200 status",
            ));
        }
        let ping_recv_ns = http.last_wire_recv_ns();
        if ping_send_ns > 0 && ping_recv_ns >= ping_send_ns {
            ctx.metrics()
                .record_latency_ns(m.http_ping, ping_recv_ns - ping_send_ns);
        }
        if !http.is_reusable() {
            return Err(MidgeError::Closed);
        }
    }
    Ok(())
}

case_spec! {
    /// HTTP/1.1 Keep-Alive 接口压测：演示 POST /login 后复用长连接错峰轮询 GET /ping
    http_login as Config {
        env {
            /// Target HTTP service address (IP:PORT or HOST:PORT, e.g. 127.0.0.1:19003)
            target_addr: SocketAddr,
            /// Per-bot staggered GET /ping interval in milliseconds
            interval_ms: Duration = 200,
            /// Per-request HTTP timeout in milliseconds
            timeout_ms: Duration = 3000,
        }
        metrics { http_login, http_ping }
    }
}
