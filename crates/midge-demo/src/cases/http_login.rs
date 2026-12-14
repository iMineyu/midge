//! HTTP/1.1 Keep-Alive 短接口示例用例（`http_login`）。
//!
//! 测试目标：验证基于自家 `mio` TCP 资源的轻量 HTTP/1.1 Keep-Alive 客户端与零分配响应复用。
//! 依赖服务：`midge-bench-server` HTTP 端口（提供 `POST /login` 与 `GET /ping`）。
//! 单 Bot 行为节奏：先请求一次 `POST /login`，随后在复用的 Keep-Alive 连接上按错峰节奏循环 `GET /ping`。

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use midge::data::{Resettable, ReusableBuf};
use midge::env::{EnvSchema, EnvValueType, ValidatedEnv};
use midge::metrics::{MetricRegistry, MetricSlot};
use midge::{BotCase, BotCtx, BotSession, CaseFactory, MidgeError, Result};

/// `http_login` 用例声明。
pub struct HttpLoginCase;

impl BotCase for HttpLoginCase {
    fn name(&self) -> &'static str {
        "http_login"
    }

    fn description(&self) -> &'static str {
        "HTTP/1.1 Keep-Alive 接口压测：演示 POST /login 后复用长连接错峰轮询 GET /ping"
    }

    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name())
            .required(
                "HTTP_LOGIN_TARGET_ADDR",
                EnvValueType::SocketAddr,
                "目标 HTTP 服务地址（格式 IP:PORT，例如 127.0.0.1:19003）",
            )
            .optional(
                "HTTP_LOGIN_INTERVAL_MS",
                EnvValueType::U64,
                "200",
                "单个 Bot 轮询 GET /ping 的间隔（毫秒），自动错峰",
            )
            .optional(
                "HTTP_LOGIN_TIMEOUT_MS",
                EnvValueType::U64,
                "3000",
                "单次 HTTP 请求超时时间（毫秒）",
            )
    }

    fn metric_whitelist(&self) -> &'static [&'static str] {
        &["http_login", "http_ping"]
    }

    fn build_factory(
        &self,
        env: &ValidatedEnv,
        metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        let cfg = HttpLoginConfig {
            target_addr: env.get_addr("HTTP_LOGIN_TARGET_ADDR")?,
            interval: Duration::from_millis(env.get_u64("HTTP_LOGIN_INTERVAL_MS")?.max(1)),
            timeout: Duration::from_millis(env.get_u64("HTTP_LOGIN_TIMEOUT_MS")?.max(50)),
            slot_login: metrics.find_protocol_slot("http_login"),
            slot_ping: metrics.find_protocol_slot("http_ping"),
        };
        Ok(Box::new(HttpLoginFactory { cfg }))
    }
}

#[derive(Clone, Copy)]
struct HttpLoginConfig {
    target_addr: SocketAddr,
    interval: Duration,
    timeout: Duration,
    slot_login: Option<MetricSlot>,
    slot_ping: Option<MetricSlot>,
}

struct HttpLoginFactory {
    cfg: HttpLoginConfig,
}

impl CaseFactory for HttpLoginFactory {
    fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
        Box::new(HttpLoginSession {
            cfg: self.cfg,
            req_buf: ReusableBuf::with_capacity(512),
            resp_buf: ReusableBuf::with_capacity(4096),
        })
    }
}

struct HttpLoginSession {
    cfg: HttpLoginConfig,
    req_buf: ReusableBuf,
    resp_buf: ReusableBuf,
}

impl Resettable for HttpLoginSession {
    fn reset(&mut self) {
        self.req_buf.clear();
        self.resp_buf.clear();
    }
}

impl BotSession for HttpLoginSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            let mut http = ctx
                .connect_http(self.cfg.target_addr, self.cfg.timeout)
                .await?;

            // 1. 登录请求：把 JSON 载荷直接格式化写入 req_buf（零临时 String 分配）。
            self.req_buf.clear();
            self.req_buf
                .try_write_fmt(format_args!("{{\"bot_id\":{}}}", ctx.bot_id()))?;
            let prev_send_ns = http.last_wire_send_ns();
            let login_res = http
                .request(
                    "POST",
                    "/login",
                    Some("application/json"),
                    self.req_buf.as_slice(),
                    self.cfg.timeout,
                    &mut self.resp_buf,
                )
                .await;
            let login_send_ns = http.last_wire_send_ns();
            // 只要请求字节已实际发往内核（含后续响应超时/断连场景），就必须真实计入 TX。
            if login_res.is_ok() || (login_send_ns > 0 && login_send_ns != prev_send_ns) {
                ctx.metrics().record_tx_packet(self.cfg.slot_login);
            }
            let meta = login_res?;
            ctx.metrics().record_rx_packet(self.cfg.slot_login);
            if meta.status != 200 {
                return Err(MidgeError::protocol_static("HTTP /login 返回非 200 状态码"));
            }
            if let Some(slot) = self.cfg.slot_login {
                let recv_ns = http.last_wire_recv_ns();
                if login_send_ns > 0 && recv_ns >= login_send_ns {
                    ctx.metrics()
                        .record_latency_ns(slot, recv_ns - login_send_ns);
                }
            }
            if !http.is_reusable() {
                return Err(MidgeError::Closed);
            }

            // 2. 复用同一条 Keep-Alive 连接按错峰节奏循环发 GET /ping。
            let mut ticker = ctx.staggered_ticker(self.cfg.interval, Duration::ZERO);
            loop {
                ticker.tick().await?;
                let prev_ping_send_ns = http.last_wire_send_ns();
                let ping_res = http
                    .request(
                        "GET",
                        "/ping",
                        None,
                        &[],
                        self.cfg.timeout,
                        &mut self.resp_buf,
                    )
                    .await;
                let ping_send_ns = http.last_wire_send_ns();
                if ping_res.is_ok() || (ping_send_ns > 0 && ping_send_ns != prev_ping_send_ns) {
                    ctx.metrics().record_tx_packet(self.cfg.slot_ping);
                }
                let ping_meta = ping_res?;
                ctx.metrics().record_rx_packet(self.cfg.slot_ping);
                if ping_meta.status != 200 {
                    return Err(MidgeError::protocol_static("HTTP /ping 返回非 200 状态码"));
                }
                if let Some(slot) = self.cfg.slot_ping {
                    let recv_ns = http.last_wire_recv_ns();
                    if ping_send_ns > 0 && recv_ns >= ping_send_ns {
                        ctx.metrics()
                            .record_latency_ns(slot, recv_ns - ping_send_ns);
                    }
                }
                if !http.is_reusable() {
                    return Err(MidgeError::Closed);
                }
            }
        })
    }
}
