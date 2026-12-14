//! TCP 有状态长连接黄金示例用例（`tcp_echo`）。
//!
//! 测试目标：验证有状态 TCP 长连接的登录限速、错峰稳态发包、白名单耗时统计与防内存泄漏。
//! 依赖服务：`midge-bench-server` TCP 端口（或实现同等 8 字节头协议的目标服）。
//! 单 Bot 行为节奏：
//! 1. 复用公共 `flows::login` 完成受限速的 TCP 登录，进入 `login` -> `steady` 业务阶段；
//! 2. 使用 `StaggeredTicker` 确定性错峰周期发送回显包（记录 wire 级 RTT）；
//! 3. 可选穿插发送“无回包”单向业务包，并用 `BoundedTtlMap` 追踪在途记录且自动 TTL 回收，
//!    演示如何在无回包协议下严格做到内存零泄漏。

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use midge::data::{BoundedTtlMap, Resettable, ReusableBuf};
use midge::env::{EnvSchema, EnvValueType, ValidatedEnv};
use midge::metrics::{MetricRegistry, MetricSlot, StageSlot};
use midge::{BotCase, BotCtx, BotSession, CaseFactory, MidgeError, Result};

use crate::flows::login::{LoginFlowParams, run_tcp_login};
use crate::proto::{OP_ECHO_REQ, OP_ECHO_RESP, OP_FIRE_AND_FORGET, encode_frame, try_decode_frame};

const LIMITER_LOGIN: &str = "tcp_echo_login";

/// `tcp_echo` 用例声明。
pub struct TcpEchoCase;

impl BotCase for TcpEchoCase {
    fn name(&self) -> &'static str {
        "tcp_echo"
    }

    fn description(&self) -> &'static str {
        "TCP 有状态长连接压测：复用登录流 + 错峰周期发包 + 无回包 TTL 防泄漏示范"
    }

    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name())
            .required(
                "TCP_ECHO_TARGET_ADDR",
                EnvValueType::SocketAddr,
                "目标 TCP 服务地址（格式 IP:PORT，例如 127.0.0.1:19001）",
            )
            .optional(
                "TCP_ECHO_ZONE_ID",
                EnvValueType::U32,
                "1",
                "登录目标区服编号",
            )
            .optional(
                "TCP_ECHO_INTERVAL_MS",
                EnvValueType::U64,
                "200",
                "单个 Bot 周期发包间隔（毫秒），框架自动按 bot_index 错峰防共振",
            )
            .optional(
                "TCP_ECHO_TIMEOUT_MS",
                EnvValueType::U64,
                "3000",
                "建连与单次收包超时时间（毫秒）",
            )
            .optional(
                "TCP_ECHO_PAYLOAD_BYTES",
                EnvValueType::U32,
                "64",
                "单次业务回显包体大小（字节，上限 4096）",
            )
            .optional(
                "TCP_ECHO_LOGIN_RATE",
                EnvValueType::F64,
                "500",
                "单进程共享登录限速阈值（次/秒），防止建连后登录洪峰",
            )
    }

    fn metric_whitelist(&self) -> &'static [&'static str] {
        // 显式白名单：仅这三类关键协议展开细粒度包量与直方图标签。
        &["login", "echo", "fire_and_forget"]
    }

    fn stage_names(&self) -> &'static [&'static str] {
        &["login", "steady"]
    }

    fn build_factory(
        &self,
        env: &ValidatedEnv,
        metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        let cfg = TcpEchoConfig {
            target_addr: env.get_addr("TCP_ECHO_TARGET_ADDR")?,
            zone_id: env.get_u32("TCP_ECHO_ZONE_ID")?,
            interval: Duration::from_millis(env.get_u64("TCP_ECHO_INTERVAL_MS")?.max(1)),
            timeout: Duration::from_millis(env.get_u64("TCP_ECHO_TIMEOUT_MS")?.max(50)),
            payload_bytes: (env.get_u32("TCP_ECHO_PAYLOAD_BYTES")? as usize).clamp(8, 4096),
            login_rate: env.get_f64("TCP_ECHO_LOGIN_RATE")?.max(1.0),
            slot_login: metrics.find_protocol_slot("login"),
            slot_echo: metrics.find_protocol_slot("echo"),
            slot_faf: metrics.find_protocol_slot("fire_and_forget"),
            stage_login: metrics.find_stage_slot("login"),
            stage_steady: metrics.find_stage_slot("steady"),
        };
        Ok(Box::new(TcpEchoFactory { cfg }))
    }
}

#[derive(Clone, Copy)]
struct TcpEchoConfig {
    target_addr: SocketAddr,
    zone_id: u32,
    interval: Duration,
    timeout: Duration,
    payload_bytes: usize,
    login_rate: f64,
    slot_login: Option<MetricSlot>,
    slot_echo: Option<MetricSlot>,
    slot_faf: Option<MetricSlot>,
    stage_login: Option<StageSlot>,
    stage_steady: Option<StageSlot>,
}

struct TcpEchoFactory {
    cfg: TcpEchoConfig,
}

impl CaseFactory for TcpEchoFactory {
    fn configure_limiters(&self, register: &mut dyn FnMut(&str, f64, u32)) {
        register(LIMITER_LOGIN, self.cfg.login_rate, 16);
    }

    fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
        Box::new(TcpEchoSession {
            cfg: self.cfg,
            scratch: ReusableBuf::with_capacity(4096),
            // 有界 TTL 在途表：记录单向无回包消息的发出时刻，500ms 后自动淘汰，绝不泄漏。
            pending_unacked: BoundedTtlMap::with_capacity(16),
            seq: 0,
            session_token: 0,
        })
    }
}

/// 单个 Bot 持有的固定有界状态（重启时通过 `reset()` 原地清空复用）。
struct TcpEchoSession {
    cfg: TcpEchoConfig,
    scratch: ReusableBuf,
    pending_unacked: BoundedTtlMap<u64, u64>,
    seq: u64,
    session_token: u64,
}

impl Resettable for TcpEchoSession {
    fn reset(&mut self) {
        self.scratch.clear();
        self.pending_unacked.reset();
        self.seq = 0;
        self.session_token = 0;
    }
}

impl BotSession for TcpEchoSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            // 阶段 1：复用公共登录子流程。
            ctx.set_stage(self.cfg.stage_login);
            let login_res = run_tcp_login(
                ctx,
                LoginFlowParams {
                    target_addr: self.cfg.target_addr,
                    zone_id: self.cfg.zone_id,
                    timeout: self.cfg.timeout,
                    limiter_name: Some(LIMITER_LOGIN),
                    login_metric_slot: self.cfg.slot_login,
                },
                &mut self.scratch,
            )
            .await?;
            self.session_token = login_res.session_token;
            let conn = login_res.conn;

            // 阶段 2：进入稳态发包循环（使用 StaggeredTicker 彻底消除发包相位波动）。
            ctx.set_stage(self.cfg.stage_steady);
            let mut ticker = ctx.staggered_ticker(self.cfg.interval, Duration::ZERO);

            // 预先构造复用测试载荷模板（零循环内分配）。
            self.scratch.clear();
            for i in 0..self.cfg.payload_bytes {
                self.scratch.try_push((i & 0xFF) as u8)?;
            }

            loop {
                ticker.tick().await?;
                self.seq = self.seq.wrapping_add(1);

                // 写入当前序号到前 8 字节（原地覆写，零堆分配）。
                self.scratch.as_mut_slice()[..8].copy_from_slice(&self.seq.to_be_bytes());
                let body = self.scratch.as_slice();

                // 1) 直写内核快路径（零 BufPool 借用）并立即读取精准单连接 wire 发送时间戳。
                conn.send_with(|wb| encode_frame(wb, OP_ECHO_REQ, 0, body))?;
                ctx.metrics().record_tx_packet(self.cfg.slot_echo);

                // 2) 使用 ParseDecision 零拷贝拆包：自动跳过非关心的服务端推送，严格校验 seq 与长度。
                let expected_len = self.cfg.payload_bytes;
                let expected_seq = self.seq;
                let resp = conn
                    .recv_decide_with(self.cfg.timeout, |slice| match try_decode_frame(slice)? {
                        None => Ok(midge::ParseDecision::Incomplete),
                        Some((consumed, hdr)) if hdr.opcode != OP_ECHO_RESP => {
                            Ok(midge::ParseDecision::Skip(consumed))
                        }
                        Some((consumed, hdr)) => Ok(midge::ParseDecision::Emit(consumed, hdr)),
                    })
                    .await?;
                if resp.body_len != expected_len || resp.token_u64 != expected_seq {
                    return Err(MidgeError::protocol_static(
                        "TCP 回显回包长度或 seq 校验不匹配",
                    ));
                }
                ctx.metrics().record_rx_packet(self.cfg.slot_echo);
                if let Some(slot) = self.cfg.slot_echo
                    && let Some(rtt_ns) = conn.last_wire_rtt_ns()
                {
                    ctx.metrics().record_latency_ns(slot, rtt_ns);
                }

                // 2) 每隔 4 次穿插一次“无回包”协议（使用 send_fast_with 跳过多余精确取时），验证有界表防泄漏。
                if self.seq & 3 == 0 {
                    let now_ns = ctx.now_ns();
                    conn.send_fast_with(|wb| encode_frame(wb, OP_FIRE_AND_FORGET, 0, &body[..8]))?;
                    ctx.metrics().record_tx_packet(self.cfg.slot_faf);

                    let evicted_before = self.pending_unacked.evicted_total();
                    if let Err(err) =
                        self.pending_unacked
                            .insert(self.seq, now_ns, now_ns, 500_000_000)
                    {
                        ctx.warn_throttled(
                            0,
                            "tcp_echo",
                            format_args!("在途无回包追踪表已满（跳过登记）: {err}"),
                        );
                    }
                    let evicted_delta = self.pending_unacked.evicted_total() - evicted_before;
                    if evicted_delta > 0 {
                        ctx.metrics().add_container_evictions(evicted_delta);
                    }
                }
            }
        })
    }
}
