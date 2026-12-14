//! UDP 高频错峰发包示例用例（`udp_burst`）。
//!
//! 测试目标：验证 UDP 连接资源、同轮批处理 flush、精准 wire 打点与高并发错峰发包。
//! 依赖服务：`midge-bench-server` UDP 端口（首字节 `0x01` 回显，`0x02` 单向无回包）。
//! 单 Bot 行为节奏：按 `StaggeredTicker` 错峰发送固定大小 UDP 包，可选等待回包记录 RTT。

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use midge::data::{Resettable, ReusableBuf};
use midge::env::{EnvSchema, EnvValueType, ValidatedEnv};
use midge::metrics::{MetricRegistry, MetricSlot};
use midge::{BotCase, BotCtx, BotSession, CaseFactory, Result};

const UDP_TAG_ECHO: u8 = 0x01;
const UDP_TAG_NO_REPLY: u8 = 0x02;

/// `udp_burst` 用例声明。
pub struct UdpBurstCase;

impl BotCase for UdpBurstCase {
    fn name(&self) -> &'static str {
        "udp_burst"
    }

    fn description(&self) -> &'static str {
        "UDP 高频发包压测：演示批处理 flush、相位平滑与可选单向无回包模式"
    }

    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name())
            .required(
                "UDP_BURST_TARGET_ADDR",
                EnvValueType::SocketAddr,
                "目标 UDP 服务地址（格式 IP:PORT，例如 127.0.0.1:19002）",
            )
            .optional(
                "UDP_BURST_INTERVAL_MS",
                EnvValueType::U64,
                "50",
                "单个 Bot 发包周期（毫秒），自动按 bot_index 错峰",
            )
            .optional(
                "UDP_BURST_PAYLOAD_BYTES",
                EnvValueType::U32,
                "64",
                "单个 UDP 数据报大小（字节，范围 16~1400）",
            )
            .optional(
                "UDP_BURST_BATCH_COUNT",
                EnvValueType::U32,
                "1",
                "每个节拍批量连续发出的 UDP 数据报数量（>1 演示同轮 batch flush）",
            )
            .optional(
                "UDP_BURST_WAIT_REPLY",
                EnvValueType::Bool,
                "true",
                "是否等待服务端回包并统计 RTT（false 为纯单向高频发包）",
            )
            .optional(
                "UDP_BURST_TIMEOUT_MS",
                EnvValueType::U64,
                "1000",
                "等待 UDP 回包的超时时间（毫秒）",
            )
    }

    fn metric_whitelist(&self) -> &'static [&'static str] {
        &["udp_echo", "udp_oneway"]
    }

    fn build_factory(
        &self,
        env: &ValidatedEnv,
        metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        let cfg = UdpBurstConfig {
            target_addr: env.get_addr("UDP_BURST_TARGET_ADDR")?,
            interval: Duration::from_millis(env.get_u64("UDP_BURST_INTERVAL_MS")?.max(1)),
            payload_bytes: (env.get_u32("UDP_BURST_PAYLOAD_BYTES")? as usize).clamp(16, 1400),
            batch_count: env.get_u32("UDP_BURST_BATCH_COUNT")?.clamp(1, 32),
            wait_reply: env.get_bool("UDP_BURST_WAIT_REPLY")?,
            timeout: Duration::from_millis(env.get_u64("UDP_BURST_TIMEOUT_MS")?.max(50)),
            slot_echo: metrics.find_protocol_slot("udp_echo"),
            slot_oneway: metrics.find_protocol_slot("udp_oneway"),
        };
        Ok(Box::new(UdpBurstFactory { cfg }))
    }
}

#[derive(Clone, Copy)]
struct UdpBurstConfig {
    target_addr: SocketAddr,
    interval: Duration,
    payload_bytes: usize,
    batch_count: u32,
    wait_reply: bool,
    timeout: Duration,
    slot_echo: Option<MetricSlot>,
    slot_oneway: Option<MetricSlot>,
}

struct UdpBurstFactory {
    cfg: UdpBurstConfig,
}

impl CaseFactory for UdpBurstFactory {
    fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
        Box::new(UdpBurstSession {
            cfg: self.cfg,
            packet_buf: ReusableBuf::with_capacity(1400),
            seq: 0,
        })
    }
}

struct UdpBurstSession {
    cfg: UdpBurstConfig,
    packet_buf: ReusableBuf,
    seq: u64,
}

impl Resettable for UdpBurstSession {
    fn reset(&mut self) {
        self.packet_buf.clear();
        self.seq = 0;
    }
}

impl BotSession for UdpBurstSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            let udp = ctx.connect_udp(self.cfg.target_addr)?;
            let mut ticker = ctx.staggered_ticker(self.cfg.interval, Duration::ZERO);

            self.packet_buf.clear();
            let tag = if self.cfg.wait_reply {
                UDP_TAG_ECHO
            } else {
                UDP_TAG_NO_REPLY
            };
            self.packet_buf.try_push(tag)?;
            for i in 1..self.cfg.payload_bytes {
                self.packet_buf.try_push((i & 0xFF) as u8)?;
            }

            loop {
                ticker.tick().await?;

                let batch_start_seq = self.seq;
                let slot = if self.cfg.wait_reply {
                    self.cfg.slot_echo
                } else {
                    self.cfg.slot_oneway
                };
                let batch_len = self.cfg.batch_count as usize;
                // 有界栈上时间戳表（batch_count 上限 32，零堆分配）：按每包实际冲刷时刻记录发包时间，
                // 避免同批触发中间 flush 或背压时早期报文沿用更晚的 flush 时间导致 RTT 失真。
                let mut send_ts_ns = [0u64; 32];
                let mut flushed_from = 0usize;
                for idx in 0..batch_len {
                    self.seq = self.seq.wrapping_add(1);
                    self.packet_buf.as_mut_slice()[1..9].copy_from_slice(&self.seq.to_be_bytes());
                    let payload = self.packet_buf.as_slice();
                    if batch_len > 1 {
                        // 若批量排队接近单连接写上限，先冲刷一次再续入队；其他真实发送错误直接上报不吞错。
                        match udp.send_batched_with(|wb| wb.try_extend_from_slice(payload)) {
                            Ok(_) => {}
                            Err(midge::MidgeError::BufOverflow { .. }) => {
                                let flushed_all = udp.flush_now()?;
                                let ts = if flushed_all {
                                    udp.last_wire_send_ns()
                                } else {
                                    0
                                };
                                send_ts_ns[flushed_from..idx].fill(ts);
                                flushed_from = idx;
                                udp.send_batched_with(|wb| wb.try_extend_from_slice(payload))?;
                            }
                            Err(err) => return Err(err),
                        }
                    } else {
                        udp.send_bytes(payload)?;
                        send_ts_ns[0] = udp.last_wire_send_ns();
                        flushed_from = if send_ts_ns[0] > 0 { 1 } else { 0 };
                    }
                    ctx.metrics().record_tx_packet(slot);
                }

                if self.cfg.wait_reply {
                    if flushed_from < batch_len {
                        let flushed_all = udp.flush_now()?;
                        let ts = if flushed_all {
                            udp.last_wire_send_ns()
                        } else {
                            0
                        };
                        send_ts_ns[flushed_from..batch_len].fill(ts);
                    }
                    let expected_len = self.cfg.payload_bytes;
                    // 使用 32 位位图核对本批内每个序号恰好收到 1 次，防止重复包掩盖丢包。
                    let mut seen_mask = 0u64;
                    for _ in 0..batch_len {
                        let (got_len, got_tag, got_seq) = udp
                            .recv_datagram_with(self.cfg.timeout, |dgram| {
                                if dgram.len() < 9 {
                                    return Err(midge::MidgeError::protocol_static(
                                        "UDP 回包长度不足 9 字节",
                                    ));
                                }
                                let s = u64::from_be_bytes([
                                    dgram[1], dgram[2], dgram[3], dgram[4], dgram[5], dgram[6],
                                    dgram[7], dgram[8],
                                ]);
                                Ok((dgram.len(), dgram[0], s))
                            })
                            .await?;
                        let offset = got_seq.wrapping_sub(batch_start_seq.wrapping_add(1));
                        if got_len != expected_len
                            || got_tag != UDP_TAG_ECHO
                            || offset >= u64::from(self.cfg.batch_count)
                        {
                            return Err(midge::MidgeError::protocol_static(
                                "UDP 回包载荷长度/标签/seq 校验不匹配",
                            ));
                        }
                        let bit = 1u64 << offset;
                        if (seen_mask & bit) != 0 {
                            return Err(midge::MidgeError::protocol_static(
                                "UDP 同批次内收到重复序号回包",
                            ));
                        }
                        seen_mask |= bit;
                        let send_ns = send_ts_ns[offset as usize];
                        let recv_ns = udp.last_wire_recv_ns();
                        ctx.metrics().record_rx_packet(self.cfg.slot_echo);
                        if let Some(slot) = self.cfg.slot_echo
                            && send_ns > 0
                            && recv_ns >= send_ns
                        {
                            ctx.metrics().record_latency_ns(slot, recv_ns - send_ns);
                        }
                    }
                }
            }
        })
    }
}
