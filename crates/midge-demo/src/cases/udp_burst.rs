//! 目标：验证 UDP 连接资源、同轮 `sendmmsg` 批处理 flush、每批精确 RTT 统计与高频错峰发包。
//! 依赖：`midge-bench-server` UDP 端口（19002，首字节 `0x01` 回显，`0x02` 单向无回包）。
//! 节奏：按 `StaggeredTicker` 错峰批量发出固定大小 UDP 数据报，可选等待本批全部回包并逐包校验序号。
//! 副作用：仅有测试 UDP 流量，不修改服务端持久化数据。

use std::net::SocketAddr;
use std::time::Duration;

use midge::{BotCase, BotCtx, MidgeError, Result, ReusableBuf, case_spec, script};

const UDP_TAG_ECHO: u8 = 0x01;
const UDP_TAG_NO_REPLY: u8 = 0x02;

/// 注册 `udp_burst` UDP 高频批处理发包示例用例。
pub fn case() -> impl BotCase {
    script(run)
}

async fn run(ctx: &mut BotCtx, cfg: &Config) -> Result<()> {
    let payload_bytes = (cfg.payload_bytes as usize).clamp(16, 1400);
    let batch_len = cfg.batch_count.clamp(1, 32) as usize;
    let slot = if cfg.wait_reply {
        cfg.metrics.udp_echo
    } else {
        cfg.metrics.udp_oneway
    };

    // 建连并预填固定大小载荷模板（循环内仅原地覆写 8 字节序号，零堆分配）。
    let udp = ctx.connect_udp(cfg.target_addr)?;
    let mut ticker = ctx.staggered_ticker(cfg.interval_ms, Duration::ZERO);
    let mut packet_buf = ReusableBuf::with_capacity(payload_bytes);
    packet_buf.try_push(if cfg.wait_reply {
        UDP_TAG_ECHO
    } else {
        UDP_TAG_NO_REPLY
    })?;
    for i in 1..payload_bytes {
        packet_buf.try_push((i & 0xFF) as u8)?;
    }

    let mut seq = 0_u64;
    while !ctx.is_stopping() {
        ticker.tick().await?;

        let batch_start_seq = seq;
        // 栈上定长时间戳表（batch_count 上限 32）：按每包实际 flush 时刻记录发包时间，
        // 避免大包触发中间 flush 时早期报文沿用更晚的 flush 时间导致 RTT 失真。
        let mut send_ts_ns = [0_u64; 32];
        let mut flushed_from = 0_usize;

        for idx in 0..batch_len {
            seq = seq.wrapping_add(1);
            packet_buf.as_mut_slice()[1..9].copy_from_slice(&seq.to_be_bytes());
            let payload = packet_buf.as_slice();

            if batch_len > 1 {
                match udp.send_batched_with(|wb| wb.try_extend_from_slice(payload)) {
                    Ok(_) => {}
                    Err(MidgeError::BufOverflow { .. }) => {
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
                flushed_from = usize::from(send_ts_ns[0] > 0);
            }
            ctx.metrics().record_tx_packet(Some(slot));
        }

        // 回显模式：立即冲刷剩余批量数据报，并用位图核对本批每个序号恰好收到一次。
        if cfg.wait_reply {
            if flushed_from < batch_len {
                let flushed_all = udp.flush_now()?;
                let ts = if flushed_all {
                    udp.last_wire_send_ns()
                } else {
                    0
                };
                send_ts_ns[flushed_from..batch_len].fill(ts);
            }

            let mut seen_mask = 0_u64;
            for _ in 0..batch_len {
                let (got_len, got_tag, got_seq) = udp
                    .recv_datagram_with(cfg.timeout_ms, |dgram| {
                        if dgram.len() < 9 {
                            return Err(MidgeError::protocol_static(
                                "UDP reply shorter than 9 bytes",
                            ));
                        }
                        let s = u64::from_be_bytes([
                            dgram[1], dgram[2], dgram[3], dgram[4], dgram[5], dgram[6], dgram[7],
                            dgram[8],
                        ]);
                        Ok((dgram.len(), dgram[0], s))
                    })
                    .await?;
                let offset = got_seq.wrapping_sub(batch_start_seq.wrapping_add(1));
                if got_len != payload_bytes || got_tag != UDP_TAG_ECHO || offset >= batch_len as u64
                {
                    return Err(MidgeError::protocol_static(
                        "UDP reply length/tag/seq mismatch",
                    ));
                }
                let bit = 1_u64 << offset;
                if (seen_mask & bit) != 0 {
                    return Err(MidgeError::protocol_static(
                        "duplicate UDP reply sequence within batch",
                    ));
                }
                seen_mask |= bit;

                let send_ns = send_ts_ns[offset as usize];
                let recv_ns = udp.last_wire_recv_ns();
                ctx.metrics().record_rx_packet(Some(cfg.metrics.udp_echo));
                if send_ns > 0 && recv_ns >= send_ns {
                    ctx.metrics()
                        .record_latency_ns(cfg.metrics.udp_echo, recv_ns - send_ns);
                }
            }
        }
    }
    Ok(())
}

case_spec! {
    /// UDP 高频发包压测：演示批处理 flush、相位平滑与可选单向无回包模式
    udp_burst as Config {
        env {
            /// Target UDP service address (IP:PORT or HOST:PORT, e.g. 127.0.0.1:19002)
            target_addr: SocketAddr,
            /// Per-bot staggered send period in milliseconds
            interval_ms: Duration = 50,
            /// Single UDP datagram size in bytes (clamped to 16..=1400)
            payload_bytes: u32 = 64,
            /// Number of datagrams batched per tick (clamped to 1..=32)
            batch_count: u32 = 1,
            /// Wait for echo replies and measure RTT (false = one-way high-PPS mode)
            wait_reply: bool = true,
            /// UDP echo receive timeout in milliseconds
            timeout_ms: Duration = 1000,
        }
        metrics { udp_echo, udp_oneway }
    }
}
