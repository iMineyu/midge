//! 目标：验证有状态 TCP 长连接的登录限速、错峰稳态回显延迟以及无回包协议下的零内存泄漏。
//! 依赖：`midge-bench-server` TCP 端口（19001）或实现同等 8 字节大端头协议的目标服。
//! 节奏：限速登录 -> 按错峰周期串行发送回显包测 wire RTT，每 4 次穿插发送 1 个无回包单向包 -> 停机退出。
//! 副作用：仅有测试连接与网络流量，不修改服务端持久化数据。

use std::time::Duration;

use midge::data::BoundedTtlMap;
use midge::{BotCase, BotCtx, MidgeError, ParseDecision, Result, ReusableBuf, case_spec, script};

use crate::flows::gateway::TcpGatewayEnv;
use crate::flows::login::{LoginFlowParams, run_tcp_login};
use crate::proto::{OP_ECHO_REQ, OP_ECHO_RESP, OP_FIRE_AND_FORGET, encode_frame, try_decode_frame};

/// 注册 `tcp_echo` 有状态 TCP 长连接示例用例。
pub fn case() -> impl BotCase {
    script(run)
}

async fn run(ctx: &mut BotCtx, cfg: &Config) -> Result<()> {
    let m = cfg.metrics;
    let s = cfg.stages;
    let payload_len = (cfg.payload_bytes as usize).clamp(8, 4096);

    // 预分配复用缓冲与无回包有界 TTL 表（容量上限 16，热路径零堆分配、绝不扩容）。
    let mut scratch = ReusableBuf::with_capacity(payload_len.max(64));
    let mut pending_unacked = BoundedTtlMap::<u64, u64>::with_capacity(16);

    // 登录阶段：复用公共登录流，经单进程共享限速器防止建连洪峰。
    ctx.observe_stage(s.login);
    let login = run_tcp_login(
        ctx,
        LoginFlowParams {
            target_addr: cfg.gateway.target_addr,
            zone_id: cfg.gateway.zone_id,
            timeout: cfg.gateway.timeout_ms,
            limiter_name: Some(cfg.gateway.login_rate.name()),
            login_metric_slot: Some(m.login),
        },
        &mut scratch,
    )
    .await?;
    let conn = login.conn;

    // 稳态循环：预先在复用的 scratch 中填好固定模板载荷，发包期仅覆写前 8 字节序号。
    ctx.observe_stage(s.steady);
    let mut ticker = ctx.staggered_ticker(cfg.interval_ms, Duration::ZERO);
    scratch.clear();
    for i in 0..payload_len {
        scratch.try_push((i & 0xFF) as u8)?;
    }

    let mut seq = 0_u64;
    while !ctx.is_stopping() {
        ticker.tick().await?;
        seq = seq.wrapping_add(1);
        scratch.as_mut_slice()[..8].copy_from_slice(&seq.to_be_bytes());
        let body = scratch.as_slice();

        // 串行一发一收：直接取连接级受检 wire RTT，自动跳过非关心的服务端推送帧。
        conn.send_with(|wb| encode_frame(wb, OP_ECHO_REQ, 0, body))?;
        ctx.metrics().record_tx_packet(Some(m.echo));

        let resp = conn
            .recv_decide_with(cfg.gateway.timeout_ms, |slice| {
                match try_decode_frame(slice)? {
                    None => Ok(ParseDecision::Incomplete),
                    Some((consumed, hdr)) if hdr.opcode != OP_ECHO_RESP => {
                        Ok(ParseDecision::Skip(consumed))
                    }
                    Some((consumed, hdr)) => Ok(ParseDecision::Emit(consumed, hdr)),
                }
            })
            .await?;
        if resp.body_len != payload_len || resp.token_u64 != seq {
            return Err(MidgeError::protocol_static(
                "TCP echo response length or seq mismatch",
            ));
        }
        ctx.metrics().record_rx_packet(Some(m.echo));
        if let Some(rtt_ns) = conn.last_wire_rtt_ns() {
            ctx.metrics().record_latency_ns(m.echo, rtt_ns);
        }

        // 每 4 次穿插一次无回包单向协议，通过 500ms TTL 有界表自动回收，演示无回包场景防泄漏。
        if seq & 3 == 0 {
            let now_ns = ctx.now_ns();
            conn.send_fast_with(|wb| encode_frame(wb, OP_FIRE_AND_FORGET, 0, &body[..8]))?;
            ctx.metrics().record_tx_packet(Some(m.fire_and_forget));

            let evicted_before = pending_unacked.evicted_total();
            if let Err(err) = pending_unacked.insert(seq, now_ns, now_ns, 500_000_000) {
                ctx.warn_throttled(
                    0,
                    "tcp_echo",
                    format_args!("fire-and-forget TTL table full (skipped tracking): {err}"),
                );
            }
            let evicted_delta = pending_unacked.evicted_total() - evicted_before;
            if evicted_delta > 0 {
                ctx.metrics().add_container_evictions(evicted_delta);
            }
        }
    }
    Ok(())
}

case_spec! {
    /// TCP 有状态长连接压测：复用登录流 + 错峰周期发包 + 无回包 TTL 防泄漏示范
    tcp_echo as Config {
        group gateway: TcpGatewayEnv;
        env {
            /// Per-bot staggered echo interval in milliseconds
            interval_ms: Duration = 200,
            /// Echo payload size in bytes (clamped to 8..=4096)
            payload_bytes: u32 = 64,
        }
        metrics { login, echo, fire_and_forget }
        stages { login, steady }
    }
}
