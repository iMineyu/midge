//! 目标：验证游戏/IM 全双工长连接在「托管心跳 + 异步 PB RPC + 24 KiB 快照流式跳过 + 业务显式断线重连」下的延迟与零泄漏。
//! 依赖：`midge-bench-server` TCP 端口（19001）或实现同等 8 字节大端头协议的网关服务。
//! 节奏：Bot 级一次性初始化 -> 显式业务重连循环（限速登录 -> 全双工稳态 -> 停机窗口内优雅登出）。
//! 副作用：仅在内存中维护连接与测试会话，不写库；24 KiB 快照经 `SkipStreaming` 跳过，默认 8 KiB 连接缓冲即可运行。
//! 重连策略：瞬时网络断连/超时由业务循环按抖动指数退避重连（上限 `GAME_DUPLEX_MAX_RECONNECT_COUNT`），协议错误等不可恢复异常直接终止该 Bot。

use std::time::Duration;

use midge::{
    BotCase, BotCtx, EventsConfig, JitteredBackoff, MidgeError, OnFull, Result, ReusableBuf,
    RpcConfig, RpcTracker, Submit, case_spec, script,
};

use crate::client::{GameClient, GameEvent};
use crate::flows::gateway::TcpGatewayEnv;
use crate::flows::login::{LoginFlowParams, run_tcp_login};
use crate::flows::logout::run_tcp_logout;

/// 注册 `game_duplex` 全双工游戏客户端黄金模板。
pub fn case() -> impl BotCase {
    script(run)
}

async fn run(ctx: &mut BotCtx, cfg: &Config) -> Result<()> {
    // 1. Bot 级一次性初始化（整个 Bot 生命周期仅执行一次，断线重连绝不重做）。
    // 业务若存在账号初始化/创角/获取长期凭证，同样写在此处循环之外。
    let mut scratch = ReusableBuf::with_capacity(512);
    let mut rpcs = RpcTracker::new(32);
    let mut backoff = ctx.backoff(200, 3_000);
    let mut consecutive_failures = 0_u32;

    // 2. 业务显式掌控会话与断线重连循环：单次连接的 conn/game/seq 均位于 run_session 作用域内，
    // 断线退出该作用域即自动释放，从结构上杜绝连接态残留导致的协议状态错乱。
    while !ctx.is_stopping() {
        match run_session(
            ctx,
            cfg,
            &mut scratch,
            &mut rpcs,
            &mut backoff,
            &mut consecutive_failures,
        )
        .await
        {
            Ok(()) => break,
            Err(err) if err.is_transient_network() && !ctx.is_stopping() => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                if consecutive_failures > cfg.max_reconnect_count {
                    return Err(err);
                }
                // 仅清空会话级复用容器；Bot 级持久化状态不受影响。
                scratch.clear();
                rpcs.reset();
                ctx.observe_stage(cfg.stages.reconnecting);
                ctx.warn_throttled(
                    1,
                    "game_duplex",
                    format_args!(
                        "瞬时网络异常，退避后执行第 {consecutive_failures}/{} 次业务重连: {err}",
                        cfg.max_reconnect_count
                    ),
                );
                ctx.sleep(backoff.next_delay()).await?;
            }
            // 协议错误、缓冲溢出等不可恢复故障直接上报并退出当前 Bot，避免掩盖真实缺陷。
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

async fn run_session(
    ctx: &BotCtx,
    cfg: &Config,
    scratch: &mut ReusableBuf,
    rpcs_store: &mut RpcTracker<u64>,
    backoff: &mut JitteredBackoff,
    consecutive_failures: &mut u32,
) -> Result<()> {
    let m = cfg.metrics;
    let s = cfg.stages;

    // 登录阶段：受单进程共享限速器保护，避免集中建连或重连打穿登录服。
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
        scratch,
    )
    .await?;

    // 心跳会覆写连接级最后发送时间，因此异步 PB RPC 必须由 RpcTracker 按 seq 关联耗时；
    // 窗口留在全双工循环外层，确保停机登出期间仍能继续结算在途回包。
    let mut rpcs = ctx.track(
        rpcs_store,
        RpcConfig {
            ttl: cfg.gateway.timeout_ms,
            slot: m.pb_rpc,
            full: OnFull::SendUntracked,
        },
    );

    // 全双工稳态：GameClient 统一处理错峰心跳、24 KiB SkipStreaming 与 PB 局部解码。
    ctx.observe_stage(s.steady);
    let mut game = GameClient::new(
        ctx,
        &login.conn,
        EventsConfig {
            idle_timeout: Some(cfg.gateway.timeout_ms),
            heartbeat: Some(cfg.heartbeat_ms),
            action: Some(cfg.action_ms),
            heartbeat_jitter: Duration::ZERO,
        },
        m.heartbeat,
    )?;

    let mut rpc_seq = 0_u64;
    let mut _hp = 0_u32;

    loop {
        match game.next(ctx, rpcs.deadline()).await? {
            GameEvent::Action => {
                rpc_seq = rpc_seq.wrapping_add(1);
                let status =
                    rpcs.submit(rpc_seq, || game.send_pb_rpc(rpc_seq, cfg.trigger_big_push))?;
                if status == Submit::Untracked {
                    ctx.warn_throttled(
                        0,
                        "game_duplex",
                        format_args!("RPC 在途追踪表已满，请求已发送但未纳入延迟采样"),
                    );
                }
            }
            GameEvent::PbRpcResp { seq, hp } => {
                _hp = hp;
                if rpcs.complete(seq).is_some() && *consecutive_failures > 0 {
                    // 至少完成一次完整稳态 RPC 往返后再重置退避计数，防止“登完即踢”陷入高频死循环。
                    *consecutive_failures = 0;
                    backoff.reset();
                }
            }
            GameEvent::Deadline => {
                let _ = rpcs.expire();
            }
            GameEvent::Stopping => break,
        }
    }

    // 优雅收尾：仅在正常 Draining 窗口内完成登出握手，二次强停直接退出。
    if ctx.is_draining() {
        ctx.observe_stage(s.logout);
        run_tcp_logout(ctx, &login, &mut rpcs, m.heartbeat, m.logout).await?;
    }
    Ok(())
}

// 启动期校验协议约束：读静默上限必须大于心跳间隔，防止正常在线被误判超时。
fn validate_config(cfg: &Config) -> Result<()> {
    if cfg.gateway.timeout_ms <= cfg.heartbeat_ms {
        return Err(MidgeError::InvalidEnv(
            "GAME_DUPLEX_TIMEOUT_MS must be greater than GAME_DUPLEX_HEARTBEAT_MS".into(),
        ));
    }
    Ok(())
}

case_spec! {
    /// 全双工游戏客户端黄金模板：托管心跳 + 异步 PB RPC（TTL RTT）+ 24KiB 流式跳包 + 业务重连 + 优雅登出
    game_duplex as Config {
        group gateway: TcpGatewayEnv;
        env {
            /// Managed staggered heartbeat interval in milliseconds
            heartbeat_ms: Duration = 500,
            /// Active Protobuf RPC action interval in milliseconds
            action_ms: Duration = 200,
            /// Trigger a 24 KiB server broadcast snapshot every 4 RPCs to exercise SkipStreaming
            trigger_big_push: bool = true,
            /// Max consecutive transient network reconnect attempts before exiting the bot
            max_reconnect_count: u32 = 3,
        }
        metrics { login, heartbeat, pb_rpc, logout }
        stages { login, steady, reconnecting, logout }
        validate validate_config
    }
}
