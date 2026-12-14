//! 单 Bot 全双工并发原语与协议无关的主动/被动/心跳驱动器。
//!
//! 典型游戏/IM 长连接客户端同时包含三类并发行为：
//! 1. **被动收包**：持续接收服务端推送（广播、AOI 同步、踢线）以及异步 RPC 回包；
//! 2. **定时心跳**：按全局网格错峰节拍自动发送心跳包（框架负责节奏调度，业务仅注入编码闭包）；
//! 3. **主动动作**：按错峰周期或事件触发主动发送移动、技能、聊天等业务请求。
//!
//! 设计要点：
//! - `select2` / `select3` / `select3_fair` 全程栈上零堆分配；
//! - `run_tcp_duplex` / `run_tls_duplex` / `run_ws_duplex` 统一将共享可变状态 `&mut S` 与 `&mut BotCtx`
//!   传入全部业务回调（无须到处套 `RefCell`，支持全双工中途调用 `ctx.set_stage`）；
//! - 读静默超时 `read_deadline_ns` 独立于心跳与主动发包节拍（仅在真正收到对端字节时刷新），确保死连接按期超时；
//! - 采用轮转优先级 `select3_fair` 杜绝持续推送饿死心跳；
//! - 停机/收尾信号（`ctx.is_stopping()`）触发时统一返回 `Ok(())`，保证调用方在 `.await?` 后稳定执行 `if ctx.is_draining()` 优雅登出。

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::metrics::MetricSlot;
use crate::runtime::ParseDecision;
use crate::runtime::ctx::{BotCtx, TcpHandle, yield_once};
#[cfg(feature = "tls")]
use crate::runtime::tls::TlsHandle;
#[cfg(feature = "ws")]
use crate::runtime::ws::{WsHandle, WsOpcode, WsRecvStep, WsRecvWriteMode};

/// 若连接底层有新的正数字节读取进展，则单调续期读静默截止时间（绝不因旧到达时间戳倒退截止点）。
#[inline]
fn refresh_rx_deadline(
    cur_rx_ns: u64,
    last_rx_progress_ns: &mut u64,
    read_deadline_ns: &mut u64,
    read_timeout_ns: u64,
) -> bool {
    if cur_rx_ns > *last_rx_progress_ns {
        *last_rx_progress_ns = cur_rx_ns;
        let candidate = cur_rx_ns.saturating_add(read_timeout_ns);
        if candidate > *read_deadline_ns {
            *read_deadline_ns = candidate;
            return true;
        }
    }
    false
}

/// 零堆分配单核公平二路 `select2_fair`（按 `start_branch & 1` 轮转起始分支，防读写互相饿死）。
#[cfg(any(feature = "tls", feature = "ws"))]
pub(crate) struct Select2Fair<A, B> {
    a: A,
    b: B,
    start_branch: u8,
}

#[cfg(any(feature = "tls", feature = "ws"))]
impl<A: Future, B: Future> Future for Select2Fair<A, B> {
    type Output = Either2<A::Output, B::Output>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let start = self.start_branch & 1;
        // SAFETY: `a` 与 `b` 随 `self` 固定在栈上，投影后永不移动。
        let (a, b) = unsafe {
            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut this.a),
                Pin::new_unchecked(&mut this.b),
            )
        };
        if start == 0 {
            if let Poll::Ready(v) = a.poll(cx) {
                return Poll::Ready(Either2::First(v));
            }
            if let Poll::Ready(v) = b.poll(cx) {
                return Poll::Ready(Either2::Second(v));
            }
        } else {
            if let Poll::Ready(v) = b.poll(cx) {
                return Poll::Ready(Either2::Second(v));
            }
            if let Poll::Ready(v) = a.poll(cx) {
                return Poll::Ready(Either2::First(v));
            }
        }
        Poll::Pending
    }
}

#[cfg(any(feature = "tls", feature = "ws"))]
#[inline]
pub(crate) fn select2_fair<A: Future, B: Future>(
    start_branch: u8,
    a: A,
    b: B,
) -> Select2Fair<A, B> {
    Select2Fair { a, b, start_branch }
}

/// 二路并发选择结果（零堆分配）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Either2<A, B> {
    First(A),
    Second(B),
}

/// 三路并发选择结果（零堆分配）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Either3<A, B, C> {
    First(A),
    Second(B),
    Third(C),
}

/// 零堆分配单核二路 `select2` Future（同时推进两个 `!Send` Future，任一就绪立刻返回并取消另一路）。
pub struct Select2<A, B> {
    a: A,
    b: B,
}

impl<A: Future, B: Future> Future for Select2<A, B> {
    type Output = Either2<A::Output, B::Output>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `a` 与 `b` 随 `self` 一起固定在栈上，结构投影永不移动其内存地址。
        let (a, b) = unsafe {
            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut this.a),
                Pin::new_unchecked(&mut this.b),
            )
        };
        if let Poll::Ready(v) = a.poll(cx) {
            return Poll::Ready(Either2::First(v));
        }
        if let Poll::Ready(v) = b.poll(cx) {
            return Poll::Ready(Either2::Second(v));
        }
        Poll::Pending
    }
}

/// 并发等待两个 `!Send` Future，先完成的一路返回，另一路随 Future Drop 自动取消（配合
/// `StaggeredTicker` 取消安全特性不会丢拍）。
#[inline]
pub fn select2<A: Future, B: Future>(a: A, b: B) -> Select2<A, B> {
    Select2 { a, b }
}

/// 零堆分配单核三路 `select3` Future（支持指定起始轮询分支以实现防饥饿公平调度）。
pub struct Select3<A, B, C> {
    a: A,
    b: B,
    c: C,
    start_branch: u8,
}

impl<A: Future, B: Future, C: Future> Future for Select3<A, B, C> {
    type Output = Either3<A::Output, B::Output, C::Output>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let start = self.start_branch % 3;
        // SAFETY: `a`/`b`/`c` 均随 `self` 固定在栈上，投影后绝不移动。
        let (mut a, mut b, mut c) = unsafe {
            let this = self.get_unchecked_mut();
            (
                Pin::new_unchecked(&mut this.a),
                Pin::new_unchecked(&mut this.b),
                Pin::new_unchecked(&mut this.c),
            )
        };
        for step in 0..3u8 {
            match (start + step) % 3 {
                0 => {
                    if let Poll::Ready(v) = a.as_mut().poll(cx) {
                        return Poll::Ready(Either3::First(v));
                    }
                }
                1 => {
                    if let Poll::Ready(v) = b.as_mut().poll(cx) {
                        return Poll::Ready(Either3::Second(v));
                    }
                }
                _ => {
                    if let Poll::Ready(v) = c.as_mut().poll(cx) {
                        return Poll::Ready(Either3::Third(v));
                    }
                }
            }
        }
        Poll::Pending
    }
}

/// 并发等待三个 `!Send` Future，先完成的一路返回并自动取消其余两路。
#[inline]
pub fn select3<A: Future, B: Future, C: Future>(a: A, b: B, c: C) -> Select3<A, B, C> {
    Select3 {
        a,
        b,
        c,
        start_branch: 0,
    }
}

/// 带起始分支偏移的三路公平并发等待（用于循环轮转防单向持续推送饿死心跳/定时动作）。
#[inline]
pub fn select3_fair<A: Future, B: Future, C: Future>(
    start_branch: u8,
    a: A,
    b: B,
    c: C,
) -> Select3<A, B, C> {
    Select3 {
        a,
        b,
        c,
        start_branch,
    }
}

/// 全双工事件循环回调控制指令。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopControl {
    /// 继续运行全双工循环。
    Continue,
    /// 主动正常结束当前全双工循环（返回 `Ok(())`）。
    Stop,
}

/// 协议无关心跳注册参数（框架自动绑定全局错峰 `StaggeredTicker` 与发包指标统计）。
pub struct HeartbeatConfig<F> {
    /// 心跳发送周期（框架自动按 `bot_index` 全局错峰，避免万人同步心跳洪峰）。
    pub interval: Duration,
    /// 可选微抖动时长。
    pub jitter: Duration,
    /// 可选白名单协议监控槽位（设置后框架自动递增心跳发包数）。
    pub metric_slot: Option<MetricSlot>,
    /// 业务心跳编码闭包（传入共享业务状态 `&mut S` 与复用写缓冲，零分配）。
    pub encode: F,
}

/// 协议无关 TCP 全双工循环驱动器：在同一条 `TcpHandle` 上并发驱动
/// **被动收包（含零拷贝 `ParseDecision::Skip` / `SkipStreaming`） + 错峰心跳 + 主动定时动作**。
///
/// - `state`：所有回调共享的业务会话状态 `&mut S`（彻底解除多闭包借用冲突）；
/// - `read_timeout`：最大允许连续静默无收包时长（**独立于心跳与主动发包节拍**，仅在真正收到对端数据时刷新）；
/// - `heartbeat`：可选框架托管心跳（传入 `None` 关闭）；
/// - `action_interval`：可选主动业务动作节拍（传入 `None` 表示纯被动收包 + 心跳）；
/// - `framer`：同步零拷贝拆包闭包（传入 `&mut S` 与 `&[u8]`）；
/// - `on_packet`：收到业务关注帧时的被动分发回调（支持 `ctx.set_stage`）；
/// - `on_action`：主动节拍到达时的业务发包回调（支持 `ctx.set_stage`）；
/// - 收到停机/优雅收尾信号时统一返回 `Ok(())`，以便调用方紧接着检查 `ctx.is_draining()` 发送登出包。
#[allow(clippy::too_many_arguments)]
pub async fn run_tcp_duplex<S, P, FHb, FFramer, FOnPkt, FOnAct>(
    ctx: &mut BotCtx,
    conn: &TcpHandle,
    state: &mut S,
    read_timeout: Duration,
    mut heartbeat: Option<HeartbeatConfig<FHb>>,
    action_interval: Option<Duration>,
    mut framer: FFramer,
    mut on_packet: FOnPkt,
    mut on_action: FOnAct,
) -> Result<()>
where
    FHb: FnMut(&mut S, &mut ReusableBuf) -> Result<()>,
    FFramer: FnMut(&mut S, &[u8]) -> Result<ParseDecision<P>>,
    FOnPkt: FnMut(&mut S, &mut BotCtx, P, &TcpHandle) -> Result<LoopControl>,
    FOnAct: FnMut(&mut S, &mut BotCtx, &TcpHandle) -> Result<LoopControl>,
{
    let mut hb_ticker = heartbeat
        .as_ref()
        .map(|hb| ctx.staggered_ticker(hb.interval, hb.jitter));
    let mut act_ticker = action_interval.map(|dur| ctx.staggered_ticker(dur, Duration::ZERO));
    let read_timeout_ns = read_timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
    let mut read_deadline_ns = ctx.now_ns().saturating_add(read_timeout_ns);
    let mut last_rx_progress_ns = conn.last_rx_progress_ns();
    let mut turn: u8 = 0;

    loop {
        if ctx.is_stopping() {
            return Ok(());
        }
        if crate::runtime::coop::is_exhausted() {
            yield_once().await;
            continue;
        }

        let decision = {
            let recv_fut =
                conn.recv_decide_until(read_deadline_ns, false, |slice| framer(state, slice));
            let hb_fut = async {
                match hb_ticker.as_mut() {
                    Some(t) => t.tick().await,
                    None => std::future::pending().await,
                }
            };
            let act_fut = async {
                match act_ticker.as_mut() {
                    Some(t) => t.tick().await,
                    None => std::future::pending().await,
                }
            };
            select3_fair(turn, recv_fut, hb_fut, act_fut).await
        };
        turn = turn.wrapping_add(1);

        // 若期间实际从内核读入正数字节（含被 Skip/SkipStreaming 跳过的广播或半包），
        // 严格按实际读入时刻续期读静默截止时间，绝不因处理延迟放宽静默窗口。
        let rx_advanced = refresh_rx_deadline(
            conn.last_rx_progress_ns(),
            &mut last_rx_progress_ns,
            &mut read_deadline_ns,
            read_timeout_ns,
        );

        match decision {
            Either3::First(Ok(pkt)) => {
                if on_packet(state, ctx, pkt, conn)? == LoopControl::Stop {
                    return Ok(());
                }
            }
            Either3::First(Err(MidgeError::Timeout))
                if rx_advanced && ctx.now_ns() < read_deadline_ns =>
            {
                // 本轮底层确实有新字节到达但尚未凑出业务包（如连续跳包或大包半包），按新截止时间续读。
            }
            Either3::First(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                return Ok(());
            }
            Either3::First(Err(err)) => return Err(err),

            Either3::Second(Ok(())) => {
                crate::runtime::coop::consume_ops(1);
                if let Some(ref mut hb) = heartbeat {
                    conn.send_fast_with(|wb| (hb.encode)(state, wb))?;
                    ctx.metrics().record_tx_packet(hb.metric_slot);
                }
            }
            Either3::Second(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                return Ok(());
            }
            Either3::Second(Err(err)) => return Err(err),

            Either3::Third(Ok(())) => {
                crate::runtime::coop::consume_ops(1);
                if on_action(state, ctx, conn)? == LoopControl::Stop {
                    return Ok(());
                }
            }
            Either3::Third(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                return Ok(());
            }
            Either3::Third(Err(err)) => return Err(err),
        }
    }
}

/// 协议无关 TLS 全双工循环驱动器（写背压期并发推进读与写防止双向窗口死锁、共享 `&mut S` 与独立读静默超时）。
#[cfg(feature = "tls")]
#[allow(clippy::too_many_arguments)]
pub async fn run_tls_duplex<S, P, FHb, FFramer, FOnPkt, FOnAct>(
    ctx: &mut BotCtx,
    conn: &TlsHandle,
    state: &mut S,
    read_timeout: Duration,
    mut heartbeat: Option<HeartbeatConfig<FHb>>,
    action_interval: Option<Duration>,
    mut framer: FFramer,
    mut on_packet: FOnPkt,
    mut on_action: FOnAct,
) -> Result<()>
where
    FHb: FnMut(&mut S, &mut ReusableBuf) -> Result<()>,
    FFramer: FnMut(&mut S, &[u8]) -> Result<ParseDecision<P>>,
    FOnPkt: FnMut(&mut S, &mut BotCtx, P, &TlsHandle) -> Result<LoopControl>,
    FOnAct: FnMut(&mut S, &mut BotCtx, &TlsHandle) -> Result<LoopControl>,
{
    let mut hb_ticker = heartbeat
        .as_ref()
        .map(|hb| ctx.staggered_ticker(hb.interval, hb.jitter));
    let mut act_ticker = action_interval.map(|dur| ctx.staggered_ticker(dur, Duration::ZERO));
    let read_timeout_ns = read_timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
    let mut read_deadline_ns = ctx.now_ns().saturating_add(read_timeout_ns);
    let mut last_rx_progress_ns = conn.last_rx_progress_ns();
    let mut write_deadline_ns: Option<u64> = None;
    let mut stop_after_write = false;
    let mut turn: u8 = 0;

    loop {
        if ctx.is_stopping() {
            return Ok(());
        }
        if crate::runtime::coop::is_exhausted() {
            yield_once().await;
            continue;
        }

        if conn.has_pending_write() {
            let w_deadline = *write_deadline_ns
                .get_or_insert_with(|| ctx.now_ns().saturating_add(read_timeout_ns));
            let decision = {
                let recv_fut =
                    conn.recv_decide_until_mode(read_deadline_ns, false, false, |slice| {
                        framer(state, slice)
                    });
                let flush_fut = conn.flush_pending_until(w_deadline, false);
                select2_fair(turn, recv_fut, flush_fut).await
            };
            turn = turn.wrapping_add(1);

            let rx_advanced = refresh_rx_deadline(
                conn.last_rx_progress_ns(),
                &mut last_rx_progress_ns,
                &mut read_deadline_ns,
                read_timeout_ns,
            );

            match decision {
                Either2::First(Ok(pkt)) => {
                    if !stop_after_write && on_packet(state, ctx, pkt, conn)? == LoopControl::Stop {
                        if !conn.has_pending_write() {
                            return Ok(());
                        }
                        stop_after_write = true;
                    }
                }
                Either2::First(Err(MidgeError::Timeout))
                    if rx_advanced && ctx.now_ns() < read_deadline_ns => {}
                Either2::First(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either2::First(Err(err)) => return Err(err),

                Either2::Second(Ok(())) => {
                    if !conn.has_pending_write() {
                        write_deadline_ns = None;
                        if stop_after_write {
                            return Ok(());
                        }
                    }
                }
                Either2::Second(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either2::Second(Err(err)) => return Err(err),
            }
        } else {
            write_deadline_ns = None;
            if stop_after_write {
                return Ok(());
            }
            let decision = {
                let recv_or_tx = select2(
                    conn.recv_decide_until_mode(read_deadline_ns, false, false, |slice| {
                        framer(state, slice)
                    }),
                    conn.wait_pending_write_queued(),
                );
                let hb_fut = async {
                    match hb_ticker.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                let act_fut = async {
                    match act_ticker.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                select3_fair(turn, recv_or_tx, hb_fut, act_fut).await
            };
            turn = turn.wrapping_add(1);

            let rx_advanced = refresh_rx_deadline(
                conn.last_rx_progress_ns(),
                &mut last_rx_progress_ns,
                &mut read_deadline_ns,
                read_timeout_ns,
            );

            match decision {
                Either3::First(Either2::First(Ok(pkt))) => {
                    if on_packet(state, ctx, pkt, conn)? == LoopControl::Stop {
                        if conn.has_pending_write() {
                            stop_after_write = true;
                        } else {
                            return Ok(());
                        }
                    }
                }
                Either3::First(Either2::Second(())) => {}
                Either3::First(Either2::First(Err(MidgeError::Timeout)))
                    if rx_advanced && ctx.now_ns() < read_deadline_ns => {}
                Either3::First(Either2::First(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::First(Either2::First(Err(err))) => return Err(err),

                Either3::Second(Ok(())) => {
                    crate::runtime::coop::consume_ops(1);
                    if let Some(ref mut hb) = heartbeat {
                        conn.send_with(|wb| (hb.encode)(state, wb))?;
                        ctx.metrics().record_tx_packet(hb.metric_slot);
                    }
                }
                Either3::Second(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::Second(Err(err)) => return Err(err),

                Either3::Third(Ok(())) => {
                    crate::runtime::coop::consume_ops(1);
                    if on_action(state, ctx, conn)? == LoopControl::Stop {
                        if conn.has_pending_write() {
                            stop_after_write = true;
                        } else {
                            return Ok(());
                        }
                    }
                }
                Either3::Third(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::Third(Err(err)) => return Err(err),
            }
        }
    }
}

/// 协议无关 WebSocket（`ws://` / `wss://`）全双工循环驱动器（驱动本身及 `WsHandle` 接收端完全取消安全）。
///
/// - `rx_buf`：复用的有界消息接收缓冲（每收到完整消息后交给 `on_message`）；
/// - `tx_buf`：复用的有界消息发送缓冲；
/// - `heartbeat`：托管心跳编码输出将按 Binary 帧发出（若编码为空则发送标准 WS `Ping` 控制帧）；
/// - `on_action`：向 `tx_buf` 写入要发送的 Binary 载荷（留空表示本拍不发包），返回 `LoopControl`；
/// - 写背压期间自动以 `select2_fair` 并发驱动读端与待发帧冲刷，避免双向窗口填满死锁。
#[cfg(feature = "ws")]
#[allow(clippy::too_many_arguments)]
pub async fn run_ws_duplex<S, FHb, FOnMsg, FOnAct>(
    ctx: &mut BotCtx,
    conn: &WsHandle,
    state: &mut S,
    rx_buf: &mut ReusableBuf,
    tx_buf: &mut ReusableBuf,
    read_timeout: Duration,
    mut heartbeat: Option<HeartbeatConfig<FHb>>,
    action_interval: Option<Duration>,
    mut on_message: FOnMsg,
    mut on_action: FOnAct,
) -> Result<()>
where
    FHb: FnMut(&mut S, &mut ReusableBuf) -> Result<()>,
    FOnMsg: FnMut(&mut S, &mut BotCtx, WsOpcode, &[u8]) -> Result<LoopControl>,
    FOnAct: FnMut(&mut S, &mut BotCtx, &mut ReusableBuf) -> Result<LoopControl>,
{
    let mut hb_ticker = heartbeat
        .as_ref()
        .map(|hb| ctx.staggered_ticker(hb.interval, hb.jitter));
    let mut act_ticker = action_interval.map(|dur| ctx.staggered_ticker(dur, Duration::ZERO));
    let read_timeout_ns = read_timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
    let mut read_deadline_ns = ctx.now_ns().saturating_add(read_timeout_ns);
    let mut last_rx_progress_ns = conn.last_rx_progress_ns();
    let mut write_deadline_ns: Option<u64> = None;
    let mut stop_after_write = false;
    let mut turn: u8 = 0;

    loop {
        if ctx.is_stopping() {
            return Ok(());
        }
        if crate::runtime::coop::is_exhausted() {
            yield_once().await;
            continue;
        }

        if conn.has_pending_write() {
            let w_deadline = *write_deadline_ns
                .get_or_insert_with(|| ctx.now_ns().saturating_add(read_timeout_ns));
            let decision = {
                let recv_fut = conn.recv_message_until(
                    read_deadline_ns,
                    false,
                    WsRecvWriteMode::ExternalDriverActive,
                    rx_buf,
                );
                let write_fut = conn.drive_pending_write(w_deadline, false);
                select2_fair(turn, recv_fut, write_fut).await
            };
            turn = turn.wrapping_add(1);

            let rx_advanced = refresh_rx_deadline(
                conn.last_rx_progress_ns(),
                &mut last_rx_progress_ns,
                &mut read_deadline_ns,
                read_timeout_ns,
            );

            match decision {
                Either2::First(Ok(WsRecvStep::Message(opcode))) => {
                    if !stop_after_write
                        && on_message(state, ctx, opcode, rx_buf.as_slice())? == LoopControl::Stop
                    {
                        if !conn.has_pending_write() {
                            return Ok(());
                        }
                        stop_after_write = true;
                    }
                }
                Either2::First(Ok(WsRecvStep::NeedWriteFlush)) => {}
                Either2::First(Err(MidgeError::Timeout))
                    if rx_advanced && ctx.now_ns() < read_deadline_ns => {}
                Either2::First(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either2::First(Err(err)) => return Err(err),

                Either2::Second(Ok(())) => {
                    if !conn.has_pending_write() {
                        write_deadline_ns = None;
                        if stop_after_write {
                            return Ok(());
                        }
                    }
                }
                Either2::Second(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either2::Second(Err(err)) => return Err(err),
            }
        } else {
            write_deadline_ns = None;
            if stop_after_write {
                return Ok(());
            }
            if conn.is_closed() {
                return Err(MidgeError::Closed);
            }
            let data_write_open = conn.is_data_write_open();
            let decision = {
                let recv_fut = conn.recv_message_until(
                    read_deadline_ns,
                    false,
                    WsRecvWriteMode::NotifyIfNeeded,
                    rx_buf,
                );
                let hb_fut = async {
                    match hb_ticker.as_mut().filter(|_| data_write_open) {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                let act_fut = async {
                    match act_ticker.as_mut().filter(|_| data_write_open) {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                select3_fair(turn, recv_fut, hb_fut, act_fut).await
            };
            turn = turn.wrapping_add(1);

            let rx_advanced = refresh_rx_deadline(
                conn.last_rx_progress_ns(),
                &mut last_rx_progress_ns,
                &mut read_deadline_ns,
                read_timeout_ns,
            );

            match decision {
                Either3::First(Ok(WsRecvStep::Message(opcode))) => {
                    if on_message(state, ctx, opcode, rx_buf.as_slice())? == LoopControl::Stop {
                        if conn.has_pending_write() {
                            stop_after_write = true;
                        } else {
                            return Ok(());
                        }
                    }
                }
                Either3::First(Ok(WsRecvStep::NeedWriteFlush)) => {}
                Either3::First(Err(MidgeError::Timeout))
                    if rx_advanced && ctx.now_ns() < read_deadline_ns => {}
                Either3::First(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::First(Err(err)) => return Err(err),

                Either3::Second(Ok(())) => {
                    crate::runtime::coop::consume_ops(1);
                    if conn.is_closed() {
                        return Err(MidgeError::Closed);
                    }
                    if conn.is_data_write_open()
                        && let Some(ref mut hb) = heartbeat
                    {
                        tx_buf.clear();
                        (hb.encode)(state, tx_buf)?;
                        if tx_buf.is_empty() {
                            conn.enqueue_ping(&[])?;
                        } else {
                            conn.enqueue_binary_buf(tx_buf)?;
                        }
                        ctx.metrics().record_tx_packet(hb.metric_slot);
                    }
                }
                Either3::Second(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::Second(Err(err)) => return Err(err),

                Either3::Third(Ok(())) => {
                    crate::runtime::coop::consume_ops(1);
                    if conn.is_closed() {
                        return Err(MidgeError::Closed);
                    }
                    if conn.is_data_write_open() {
                        tx_buf.clear();
                        let ctrl = on_action(state, ctx, tx_buf)?;
                        if !tx_buf.is_empty() {
                            conn.enqueue_binary_buf(tx_buf)?;
                        }
                        if ctrl == LoopControl::Stop {
                            if conn.has_pending_write() {
                                stop_after_write = true;
                            } else {
                                return Ok(());
                            }
                        }
                    }
                }
                Either3::Third(Err(MidgeError::Cancelled)) if ctx.is_stopping() => {
                    return Ok(());
                }
                Either3::Third(Err(err)) => return Err(err),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::executor::LocalExecutor;
    use std::cell::Cell;
    use std::rc::Rc;

    #[test]
    fn select2_and_select3_fair_resolve_ready_zero_alloc() {
        let mut exec = LocalExecutor::with_capacity(8);
        let out = Rc::new(Cell::new(0u32));
        let out_c = Rc::clone(&out);

        exec.spawn(Box::pin(async move {
            let r2 = select2(std::future::pending::<u32>(), async { 42u32 }).await;
            assert_eq!(r2, Either2::Second(42));

            let r3 = select3(
                std::future::pending::<u32>(),
                std::future::pending::<u32>(),
                async { 99u32 },
            )
            .await;
            assert_eq!(r3, Either3::Third(99));

            // 验证轮转起始分支公平调度：当三路同时就绪时，start_branch=1 优先选中 Second。
            let fair = select3_fair(1, async { 1u32 }, async { 2u32 }, async { 3u32 }).await;
            assert_eq!(fair, Either3::Second(2));
            out_c.set(1);
        }));

        exec.poll_ready(8);
        assert_eq!(out.get(), 1);
    }

    #[test]
    fn tcp_duplex_shares_skip_budget_across_delivered_packets_in_single_poll() {
        use std::io::Write;
        use std::net::TcpListener;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::Waker;

        use crate::data::Resettable;
        use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
        use crate::log::LogLevel;
        use crate::metrics::MetricRegistry;
        use crate::runner::{
            BotCase, BotSession, CaseFactory, EngineConfig, ErrorPolicy, run_case,
        };

        // 构造 6 组交替帧：[128 KiB 跳过快照 ('S')] + [1B 交付事件 ('E')]（共 768 KiB + 6B）。
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let _ = listener.set_nonblocking(true);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut s = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            return;
                        }
                        #[allow(clippy::disallowed_methods)]
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let _ = s.set_nonblocking(false);
            let _ = s.set_write_timeout(Some(Duration::from_secs(3)));
            let mut stream = Vec::with_capacity(6 * (128 * 1024 + 1));
            for _ in 0..6 {
                stream.extend(std::iter::repeat_n(b'S', 128 * 1024));
                stream.push(b'E');
            }
            let _ = s.write_all(&stream);
            let _ = s.flush();
        });

        struct SkipShareSession {
            addr: std::net::SocketAddr,
            events_live: Arc<AtomicUsize>,
        }
        impl Resettable for SkipShareSession {
            fn reset(&mut self) {}
        }
        impl BotSession for SkipShareSession {
            fn run<'a>(
                &'a mut self,
                ctx: &'a mut BotCtx,
            ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
                let events_live = Arc::clone(&self.events_live);
                Box::pin(async move {
                    let conn = ctx.connect_tcp(self.addr, Duration::from_secs(2)).await?;
                    ctx.sleep_ms(30).await?;

                    let live_cb = Arc::clone(&events_live);
                    let mut events = 0usize;
                    let mut dup = Box::pin(run_tcp_duplex::<
                        _,
                        u8,
                        fn(&mut usize, &mut ReusableBuf) -> Result<()>,
                        _,
                        _,
                        _,
                    >(
                        ctx,
                        &conn,
                        &mut events,
                        Duration::from_secs(2),
                        None,
                        None,
                        |_st, slice| {
                            if slice[0] == b'S' {
                                if slice.len() < 4 {
                                    return Ok(ParseDecision::Incomplete);
                                }
                                Ok(ParseDecision::SkipStreaming {
                                    header_bytes: 4,
                                    remaining_body_bytes: 128 * 1024 - 4,
                                })
                            } else {
                                Ok(ParseDecision::Emit(1, slice[0]))
                            }
                        },
                        |st, _c, b, _conn| {
                            assert_eq!(b, b'E');
                            *st += 1;
                            live_cb.store(*st, Ordering::Release);
                            Ok(if *st >= 6 {
                                LoopControl::Stop
                            } else {
                                LoopControl::Continue
                            })
                        },
                        |_st, _c, _conn| Ok(LoopControl::Continue),
                    ));

                    // 手动执行单次外层 poll：交替 128 KiB 跳包 + 1B 交付必须共享同一外层 256 KiB 跳包预算，
                    // 第 2 个 128 KiB 跳过后立刻耗尽 256 KiB 让出（交付事件 <= 2），绝不得在单轮 poll 内丢弃全部 768 KiB。
                    let mut cx = Context::from_waker(Waker::noop());
                    assert!(
                        matches!(dup.as_mut().poll(&mut cx), Poll::Pending),
                        "单轮外层 poll 必须在 256 KiB 共享跳包预算处让出"
                    );
                    let after_p1 = events_live.load(Ordering::Acquire);
                    assert!(
                        after_p1 <= 2,
                        "单轮外层 poll 共享 256 KiB 跳包预算最多跨越 2 组 128 KiB 帧，实际交付={after_p1}"
                    );

                    dup.await?;
                    assert_eq!(events, 6);
                    Ok(())
                })
            }
        }
        struct SkipShareFactory {
            addr: std::net::SocketAddr,
            events_live: Arc<AtomicUsize>,
        }
        impl CaseFactory for SkipShareFactory {
            fn create_session(&self, _id: u64, _idx: u32) -> Box<dyn BotSession> {
                Box::new(SkipShareSession {
                    addr: self.addr,
                    events_live: Arc::clone(&self.events_live),
                })
            }
        }
        struct SkipShareCase {
            addr: std::net::SocketAddr,
            events_live: Arc<AtomicUsize>,
        }
        impl BotCase for SkipShareCase {
            fn name(&self) -> &'static str {
                "tcp_duplex_skip_budget_share"
            }
            fn description(&self) -> &'static str {
                "验证 run_tcp_duplex 跨多次交付包共享单轮 256 KiB 跳包预算"
            }
            fn env_schema(&self) -> EnvSchema {
                EnvSchema::for_case(self.name())
            }
            fn build_factory(
                &self,
                _env: &ValidatedEnv,
                _metrics: &MetricRegistry,
            ) -> Result<Box<dyn CaseFactory>> {
                Ok(Box::new(SkipShareFactory {
                    addr: self.addr,
                    events_live: Arc::clone(&self.events_live),
                }))
            }
        }
        let events_live = Arc::new(AtomicUsize::new(0));
        let cfg = EngineConfig {
            run_id: "test-tcp-duplex-skip-share".to_string(),
            bots: 1,
            spawn_rate: 10.0,
            duration_sec: 4,
            conn_buf_cap: 512 * 1024,
            error_policy: ErrorPolicy::ExitBot,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(
            &SkipShareCase {
                addr,
                events_live: Arc::clone(&events_live),
            },
            cfg,
            &MapEnv::new(),
        )
        .unwrap();
        srv.join().unwrap();
        assert_eq!(report.final_metrics.errors_total, 0);
        assert_eq!(events_live.load(Ordering::Acquire), 6);
        assert_eq!(report.final_metrics.rx_skipped_packets_total, 6);
    }

    #[test]
    fn refresh_rx_deadline_never_moves_backwards_and_udp_respects_coop_budget() {
        use crate::data::Resettable;
        use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
        use crate::log::LogLevel;
        use crate::metrics::MetricRegistry;
        use crate::runner::{
            BotCase, BotSession, CaseFactory, EngineConfig, ErrorPolicy, run_case,
        };
        use std::net::UdpSocket;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        // 1. P1-1：延后读取较早到达的数据帧时，refresh_rx_deadline 绝不得把 read_deadline_ns 往回改。
        let mut last_rx = 0u64;
        let mut deadline = 250_000_000u64; // t=200ms 进入，timeout=50ms -> 250ms
        assert!(!refresh_rx_deadline(
            10_000_000,
            &mut last_rx,
            &mut deadline,
            50_000_000
        ));
        assert_eq!(last_rx, 10_000_000);
        assert_eq!(
            deadline, 250_000_000,
            "旧到达时间戳绝不得把截止时间倒退到 60ms"
        );
        assert!(refresh_rx_deadline(
            240_000_000,
            &mut last_rx,
            &mut deadline,
            50_000_000
        ));
        assert_eq!(deadline, 290_000_000);

        // 2. P1-3：连续就绪 UDP 数据报超过 COOP_OPS_PER_POLL (64) 时必须主动让出，允许同核其他 Bot 推进。
        let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        let receiver_probe = UdpSocket::bind("127.0.0.1:0").unwrap();
        let recv_addr = receiver_probe.local_addr().unwrap();
        drop(receiver_probe);

        struct UdpFairBot {
            bot_idx: u32,
            recv_addr: std::net::SocketAddr,
            sender_port: u16,
            got_count: Arc<AtomicUsize>,
            yielded: Arc<AtomicBool>,
        }
        impl Resettable for UdpFairBot {
            fn reset(&mut self) {}
        }
        impl BotSession for UdpFairBot {
            fn run<'a>(
                &'a mut self,
                ctx: &'a mut BotCtx,
            ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
                let bot_idx = self.bot_idx;
                let recv_addr = self.recv_addr;
                let sender_port = self.sender_port;
                let got_count = Arc::clone(&self.got_count);
                let yielded = Arc::clone(&self.yielded);
                Box::pin(async move {
                    if bot_idx == 1 {
                        // 在单核主循环中等待一次 yield 即可观察到 UDP Bot 让出
                        ctx.sleep_ms(1).await?;
                        yielded.store(true, Ordering::Release);
                        return Ok(());
                    }
                    let udp = ctx.open_udp(recv_addr, None)?;
                    // 自发 80 个数据报给自己，制造连续就绪 UDP 队列
                    let _ = sender_port;
                    let tx = UdpSocket::bind("127.0.0.1:0").unwrap();
                    for i in 0..80u8 {
                        tx.send_to(&[i; 16], recv_addr).unwrap();
                    }
                    let mut saw_pending_after_64 = false;
                    for i in 0..80usize {
                        let mut fut =
                            Box::pin(udp.recv_datagram_with(Duration::from_secs(2), |pkt| {
                                assert_eq!(pkt.len(), 16);
                                Ok(())
                            }));
                        if i == crate::runtime::coop::COOP_OPS_PER_POLL {
                            let is_pending = std::future::poll_fn(|cx| {
                                Poll::Ready(fut.as_mut().poll(cx).is_pending())
                            })
                            .await;
                            if is_pending {
                                saw_pending_after_64 = true;
                            }
                        }
                        fut.await?;
                        got_count.fetch_add(1, Ordering::Relaxed);
                    }
                    assert!(
                        saw_pending_after_64,
                        "连续接收 64 个 UDP 数据报耗尽 coop 预算后必须在第 65 个让出"
                    );
                    Ok(())
                })
            }
        }
        struct F {
            recv_addr: std::net::SocketAddr,
            sender_port: u16,
            got_count: Arc<AtomicUsize>,
            yielded: Arc<AtomicBool>,
        }
        impl CaseFactory for F {
            fn create_session(&self, _: u64, idx: u32) -> Box<dyn BotSession> {
                Box::new(UdpFairBot {
                    bot_idx: idx,
                    recv_addr: self.recv_addr,
                    sender_port: self.sender_port,
                    got_count: Arc::clone(&self.got_count),
                    yielded: Arc::clone(&self.yielded),
                })
            }
        }
        struct C(std::net::SocketAddr, u16, Arc<AtomicUsize>, Arc<AtomicBool>);
        impl BotCase for C {
            fn name(&self) -> &'static str {
                "udp_coop_fairness"
            }
            fn description(&self) -> &'static str {
                "验证 UDP 连续收包遵守执行器 coop 预算让出"
            }
            fn env_schema(&self) -> EnvSchema {
                EnvSchema::for_case(self.name())
            }
            fn build_factory(
                &self,
                _: &ValidatedEnv,
                _: &MetricRegistry,
            ) -> Result<Box<dyn CaseFactory>> {
                Ok(Box::new(F {
                    recv_addr: self.0,
                    sender_port: self.1,
                    got_count: Arc::clone(&self.2),
                    yielded: Arc::clone(&self.3),
                }))
            }
        }

        let got_count = Arc::new(AtomicUsize::new(0));
        let yielded = Arc::new(AtomicBool::new(false));
        let cfg = EngineConfig {
            run_id: "test-udp-coop".to_string(),
            bots: 2,
            spawn_rate: 1000.0,
            duration_sec: 3,
            error_policy: ErrorPolicy::ExitBot,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(
            &C(
                recv_addr,
                sender.local_addr().unwrap().port(),
                Arc::clone(&got_count),
                Arc::clone(&yielded),
            ),
            cfg,
            &MapEnv::new(),
        )
        .unwrap();
        assert_eq!(report.final_metrics.errors_total, 0);
        assert_eq!(got_count.load(Ordering::Relaxed), 80);
        assert!(yielded.load(Ordering::Acquire));
    }
}
