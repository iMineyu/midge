//! Single-future pull-based full-duplex event loops (`TcpEvents`, `TlsEvents`, `WsEvents`).
//!
//! Designed to replace callback-inversion and fluent builder chains with direct imperative
//! `while` / `loop { match events.next(ctx, deadline, decode).await? { ... } }` scripts
//! while sharing the single-core executor's `coop` budget, monotonic `idle_timeout`, and
//! deterministic round-robin fairness.

#![deny(missing_docs)]

use std::future::Future;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

#[cfg(feature = "ws")]
use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::runtime::ParseDecision;
use crate::runtime::ctx::{BotCtx, StaggeredTicker, TcpHandle, yield_once};
#[cfg(any(feature = "tls", feature = "ws"))]
use crate::runtime::duplex::select2_fair;
#[cfg(feature = "tls")]
use crate::runtime::duplex::{Either2, select2};
use crate::runtime::duplex::{Either3, select3_fair};
#[cfg(feature = "tls")]
use crate::runtime::tls::TlsHandle;
#[cfg(feature = "ws")]
use crate::runtime::ws::{WsHandle, WsOpcode, WsRecvStep, WsRecvWriteMode};

#[cfg(any(feature = "tls", feature = "ws"))]
const DEFAULT_WRITE_TIMEOUT_NS: u64 = 30_000_000_000;

/// Absolute monotonic deadline used for phase timeouts and RPC TTL expiration.
///
/// Always constructed and arbitrated against `ctx.exact_now_ns()` (same monotonic clock source
/// as RPC latency measurements) while relying on the timing wheel for low-overhead wakeups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Deadline(u64);

impl Deadline {
    /// Creates a deadline `dur` after `ctx.exact_now_ns()`.
    #[inline]
    pub fn after(ctx: &BotCtx, dur: Duration) -> Self {
        Self::from_start(ctx.exact_now_ns(), dur)
    }

    /// Creates a deadline `dur` after an explicit monotonic `start_ns` (`ctx.exact_now_ns()`).
    #[inline]
    pub fn from_start(start_ns: u64, dur: Duration) -> Self {
        let delta = dur.as_nanos().min(u128::from(u64::MAX)) as u64;
        Self(start_ns.saturating_add(delta))
    }

    /// Creates a deadline from a raw monotonic nanosecond timestamp.
    #[inline]
    pub const fn from_nanos(deadline_ns: u64) -> Self {
        Self(deadline_ns)
    }

    /// Returns the raw monotonic nanosecond timestamp.
    #[inline]
    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    /// Returns `true` when `ctx.exact_now_ns()` has reached or passed this deadline.
    #[inline]
    pub fn is_expired(self, ctx: &BotCtx) -> bool {
        ctx.exact_now_ns() >= self.0
    }

    /// Returns remaining duration until this deadline, or `Err(MidgeError::Timeout)` if expired.
    #[inline]
    pub fn remaining(self, ctx: &BotCtx) -> Result<Duration> {
        let now = ctx.exact_now_ns();
        if now >= self.0 {
            Err(MidgeError::Timeout)
        } else {
            Ok(Duration::from_nanos(self.0 - now))
        }
    }

    /// Returns the earlier of two optional deadlines (convenient for combining
    /// `rpcs.deadline()` with a phase-level timeout).
    #[inline]
    pub const fn earliest(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (Some(x), Some(y)) => {
                if x.0 <= y.0 {
                    Some(x)
                } else {
                    Some(y)
                }
            }
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        }
    }
}

/// Flat named configuration for pull-based full-duplex event loops.
///
/// Every `Option<Duration>` field defaults to `None` (disabled). Passing `Some(Duration::ZERO)`
/// is rejected at construction to prevent accidental tight spin loops.
#[derive(Debug, Clone, Copy, Default)]
pub struct EventsConfig {
    /// Maximum allowed silence without positive RX byte progress (`None` disables idle timeout).
    pub idle_timeout: Option<Duration>,
    /// Optional globally-staggered heartbeat cadence.
    pub heartbeat: Option<Duration>,
    /// Optional micro-jitter applied to the heartbeat ticker.
    pub heartbeat_jitter: Duration,
    /// Optional globally-staggered active action cadence.
    pub action: Option<Duration>,
}

/// Event yielded by `TcpEvents::next`, `TlsEvents::next`, or `WsEvents::next`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event<P> {
    /// A decoded application packet/message extracted without borrowing framework read buffers.
    Packet(P),
    /// Staggered heartbeat tick fired.
    Heartbeat,
    /// Staggered active action tick fired.
    Action,
    /// The caller-provided `until: Option<Deadline>` expired (independent of `idle_timeout`).
    Deadline,
    /// The framework entered graceful draining or force-stop.
    Stopping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrePollOutcome {
    Stopping,
    Deadline,
}

#[inline]
fn validate_opt_duration(name: &str, opt: Option<Duration>) -> Result<Option<u64>> {
    match opt {
        None => Ok(None),
        Some(d) if d.is_zero() => Err(MidgeError::InvalidEnv(format!(
            "`EventsConfig.{name}` must be greater than zero when Some"
        ))),
        Some(d) => Ok(Some(d.as_nanos().min(u128::from(u64::MAX)) as u64)),
    }
}

/// Shared scheduling state composed inside `TcpEvents`, `TlsEvents`, and `WsEvents`.
struct DriveState {
    heartbeat: Option<StaggeredTicker>,
    action: Option<StaggeredTicker>,
    idle_ns: Option<u64>,
    read_deadline_ns: u64,
    last_rx_progress_ns: u64,
    turn: u8,
    #[cfg(any(feature = "tls", feature = "ws"))]
    write_deadline_ns: Option<u64>,
}

impl DriveState {
    fn new(ctx: &BotCtx, cfg: EventsConfig, initial_rx_progress_ns: u64) -> Result<Self> {
        let idle_ns = validate_opt_duration("idle_timeout", cfg.idle_timeout)?;
        let _ = validate_opt_duration("heartbeat", cfg.heartbeat)?;
        let _ = validate_opt_duration("action", cfg.action)?;
        Ok(Self::new_unchecked(
            ctx,
            idle_ns,
            cfg.heartbeat.map(|d| (d, cfg.heartbeat_jitter)),
            cfg.action,
            initial_rx_progress_ns,
        ))
    }

    /// Crate-internal constructor preserving legacy `run_tcp_duplex` tolerance for arbitrary durations.
    fn new_unchecked(
        ctx: &BotCtx,
        idle_ns: Option<u64>,
        heartbeat: Option<(Duration, Duration)>,
        action: Option<Duration>,
        initial_rx_progress_ns: u64,
    ) -> Self {
        let read_deadline_ns = match idle_ns {
            Some(ns) => ctx.now_ns().saturating_add(ns),
            None => u64::MAX,
        };
        Self {
            heartbeat: heartbeat.map(|(dur, jitter)| ctx.staggered_ticker(dur, jitter)),
            action: action.map(|dur| ctx.staggered_ticker(dur, Duration::ZERO)),
            idle_ns,
            read_deadline_ns,
            last_rx_progress_ns: initial_rx_progress_ns,
            turn: 0,
            #[cfg(any(feature = "tls", feature = "ws"))]
            write_deadline_ns: None,
        }
    }

    fn set_heartbeat(
        &mut self,
        ctx: &BotCtx,
        interval: Option<Duration>,
        jitter: Duration,
    ) -> Result<()> {
        let _ = validate_opt_duration("heartbeat", interval)?;
        self.heartbeat = interval.map(|dur| ctx.staggered_ticker(dur, jitter));
        Ok(())
    }

    fn set_action(&mut self, ctx: &BotCtx, interval: Option<Duration>) -> Result<()> {
        let _ = validate_opt_duration("action", interval)?;
        self.action = interval.map(|dur| ctx.staggered_ticker(dur, Duration::ZERO));
        Ok(())
    }

    fn set_idle_timeout(&mut self, ctx: &BotCtx, idle: Option<Duration>) -> Result<()> {
        self.idle_ns = validate_opt_duration("idle_timeout", idle)?;
        self.read_deadline_ns = match self.idle_ns {
            Some(ns) => ctx.now_ns().saturating_add(ns),
            None => u64::MAX,
        };
        Ok(())
    }

    /// Monotonically advances `read_deadline_ns` whenever underlying positive RX bytes arrived.
    #[inline]
    fn refresh_rx(&mut self, cur_rx_ns: u64) -> bool {
        let Some(idle_ns) = self.idle_ns else {
            return false;
        };
        if cur_rx_ns > self.last_rx_progress_ns {
            self.last_rx_progress_ns = cur_rx_ns;
            let candidate = cur_rx_ns.saturating_add(idle_ns);
            if candidate > self.read_deadline_ns {
                self.read_deadline_ns = candidate;
                return true;
            }
        }
        false
    }

    #[inline]
    fn wakeup_ns(&self, until: Option<Deadline>) -> u64 {
        self.read_deadline_ns
            .min(until.map_or(u64::MAX, Deadline::as_nanos))
    }

    #[cfg(any(feature = "tls", feature = "ws"))]
    #[inline]
    fn write_deadline_ns(&mut self, ctx: &BotCtx) -> u64 {
        let timeout_ns = self.idle_ns.unwrap_or(DEFAULT_WRITE_TIMEOUT_NS);
        *self
            .write_deadline_ns
            .get_or_insert_with(|| ctx.now_ns().saturating_add(timeout_ns))
    }

    #[inline]
    fn check_pre_poll(
        &mut self,
        ctx: &BotCtx,
        cur_rx_ns: u64,
        until: Option<Deadline>,
    ) -> Result<Option<PrePollOutcome>> {
        if ctx.is_stopping() {
            return Ok(Some(PrePollOutcome::Stopping));
        }
        if let Some(d) = until
            && (ctx.now_ns() >= d.as_nanos() || d.is_expired(ctx))
        {
            return Ok(Some(PrePollOutcome::Deadline));
        }
        if self.idle_ns.is_some() && ctx.now_ns() >= self.read_deadline_ns {
            self.refresh_rx(cur_rx_ns);
            if ctx.now_ns() >= self.read_deadline_ns {
                return Err(MidgeError::Timeout);
            }
        }
        Ok(None)
    }

    #[inline]
    fn deadline_or_stopping_before_race(
        ctx: &BotCtx,
        wakeup_ns: u64,
        until: Option<Deadline>,
    ) -> bool {
        if ctx.is_stopping() || ctx.now_ns() >= wakeup_ns {
            return true;
        }
        if let Some(d) = until {
            return d.is_expired(ctx);
        }
        false
    }

    #[inline]
    fn classify_timeout(
        &mut self,
        ctx: &BotCtx,
        cur_rx_ns: u64,
        until: Option<Deadline>,
    ) -> Result<Option<PrePollOutcome>> {
        if ctx.is_stopping() {
            return Ok(Some(PrePollOutcome::Stopping));
        }
        self.refresh_rx(cur_rx_ns);
        if let Some(d) = until
            && (ctx.now_ns() >= d.as_nanos() || d.is_expired(ctx))
        {
            return Ok(Some(PrePollOutcome::Deadline));
        }
        if self.idle_ns.is_some() && ctx.now_ns() >= self.read_deadline_ns {
            return Err(MidgeError::Timeout);
        }
        Ok(None)
    }
}

/// Pull-based single-future full-duplex event driver for a `TcpHandle`.
pub struct TcpEvents<'conn> {
    tcp: &'conn TcpHandle,
    state: DriveState,
}

impl<'conn> TcpEvents<'conn> {
    /// Creates a new pull-based TCP event driver sharing `tcp`'s connection lifetime.
    pub fn new(ctx: &BotCtx, tcp: &'conn TcpHandle, cfg: EventsConfig) -> Result<Self> {
        Ok(Self {
            tcp,
            state: DriveState::new(ctx, cfg, tcp.last_rx_progress_ns())?,
        })
    }

    /// Crate-internal constructor used by legacy `run_tcp_duplex` so both share one scheduler.
    pub(crate) fn new_for_legacy_duplex(
        ctx: &BotCtx,
        tcp: &'conn TcpHandle,
        read_timeout: Duration,
        heartbeat: Option<(Duration, Duration)>,
        action: Option<Duration>,
    ) -> Self {
        let idle_ns = read_timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
        Self {
            tcp,
            state: DriveState::new_unchecked(
                ctx,
                Some(idle_ns),
                heartbeat,
                action,
                tcp.last_rx_progress_ns(),
            ),
        }
    }

    /// Updates or disables the staggered heartbeat cadence in place without resetting read progress.
    pub fn set_heartbeat(
        &mut self,
        ctx: &BotCtx,
        interval: Option<Duration>,
        jitter: Duration,
    ) -> Result<()> {
        self.state.set_heartbeat(ctx, interval, jitter)
    }

    /// Updates or disables the staggered active action cadence in place (preserves heartbeat phase).
    pub fn set_action(&mut self, ctx: &BotCtx, interval: Option<Duration>) -> Result<()> {
        self.state.set_action(ctx, interval)
    }

    /// Updates or disables the read-idle timeout in place.
    pub fn set_idle_timeout(&mut self, ctx: &BotCtx, idle: Option<Duration>) -> Result<()> {
        self.state.set_idle_timeout(ctx, idle)
    }

    /// Waits for the next TCP packet, heartbeat tick, action tick, phase deadline, or stop signal.
    ///
    /// - `decode` runs synchronously over the shared hot read buffer and must return an owned value `P`
    ///   (cannot borrow the buffer slice across `.await`).
    /// - `until` sets an absolute phase/RPC deadline that is NEVER extended by incoming heartbeats
    ///   or `SkipStreaming` snapshots.
    pub async fn next<P, D>(
        &mut self,
        ctx: &BotCtx,
        until: Option<Deadline>,
        mut decode: D,
    ) -> Result<Event<P>>
    where
        D: for<'buf> FnMut(&'buf [u8]) -> Result<ParseDecision<P>>,
    {
        loop {
            if let Some(outcome) =
                self.state
                    .check_pre_poll(ctx, self.tcp.last_rx_progress_ns(), until)?
            {
                return Ok(match outcome {
                    PrePollOutcome::Stopping => Event::Stopping,
                    PrePollOutcome::Deadline => {
                        crate::runtime::coop::consume_ops(1);
                        Event::Deadline
                    }
                });
            }
            if crate::runtime::coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let wakeup_ns = self.state.wakeup_ns(until);
            let turn = self.state.turn;
            let decision = {
                let recv_fut = self.tcp.recv_decide_until(wakeup_ns, false, &mut decode);
                let hb_fut = async {
                    match self.state.heartbeat.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                let act_fut = async {
                    match self.state.action.as_mut() {
                        Some(t) => t.tick().await,
                        None => std::future::pending().await,
                    }
                };
                let mut race = pin!(select3_fair(turn, recv_fut, hb_fut, act_fut));
                std::future::poll_fn(|cx| {
                    if DriveState::deadline_or_stopping_before_race(ctx, wakeup_ns, until) {
                        Poll::Ready(None)
                    } else {
                        race.as_mut().poll(cx).map(Some)
                    }
                })
                .await
            };
            self.state.turn = self.state.turn.wrapping_add(1);
            self.state.refresh_rx(self.tcp.last_rx_progress_ns());

            match decision {
                None => {
                    if let Some(outcome) =
                        self.state
                            .classify_timeout(ctx, self.tcp.last_rx_progress_ns(), until)?
                    {
                        return Ok(match outcome {
                            PrePollOutcome::Stopping => Event::Stopping,
                            PrePollOutcome::Deadline => {
                                crate::runtime::coop::consume_ops(1);
                                Event::Deadline
                            }
                        });
                    }
                }
                Some(Either3::First(Ok(pkt))) => return Ok(Event::Packet(pkt)),
                Some(Either3::First(Err(MidgeError::Timeout))) => {
                    if let Some(outcome) =
                        self.state
                            .classify_timeout(ctx, self.tcp.last_rx_progress_ns(), until)?
                    {
                        return Ok(match outcome {
                            PrePollOutcome::Stopping => Event::Stopping,
                            PrePollOutcome::Deadline => {
                                crate::runtime::coop::consume_ops(1);
                                Event::Deadline
                            }
                        });
                    }
                }
                Some(Either3::First(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                    return Ok(Event::Stopping);
                }
                Some(Either3::First(Err(err))) => return Err(err),

                Some(Either3::Second(Ok(()))) => {
                    crate::runtime::coop::consume_ops(1);
                    return Ok(Event::Heartbeat);
                }
                Some(Either3::Second(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                    return Ok(Event::Stopping);
                }
                Some(Either3::Second(Err(err))) => return Err(err),

                Some(Either3::Third(Ok(()))) => {
                    crate::runtime::coop::consume_ops(1);
                    return Ok(Event::Action);
                }
                Some(Either3::Third(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                    return Ok(Event::Stopping);
                }
                Some(Either3::Third(Err(err))) => return Err(err),
            }
        }
    }
}

/// Pull-based single-future full-duplex event driver for a `TlsHandle`.
///
/// Automatically drives concurrent reads and 16 KiB TLS record flushes under socket write
/// backpressure while pausing new heartbeat/action ticks until queued writes drain.
#[cfg(feature = "tls")]
pub struct TlsEvents<'conn> {
    tls: &'conn TlsHandle,
    state: DriveState,
}

#[cfg(feature = "tls")]
impl<'conn> TlsEvents<'conn> {
    /// Creates a new pull-based TLS event driver sharing `tls`'s connection lifetime.
    pub fn new(ctx: &BotCtx, tls: &'conn TlsHandle, cfg: EventsConfig) -> Result<Self> {
        Ok(Self {
            tls,
            state: DriveState::new(ctx, cfg, tls.last_rx_progress_ns())?,
        })
    }

    /// Updates or disables the staggered heartbeat cadence in place.
    pub fn set_heartbeat(
        &mut self,
        ctx: &BotCtx,
        interval: Option<Duration>,
        jitter: Duration,
    ) -> Result<()> {
        self.state.set_heartbeat(ctx, interval, jitter)
    }

    /// Updates or disables the staggered active action cadence in place.
    pub fn set_action(&mut self, ctx: &BotCtx, interval: Option<Duration>) -> Result<()> {
        self.state.set_action(ctx, interval)
    }

    /// Updates or disables the read-idle timeout in place.
    pub fn set_idle_timeout(&mut self, ctx: &BotCtx, idle: Option<Duration>) -> Result<()> {
        self.state.set_idle_timeout(ctx, idle)
    }

    /// Waits for the next decrypted TLS packet, heartbeat tick, action tick, deadline, or stop signal.
    pub async fn next<P, D>(
        &mut self,
        ctx: &BotCtx,
        until: Option<Deadline>,
        mut decode: D,
    ) -> Result<Event<P>>
    where
        D: for<'buf> FnMut(&'buf [u8]) -> Result<ParseDecision<P>>,
    {
        loop {
            if let Some(outcome) =
                self.state
                    .check_pre_poll(ctx, self.tls.last_rx_progress_ns(), until)?
            {
                return Ok(match outcome {
                    PrePollOutcome::Stopping => Event::Stopping,
                    PrePollOutcome::Deadline => {
                        crate::runtime::coop::consume_ops(1);
                        Event::Deadline
                    }
                });
            }
            if crate::runtime::coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let wakeup_ns = self.state.wakeup_ns(until);
            let turn = self.state.turn;

            if self.tls.has_pending_write() {
                let w_deadline = self.state.write_deadline_ns(ctx);
                let decision = {
                    let recv_fut =
                        self.tls
                            .recv_decide_until_mode(wakeup_ns, false, false, &mut decode);
                    let flush_fut = self.tls.flush_pending_until(w_deadline, false);
                    let mut race = pin!(select2_fair(turn, recv_fut, flush_fut));
                    std::future::poll_fn(|cx| {
                        if DriveState::deadline_or_stopping_before_race(ctx, wakeup_ns, until) {
                            Poll::Ready(None)
                        } else {
                            race.as_mut().poll(cx).map(Some)
                        }
                    })
                    .await
                };
                self.state.turn = self.state.turn.wrapping_add(1);
                self.state.refresh_rx(self.tls.last_rx_progress_ns());

                match decision {
                    None => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.tls.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either2::First(Ok(pkt))) => return Ok(Event::Packet(pkt)),
                    Some(Either2::First(Err(MidgeError::Timeout))) => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.tls.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either2::First(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either2::First(Err(err))) => return Err(err),

                    Some(Either2::Second(Ok(()))) => {
                        if !self.tls.has_pending_write() {
                            self.state.write_deadline_ns = None;
                        }
                    }
                    Some(Either2::Second(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either2::Second(Err(err))) => return Err(err),
                }
            } else {
                self.state.write_deadline_ns = None;
                let decision = {
                    let recv_or_tx = select2(
                        self.tls
                            .recv_decide_until_mode(wakeup_ns, false, false, &mut decode),
                        self.tls.wait_pending_write_queued(),
                    );
                    let hb_fut = async {
                        match self.state.heartbeat.as_mut() {
                            Some(t) => t.tick().await,
                            None => std::future::pending().await,
                        }
                    };
                    let act_fut = async {
                        match self.state.action.as_mut() {
                            Some(t) => t.tick().await,
                            None => std::future::pending().await,
                        }
                    };
                    let mut race = pin!(select3_fair(turn, recv_or_tx, hb_fut, act_fut));
                    std::future::poll_fn(|cx| {
                        if DriveState::deadline_or_stopping_before_race(ctx, wakeup_ns, until) {
                            Poll::Ready(None)
                        } else {
                            race.as_mut().poll(cx).map(Some)
                        }
                    })
                    .await
                };
                self.state.turn = self.state.turn.wrapping_add(1);
                self.state.refresh_rx(self.tls.last_rx_progress_ns());

                match decision {
                    None => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.tls.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either3::First(Either2::First(Ok(pkt)))) => return Ok(Event::Packet(pkt)),
                    Some(Either3::First(Either2::Second(()))) => {}
                    Some(Either3::First(Either2::First(Err(MidgeError::Timeout)))) => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.tls.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either3::First(Either2::First(Err(MidgeError::Cancelled))))
                        if ctx.is_stopping() =>
                    {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::First(Either2::First(Err(err)))) => return Err(err),

                    Some(Either3::Second(Ok(()))) => {
                        crate::runtime::coop::consume_ops(1);
                        return Ok(Event::Heartbeat);
                    }
                    Some(Either3::Second(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::Second(Err(err))) => return Err(err),

                    Some(Either3::Third(Ok(()))) => {
                        crate::runtime::coop::consume_ops(1);
                        return Ok(Event::Action);
                    }
                    Some(Either3::Third(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::Third(Err(err))) => return Err(err),
                }
            }
        }
    }
}

/// Pull-based single-future full-duplex event driver for a `WsHandle` (`ws://` and `wss://`).
///
/// Preserves RFC 6455 control frame handling, cancel-safe message reception, and concurrent
/// read+write backpressure draining.
#[cfg(feature = "ws")]
pub struct WsEvents<'conn> {
    ws: &'conn WsHandle,
    state: DriveState,
}

#[cfg(feature = "ws")]
impl<'conn> WsEvents<'conn> {
    /// Creates a new pull-based WebSocket event driver sharing `ws`'s connection lifetime.
    pub fn new(ctx: &BotCtx, ws: &'conn WsHandle, cfg: EventsConfig) -> Result<Self> {
        Ok(Self {
            ws,
            state: DriveState::new(ctx, cfg, ws.last_rx_progress_ns())?,
        })
    }

    /// Updates or disables the staggered heartbeat cadence in place.
    pub fn set_heartbeat(
        &mut self,
        ctx: &BotCtx,
        interval: Option<Duration>,
        jitter: Duration,
    ) -> Result<()> {
        self.state.set_heartbeat(ctx, interval, jitter)
    }

    /// Updates or disables the staggered active action cadence in place.
    pub fn set_action(&mut self, ctx: &BotCtx, interval: Option<Duration>) -> Result<()> {
        self.state.set_action(ctx, interval)
    }

    /// Updates or disables the read-idle timeout in place.
    pub fn set_idle_timeout(&mut self, ctx: &BotCtx, idle: Option<Duration>) -> Result<()> {
        self.state.set_idle_timeout(ctx, idle)
    }

    /// Waits for the next WebSocket message, heartbeat tick, action tick, deadline, or stop signal.
    ///
    /// Complete message payloads are placed in the caller's bounded `rx_buf` and passed to `decode`
    /// synchronously so the returned event `P` cannot borrow `rx_buf`.
    pub async fn next<P, D>(
        &mut self,
        ctx: &BotCtx,
        until: Option<Deadline>,
        rx_buf: &mut ReusableBuf,
        mut decode: D,
    ) -> Result<Event<P>>
    where
        D: for<'buf> FnMut(WsOpcode, &'buf [u8]) -> Result<P>,
    {
        loop {
            if let Some(outcome) =
                self.state
                    .check_pre_poll(ctx, self.ws.last_rx_progress_ns(), until)?
            {
                return Ok(match outcome {
                    PrePollOutcome::Stopping => Event::Stopping,
                    PrePollOutcome::Deadline => {
                        crate::runtime::coop::consume_ops(1);
                        Event::Deadline
                    }
                });
            }
            if crate::runtime::coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let wakeup_ns = self.state.wakeup_ns(until);
            let turn = self.state.turn;

            if self.ws.has_pending_write() {
                let w_deadline = self.state.write_deadline_ns(ctx);
                let decision = {
                    let recv_fut = self.ws.recv_message_until(
                        wakeup_ns,
                        false,
                        WsRecvWriteMode::ExternalDriverActive,
                        rx_buf,
                    );
                    let write_fut = self.ws.drive_pending_write(w_deadline, false);
                    let mut race = pin!(select2_fair(turn, recv_fut, write_fut));
                    std::future::poll_fn(|cx| {
                        if DriveState::deadline_or_stopping_before_race(ctx, wakeup_ns, until) {
                            Poll::Ready(None)
                        } else {
                            race.as_mut().poll(cx).map(Some)
                        }
                    })
                    .await
                };
                self.state.turn = self.state.turn.wrapping_add(1);
                self.state.refresh_rx(self.ws.last_rx_progress_ns());

                match decision {
                    None => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.ws.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(crate::runtime::duplex::Either2::First(Ok(WsRecvStep::Message(op)))) => {
                        let pkt = decode(op, rx_buf.as_slice())?;
                        return Ok(Event::Packet(pkt));
                    }
                    Some(crate::runtime::duplex::Either2::First(Ok(
                        WsRecvStep::NeedWriteFlush,
                    ))) => {}
                    Some(crate::runtime::duplex::Either2::First(Err(MidgeError::Timeout))) => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.ws.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(crate::runtime::duplex::Either2::First(Err(MidgeError::Cancelled)))
                        if ctx.is_stopping() =>
                    {
                        return Ok(Event::Stopping);
                    }
                    Some(crate::runtime::duplex::Either2::First(Err(err))) => return Err(err),

                    Some(crate::runtime::duplex::Either2::Second(Ok(()))) => {
                        if !self.ws.has_pending_write() {
                            self.state.write_deadline_ns = None;
                        }
                    }
                    Some(crate::runtime::duplex::Either2::Second(Err(MidgeError::Cancelled)))
                        if ctx.is_stopping() =>
                    {
                        return Ok(Event::Stopping);
                    }
                    Some(crate::runtime::duplex::Either2::Second(Err(err))) => return Err(err),
                }
            } else {
                self.state.write_deadline_ns = None;
                if self.ws.is_closed() {
                    return Err(MidgeError::Closed);
                }
                let data_write_open = self.ws.is_data_write_open();
                let decision = {
                    let recv_fut = self.ws.recv_message_until(
                        wakeup_ns,
                        false,
                        WsRecvWriteMode::NotifyIfNeeded,
                        rx_buf,
                    );
                    let hb_fut = async {
                        match self.state.heartbeat.as_mut().filter(|_| data_write_open) {
                            Some(t) => t.tick().await,
                            None => std::future::pending().await,
                        }
                    };
                    let act_fut = async {
                        match self.state.action.as_mut().filter(|_| data_write_open) {
                            Some(t) => t.tick().await,
                            None => std::future::pending().await,
                        }
                    };
                    let mut race = pin!(select3_fair(turn, recv_fut, hb_fut, act_fut));
                    std::future::poll_fn(|cx| {
                        if DriveState::deadline_or_stopping_before_race(ctx, wakeup_ns, until) {
                            Poll::Ready(None)
                        } else {
                            race.as_mut().poll(cx).map(Some)
                        }
                    })
                    .await
                };
                self.state.turn = self.state.turn.wrapping_add(1);
                self.state.refresh_rx(self.ws.last_rx_progress_ns());

                match decision {
                    None => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.ws.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either3::First(Ok(WsRecvStep::Message(op)))) => {
                        let pkt = decode(op, rx_buf.as_slice())?;
                        return Ok(Event::Packet(pkt));
                    }
                    Some(Either3::First(Ok(WsRecvStep::NeedWriteFlush))) => {}
                    Some(Either3::First(Err(MidgeError::Timeout))) => {
                        if let Some(outcome) = self.state.classify_timeout(
                            ctx,
                            self.ws.last_rx_progress_ns(),
                            until,
                        )? {
                            return Ok(match outcome {
                                PrePollOutcome::Stopping => Event::Stopping,
                                PrePollOutcome::Deadline => {
                                    crate::runtime::coop::consume_ops(1);
                                    Event::Deadline
                                }
                            });
                        }
                    }
                    Some(Either3::First(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::First(Err(err))) => return Err(err),

                    Some(Either3::Second(Ok(()))) => {
                        crate::runtime::coop::consume_ops(1);
                        if self.ws.is_closed() {
                            return Err(MidgeError::Closed);
                        }
                        if self.ws.is_data_write_open() {
                            return Ok(Event::Heartbeat);
                        }
                    }
                    Some(Either3::Second(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::Second(Err(err))) => return Err(err),

                    Some(Either3::Third(Ok(()))) => {
                        crate::runtime::coop::consume_ops(1);
                        if self.ws.is_closed() {
                            return Err(MidgeError::Closed);
                        }
                        if self.ws.is_data_write_open() {
                            return Ok(Event::Action);
                        }
                    }
                    Some(Either3::Third(Err(MidgeError::Cancelled))) if ctx.is_stopping() => {
                        return Ok(Event::Stopping);
                    }
                    Some(Either3::Third(Err(err))) => return Err(err),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    use crate::env::MapEnv;
    use crate::log::LogLevel;
    use crate::runner::{EngineConfig, run_case};
    use crate::runtime::{BotCtx, ParseDecision};
    use crate::script::script;
    use crate::{Result, case_spec};

    use super::*;

    case_spec! {
        /// Events pull loop test spec.
        events_test as EventsTestCfg {
            env {
                /// Mock TCP server address
                target_addr: std::net::SocketAddr,
            }
        }
    }

    #[test]
    fn tcp_events_phase_deadline_expires_despite_continuous_skip_streaming_snapshots() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop_srv = Arc::new(AtomicBool::new(false));
        let stop_srv_bg = Arc::clone(&stop_srv);

        // 服务端每 5ms 持续推送 4 KiB 快照包（0xFE + 4B len + body），永不发送业务包。
        let srv = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut snap = Vec::with_capacity(5 + 4096);
            snap.push(0xFE);
            snap.extend_from_slice(&4096u32.to_be_bytes());
            snap.resize(5 + 4096, 0xAB);
            while !stop_srv_bg.load(Ordering::Relaxed) {
                if sock.write_all(&snap).is_err() {
                    break;
                }
                #[allow(clippy::disallowed_methods)]
                thread::sleep(Duration::from_millis(5));
            }
        });

        static GOT_DEADLINE: AtomicBool = AtomicBool::new(false);
        static GOT_HEARTBEATS: AtomicUsize = AtomicUsize::new(0);

        async fn run_test(ctx: &mut BotCtx, cfg: &EventsTestCfg) -> Result<()> {
            let tcp = ctx
                .connect_tcp(cfg.target_addr, Duration::from_secs(2))
                .await?;
            let mut io = TcpEvents::new(
                ctx,
                &tcp,
                EventsConfig {
                    idle_timeout: Some(Duration::from_millis(300)),
                    heartbeat: Some(Duration::from_millis(25)),
                    action: None,
                    heartbeat_jitter: Duration::ZERO,
                },
            )?;
            // 阶段总截止 90ms，远短于 idle_timeout(300ms)；持续快照能续期连接，但绝不能拖延阶段截止。
            let end = Deadline::after(ctx, Duration::from_millis(90));
            loop {
                match io
                    .next(ctx, Some(end), |buf| {
                        if buf.len() < 5 {
                            return Ok(ParseDecision::Incomplete);
                        }
                        let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                        if buf[0] == 0xFE {
                            return Ok(ParseDecision::SkipStreaming {
                                header_bytes: 5,
                                remaining_body_bytes: len,
                            });
                        }
                        Ok(ParseDecision::Emit(5, buf[0]))
                    })
                    .await?
                {
                    Event::Heartbeat => {
                        GOT_HEARTBEATS.fetch_add(1, Ordering::Relaxed);
                    }
                    Event::Deadline => {
                        GOT_DEADLINE.store(true, Ordering::Relaxed);
                        break;
                    }
                    Event::Packet(_) | Event::Action | Event::Stopping => break,
                }
            }
            Ok(())
        }

        let mut env = MapEnv::new();
        env.insert("EVENTS_TEST_TARGET_ADDR", addr.to_string());
        let engine_cfg = EngineConfig {
            run_id: "test-events-deadline".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 3,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), engine_cfg, &env).unwrap();
        stop_srv.store(true, Ordering::Relaxed);
        srv.join().unwrap();

        assert_eq!(report.final_metrics.errors_total, 0);
        assert!(GOT_DEADLINE.load(Ordering::Relaxed));
        assert!(GOT_HEARTBEATS.load(Ordering::Relaxed) >= 1);
        assert!(report.final_metrics.rx_skipped_packets_total >= 5);
    }

    #[test]
    fn tcp_events_rejects_zero_duration_and_supports_passive_and_set_action() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = sock.write_all(&[1u8, 2, 3, 4]);
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(200));
        });

        static SAW_PACKET_AND_ACTION: AtomicBool = AtomicBool::new(false);

        async fn run_test(ctx: &mut BotCtx, cfg: &EventsTestCfg) -> Result<()> {
            let tcp = ctx
                .connect_tcp(cfg.target_addr, Duration::from_secs(2))
                .await?;
            // Some(Duration::ZERO) 必须直接拒绝。
            assert!(
                TcpEvents::new(
                    ctx,
                    &tcp,
                    EventsConfig {
                        idle_timeout: Some(Duration::ZERO),
                        ..Default::default()
                    },
                )
                .is_err()
            );

            // 纯被动无超时无心跳模式：收到 4B 包后动态开启 action 节拍。
            let mut io = TcpEvents::new(ctx, &tcp, EventsConfig::default())?;
            let ev1 = io
                .next(ctx, None, |buf| {
                    if buf.len() < 4 {
                        Ok(ParseDecision::Incomplete)
                    } else {
                        Ok(ParseDecision::Emit(4, buf[0]))
                    }
                })
                .await?;
            assert_eq!(ev1, Event::Packet(1));

            io.set_action(ctx, Some(Duration::from_millis(15)))?;
            let ev2 = io
                .next::<u8, _>(
                    ctx,
                    Some(Deadline::after(ctx, Duration::from_millis(200))),
                    |_| Ok(ParseDecision::Incomplete),
                )
                .await?;
            assert_eq!(ev2, Event::Action);
            SAW_PACKET_AND_ACTION.store(true, Ordering::Relaxed);
            Ok(())
        }

        let mut env = MapEnv::new();
        env.insert("EVENTS_TEST_TARGET_ADDR", addr.to_string());
        let engine_cfg = EngineConfig {
            run_id: "test-events-passive".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 3,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), engine_cfg, &env).unwrap();
        srv.join().unwrap();
        assert_eq!(report.final_metrics.errors_total, 0);
        assert!(SAW_PACKET_AND_ACTION.load(Ordering::Relaxed));
    }

    #[test]
    fn tcp_events_prioritizes_expired_deadline_over_due_heartbeat_and_shares_coop_budget() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            // 一次性发送 4B 同步头 + 128 字节（2 组 63B skip + 1B emit），验证跨多次 next() 共享 64-op coop 预算。
            let mut batch = Vec::with_capacity(132);
            batch.extend_from_slice(b"SYNC");
            for _ in 0..2 {
                batch.extend(std::iter::repeat_n(b'S', 63));
                batch.push(b'E');
            }
            let _ = sock.write_all(&batch);
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(150));
        });

        static VERIFIED: AtomicBool = AtomicBool::new(false);

        async fn run_test(ctx: &mut BotCtx, cfg: &EventsTestCfg) -> Result<()> {
            let tcp = ctx
                .connect_tcp(cfg.target_addr, Duration::from_secs(2))
                .await?;
            // 先读同步头确保 128B 载荷全部就绪于内核/读缓冲。
            tcp.recv_decide_with(Duration::from_secs(2), |buf| {
                if buf.len() >= 4 {
                    assert_eq!(&buf[..4], b"SYNC");
                    Ok(ParseDecision::Emit(4, ()))
                } else {
                    Ok(ParseDecision::Incomplete)
                }
            })
            .await?;
            ctx.sleep_ms(1).await?;

            // 1. 同一轮中 heartbeat 与已到期 Deadline 同时存在时，Deadline 必须优先且不触发过期心跳。
            let mut io = TcpEvents::new(
                ctx,
                &tcp,
                EventsConfig {
                    idle_timeout: Some(Duration::from_secs(2)),
                    heartbeat: Some(Duration::from_millis(1)),
                    ..Default::default()
                },
            )?;
            let expired = Deadline::from_nanos(ctx.exact_now_ns());
            let ev = io
                .next::<u8, _>(ctx, Some(expired), |_| Ok(ParseDecision::Incomplete))
                .await?;
            assert_eq!(ev, Event::Deadline);

            // 2. 跨两次 next() 调用必须共享单轮执行器 64-op coop 预算：
            //    第 1 组消耗 63 skip + 1 emit = 64 ops，第二次 next() 在同一外层 poll 中必须让出（Pending）。
            let mut io_coop = TcpEvents::new(
                ctx,
                &tcp,
                EventsConfig {
                    idle_timeout: Some(Duration::from_secs(2)),
                    ..Default::default()
                },
            )?;
            ctx.sleep_ms(1).await?;
            let mut two_reads = Box::pin(async {
                let d = |buf: &[u8]| match buf.first().copied() {
                    Some(b'S') => Ok(ParseDecision::Skip(1)),
                    Some(b'E') => Ok(ParseDecision::Emit(1, b'E')),
                    _ => Ok(ParseDecision::Incomplete),
                };
                let e1 = io_coop.next(ctx, None, d).await?;
                assert_eq!(e1, Event::Packet(b'E'));
                let e2 = io_coop.next(ctx, None, d).await?;
                assert_eq!(e2, Event::Packet(b'E'));
                Ok::<(), MidgeError>(())
            });
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(two_reads.as_mut().poll(&mut cx), Poll::Pending),
                "跨多次 TcpEvents::next 必须共享单轮执行器 coop 预算并在第 64 次后让出"
            );
            two_reads.await?;
            VERIFIED.store(true, Ordering::Relaxed);
            Ok(())
        }

        let mut env = MapEnv::new();
        env.insert("EVENTS_TEST_TARGET_ADDR", addr.to_string());
        let engine_cfg = EngineConfig {
            run_id: "test-events-coop-deadline".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 3,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), engine_cfg, &env).unwrap();
        srv.join().unwrap();
        assert_eq!(report.final_metrics.errors_total, 0);
        assert!(VERIFIED.load(Ordering::Relaxed));
    }
}
