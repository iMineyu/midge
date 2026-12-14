//! Bounded, zero-allocation asynchronous RPC latency & outcome tracker.
//!
//! Designed for full-duplex stateful connections where interleaved heartbeats and server
//! pushes overwrite per-socket wire timestamps. Tracks `key -> submit_exact_ns` inside a
//! fixed-capacity `BoundedTtlMap` and enforces exact conservation:
//! `tracked_tx == matched_rx + expired + aborted + in_flight`.

#![deny(missing_docs)]

use std::rc::Rc;
use std::time::Duration;

use crate::data::{BoundedTtlMap, Resettable};
use crate::error::{MidgeError, Result};
use crate::metrics::MetricSlot;
use crate::runtime::ctx::CoreState;
use crate::runtime::events::Deadline;

/// Policy applied when the bounded in-flight RPC table is full after sweeping expired slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnFull {
    /// Still send the request to preserve load pressure, counting it under `rpc_untracked_tx_total`.
    SendUntracked,
    /// Reject before sending with `Err(MidgeError::TableFull)` (does not record TX).
    Reject,
}

/// Outcome returned by `Window::submit` when the underlying send succeeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Submit {
    /// Request was sent and recorded in the bounded TTL map for latency correlation.
    Tracked,
    /// Table was full under `OnFull::SendUntracked`; request was sent without latency tracking.
    Untracked,
}

/// Configuration for a scoped RPC tracking `Window`.
#[derive(Debug, Clone, Copy)]
pub struct RpcConfig {
    /// Maximum lifetime for an in-flight RPC before it is evicted and counted as expired/timeout.
    pub ttl: Duration,
    /// Whitelisted protocol `MetricSlot` owning TX/RX, latency histogram, and RPC counters.
    pub slot: MetricSlot,
    /// Behavior when no free slot remains after sweeping expired entries.
    pub full: OnFull,
}

/// Reusable fixed-capacity in-flight RPC tracker owned by a Bot's `Work` state.
///
/// Pre-allocates all slots once at Bot startup and reuses them across reconnects via `Resettable`.
#[derive(Debug)]
pub struct RpcTracker<K> {
    map: BoundedTtlMap<K, u64>,
}

impl<K: Eq> RpcTracker<K> {
    /// Allocates a fixed-capacity tracker (minimum capacity 1; never grows on the hot path).
    pub fn new(capacity: usize) -> Self {
        Self {
            map: BoundedTtlMap::with_capacity(capacity.max(1)),
        }
    }

    /// Maximum number of concurrent in-flight tracked RPCs.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.map.capacity()
    }

    /// Number of currently occupied slots (may include entries not yet swept).
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.map.len()
    }

    /// Clears all entries in place while retaining pre-allocated slot memory.
    #[inline]
    pub fn reset(&mut self) {
        self.map.reset();
    }
}

impl<K: Eq> Resettable for RpcTracker<K> {
    #[inline]
    fn reset(&mut self) {
        RpcTracker::reset(self);
    }
}

#[derive(Clone, Copy)]
enum SubmitPlan {
    Track(usize),
    Untracked,
}

/// Per-session scoped RPC tracking window returned by `BotCtx::track`.
///
/// Borrows only `RpcTracker<K>` (holding an internal `Rc<CoreState>` for clock and metrics),
/// so callers remain free to call `ctx.observe_stage(...)` or pass `ctx` to `TcpEvents::next`.
/// Dropping the window automatically sweeps expired entries and settles remaining live requests
/// as `rpc_aborted_total` (even across `?` early returns).
pub struct Window<'work, K: Eq> {
    tracker: &'work mut RpcTracker<K>,
    core: Rc<CoreState>,
    ttl_ns: u64,
    slot: MetricSlot,
    full: OnFull,
}

impl<'work, K: Eq> Window<'work, K> {
    pub(crate) fn new(
        tracker: &'work mut RpcTracker<K>,
        core: Rc<CoreState>,
        cfg: RpcConfig,
    ) -> Self {
        core.metrics.mark_rpc_tracked(cfg.slot);
        let ttl_ns = cfg.ttl.as_nanos().min(u128::from(u64::MAX)) as u64;
        Self {
            tracker,
            core,
            ttl_ns,
            slot: cfg.slot,
            full: cfg.full,
        }
    }

    /// Submits an RPC with deterministic pre-flight validation and exact submit-to-recv timing:
    /// 1. Sweeps expired entries before checking capacity (excluded from RTT).
    /// 2. Rejects duplicate live keys or `OnFull::Reject` BEFORE calling `send`.
    /// 3. Samples `exact_now_ns()`, executes `send()?` (failure leaves table and TX untouched).
    /// 4. Commits into the pre-reserved slot without any possibility of post-send `TableFull`.
    pub fn submit<F>(&mut self, key: K, send: F) -> Result<Submit>
    where
        F: FnOnce() -> Result<usize>,
    {
        let plan = self.prepare_submit(&key)?;
        let submit_ns = self.core.exact_now_ns();
        let _ = send()?;
        Ok(self.commit_submit(plan, key, submit_ns))
    }

    /// Async counterpart of [`Self::submit`] for async senders such as `WsHandle::send_binary`,
    /// `WsHandle::send_text`, or `TlsHandle::send_all_bytes`.
    ///
    /// Performs the same pre-flight duplicate/capacity validation BEFORE calling `send`, samples
    /// `exact_now_ns()` BEFORE awaiting, and commits only after the future resolves `Ok(_)`.
    /// Send failure or future cancellation leaves the tracker and TX counters untouched.
    pub async fn submit_async<F, Fut>(&mut self, key: K, send: F) -> Result<Submit>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<usize>>,
    {
        let plan = self.prepare_submit(&key)?;
        let submit_ns = self.core.exact_now_ns();
        let _ = send().await?;
        Ok(self.commit_submit(plan, key, submit_ns))
    }

    fn prepare_submit(&mut self, key: &K) -> Result<SubmitPlan> {
        let now = self.core.exact_now_ns();
        self.expire_at(now);

        if self.tracker.map.contains_key_live(key) {
            return Err(MidgeError::protocol_static(
                "duplicate live in-flight RPC key",
            ));
        }

        match self.tracker.map.find_free_slot() {
            Some(idx) => Ok(SubmitPlan::Track(idx)),
            None => match self.full {
                OnFull::Reject => Err(MidgeError::TableFull {
                    capacity: self.tracker.capacity(),
                }),
                OnFull::SendUntracked => Ok(SubmitPlan::Untracked),
            },
        }
    }

    fn commit_submit(&mut self, plan: SubmitPlan, key: K, submit_ns: u64) -> Submit {
        match plan {
            SubmitPlan::Track(idx) => {
                let expire_at = submit_ns.saturating_add(self.ttl_ns);
                self.tracker
                    .map
                    .insert_at_free_slot(idx, key, submit_ns, expire_at);
                self.core.metrics.record_tx_packet(Some(self.slot));
                Submit::Tracked
            }
            SubmitPlan::Untracked => {
                self.core.metrics.record_tx_packet(Some(self.slot));
                self.core.metrics.inc_rpc_untracked_tx(self.slot);
                Submit::Untracked
            }
        }
    }

    /// Correlates an inbound RPC response by `key` using the same monotonic exact clock.
    ///
    /// Always records one RX packet for `slot`. If `key` matches a live entry, records its
    /// latency in the protocol histogram and returns `Some(rtt_ns)`; otherwise records
    /// `rpc_unmatched_rx_total` (without polluting the latency histogram) and returns `None`.
    pub fn complete(&mut self, key: K) -> Option<u64> {
        let eval_ns = self.core.exact_now_ns();
        self.expire_at(eval_ns);
        self.core.metrics.record_rx_packet(Some(self.slot));

        if let Some(submit_ns) = self.tracker.map.remove_exact(&key) {
            let rtt_ns = eval_ns.saturating_sub(submit_ns);
            self.core.metrics.record_latency_ns(self.slot, rtt_ns);
            Some(rtt_ns)
        } else {
            self.core.metrics.inc_rpc_unmatched_rx(self.slot);
            None
        }
    }

    /// Actively sweeps all entries whose TTL has elapsed as of `exact_now_ns()`.
    #[inline]
    pub fn expire(&mut self) -> u64 {
        let now = self.core.exact_now_ns();
        self.expire_at(now)
    }

    /// Earliest expiration deadline among currently in-flight entries (for `TcpEvents::next`).
    #[inline]
    pub fn deadline(&self) -> Option<Deadline> {
        self.tracker
            .map
            .earliest_expire_at_ns()
            .map(Deadline::from_nanos)
    }

    /// Number of currently occupied in-flight slots.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.tracker.map.len()
    }

    #[inline]
    fn expire_at(&mut self, now_ns: u64) -> u64 {
        let evicted = self.tracker.map.evict_expired(now_ns);
        if evicted > 0 {
            self.core.metrics.add_rpc_expired(self.slot, evicted);
        }
        evicted
    }
}

impl<K: Eq> Drop for Window<'_, K> {
    fn drop(&mut self) {
        let now = self.core.exact_now_ns();
        self.expire_at(now);
        let aborted = self.tracker.map.clear_and_count();
        if aborted > 0 {
            self.core.metrics.add_rpc_aborted(self.slot, aborted);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::env::MapEnv;
    use crate::error::ErrorKind;
    use crate::log::LogLevel;
    use crate::runner::{EngineConfig, run_case};
    use crate::runtime::BotCtx;
    use crate::script::script;
    use crate::{MidgeError, Result, case_spec};

    use super::*;

    case_spec! {
        /// RPC tracker invariants test spec.
        rpc_test as RpcTestCfg {
            env {}
            metrics { skill }
            stages { active }
        }
    }

    #[test]
    fn rpc_tracker_enforces_conservation_duplicate_rejection_and_drop_settlement() {
        async fn run_test(ctx: &mut BotCtx, cfg: &RpcTestCfg) -> Result<()> {
            let mut tracker = RpcTracker::new(2);
            let mut skills = ctx.track(
                &mut tracker,
                RpcConfig {
                    ttl: Duration::from_millis(40),
                    slot: cfg.metrics.skill,
                    full: OnFull::SendUntracked,
                },
            );
            // Window 不借用 BotCtx，期间可自由调用 observe_stage。
            ctx.observe_stage(cfg.stages.active);

            // 1. 失败的发送不记 TX、不占槽。
            let err = skills.submit(99, || Err(MidgeError::Backpressure));
            assert!(matches!(err, Err(MidgeError::Backpressure)));
            assert_eq!(skills.in_flight(), 0);

            // 2. 正常提交 key 1、2 占满容量 2。
            assert_eq!(skills.submit(1, || Ok(8))?, Submit::Tracked);
            assert_eq!(skills.submit(2, || Ok(8))?, Submit::Tracked);

            // 3. 活跃重键拒绝且不触发 send。
            let dup = skills.submit(1, || panic!("duplicate live key must not send"));
            assert!(matches!(dup, Err(MidgeError::Protocol(_))));

            // 4. 表满 + SendUntracked：发送成功但计入 untracked_tx。
            assert_eq!(skills.submit(3, || Ok(8))?, Submit::Untracked);

            // 5. key 1 正常匹配；未知 key 3 计入 unmatched_rx。
            assert!(skills.complete(1).is_some());
            assert!(skills.complete(3).is_none());

            // 6. 等待超过 40ms 使 key 2 TTL 过期。
            ctx.sleep_ms(60).await?;
            assert_eq!(skills.expire(), 1);
            // 过期后迟到回包计入 unmatched_rx。
            assert!(skills.complete(2).is_none());

            // 7. 再发一个 key 4，不等待直接结束作用域 -> Drop 自动结算为 aborted = 1。
            assert_eq!(skills.submit(4, || Ok(8))?, Submit::Tracked);
            assert!(skills.deadline().is_some());
            Ok(())
        }

        let cfg = EngineConfig {
            run_id: "test-rpc-invariants".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 3,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), cfg, &MapEnv::new()).unwrap();
        let snap = &report.final_metrics;
        let (tx, rx, samples) = snap.protocol_slot_counts(0).unwrap();
        let rpc = snap.rpc_slot_counts(0).unwrap();

        // 真实发包 4 次（key 1, 2, 3, 4），其中 3 次 tracked、1 次 untracked。
        assert_eq!(tx, 4);
        assert_eq!(rx, 3); // complete(1), complete(3), complete(2)
        assert_eq!(samples, 1); // 仅 key 1 进入延迟直方图
        assert_eq!(rpc.expired_total, 1); // key 2
        assert_eq!(rpc.aborted_total, 1); // key 4
        assert_eq!(rpc.untracked_tx_total, 1); // key 3
        assert_eq!(rpc.unmatched_rx_total, 2); // key 3 + 迟到的 key 2
        // 守恒：tracked_tx (3) == matched_rx (1) + expired (1) + aborted (1) + in_flight (0)
        assert_eq!(
            tx - rpc.untracked_tx_total,
            samples + rpc.expired_total + rpc.aborted_total
        );
        // 单一责任方：仅 key 2 过期计入 Timeout 错误。
        assert_eq!(snap.errors_of(ErrorKind::Timeout), 1);
        assert_eq!(snap.errors_total, 1);
    }

    #[test]
    fn rpc_tracker_on_full_reject_refuses_before_send() {
        async fn run_test(ctx: &mut BotCtx, cfg: &RpcTestCfg) -> Result<()> {
            let mut tracker = RpcTracker::new(1);
            let mut skills = ctx.track(
                &mut tracker,
                RpcConfig {
                    ttl: Duration::from_secs(5),
                    slot: cfg.metrics.skill,
                    full: OnFull::Reject,
                },
            );
            assert_eq!(skills.submit(1, || Ok(8))?, Submit::Tracked);
            let rej = skills.submit(2, || panic!("OnFull::Reject must not call send"));
            assert!(matches!(rej, Err(MidgeError::TableFull { capacity: 1 })));
            assert!(skills.complete(1).is_some());
            Ok(())
        }

        let cfg = EngineConfig {
            run_id: "test-rpc-reject".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 2,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), cfg, &MapEnv::new()).unwrap();
        let rpc = report.final_metrics.rpc_slot_counts(0).unwrap();
        assert_eq!(rpc.expired_total, 0);
        assert_eq!(rpc.aborted_total, 0);
        assert_eq!(rpc.untracked_tx_total, 0);
        assert_eq!(rpc.unmatched_rx_total, 0);
        assert_eq!(report.final_metrics.errors_total, 0);
    }

    #[test]
    fn rpc_tracker_submit_async_validates_pre_send_and_measures_across_await() {
        async fn run_test(ctx: &mut BotCtx, cfg: &RpcTestCfg) -> Result<()> {
            let mut tracker = RpcTracker::new(1);
            let mut skills = ctx.track(
                &mut tracker,
                RpcConfig {
                    ttl: Duration::from_secs(5),
                    slot: cfg.metrics.skill,
                    full: OnFull::Reject,
                },
            );

            // Failed async send leaves slot & TX counter clean.
            let err = skills
                .submit_async(10, || async { Err(MidgeError::Backpressure) })
                .await;
            assert!(matches!(err, Err(MidgeError::Backpressure)));
            assert_eq!(skills.in_flight(), 0);

            // Successful async send starts RTT clock BEFORE awaiting.
            let status = skills
                .submit_async(1, || async {
                    ctx.sleep_ms(10).await?;
                    Ok(16)
                })
                .await?;
            assert_eq!(status, Submit::Tracked);

            // TableFull pre-check rejects BEFORE invoking async closure.
            let rej = skills
                .submit_async(2, || async {
                    panic!("OnFull::Reject must not invoke async send");
                })
                .await;
            assert!(matches!(rej, Err(MidgeError::TableFull { capacity: 1 })));

            let rtt_ns = skills.complete(1).expect("tracked async key must complete");
            assert!(
                rtt_ns >= 8_000_000,
                "RTT should include async send time: {rtt_ns}"
            );
            Ok(())
        }

        let cfg = EngineConfig {
            run_id: "test-rpc-submit-async".to_string(),
            bots: 1,
            spawn_rate: 100.0,
            duration_sec: 2,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&script(run_test), cfg, &MapEnv::new()).unwrap();
        let (tx, rx, samples) = report.final_metrics.protocol_slot_counts(0).unwrap();
        assert_eq!((tx, rx, samples), (1, 1, 1));
        assert_eq!(report.final_metrics.errors_total, 0);
    }
}
