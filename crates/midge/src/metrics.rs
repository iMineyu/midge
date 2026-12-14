//! 零热路径分配指标系统、协议白名单静态槽位与独立 Prometheus 监控线程。
//!
//! 架构设计：
//! 1. 单核压测主线程只对线程本地紧凑 `Cell` 与固定桶数组做 O(1) 累加，零锁零堆分配；
//! 2. 细分协议包与耗时采用**显式白名单机制**，仅对启动期注册的白名单协议分配 `MetricSlot(u16)`；
//! 3. 主线程低频（每 250ms）通过 `try_lock` 原地覆写共享快照（零 `Vec` 分配、零日志锁），绝不阻塞主循环；
//! 4. 独立后台监控线程采集进程 CPU/实时 RSS，对外提供 Prometheus `/metrics` Pull 与可选 Pushgateway 推送，
//!    所有指标均按 `run_id`（`MIDGE_RUN_ID`）与 `case` 归类。

use std::cell::{Cell, RefCell};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::error::ErrorKind;
use crate::{log, midge_info, midge_warn};

/// 协议监控白名单最大静态槽位数（防止高基数内存膨胀）。
pub const MAX_WHITELIST_SLOTS: usize = 256;
/// 业务阶段最大静态槽位数。
pub const MAX_STAGE_SLOTS: usize = 64;
/// 退出诊断汇总保留的去重错误样本上限。
const MAX_ERROR_SAMPLES: usize = 8;

/// 固定桶 Prometheus 直方图上界（单位：微秒，从 100µs 到 10s，共 16 桶 + `+Inf`）。
///
/// 采用标准 Prometheus 固定桶，确保多单核进程水平扩展后，
/// 在 PromQL 侧可通过 `histogram_quantile()` 准确聚合全局 P50/P95/P99。
pub const LATENCY_BUCKET_BOUNDS_US: [u64; 16] = [
    100,        // 0.1ms
    250,        // 0.25ms
    500,        // 0.5ms
    1_000,      // 1ms
    2_500,      // 2.5ms
    5_000,      // 5ms
    10_000,     // 10ms
    25_000,     // 25ms
    50_000,     // 50ms
    100_000,    // 100ms
    250_000,    // 250ms
    500_000,    // 500ms
    1_000_000,  // 1s
    2_500_000,  // 2.5s
    5_000_000,  // 5s
    10_000_000, // 10s
];

const NUM_HIST_BUCKETS: usize = LATENCY_BUCKET_BOUNDS_US.len() + 1;

const ERROR_KIND_ORDER: [ErrorKind; 7] = [
    ErrorKind::Connect,
    ErrorKind::Timeout,
    ErrorKind::Io,
    ErrorKind::Protocol,
    ErrorKind::BufOverflow,
    ErrorKind::Cancelled,
    ErrorKind::Other,
];

#[inline]
const fn error_kind_idx(kind: ErrorKind) -> usize {
    match kind {
        ErrorKind::Connect => 0,
        ErrorKind::Timeout => 1,
        ErrorKind::Io => 2,
        ErrorKind::Protocol => 3,
        ErrorKind::BufOverflow => 4,
        ErrorKind::Cancelled => 5,
        ErrorKind::Other => 6,
    }
}

/// 白名单协议静态监控槽位句柄（2 字节，热路径 O(1) 下标访问）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MetricSlot(pub u16);

/// 业务自定义阶段监控槽位句柄（2 字节）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StageSlot(pub u16);

/// 启动期指标注册表：用于预注册协议白名单与业务阶段名称。
#[derive(Debug, Clone)]
pub struct MetricRegistry {
    whitelist_names: Vec<&'static str>,
    stage_names: Vec<&'static str>,
}

impl MetricRegistry {
    /// 根据用例声明的协议白名单与阶段名构造注册表。
    pub fn new(whitelist: &[&'static str], stages: &[&'static str]) -> Self {
        let mut whitelist_names = Vec::with_capacity(whitelist.len().min(MAX_WHITELIST_SLOTS));
        for &name in whitelist.iter().take(MAX_WHITELIST_SLOTS) {
            if !whitelist_names.contains(&name) {
                whitelist_names.push(name);
            }
        }
        let mut stage_names = Vec::with_capacity(stages.len().min(MAX_STAGE_SLOTS));
        for &name in stages.iter().take(MAX_STAGE_SLOTS) {
            if !stage_names.contains(&name) {
                stage_names.push(name);
            }
        }
        Self {
            whitelist_names,
            stage_names,
        }
    }

    /// 查找白名单协议对应的静态槽位；未在白名单中注册的协议返回 `None`。
    #[inline]
    pub fn find_protocol_slot(&self, name: &str) -> Option<MetricSlot> {
        self.whitelist_names
            .iter()
            .position(|&n| n == name)
            .map(|idx| MetricSlot(idx as u16))
    }

    /// 查找业务阶段对应的静态槽位。
    #[inline]
    pub fn find_stage_slot(&self, name: &str) -> Option<StageSlot> {
        self.stage_names
            .iter()
            .position(|&n| n == name)
            .map(|idx| StageSlot(idx as u16))
    }

    /// 按槽位反查业务阶段名（供机器人业务日志自动附加 `stage` 字段）。
    #[inline]
    pub fn stage_name(&self, slot: StageSlot) -> &'static str {
        self.stage_names
            .get(slot.0 as usize)
            .copied()
            .unwrap_or("-")
    }

    /// 已注册的白名单协议名列表。
    pub fn whitelist_names(&self) -> &[&'static str] {
        &self.whitelist_names
    }

    /// 已注册的业务阶段名列表。
    pub fn stage_names(&self) -> &[&'static str] {
        &self.stage_names
    }
}

/// 核内零分配固定桶直方图。
#[derive(Debug, Clone)]
struct LocalHistogram {
    buckets: [Cell<u64>; NUM_HIST_BUCKETS],
    count: Cell<u64>,
    sum_us: Cell<u64>,
}

impl LocalHistogram {
    fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| Cell::new(0)),
            count: Cell::new(0),
            sum_us: Cell::new(0),
        }
    }

    #[inline]
    fn observe_us(&self, latency_us: u64) {
        let mut idx = LATENCY_BUCKET_BOUNDS_US.len();
        for (i, &bound) in LATENCY_BUCKET_BOUNDS_US.iter().enumerate() {
            if latency_us <= bound {
                idx = i;
                break;
            }
        }
        self.buckets[idx].set(self.buckets[idx].get().wrapping_add(1));
        self.count.set(self.count.get().wrapping_add(1));
        self.sum_us
            .set(self.sum_us.get().saturating_add(latency_us));
    }

    #[inline]
    fn copy_into(&self, dst: &mut HistogramSnapshot) {
        for (d, s) in dst.buckets.iter_mut().zip(self.buckets.iter()) {
            *d = s.get();
        }
        dst.count = self.count.get();
        dst.sum_us = self.sum_us.get();
    }

    fn snapshot(&self) -> HistogramSnapshot {
        let mut snap = HistogramSnapshot::default();
        self.copy_into(&mut snap);
        snap
    }
}

#[derive(Debug, Clone)]
struct HistogramSnapshot {
    buckets: [u64; NUM_HIST_BUCKETS],
    count: u64,
    sum_us: u64,
}

impl Default for HistogramSnapshot {
    fn default() -> Self {
        Self {
            buckets: [0; NUM_HIST_BUCKETS],
            count: 0,
            sum_us: 0,
        }
    }
}

/// 单个白名单协议槽位的本地指标数据。
struct ProtocolSlotMetrics {
    tx_packets: Cell<u64>,
    rx_packets: Cell<u64>,
    latency: LocalHistogram,
    rpc_tracked: Cell<bool>,
    rpc_expired: Cell<u64>,
    rpc_aborted: Cell<u64>,
    rpc_untracked_tx: Cell<u64>,
    rpc_unmatched_rx: Cell<u64>,
}

impl ProtocolSlotMetrics {
    fn new() -> Self {
        Self {
            tx_packets: Cell::new(0),
            rx_packets: Cell::new(0),
            latency: LocalHistogram::new(),
            rpc_tracked: Cell::new(false),
            rpc_expired: Cell::new(0),
            rpc_aborted: Cell::new(0),
            rpc_untracked_tx: Cell::new(0),
            rpc_unmatched_rx: Cell::new(0),
        }
    }
}

/// 压测单核本地指标容器（全程无锁，使用 `Cell` 允许在不持有 `RefMut` 时零开销累加）。
pub struct LocalMetrics {
    registry: MetricRegistry,
    pub(crate) active_bots: Cell<i64>,
    pub(crate) active_tcp_conns: Cell<i64>,
    pub(crate) active_udp_conns: Cell<i64>,
    pub(crate) connect_ok_total: Cell<u64>,
    pub(crate) connect_err_total: Cell<u64>,
    pub(crate) tx_bytes_total: Cell<u64>,
    pub(crate) rx_bytes_total: Cell<u64>,
    pub(crate) tx_packets_total: Cell<u64>,
    pub(crate) rx_packets_total: Cell<u64>,
    pub(crate) rx_skipped_packets_total: Cell<u64>,
    pub(crate) errors_total: Cell<u64>,
    pub(crate) errors_by_kind: [Cell<u64>; 7],
    pub(crate) container_evictions_total: Cell<u64>,
    pub(crate) slow_poll_total: Cell<u64>,
    pub(crate) loop_ticks_total: Cell<u64>,
    pub(crate) loop_busy_ns_total: Cell<u64>,
    pub(crate) loop_max_tick_ns: Cell<u64>,
    pub(crate) loop_recent_max_tick_ns: Cell<u64>,
    pub(crate) buf_pool_in_use: Cell<u64>,
    pub(crate) buf_pool_pooled: Cell<u64>,
    stage_bots: Vec<Cell<i64>>,
    protocol_slots: Vec<ProtocolSlotMetrics>,
    error_samples: RefCell<Vec<String>>,
}

impl LocalMetrics {
    /// 按预注册的白名单与阶段信息初始化单核本地指标存储。
    pub fn new(registry: MetricRegistry) -> Self {
        let stage_count = registry.stage_names.len();
        let proto_count = registry.whitelist_names.len();
        let mut stage_bots = Vec::with_capacity(stage_count);
        for _ in 0..stage_count {
            stage_bots.push(Cell::new(0));
        }
        let mut protocol_slots = Vec::with_capacity(proto_count);
        for _ in 0..proto_count {
            protocol_slots.push(ProtocolSlotMetrics::new());
        }
        Self {
            registry,
            active_bots: Cell::new(0),
            active_tcp_conns: Cell::new(0),
            active_udp_conns: Cell::new(0),
            connect_ok_total: Cell::new(0),
            connect_err_total: Cell::new(0),
            tx_bytes_total: Cell::new(0),
            rx_bytes_total: Cell::new(0),
            tx_packets_total: Cell::new(0),
            rx_packets_total: Cell::new(0),
            rx_skipped_packets_total: Cell::new(0),
            errors_total: Cell::new(0),
            errors_by_kind: std::array::from_fn(|_| Cell::new(0)),
            container_evictions_total: Cell::new(0),
            slow_poll_total: Cell::new(0),
            loop_ticks_total: Cell::new(0),
            loop_busy_ns_total: Cell::new(0),
            loop_max_tick_ns: Cell::new(0),
            loop_recent_max_tick_ns: Cell::new(0),
            buf_pool_in_use: Cell::new(0),
            buf_pool_pooled: Cell::new(0),
            stage_bots,
            protocol_slots,
            error_samples: RefCell::new(Vec::with_capacity(MAX_ERROR_SAMPLES)),
        }
    }

    /// 获取指标注册表只读引用。
    #[inline]
    pub fn registry(&self) -> &MetricRegistry {
        &self.registry
    }

    /// 业务层记录发送了一个应用层协议包（总包数必计；若传了白名单槽位则同步累加分协议包量）。
    #[inline]
    pub fn record_tx_packet(&self, slot: Option<MetricSlot>) {
        self.tx_packets_total
            .set(self.tx_packets_total.get().wrapping_add(1));
        if let Some(s) = slot
            && let Some(entry) = self.protocol_slots.get(s.0 as usize)
        {
            entry.tx_packets.set(entry.tx_packets.get().wrapping_add(1));
        }
    }

    /// 业务层记录收到了一个应用层协议包（总包数必计；若传了白名单槽位则同步累加分协议包量）。
    #[inline]
    pub fn record_rx_packet(&self, slot: Option<MetricSlot>) {
        self.rx_packets_total
            .set(self.rx_packets_total.get().wrapping_add(1));
        if let Some(s) = slot
            && let Some(entry) = self.protocol_slots.get(s.0 as usize)
        {
            entry.rx_packets.set(entry.rx_packets.get().wrapping_add(1));
        }
    }

    /// 框架/业务记录零拷贝跳过的无关协议包数量（`ParseDecision::Skip` / `SkipStreaming`）。
    #[inline]
    pub fn record_rx_skipped(&self) {
        self.rx_skipped_packets_total
            .set(self.rx_skipped_packets_total.get().wrapping_add(1));
    }

    /// 业务层记录一次白名单协议耗时（微秒）。
    #[inline]
    pub fn record_latency_us(&self, slot: MetricSlot, latency_us: u64) {
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.latency.observe_us(latency_us);
        }
    }

    /// 业务层记录一次白名单协议耗时（纳秒，内部自动转换为微秒落桶）。
    #[inline]
    pub fn record_latency_ns(&self, slot: MetricSlot, latency_ns: u64) {
        self.record_latency_us(slot, latency_ns / 1_000);
    }

    /// 累加业务错误计数（通用归类为 `Other`）。
    #[inline]
    pub fn inc_error(&self) {
        self.record_error_kind(ErrorKind::Other);
    }

    /// 按错误大类精准累加错误计数。
    #[inline]
    pub fn record_error_kind(&self, kind: ErrorKind) {
        self.add_error_kind_n(kind, 1);
    }

    /// 按错误大类批量累加 `count` 次错误（替代逐条循环累加）。
    #[inline]
    pub fn add_error_kind_n(&self, kind: ErrorKind, count: u64) {
        if count == 0 {
            return;
        }
        self.errors_total
            .set(self.errors_total.get().wrapping_add(count));
        let idx = error_kind_idx(kind);
        self.errors_by_kind[idx].set(self.errors_by_kind[idx].get().wrapping_add(count));
    }

    #[inline]
    pub(crate) fn mark_rpc_tracked(&self, slot: MetricSlot) {
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.rpc_tracked.set(true);
        }
    }

    #[inline]
    pub(crate) fn add_rpc_expired(&self, slot: MetricSlot, count: u64) {
        if count == 0 {
            return;
        }
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.rpc_tracked.set(true);
            entry
                .rpc_expired
                .set(entry.rpc_expired.get().wrapping_add(count));
        }
        self.add_container_evictions(count);
        self.add_error_kind_n(ErrorKind::Timeout, count);
    }

    #[inline]
    pub(crate) fn add_rpc_aborted(&self, slot: MetricSlot, count: u64) {
        if count == 0 {
            return;
        }
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.rpc_tracked.set(true);
            entry
                .rpc_aborted
                .set(entry.rpc_aborted.get().wrapping_add(count));
        }
    }

    #[inline]
    pub(crate) fn inc_rpc_untracked_tx(&self, slot: MetricSlot) {
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.rpc_tracked.set(true);
            entry
                .rpc_untracked_tx
                .set(entry.rpc_untracked_tx.get().wrapping_add(1));
        }
    }

    #[inline]
    pub(crate) fn inc_rpc_unmatched_rx(&self, slot: MetricSlot) {
        if let Some(entry) = self.protocol_slots.get(slot.0 as usize) {
            entry.rpc_tracked.set(true);
            entry
                .rpc_unmatched_rx
                .set(entry.rpc_unmatched_rx.get().wrapping_add(1));
        }
    }

    /// 登记一条低频去重错误样本（上限 8 条，用于退出诊断快速定位阴间问题）。
    pub fn record_error_sample(&self, sample: &str) {
        let mut samples = self.error_samples.borrow_mut();
        if samples.len() >= MAX_ERROR_SAMPLES || samples.iter().any(|s| s == sample) {
            return;
        }
        samples.push(sample.to_string());
    }

    /// 获取退出汇总收集的去重错误样本。
    pub fn error_samples(&self) -> Vec<String> {
        self.error_samples.borrow().clone()
    }

    /// 累加上报有界容器淘汰计数（如 `BoundedTtlMap` 回收无回包在途请求）。
    #[inline]
    pub fn add_container_evictions(&self, count: u64) {
        self.container_evictions_total
            .set(self.container_evictions_total.get().wrapping_add(count));
    }

    /// 更新指定业务阶段的当前在线 Bot 数量偏移（+1 / -1）。
    #[inline]
    pub(crate) fn add_stage_bots(&self, slot: StageSlot, delta: i64) {
        if let Some(cell) = self.stage_bots.get(slot.0 as usize) {
            cell.set(cell.get() + delta);
        }
    }

    /// 原地写入既有 `MetricsSnapshot`（主线程每 250ms 发布的零堆分配快路径）。
    pub fn publish_into(&self, dst: &mut MetricsSnapshot, reset_recent_tick: bool) {
        dst.active_bots = self.active_bots.get();
        dst.active_tcp_conns = self.active_tcp_conns.get();
        dst.active_udp_conns = self.active_udp_conns.get();
        dst.connect_ok_total = self.connect_ok_total.get();
        dst.connect_err_total = self.connect_err_total.get();
        dst.tx_bytes_total = self.tx_bytes_total.get();
        dst.rx_bytes_total = self.rx_bytes_total.get();
        dst.tx_packets_total = self.tx_packets_total.get();
        dst.rx_packets_total = self.rx_packets_total.get();
        dst.rx_skipped_packets_total = self.rx_skipped_packets_total.get();
        dst.errors_total = self.errors_total.get();
        for (d, s) in dst
            .errors_by_kind
            .iter_mut()
            .zip(self.errors_by_kind.iter())
        {
            *d = s.get();
        }
        dst.container_evictions_total = self.container_evictions_total.get();
        dst.slow_poll_total = self.slow_poll_total.get();
        dst.log_dropped_total = log::dropped_total();
        dst.loop_ticks_total = self.loop_ticks_total.get();
        dst.loop_busy_ns_total = self.loop_busy_ns_total.get();
        dst.loop_max_tick_ns = self.loop_max_tick_ns.get();
        dst.loop_recent_max_tick_ns = if reset_recent_tick {
            self.loop_recent_max_tick_ns.replace(0)
        } else {
            self.loop_recent_max_tick_ns.get()
        };
        dst.buf_pool_in_use = self.buf_pool_in_use.get();
        dst.buf_pool_pooled = self.buf_pool_pooled.get();

        if dst.stage_bots.len() != self.stage_bots.len() {
            dst.stage_bots.resize(self.stage_bots.len(), 0);
        }
        for (d, s) in dst.stage_bots.iter_mut().zip(self.stage_bots.iter()) {
            *d = s.get();
        }

        if dst.protocol_slots.len() != self.protocol_slots.len() {
            dst.protocol_slots
                .resize_with(self.protocol_slots.len(), ProtocolSlotSnapshot::default);
        }
        for (d, s) in dst
            .protocol_slots
            .iter_mut()
            .zip(self.protocol_slots.iter())
        {
            d.tx_packets = s.tx_packets.get();
            d.rx_packets = s.rx_packets.get();
            s.latency.copy_into(&mut d.latency);
            d.rpc = RpcSlotSnapshot {
                tracked: s.rpc_tracked.get(),
                expired_total: s.rpc_expired.get(),
                aborted_total: s.rpc_aborted.get(),
                untracked_tx_total: s.rpc_untracked_tx.get(),
                unmatched_rx_total: s.rpc_unmatched_rx.get(),
            };
        }
    }

    /// 导出当前线程本地指标的紧凑快照（用于启动初始化与最终返回报告）。
    pub fn snapshot(&self) -> MetricsSnapshot {
        let mut stage_bots = Vec::with_capacity(self.stage_bots.len());
        for c in &self.stage_bots {
            stage_bots.push(c.get());
        }
        let mut protocol_slots = Vec::with_capacity(self.protocol_slots.len());
        for s in &self.protocol_slots {
            protocol_slots.push(ProtocolSlotSnapshot {
                tx_packets: s.tx_packets.get(),
                rx_packets: s.rx_packets.get(),
                latency: s.latency.snapshot(),
                rpc: RpcSlotSnapshot {
                    tracked: s.rpc_tracked.get(),
                    expired_total: s.rpc_expired.get(),
                    aborted_total: s.rpc_aborted.get(),
                    untracked_tx_total: s.rpc_untracked_tx.get(),
                    unmatched_rx_total: s.rpc_unmatched_rx.get(),
                },
            });
        }
        MetricsSnapshot {
            active_bots: self.active_bots.get(),
            active_tcp_conns: self.active_tcp_conns.get(),
            active_udp_conns: self.active_udp_conns.get(),
            connect_ok_total: self.connect_ok_total.get(),
            connect_err_total: self.connect_err_total.get(),
            tx_bytes_total: self.tx_bytes_total.get(),
            rx_bytes_total: self.rx_bytes_total.get(),
            tx_packets_total: self.tx_packets_total.get(),
            rx_packets_total: self.rx_packets_total.get(),
            rx_skipped_packets_total: self.rx_skipped_packets_total.get(),
            errors_total: self.errors_total.get(),
            errors_by_kind: std::array::from_fn(|i| self.errors_by_kind[i].get()),
            container_evictions_total: self.container_evictions_total.get(),
            slow_poll_total: self.slow_poll_total.get(),
            log_dropped_total: log::dropped_total(),
            loop_ticks_total: self.loop_ticks_total.get(),
            loop_busy_ns_total: self.loop_busy_ns_total.get(),
            loop_max_tick_ns: self.loop_max_tick_ns.get(),
            loop_recent_max_tick_ns: self.loop_recent_max_tick_ns.get(),
            buf_pool_in_use: self.buf_pool_in_use.get(),
            buf_pool_pooled: self.buf_pool_pooled.get(),
            stage_bots,
            protocol_slots,
        }
    }
}

/// 传给后台监控线程的指标快照（纯 POD 数据，无锁传递）。
#[derive(Debug, Clone)]
pub struct MetricsSnapshot {
    pub active_bots: i64,
    pub active_tcp_conns: i64,
    pub active_udp_conns: i64,
    pub connect_ok_total: u64,
    pub connect_err_total: u64,
    pub tx_bytes_total: u64,
    pub rx_bytes_total: u64,
    pub tx_packets_total: u64,
    pub rx_packets_total: u64,
    pub rx_skipped_packets_total: u64,
    pub errors_total: u64,
    pub errors_by_kind: [u64; 7],
    pub container_evictions_total: u64,
    pub slow_poll_total: u64,
    pub log_dropped_total: u64,
    pub loop_ticks_total: u64,
    pub loop_busy_ns_total: u64,
    pub loop_max_tick_ns: u64,
    pub loop_recent_max_tick_ns: u64,
    pub buf_pool_in_use: u64,
    pub buf_pool_pooled: u64,
    stage_bots: Vec<i64>,
    protocol_slots: Vec<ProtocolSlotSnapshot>,
}

impl MetricsSnapshot {
    /// 查询某错误大类的累计次数。
    #[inline]
    pub fn errors_of(&self, kind: ErrorKind) -> u64 {
        self.errors_by_kind[error_kind_idx(kind)]
    }

    /// 按注册顺序下标查询白名单协议槽位的 `(tx_packets, rx_packets, latency_samples)` 计数。
    #[inline]
    pub fn protocol_slot_counts(&self, slot_index: usize) -> Option<(u64, u64, u64)> {
        self.protocol_slots
            .get(slot_index)
            .map(|s| (s.tx_packets, s.rx_packets, s.latency.count))
    }

    /// 按注册顺序下标查询白名单协议槽位的 RPC 追踪计数。
    #[inline]
    pub fn rpc_slot_counts(&self, slot_index: usize) -> Option<RpcSlotSnapshot> {
        self.protocol_slots.get(slot_index).map(|s| s.rpc)
    }

    /// 聚合全部协议槽位的 RPC 追踪总计数。
    pub fn rpc_totals(&self) -> RpcSlotSnapshot {
        let mut total = RpcSlotSnapshot::default();
        for s in &self.protocol_slots {
            if s.rpc.has_activity() {
                total.tracked = true;
                total.expired_total = total.expired_total.saturating_add(s.rpc.expired_total);
                total.aborted_total = total.aborted_total.saturating_add(s.rpc.aborted_total);
                total.untracked_tx_total = total
                    .untracked_tx_total
                    .saturating_add(s.rpc.untracked_tx_total);
                total.unmatched_rx_total = total
                    .unmatched_rx_total
                    .saturating_add(s.rpc.unmatched_rx_total);
            }
        }
        total
    }

    /// 返回启用了 RPC 追踪的各协议明细（供 `--summary-json` 导出）。
    pub(crate) fn rpc_protocol_entries<'a>(
        &'a self,
        registry: &'a MetricRegistry,
    ) -> Vec<(&'a str, RpcSlotSnapshot)> {
        let mut out = Vec::new();
        for (idx, &name) in registry.whitelist_names.iter().enumerate() {
            if let Some(slot) = self.protocol_slots.get(idx)
                && slot.rpc.has_activity()
            {
                out.push((name, slot.rpc));
            }
        }
        out
    }
}

/// 单个白名单协议槽位的 RPC 追踪结果计数快照。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RpcSlotSnapshot {
    pub tracked: bool,
    pub expired_total: u64,
    pub aborted_total: u64,
    pub untracked_tx_total: u64,
    pub unmatched_rx_total: u64,
}

impl RpcSlotSnapshot {
    #[inline]
    pub(crate) fn has_activity(self) -> bool {
        self.tracked
            || self.expired_total > 0
            || self.aborted_total > 0
            || self.untracked_tx_total > 0
            || self.unmatched_rx_total > 0
    }
}

#[derive(Debug, Clone, Default)]
struct ProtocolSlotSnapshot {
    tx_packets: u64,
    rx_packets: u64,
    latency: HistogramSnapshot,
    rpc: RpcSlotSnapshot,
}

/// 进程 CPU 与实时 RSS 内存采样结果。
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessStats {
    pub cpu_percent: f64,
    pub rss_bytes: u64,
}

struct ProcessSampler {
    last_wall: Instant,
    last_cpu_us: u64,
}

impl ProcessSampler {
    fn new() -> Self {
        Self {
            last_wall: Instant::now(),
            last_cpu_us: current_process_cpu_us(),
        }
    }

    fn sample(&mut self) -> ProcessStats {
        let now = Instant::now();
        let cpu_us = current_process_cpu_us();
        let wall_us = now.duration_since(self.last_wall).as_micros() as u64;
        let delta_cpu = cpu_us.saturating_sub(self.last_cpu_us);
        let cpu_percent = if wall_us > 0 {
            (delta_cpu as f64 / wall_us as f64) * 100.0
        } else {
            0.0
        };
        self.last_wall = now;
        self.last_cpu_us = cpu_us;
        ProcessStats {
            cpu_percent,
            rss_bytes: current_process_rss_bytes(),
        }
    }
}

#[cfg(unix)]
fn current_process_cpu_us() -> u64 {
    // SAFETY: `getrusage(RUSAGE_SELF, ...)` 为标准 POSIX 系统调用，写入有效的栈上结构体。
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            let user_us = (usage.ru_utime.tv_sec as u64)
                .saturating_mul(1_000_000)
                .saturating_add(usage.ru_utime.tv_usec as u64);
            let sys_us = (usage.ru_stime.tv_sec as u64)
                .saturating_mul(1_000_000)
                .saturating_add(usage.ru_stime.tv_usec as u64);
            user_us.saturating_add(sys_us)
        } else {
            0
        }
    }
}

#[cfg(not(unix))]
fn current_process_cpu_us() -> u64 {
    0
}

#[cfg(target_os = "linux")]
fn current_process_rss_bytes() -> u64 {
    if let Ok(content) = std::fs::read_to_string("/proc/self/statm")
        && let Some(pages_str) = content.split_whitespace().nth(1)
        && let Ok(pages) = pages_str.parse::<u64>()
    {
        // SAFETY: `sysconf(_SC_PAGESIZE)` 无副作用。
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size > 0 {
            return pages.saturating_mul(page_size as u64);
        }
    }
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            (usage.ru_maxrss as u64).saturating_mul(1024)
        } else {
            0
        }
    }
}

#[cfg(target_os = "macos")]
fn current_process_rss_bytes() -> u64 {
    // macOS 使用 `proc_pid_rusage(RUSAGE_INFO_V2)` 获取实时物理内存占用（`ri_phys_footprint`），
    // 随内存释放实时回落，避免 `ru_maxrss` 仅显示历史峰值导致误判内存泄漏。
    // SAFETY: 标准 libproc 系统调用，写入栈上合法的 `rusage_info_v2`。
    unsafe {
        let mut info: libc::rusage_info_v2 = std::mem::zeroed();
        let rc = libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            (&mut info as *mut libc::rusage_info_v2).cast::<libc::rusage_info_t>(),
        );
        if rc == 0 && info.ri_phys_footprint > 0 {
            return info.ri_phys_footprint;
        }
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            usage.ru_maxrss as u64
        } else {
            0
        }
    }
}

#[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
fn current_process_rss_bytes() -> u64 {
    // SAFETY: 标准 POSIX 调用。
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0 {
            usage.ru_maxrss as u64
        } else {
            0
        }
    }
}

#[cfg(not(unix))]
fn current_process_rss_bytes() -> u64 {
    0
}

/// 后台监控线程配置。
#[derive(Debug, Clone)]
pub struct MonitorConfig {
    pub run_id: String,
    pub case_name: String,
    pub instance_id: String,
    pub metrics_addr: Option<SocketAddr>,
    pub pushgateway_url: Option<String>,
    pub push_interval: Duration,
    pub summary_interval: Duration,
}

/// 独立后台监控线程句柄（隔离 `/metrics` HTTP 序列化与 Pushgateway 网络请求，不干扰压测主核；
/// 内部使用事件驱动 `mio::Poll`，消除 40 Hz 忙睡轮询并支持关闭瞬间唤醒）。
pub struct MonitorAgent {
    shared: Arc<Mutex<MetricsSnapshot>>,
    stop_flag: Arc<AtomicBool>,
    skip_final_push: Arc<AtomicBool>,
    wake_poll: Option<Arc<mio::Waker>>,
    actual_listen_addr: Option<SocketAddr>,
    worker: Option<JoinHandle<()>>,
}

const MON_WAKE_TOKEN: mio::Token = mio::Token(0);
const MON_LISTEN_TOKEN: mio::Token = mio::Token(1);

impl MonitorAgent {
    /// 启动轻量后台监控线程（必须在压测主线程绑核前调用，避免后台线程继承主核亲和性）。
    pub fn start(
        config: MonitorConfig,
        registry: MetricRegistry,
        initial: MetricsSnapshot,
    ) -> Self {
        let shared = Arc::new(Mutex::new(initial));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let skip_final_push = Arc::new(AtomicBool::new(false));

        let listener = config
            .metrics_addr
            .and_then(|addr| match TcpListener::bind(addr) {
                Ok(l) => {
                    let _ = l.set_nonblocking(true);
                    Some(l)
                }
                Err(err) => {
                    midge_warn!(
                        "metrics",
                        "监控端口 {addr} 绑定失败（已跳过 Pull 端点）: {err}"
                    );
                    None
                }
            });
        let actual_listen_addr = listener.as_ref().and_then(|l| l.local_addr().ok());
        if let Some(addr) = actual_listen_addr {
            midge_info!(
                "metrics",
                "Prometheus /metrics 已监听在 http://{addr}/metrics"
            );
        }

        let (poll_opt, wake_poll) = match mio::Poll::new() {
            Ok(p) => {
                let w = mio::Waker::new(p.registry(), MON_WAKE_TOKEN)
                    .ok()
                    .map(Arc::new);
                (Some(p), w)
            }
            Err(_) => (None, None),
        };

        let shared_bg = Arc::clone(&shared);
        let stop_bg = Arc::clone(&stop_flag);
        let skip_bg = Arc::clone(&skip_final_push);

        let worker = thread::Builder::new()
            .name("midge-monitor".to_string())
            .spawn(move || {
                run_monitor_loop(
                    config, registry, shared_bg, stop_bg, skip_bg, listener, poll_opt,
                );
            })
            .ok();

        Self {
            shared,
            stop_flag,
            skip_final_push,
            wake_poll,
            actual_listen_addr,
            worker,
        }
    }

    /// 实际绑定的 `/metrics` 地址（支持端口 0 自动分配用于集成测试）。
    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.actual_listen_addr
    }

    /// 主压测线程非阻塞发布指标快照：原地覆写零 `Vec` 分配；若后台正读则直接跳过本轮。
    #[inline]
    pub fn try_publish(&self, local: &LocalMetrics) {
        if let Ok(mut guard) = self.shared.try_lock() {
            local.publish_into(&mut guard, true);
        }
    }

    /// 停止监控线程并在退出前发布最终快照（`force_stop=true` 时跳过末尾 Pushgateway 网络请求实现快退）。
    pub fn shutdown(mut self, final_snapshot: MetricsSnapshot, force_stop: bool) {
        if let Ok(mut guard) = self.shared.lock() {
            *guard = final_snapshot;
        }
        if force_stop {
            self.skip_final_push.store(true, Ordering::Release);
        }
        self.stop_flag.store(true, Ordering::Release);
        if let Some(ref w) = self.wake_poll {
            let _ = w.wake();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for MonitorAgent {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        if let Some(ref w) = self.wake_poll {
            let _ = w.wake();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn run_monitor_loop(
    config: MonitorConfig,
    registry: MetricRegistry,
    shared: Arc<Mutex<MetricsSnapshot>>,
    stop_flag: Arc<AtomicBool>,
    skip_final_push: Arc<AtomicBool>,
    listener: Option<TcpListener>,
    mut poll_opt: Option<mio::Poll>,
) {
    let mut mio_listener = poll_opt.as_mut().and_then(|poll| {
        let std_l = listener.as_ref()?;
        let cloned = std_l.try_clone().ok()?;
        let mut ml = mio::net::TcpListener::from_std(cloned);
        poll.registry()
            .register(&mut ml, MON_LISTEN_TOKEN, mio::Interest::READABLE)
            .ok()?;
        Some(ml)
    });
    let mut events = mio::Events::with_capacity(16);

    let mut sampler = ProcessSampler::new();
    let mut proc_stats = sampler.sample();
    let mut last_proc_sample = Instant::now();
    let mut last_push = Instant::now();
    let mut last_summary = Instant::now();
    let mut prev_tx_pkts = 0u64;
    let mut prev_rx_pkts = 0u64;
    let mut prev_tx_bytes = 0u64;
    let mut prev_rx_bytes = 0u64;
    let mut render_buf = String::with_capacity(8192);
    let mut cached_pg_addr: Option<SocketAddr> = None;
    let mut consecutive_poll_errs: u32 = 0;

    while !stop_flag.load(Ordering::Acquire) {
        // 1. 响应 Prometheus Pull /metrics 请求（事件驱动唤醒，单轮限量并每次复核停机标志防阻塞强停；
        //    严格区分 WouldBlock 与可重试瞬时错误，命中配额或未见到 WouldBlock 时保留积压标记避免边缘触发漏连）。
        let mut accept_backlog = false;
        if let Some(ref l) = listener {
            const MAX_ACCEPTS_PER_ITER: usize = 16;
            const MAX_ACCEPT_ATTEMPTS: usize = 32;
            let mut accepted = 0usize;
            let mut attempts = 0usize;
            let mut hit_would_block = false;
            while accepted < MAX_ACCEPTS_PER_ITER
                && attempts < MAX_ACCEPT_ATTEMPTS
                && !stop_flag.load(Ordering::Acquire)
            {
                attempts += 1;
                match l.accept() {
                    Ok((mut stream, _)) => {
                        accepted += 1;
                        // macOS/BSD 上 accept() 会继承监听 socket 的 O_NONBLOCK，显式恢复阻塞模式配读写超时。
                        let _ = stream.set_nonblocking(false);
                        let snap = match shared.lock() {
                            Ok(g) => g.clone(),
                            Err(p) => p.into_inner().clone(),
                        };
                        render_prometheus_text(
                            &mut render_buf,
                            &config,
                            &registry,
                            &snap,
                            proc_stats,
                        );
                        handle_metrics_http(&mut stream, &render_buf);
                    }
                    Err(ref err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        hit_would_block = true;
                        break;
                    }
                    Err(ref err) if is_transient_accept_error(err) => {
                        continue;
                    }
                    Err(_) => break,
                }
            }
            if !hit_would_block
                && (accepted >= MAX_ACCEPTS_PER_ITER || attempts >= MAX_ACCEPT_ATTEMPTS)
            {
                accept_backlog = true;
            }
        }

        if stop_flag.load(Ordering::Acquire) {
            break;
        }

        let now = Instant::now();
        if now.duration_since(last_proc_sample) >= Duration::from_secs(1) {
            proc_stats = sampler.sample();
            last_proc_sample = now;
        }

        // 2. 定期推送 Pushgateway（按 run_id 与 instance 归类；全程受总截止时间与 stop_flag 约束）。
        if let Some(ref pg_url) = config.pushgateway_url
            && now.duration_since(last_push) >= config.push_interval
        {
            let snap = match shared.lock() {
                Ok(g) => g.clone(),
                Err(p) => p.into_inner().clone(),
            };
            render_prometheus_text(&mut render_buf, &config, &registry, &snap, proc_stats);
            if let Err(err) = push_to_pushgateway(
                pg_url,
                &config,
                &render_buf,
                &mut cached_pg_addr,
                &stop_flag,
            ) && !stop_flag.load(Ordering::Acquire)
            {
                midge_warn!("metrics", "Pushgateway 上报失败: {err}");
            }
            last_push = now;
        }

        // 3. 定期打印一行简明压测摘要日志。
        if !config.summary_interval.is_zero()
            && now.duration_since(last_summary) >= config.summary_interval
        {
            let elapsed_s = now.duration_since(last_summary).as_secs_f64().max(0.001);
            let snap = match shared.lock() {
                Ok(g) => g.clone(),
                Err(p) => p.into_inner().clone(),
            };
            let tx_pps = (snap.tx_packets_total.saturating_sub(prev_tx_pkts)) as f64 / elapsed_s;
            let rx_pps = (snap.rx_packets_total.saturating_sub(prev_rx_pkts)) as f64 / elapsed_s;
            let tx_mb = (snap.tx_bytes_total.saturating_sub(prev_tx_bytes)) as f64
                / elapsed_s
                / 1_048_576.0;
            let rx_mb = (snap.rx_bytes_total.saturating_sub(prev_rx_bytes)) as f64
                / elapsed_s
                / 1_048_576.0;
            prev_tx_pkts = snap.tx_packets_total;
            prev_rx_pkts = snap.rx_packets_total;
            prev_tx_bytes = snap.tx_bytes_total;
            prev_rx_bytes = snap.rx_bytes_total;

            let rss_mb = proc_stats.rss_bytes as f64 / 1_048_576.0;
            let recent_tick_us = snap.loop_recent_max_tick_ns / 1_000;
            let peak_tick_us = snap.loop_max_tick_ns / 1_000;
            midge_info!(
                "metrics",
                "summary bots={} conns(tcp={},udp={}) tx={:.0}pkt/s({:.2}MB/s) rx={:.0}pkt/s({:.2}MB/s) skip={} err={} slow_poll={} buf_in_use={} cpu={:.1}% rss={:.1}MB tick_us(recent={},peak={})",
                snap.active_bots,
                snap.active_tcp_conns,
                snap.active_udp_conns,
                tx_pps,
                tx_mb,
                rx_pps,
                rx_mb,
                snap.rx_skipped_packets_total,
                snap.errors_total,
                snap.slow_poll_total,
                snap.buf_pool_in_use,
                proc_stats.cpu_percent,
                rss_mb,
                recent_tick_us,
                peak_tick_us
            );
            last_summary = now;
        }

        if accept_backlog {
            // 上一轮 /metrics accept 命中配额，立刻继续排空剩余积压连接（已复核停机标志与周期任务）。
            continue;
        }

        // 计算距离下一次周期任务的等待时长（最多 1s），阻塞在 mio::Poll 中零空转。
        let mut wait_dur =
            Duration::from_secs(1).saturating_sub(now.duration_since(last_proc_sample));
        if config.pushgateway_url.is_some() {
            wait_dur = wait_dur.min(
                config
                    .push_interval
                    .saturating_sub(now.duration_since(last_push)),
            );
        }
        if !config.summary_interval.is_zero() {
            wait_dur = wait_dur.min(
                config
                    .summary_interval
                    .saturating_sub(now.duration_since(last_summary)),
            );
        }
        let wait_dur = wait_dur.max(Duration::from_millis(50));

        if let Some(ref mut poll) = poll_opt {
            match poll.poll(&mut events, Some(wait_dur)) {
                Ok(()) => {
                    consecutive_poll_errs = 0;
                }
                Err(ref err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => {
                    consecutive_poll_errs = consecutive_poll_errs.saturating_add(1);
                    if consecutive_poll_errs == 1 || consecutive_poll_errs.is_multiple_of(64) {
                        midge_warn!(
                            "metrics",
                            "监控线程 mio::Poll 失败 (连续 {} 次): {err}",
                            consecutive_poll_errs
                        );
                    }
                    if consecutive_poll_errs >= 8 {
                        // 持续 poll 失败时降级为有界休眠，避免监控线程忙转吃满 CPU。
                        drop(mio_listener.take());
                        poll_opt = None;
                    }
                    #[allow(clippy::disallowed_methods)]
                    thread::sleep(Duration::from_millis(50));
                }
            }
        } else {
            #[allow(clippy::disallowed_methods)]
            thread::sleep(wait_dur);
        }
    }

    drop(mio_listener.take());

    // 正常退出前执行最后一次 Pushgateway 刷新；强停（二次信号）跳过网络等待立即退出。
    if !skip_final_push.load(Ordering::Acquire)
        && let Some(ref pg_url) = config.pushgateway_url
    {
        let snap = match shared.lock() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        };
        proc_stats = sampler.sample();
        render_prometheus_text(&mut render_buf, &config, &registry, &snap, proc_stats);
        let _ = push_to_pushgateway(
            pg_url,
            &config,
            &render_buf,
            &mut cached_pg_addr,
            &skip_final_push,
        );
    }
}

fn escape_prom_label(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

fn url_encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            other => {
                use std::fmt::Write as _;
                let _ = write!(out, "%{other:02X}");
            }
        }
    }
    out
}

/// 渲染标准 Prometheus 文本格式指标（全部指标带 `run_id` 与 `case` 标签）。
pub fn render_prometheus_text(
    out: &mut String,
    config: &MonitorConfig,
    registry: &MetricRegistry,
    snap: &MetricsSnapshot,
    proc_stats: ProcessStats,
) {
    use std::fmt::Write as _;

    out.clear();
    let run_id_esc = escape_prom_label(&config.run_id);
    let case_esc = escape_prom_label(&config.case_name);
    let base = format!("run_id=\"{run_id_esc}\",case=\"{case_esc}\"");

    let _ = writeln!(out, "# TYPE midge_active_bots gauge");
    let _ = writeln!(out, "midge_active_bots{{{base}}} {}", snap.active_bots);
    let _ = writeln!(out, "# TYPE midge_active_connections gauge");
    let _ = writeln!(
        out,
        "midge_active_connections{{{base},proto=\"tcp\"}} {}",
        snap.active_tcp_conns
    );
    let _ = writeln!(
        out,
        "midge_active_connections{{{base},proto=\"udp\"}} {}",
        snap.active_udp_conns
    );

    let _ = writeln!(out, "# TYPE midge_connect_total counter");
    let _ = writeln!(
        out,
        "midge_connect_total{{{base},result=\"ok\"}} {}",
        snap.connect_ok_total
    );
    let _ = writeln!(
        out,
        "midge_connect_total{{{base},result=\"err\"}} {}",
        snap.connect_err_total
    );

    let _ = writeln!(out, "# TYPE midge_net_bytes_total counter");
    let _ = writeln!(
        out,
        "midge_net_bytes_total{{{base},dir=\"tx\"}} {}",
        snap.tx_bytes_total
    );
    let _ = writeln!(
        out,
        "midge_net_bytes_total{{{base},dir=\"rx\"}} {}",
        snap.rx_bytes_total
    );

    let _ = writeln!(out, "# TYPE midge_net_packets_total counter");
    let _ = writeln!(
        out,
        "midge_net_packets_total{{{base},dir=\"tx\"}} {}",
        snap.tx_packets_total
    );
    let _ = writeln!(
        out,
        "midge_net_packets_total{{{base},dir=\"rx\"}} {}",
        snap.rx_packets_total
    );
    let _ = writeln!(out, "# TYPE midge_rx_skipped_packets_total counter");
    let _ = writeln!(
        out,
        "midge_rx_skipped_packets_total{{{base}}} {}",
        snap.rx_skipped_packets_total
    );

    let _ = writeln!(out, "# TYPE midge_errors_total counter");
    let _ = writeln!(out, "midge_errors_total{{{base}}} {}", snap.errors_total);
    let _ = writeln!(out, "# TYPE midge_errors_by_kind_total counter");
    for kind in ERROR_KIND_ORDER {
        let count = snap.errors_of(kind);
        let _ = writeln!(
            out,
            "midge_errors_by_kind_total{{{base},kind=\"{}\"}} {count}",
            kind.as_str()
        );
    }

    let _ = writeln!(out, "# TYPE midge_container_evictions_total counter");
    let _ = writeln!(
        out,
        "midge_container_evictions_total{{{base}}} {}",
        snap.container_evictions_total
    );
    let _ = writeln!(out, "# TYPE midge_slow_poll_total counter");
    let _ = writeln!(
        out,
        "midge_slow_poll_total{{{base}}} {}",
        snap.slow_poll_total
    );
    let _ = writeln!(out, "# TYPE midge_log_dropped_total counter");
    let _ = writeln!(
        out,
        "midge_log_dropped_total{{{base}}} {}",
        snap.log_dropped_total
    );

    let _ = writeln!(out, "# TYPE midge_buf_pool_in_use gauge");
    let _ = writeln!(
        out,
        "midge_buf_pool_in_use{{{base}}} {}",
        snap.buf_pool_in_use
    );
    let _ = writeln!(out, "# TYPE midge_buf_pool_pooled gauge");
    let _ = writeln!(
        out,
        "midge_buf_pool_pooled{{{base}}} {}",
        snap.buf_pool_pooled
    );

    let _ = writeln!(out, "# TYPE midge_loop_ticks_total counter");
    let _ = writeln!(
        out,
        "midge_loop_ticks_total{{{base}}} {}",
        snap.loop_ticks_total
    );
    let _ = writeln!(out, "# TYPE midge_loop_busy_seconds_total counter");
    let _ = writeln!(
        out,
        "midge_loop_busy_seconds_total{{{base}}} {:.6}",
        snap.loop_busy_ns_total as f64 / 1_000_000_000.0
    );
    let _ = writeln!(out, "# TYPE midge_loop_max_tick_microseconds gauge");
    let _ = writeln!(
        out,
        "midge_loop_max_tick_microseconds{{{base}}} {}",
        snap.loop_max_tick_ns / 1_000
    );
    let _ = writeln!(out, "# TYPE midge_loop_recent_max_tick_microseconds gauge");
    let _ = writeln!(
        out,
        "midge_loop_recent_max_tick_microseconds{{{base}}} {}",
        snap.loop_recent_max_tick_ns / 1_000
    );

    let _ = writeln!(out, "# TYPE midge_process_cpu_percent gauge");
    let _ = writeln!(
        out,
        "midge_process_cpu_percent{{{base}}} {:.2}",
        proc_stats.cpu_percent
    );
    let _ = writeln!(out, "# TYPE midge_process_resident_memory_bytes gauge");
    let _ = writeln!(
        out,
        "midge_process_resident_memory_bytes{{{base}}} {}",
        proc_stats.rss_bytes
    );

    if !registry.stage_names.is_empty() {
        let _ = writeln!(out, "# TYPE midge_stage_bots gauge");
        for (idx, name) in registry.stage_names.iter().enumerate() {
            let count = snap.stage_bots.get(idx).copied().unwrap_or(0);
            let name_esc = escape_prom_label(name);
            let _ = writeln!(
                out,
                "midge_stage_bots{{{base},stage=\"{name_esc}\"}} {count}"
            );
        }
    }

    if !registry.whitelist_names.is_empty() {
        let _ = writeln!(out, "# TYPE midge_protocol_packets_total counter");
        for (idx, name) in registry.whitelist_names.iter().enumerate() {
            if let Some(slot) = snap.protocol_slots.get(idx) {
                let name_esc = escape_prom_label(name);
                let _ = writeln!(
                    out,
                    "midge_protocol_packets_total{{{base},protocol=\"{name_esc}\",dir=\"tx\"}} {}",
                    slot.tx_packets
                );
                let _ = writeln!(
                    out,
                    "midge_protocol_packets_total{{{base},protocol=\"{name_esc}\",dir=\"rx\"}} {}",
                    slot.rx_packets
                );
            }
        }

        let _ = writeln!(out, "# TYPE midge_protocol_latency_seconds histogram");
        for (idx, name) in registry.whitelist_names.iter().enumerate() {
            if let Some(slot) = snap.protocol_slots.get(idx) {
                let name_esc = escape_prom_label(name);
                let mut cumulative = 0u64;
                for (b_idx, &bound_us) in LATENCY_BUCKET_BOUNDS_US.iter().enumerate() {
                    cumulative = cumulative.saturating_add(slot.latency.buckets[b_idx]);
                    let le_sec = bound_us as f64 / 1_000_000.0;
                    let _ = writeln!(
                        out,
                        "midge_protocol_latency_seconds_bucket{{{base},protocol=\"{name_esc}\",le=\"{le_sec}\"}} {cumulative}"
                    );
                }
                cumulative =
                    cumulative.saturating_add(slot.latency.buckets[LATENCY_BUCKET_BOUNDS_US.len()]);
                let _ = writeln!(
                    out,
                    "midge_protocol_latency_seconds_bucket{{{base},protocol=\"{name_esc}\",le=\"+Inf\"}} {cumulative}"
                );
                let _ = writeln!(
                    out,
                    "midge_protocol_latency_seconds_sum{{{base},protocol=\"{name_esc}\"}} {:.6}",
                    slot.latency.sum_us as f64 / 1_000_000.0
                );
                let _ = writeln!(
                    out,
                    "midge_protocol_latency_seconds_count{{{base},protocol=\"{name_esc}\"}} {}",
                    slot.latency.count
                );
            }
        }

        let rpc_entries = snap.rpc_protocol_entries(registry);
        if !rpc_entries.is_empty() {
            let _ = writeln!(out, "# TYPE midge_rpc_expired_total counter");
            for &(name, rpc) in &rpc_entries {
                let name_esc = escape_prom_label(name);
                let _ = writeln!(
                    out,
                    "midge_rpc_expired_total{{{base},protocol=\"{name_esc}\"}} {}",
                    rpc.expired_total
                );
            }
            let _ = writeln!(out, "# TYPE midge_rpc_aborted_total counter");
            for &(name, rpc) in &rpc_entries {
                let name_esc = escape_prom_label(name);
                let _ = writeln!(
                    out,
                    "midge_rpc_aborted_total{{{base},protocol=\"{name_esc}\"}} {}",
                    rpc.aborted_total
                );
            }
            let _ = writeln!(out, "# TYPE midge_rpc_untracked_tx_total counter");
            for &(name, rpc) in &rpc_entries {
                let name_esc = escape_prom_label(name);
                let _ = writeln!(
                    out,
                    "midge_rpc_untracked_tx_total{{{base},protocol=\"{name_esc}\"}} {}",
                    rpc.untracked_tx_total
                );
            }
            let _ = writeln!(out, "# TYPE midge_rpc_unmatched_rx_total counter");
            for &(name, rpc) in &rpc_entries {
                let name_esc = escape_prom_label(name);
                let _ = writeln!(
                    out,
                    "midge_rpc_unmatched_rx_total{{{base},protocol=\"{name_esc}\"}} {}",
                    rpc.unmatched_rx_total
                );
            }
        }
    }
}

fn handle_metrics_http(stream: &mut TcpStream, body: &str) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
    let mut req_buf = [0u8; 1024];
    let n = stream.read(&mut req_buf).unwrap_or(0);
    if n == 0 {
        return;
    }
    let req_head = std::str::from_utf8(&req_buf[..n]).unwrap_or("");
    let resp = if req_head.starts_with("GET /metrics") || req_head.starts_with("GET / ") {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
    } else {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot found"
            .to_string()
    };
    let _ = stream.write_all(resp.as_bytes());
}

/// 判定非阻塞 `accept(2)` 返回的瞬时单连接/网络错误（覆盖 Linux `EPROTO`/`ENETDOWN`/`EHOSTUNREACH` 等），
/// 避免边缘触发下提前中断排空而将已排队连接延迟到下一次周期唤醒。
fn is_transient_accept_error(err: &std::io::Error) -> bool {
    if matches!(
        err.kind(),
        std::io::ErrorKind::Interrupted
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::TimedOut
    ) {
        return true;
    }
    #[cfg(target_os = "linux")]
    if let Some(code) = err.raw_os_error() {
        return matches!(
            code,
            libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::ENONET
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
                | libc::ENETDOWN
        );
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    if let Some(code) = err.raw_os_error() {
        return matches!(
            code,
            libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
                | libc::ENETDOWN
        );
    }
    false
}

fn parse_pushgateway_status_code(line: &str) -> Option<u16> {
    let bytes = line.as_bytes();
    if bytes.len() < 12
        || &bytes[..5] != b"HTTP/"
        || !bytes[5].is_ascii_digit()
        || bytes[6] != b'.'
        || !bytes[7].is_ascii_digit()
        || bytes[8] != b' '
    {
        return None;
    }
    let code_bytes = &bytes[9..12];
    if !code_bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    if bytes.len() > 12 && bytes[12] != b' ' {
        return None;
    }
    std::str::from_utf8(code_bytes).ok()?.parse::<u16>().ok()
}

fn resolve_pushgateway_addr(host_port: &str) -> std::io::Result<SocketAddr> {
    if let Ok(addr) = host_port.parse::<SocketAddr>() {
        return Ok(addr);
    }
    host_port.to_socket_addrs()?.next().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("无法解析 Pushgateway 地址: {host_port}"),
        )
    })
}

fn push_to_pushgateway(
    base_url: &str,
    config: &MonitorConfig,
    body: &str,
    cached_addr: &mut Option<SocketAddr>,
    abort_flag: &AtomicBool,
) -> std::io::Result<()> {
    if abort_flag.load(Ordering::Acquire) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "Pushgateway 上报被停机中断",
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    let trimmed = base_url
        .trim()
        .trim_start_matches("http://")
        .trim_end_matches('/');
    let (host_port, base_path) = match trimmed.find('/') {
        Some(idx) => (&trimmed[..idx], &trimmed[idx..]),
        None => (trimmed, ""),
    };
    let path = format!(
        "{base_path}/metrics/job/midge/run_id/{}/instance/{}",
        url_encode_segment(&config.run_id),
        url_encode_segment(&config.instance_id)
    );
    let addr = match *cached_addr {
        Some(a) => a,
        None => {
            let resolved = resolve_pushgateway_addr(host_port)?;
            *cached_addr = Some(resolved);
            resolved
        }
    };

    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "Pushgateway 建连超时",
        ));
    }
    let mut stream = match TcpStream::connect_timeout(&addr, rem) {
        Ok(s) => s,
        Err(err) => {
            *cached_addr = None;
            return Err(err);
        }
    };
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));

    let req = format!(
        "PUT {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    if let Err(err) = stream.write_all(req.as_bytes()) {
        *cached_addr = None;
        return Err(err);
    }

    let mut buf = [0u8; 4096];
    let mut len = 0usize;
    let mut skipping_interim = false;
    let mut mid_long_line = false;
    let mut final_status_line: Option<String> = None;

    'read_resp: loop {
        if abort_flag.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "Pushgateway 上报被停机中断",
            ));
        }
        if Instant::now() >= deadline {
            *cached_addr = None;
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "Pushgateway 上报总截止时间超时",
            ));
        }
        let n = match stream.read(&mut buf[len..]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(ref e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(err) => {
                *cached_addr = None;
                return Err(err);
            }
        };
        len += n;

        let mut pos = 0usize;
        while pos < len {
            let Some(rel_nl) = buf[pos..len].iter().position(|&b| b == b'\n') else {
                break;
            };
            let raw_line = &buf[pos..pos + rel_nl];
            let trimmed_line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
            pos += rel_nl + 1;

            if skipping_interim {
                if mid_long_line {
                    mid_long_line = false;
                } else if trimmed_line.is_empty() {
                    skipping_interim = false;
                }
                continue;
            }
            let line = String::from_utf8_lossy(trimmed_line).into_owned();
            let code = parse_pushgateway_status_code(&line);
            if matches!(code, Some(100..=199)) && code != Some(101) {
                skipping_interim = true;
                continue;
            }
            final_status_line = Some(line);
            break 'read_resp;
        }
        if pos > 0 {
            buf.copy_within(pos..len, 0);
            len -= pos;
        } else if len == buf.len() {
            if skipping_interim {
                // 跳过超长 1xx 临时响应头行，标记处于长行中间防止切在行尾 \r\n 处误判空行。
                mid_long_line = true;
                len = 0;
            } else {
                break;
            }
        }
    }

    let Some(status_line) = final_status_line else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "Pushgateway 未返回完整 HTTP 状态行（连接过早关闭）",
        ));
    };
    let ok_2xx =
        parse_pushgateway_status_code(&status_line).is_some_and(|code| (200..300).contains(&code));
    if !ok_2xx {
        return Err(std::io::Error::other(format!(
            "Pushgateway 返回非 2xx 响应: {status_line}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whitelist_metrics_and_prometheus_rendering() {
        let reg = MetricRegistry::new(&["login", "ping"], &["init", "steady"]);
        assert_eq!(reg.find_protocol_slot("login"), Some(MetricSlot(0)));
        assert_eq!(reg.find_protocol_slot("ping"), Some(MetricSlot(1)));
        assert_eq!(reg.find_protocol_slot("unlisted_proto"), None);

        let local = LocalMetrics::new(reg.clone());
        local.record_tx_packet(Some(MetricSlot(0)));
        local.record_rx_packet(Some(MetricSlot(0)));
        local.record_rx_skipped();
        local.record_error_kind(ErrorKind::Timeout);
        local.record_latency_us(MetricSlot(0), 1_500);
        local.record_tx_packet(None);

        let mut snap = local.snapshot();
        local.publish_into(&mut snap, true);
        assert_eq!(snap.tx_packets_total, 2);
        assert_eq!(snap.rx_packets_total, 1);
        assert_eq!(snap.rx_skipped_packets_total, 1);
        assert_eq!(snap.errors_of(ErrorKind::Timeout), 1);

        let cfg = MonitorConfig {
            run_id: "run-\"42\"".to_string(),
            case_name: "tcp_echo".to_string(),
            instance_id: "node/1".to_string(),
            metrics_addr: None,
            pushgateway_url: None,
            push_interval: Duration::from_secs(10),
            summary_interval: Duration::ZERO,
        };
        let mut text = String::new();
        render_prometheus_text(
            &mut text,
            &cfg,
            &reg,
            &snap,
            ProcessStats {
                cpu_percent: 12.5,
                rss_bytes: 16 * 1024 * 1024,
            },
        );
        assert!(text.contains("run_id=\"run-\\\"42\\\"\",case=\"tcp_echo\""));
        assert!(text.contains("midge_errors_by_kind_total{run_id=\"run-\\\"42\\\"\",case=\"tcp_echo\",kind=\"timeout\"} 1"));
        assert!(text.contains("midge_rx_skipped_packets_total{"));
        assert_eq!(url_encode_segment("node/1"), "node%2F1");
    }

    #[test]
    fn pushgateway_handles_2xx_1xx_invalid_status_and_abort() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let accept_bounded = |l: &TcpListener| -> Option<std::net::TcpStream> {
                let _ = l.set_nonblocking(true);
                let start = Instant::now();
                loop {
                    match l.accept() {
                        Ok((stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                            let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                            return Some(stream);
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            if start.elapsed() >= Duration::from_secs(3) {
                                return None;
                            }
                            std::thread::yield_now();
                        }
                        Err(_) => return None,
                    }
                }
            };
            // 请求 1：103 Early Hints 与 200 OK 在同一次写出内到达。
            let Some(mut s1) = accept_bounded(&listener) else {
                return;
            };
            let mut buf = [0u8; 1024];
            let _ = s1.read(&mut buf).unwrap();
            s1.write_all(
                b"HTTP/1.1 103 Early Hints\r\nLink: </m>; rel=preload\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            )
            .unwrap();
            s1.flush().unwrap();

            // 请求 2：103 Early Hints 与 202 Accepted 分两次写出到达。
            let Some(mut s2) = accept_bounded(&listener) else {
                return;
            };
            let _ = s2.read(&mut buf).unwrap();
            s2.write_all(b"HTTP/1.1 103 Early Hints\r\n\r\n").unwrap();
            s2.flush().unwrap();
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(10));
            s2.write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
            s2.flush().unwrap();

            // 请求 3：200 OK 携带 RFC 9110 允许的非 UTF-8 obs-text 扩展头（0xE9）。
            let Some(mut s3) = accept_bounded(&listener) else {
                return;
            };
            let _ = s3.read(&mut buf).unwrap();
            let mut raw = Vec::new();
            raw.extend_from_slice(b"HTTP/1.1 200 OK\r\nX-Note: caf");
            raw.push(0xE9);
            raw.extend_from_slice(b"\r\nContent-Length: 0\r\n\r\n");
            s3.write_all(&raw).unwrap();
            s3.flush().unwrap();

            // 请求 4：头部超过 4096B（约 8 KiB）的 103 Early Hints 紧跟 200 OK。
            let Some(mut s4) = accept_bounded(&listener) else {
                return;
            };
            let _ = s4.read(&mut buf).unwrap();
            let big_link = "a".repeat(8192);
            let huge_103 = format!(
                "HTTP/1.1 103 Early Hints\r\nLink: </{big_link}>; rel=preload\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
            );
            s4.write_all(huge_103.as_bytes()).unwrap();
            s4.flush().unwrap();

            // 请求 5：仅返回截断的 `HTTP/1.1 200` 无换行即关闭连接，必须报 UnexpectedEof 而非误判成功。
            let Some(mut s5) = accept_bounded(&listener) else {
                return;
            };
            let _ = s5.read(&mut buf).unwrap();
            s5.write_all(b"HTTP/1.1 200").unwrap();
            s5.flush().unwrap();
            drop(s5);

            // 请求 6：返回非法状态行 `X 200\r\n\r\n` 必须被拒（严禁误把任意非 HTTP/x.y 行认作 200）。
            let Some(mut s6_bad) = accept_bounded(&listener) else {
                return;
            };
            let _ = s6_bad.read(&mut buf).unwrap();
            s6_bad.write_all(b"X 200\r\n\r\n").unwrap();
            s6_bad.flush().unwrap();
            drop(s6_bad);

            // 请求 7：连续 103 流在客户端置位停机标志时应立即返回 Interrupted。
            let Some(mut s6) = accept_bounded(&listener) else {
                return;
            };
            let _ = s6.read(&mut buf).unwrap();
            for _ in 0..64 {
                if s6.write_all(b"HTTP/1.1 103 Early Hints\r\n\r\n").is_err() {
                    break;
                }
                let _ = s6.flush();
                #[allow(clippy::disallowed_methods)]
                std::thread::sleep(Duration::from_millis(5));
            }
        });

        let url = format!("http://{addr}");
        let cfg = MonitorConfig {
            run_id: "r".to_string(),
            case_name: "c".to_string(),
            instance_id: "i".to_string(),
            metrics_addr: None,
            pushgateway_url: None,
            push_interval: Duration::from_secs(5),
            summary_interval: Duration::ZERO,
        };
        let abort = Arc::new(AtomicBool::new(false));
        let mut cached = None;
        push_to_pushgateway(&url, &cfg, "midge_test 1\n", &mut cached, &abort)
            .expect("同包到达的 103 + 200 必须判定上报成功");
        push_to_pushgateway(&url, &cfg, "midge_test 2\n", &mut cached, &abort)
            .expect("分包到达的 103 + 202 必须判定上报成功");
        push_to_pushgateway(&url, &cfg, "midge_test 3\n", &mut cached, &abort)
            .expect("含合法非 UTF-8 扩展头（0xE9）的 200 OK 必须判定上报成功");
        push_to_pushgateway(&url, &cfg, "midge_test 4\n", &mut cached, &abort)
            .expect("超过 4096B 的 103 临时响应头紧跟 200 OK 必须判定上报成功");
        let trunc = push_to_pushgateway(&url, &cfg, "midge_test 5\n", &mut cached, &abort)
            .expect_err("截断无换行的 HTTP/1.1 200 必须报 UnexpectedEof");
        assert_eq!(trunc.kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(parse_pushgateway_status_code("HTTP/1.1 200 OK"), Some(200));
        assert_eq!(parse_pushgateway_status_code("HTTP/1.0 202"), Some(202));
        assert_eq!(parse_pushgateway_status_code("X 200"), None);
        assert_eq!(parse_pushgateway_status_code("HTTP/1.1 2000 OK"), None);
        let bogus = push_to_pushgateway(&url, &cfg, "midge_test 6a\n", &mut cached, &abort)
            .expect_err("非法状态行 `X 200` 必须判定失败");
        assert_eq!(bogus.kind(), std::io::ErrorKind::Other);
        let abort_trigger = Arc::clone(&abort);
        let killer = std::thread::spawn(move || {
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(25));
            abort_trigger.store(true, Ordering::Release);
        });
        let aborted = push_to_pushgateway(&url, &cfg, "midge_test 6\n", &mut cached, &abort)
            .expect_err("连续 103 期间置位停机标志必须立即中断");
        assert_eq!(aborted.kind(), std::io::ErrorKind::Interrupted);
        killer.join().unwrap();
        // 已置位停机标志时，push_to_pushgateway 应在建连前立即返回 Interrupted（不发起任何连接）。
        let pre_aborted = push_to_pushgateway(&url, &cfg, "midge_test 7\n", &mut cached, &abort)
            .expect_err("已置位停机标志应在建连前立即返回 Interrupted");
        assert_eq!(pre_aborted.kind(), std::io::ErrorKind::Interrupted);
        srv.join().unwrap();
    }
}
