//! 单核运行时共享内核句柄与业务侧 `BotCtx` / `TcpHandle` / `UdpHandle` / `StaggeredTicker`。
//!
//! 所有资源句柄均严格 `!Send`，零原子计数开销；
//! 连接句柄在 `Drop` 时自动归还 `ConnSlab` 与 `BufPool` 并注销 `mio` 注册，杜绝 FD 与缓冲泄漏。

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::log::{self, BotLogMeta, LogLevel, LogScope, LogThrottle};
use crate::metrics::{LocalMetrics, MetricRegistry, MetricSlot, StageSlot};
use crate::runtime::ParseDecision;
use crate::runtime::executor::{BotDiag, extract_native_task_id, set_current_bot_diag};
use crate::runtime::http::HttpHandle;
use crate::runtime::reactor::{MioReactor, RawConnId, TcpReadPrep};
use crate::time::{
    Clock, JitteredBackoff, RateLimiter, StaggeredSchedule, TimerHandle, TimingWheel,
};

/// 核内无锁共享限速器紧凑句柄（2 字节，热路径 O(1) 连续数组下标访问，零哈希开销）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LimiterSlot(pub u16);

struct RateLimiterTable {
    names: Vec<String>,
    limiters: Vec<RateLimiter>,
}

impl RateLimiterTable {
    fn new() -> Self {
        Self {
            names: Vec::new(),
            limiters: Vec::new(),
        }
    }

    fn register(&mut self, name: impl Into<String>, rate_per_sec: f64, burst: u32) -> LimiterSlot {
        let key = name.into();
        if let Some(pos) = self.names.iter().position(|n| n == &key) {
            self.limiters[pos] = RateLimiter::new(rate_per_sec, burst);
            return LimiterSlot(pos as u16);
        }
        let idx = self.limiters.len();
        self.names.push(key);
        self.limiters.push(RateLimiter::new(rate_per_sec, burst));
        LimiterSlot(idx as u16)
    }

    #[inline]
    fn find(&self, name: &str) -> Option<LimiterSlot> {
        self.names
            .iter()
            .position(|n| n == name)
            .map(|i| LimiterSlot(i as u16))
    }

    #[inline]
    fn reserve_slot(&mut self, slot: LimiterSlot, now_ns: u64) -> Option<u64> {
        self.limiters
            .get_mut(slot.0 as usize)
            .map(|rl| rl.reserve(now_ns))
    }

    #[inline]
    fn reserve_by_name(&mut self, name: &str, now_ns: u64) -> Option<u64> {
        let slot = self.find(name)?;
        self.reserve_slot(slot, now_ns)
    }

    #[allow(dead_code)]
    pub(crate) fn update_all_rates(&mut self, rate_per_sec: f64) {
        for rl in &mut self.limiters {
            rl.update_rate(rate_per_sec);
        }
    }
}

/// 单核运行时内部状态（严格仅在压测主线程内通过短借用访问，绝不跨 `.await` 或用户闭包持借）。
pub(crate) struct CoreState {
    pub clock: Clock,
    pub loop_now_ns: Cell<u64>,
    pub draining: Cell<bool>,
    pub force_stopping: Cell<bool>,
    pub spawn_paused: Cell<bool>,
    /// 每次 `ResumeSpawn` 递增代数，确保恢复后所有尚未启动的 Bot 统一走同一 `spawn_pacer` 而不与旧预约重叠。
    pub spawn_resume_gen: Cell<u64>,
    pub spawn_pacer: RefCell<RateLimiter>,
    pub reactor: RefCell<MioReactor>,
    pub wheel: RefCell<TimingWheel>,
    pub metrics: LocalMetrics,
    rate_limiters: RefCell<RateLimiterTable>,
    pub log_throttle: RefCell<LogThrottle>,
    #[cfg(feature = "cluster-bus")]
    cluster_outbox: RefCell<std::collections::VecDeque<crate::cluster::ClusterBroadcast>>,
    #[cfg(feature = "cluster-bus")]
    cluster_inbox: RefCell<std::collections::VecDeque<crate::cluster::ClusterBroadcast>>,
    #[cfg(feature = "cluster-bus")]
    cluster_broadcast_log:
        RefCell<std::collections::VecDeque<(u64, crate::cluster::ClusterBroadcast)>>,
    #[cfg(feature = "cluster-bus")]
    cluster_broadcast_seq: Cell<u64>,
    #[cfg(feature = "cluster-bus")]
    cluster_shared_kv: RefCell<std::collections::HashMap<String, String>>,
}

impl CoreState {
    pub fn new(
        conn_capacity: usize,
        conn_buf_cap: usize,
        timer_prealloc: usize,
        spawn_rate: f64,
        registry: MetricRegistry,
    ) -> Result<Rc<Self>> {
        let clock = Clock::new();
        let now_ns = clock.now_ns();
        let reactor = MioReactor::with_capacity(conn_capacity, conn_buf_cap)?;
        let wheel = TimingWheel::with_capacity(now_ns, timer_prealloc);
        Ok(Rc::new(Self {
            clock,
            loop_now_ns: Cell::new(now_ns),
            draining: Cell::new(false),
            force_stopping: Cell::new(false),
            spawn_paused: Cell::new(false),
            spawn_resume_gen: Cell::new(0),
            spawn_pacer: RefCell::new(RateLimiter::new(spawn_rate.max(1.0), 1)),
            reactor: RefCell::new(reactor),
            wheel: RefCell::new(wheel),
            metrics: LocalMetrics::new(registry),
            rate_limiters: RefCell::new(RateLimiterTable::new()),
            log_throttle: RefCell::new(LogThrottle::new(64, Duration::from_secs(1))),
            #[cfg(feature = "cluster-bus")]
            cluster_outbox: RefCell::new(std::collections::VecDeque::with_capacity(32)),
            #[cfg(feature = "cluster-bus")]
            cluster_inbox: RefCell::new(std::collections::VecDeque::with_capacity(32)),
            #[cfg(feature = "cluster-bus")]
            cluster_broadcast_log: RefCell::new(std::collections::VecDeque::with_capacity(64)),
            #[cfg(feature = "cluster-bus")]
            cluster_broadcast_seq: Cell::new(0),
            #[cfg(feature = "cluster-bus")]
            cluster_shared_kv: RefCell::new(std::collections::HashMap::new()),
        }))
    }

    /// 刷新本轮事件循环缓存时间戳。
    #[inline]
    pub fn refresh_loop_now(&self) -> u64 {
        let now = self.clock.now_ns();
        self.loop_now_ns.set(now);
        now
    }

    /// 直接写入已知的最新单调时间戳（复用 `poll_io` 返回时间，减少每 tick 重复取时）。
    #[inline]
    pub fn set_loop_now(&self, now_ns: u64) {
        self.loop_now_ns.set(now_ns);
    }

    /// 读取本轮缓存时间戳（极低开销，用于定时、限速与日志限频）。
    #[inline]
    pub fn cached_now_ns(&self) -> u64 {
        self.loop_now_ns.get()
    }

    /// 读取即时高精度单调时间戳（用于精确 RTT 打点）。
    #[inline]
    pub fn exact_now_ns(&self) -> u64 {
        self.clock.now_ns()
    }

    /// 是否已进入收尾阶段（`Draining` 或 `ForceStopping`）。
    #[inline]
    pub fn is_stopping(&self) -> bool {
        self.draining.get() || self.force_stopping.get()
    }

    /// 是否已触发硬强制停止（收尾超时或二次 OS 信号）。
    #[inline]
    pub fn is_force_stopping(&self) -> bool {
        self.force_stopping.get()
    }

    /// 注册或更新一个核内无锁共享限速器。
    pub fn register_rate_limiter(
        &self,
        name: impl Into<String>,
        rate_per_sec: f64,
        burst: u32,
    ) -> LimiterSlot {
        self.rate_limiters
            .borrow_mut()
            .register(name, rate_per_sec, burst)
    }

    /// 热更新本进程所有已注册的核内限速器速率（供集群控制指令 `UpdateRate` 调用）。
    #[cfg(feature = "cluster-bus")]
    pub fn update_all_rate_limiters(&self, rate_per_sec: f64) {
        self.rate_limiters
            .borrow_mut()
            .update_all_rates(rate_per_sec);
    }

    #[cfg(feature = "cluster-bus")]
    pub fn has_cluster_outbox(&self) -> bool {
        !self.cluster_outbox.borrow().is_empty()
    }

    #[cfg(feature = "cluster-bus")]
    pub fn take_cluster_outbox_front(&self) -> Option<crate::cluster::ClusterBroadcast> {
        self.cluster_outbox.borrow_mut().pop_front()
    }

    #[cfg(feature = "cluster-bus")]
    pub fn push_cluster_outbox_front(&self, ev: crate::cluster::ClusterBroadcast) {
        self.cluster_outbox.borrow_mut().push_front(ev);
    }

    #[cfg(feature = "cluster-bus")]
    pub fn push_cluster_inbox(&self, ev: crate::cluster::ClusterBroadcast) {
        {
            let mut q = self.cluster_inbox.borrow_mut();
            if q.len() >= 256 {
                q.pop_front();
            }
            q.push_back(ev.clone());
        }
        let seq = self.cluster_broadcast_seq.get().wrapping_add(1);
        self.cluster_broadcast_seq.set(seq);
        let mut log_q = self.cluster_broadcast_log.borrow_mut();
        if log_q.len() >= 256 {
            log_q.pop_front();
        }
        log_q.push_back((seq, ev));
    }

    #[cfg(feature = "cluster-bus")]
    pub fn set_cluster_shared_kv(&self, kv: std::collections::HashMap<String, String>) {
        *self.cluster_shared_kv.borrow_mut() = kv;
    }

    /// 框架内部限频警告（使用框架专属保留槽位段，与业务槽位物理隔离）。
    pub fn warn_internal_throttled(
        &self,
        internal_slot: usize,
        scope: LogScope,
        target: &'static str,
        bot: Option<BotLogMeta>,
        msg: std::fmt::Arguments<'_>,
    ) {
        if !log::enabled(LogLevel::Warn) {
            return;
        }
        let now = self.cached_now_ns();
        if let Some(suppressed) = self
            .log_throttle
            .borrow_mut()
            .allow_internal(internal_slot, now)
        {
            let bot_meta = bot.map(|mut m| {
                m.suppressed = suppressed;
                m
            });
            log::emit_scoped(LogLevel::Warn, scope, target, bot_meta, msg);
        }
    }
}

/// 传给每个业务 Bot 协程的上下文入口。
pub struct BotCtx {
    core: Rc<CoreState>,
    bot_id: u64,
    bot_index: u32,
    total_bots: u32,
    current_stage: Cell<Option<StageSlot>>,
    diag_cell: Rc<Cell<BotDiag>>,
}

impl BotCtx {
    pub(crate) fn new(
        core: Rc<CoreState>,
        bot_id: u64,
        bot_index: u32,
        total_bots: u32,
        diag_cell: Rc<Cell<BotDiag>>,
    ) -> Self {
        let ctx = Self {
            core,
            bot_id,
            bot_index,
            total_bots,
            current_stage: Cell::new(None),
            diag_cell,
        };
        ctx.sync_diag();
        ctx
    }

    /// 同步当前 Bot 诊断上下文到持久化 `diag_cell` 与执行器 TLS（确保每次 `poll` 恢复与 panic/慢 poll 归属准确）。
    #[inline]
    pub(crate) fn sync_diag(&self) {
        let diag = BotDiag {
            bot_id: self.bot_id,
            bot_index: self.bot_index,
            stage: self.stage_name(),
        };
        self.diag_cell.set(diag);
        set_current_bot_diag(diag);
    }

    /// 全局唯一 Bot ID（含 `MIDGE_BOT_ID_START` 偏移，适合做账号名/角色 ID）。
    #[inline]
    pub fn bot_id(&self) -> u64 {
        self.bot_id
    }

    /// 当前进程内从 0 开始的连续槽位索引（用于相位错峰）。
    #[inline]
    pub fn bot_index(&self) -> u32 {
        self.bot_index
    }

    /// 当前进程配置的机器人总数。
    #[inline]
    pub fn total_bots(&self) -> u32 {
        self.total_bots
    }

    /// 当前运行实际生效的单连接溢出缓冲硬上限（字节，对应 `MIDGE_CONN_BUF_BYTES`）。
    #[inline]
    pub fn conn_buf_bytes(&self) -> usize {
        self.core.reactor.borrow().conn_buf_cap()
    }

    /// 创建以当前 `bot_id` 为确定性种子的带抖动指数退避器，供业务重连循环防惊群使用。
    #[inline]
    pub fn backoff(&self, base_ms: u64, max_ms: u64) -> JitteredBackoff {
        JitteredBackoff::new(self.bot_id, base_ms, max_ms)
    }

    /// 检查压测是否已进入收尾或停止阶段（主循环收到后应跳出并按需执行优雅下线）。
    #[inline]
    pub fn is_stopping(&self) -> bool {
        self.core.is_stopping()
    }

    /// 检查压测是否正处于优雅收尾窗口（仍允许通过 `*_draining` 接口发送下线包）。
    #[inline]
    pub fn is_draining(&self) -> bool {
        self.core.draining.get() && !self.core.force_stopping.get()
    }

    /// 获取当前 Bot 所在业务阶段名（未设置时返回 `"-"`）。
    #[inline]
    pub fn stage_name(&self) -> &'static str {
        self.current_stage
            .get()
            .map_or("-", |s| self.core.metrics.registry().stage_name(s))
    }

    /// 获取本轮缓存单调时间（纳秒，低开销）。
    #[inline]
    pub fn now_ns(&self) -> u64 {
        self.core.cached_now_ns()
    }

    /// 获取即时精确单调时间（纳秒，用于 RTT 统计）。
    #[inline]
    pub fn exact_now_ns(&self) -> u64 {
        self.core.exact_now_ns()
    }

    /// 获取本地零分配指标接口。
    #[inline]
    pub fn metrics(&self) -> &LocalMetrics {
        &self.core.metrics
    }

    /// 按白名单协议名查询静态监控槽位（建议在初始化阶段调用一次并缓存句柄）。
    #[inline]
    pub fn protocol_slot(&self, name: &str) -> Option<MetricSlot> {
        self.core.metrics.registry().find_protocol_slot(name)
    }

    /// 按业务阶段名查询静态阶段槽位。
    #[inline]
    pub fn stage_slot(&self, name: &str) -> Option<StageSlot> {
        self.core.metrics.registry().find_stage_slot(name)
    }

    /// 按名称查询核内限速器句柄（建议初始化缓存 `LimiterSlot`，避免热路径按名查找）。
    #[inline]
    pub fn limiter_slot(&self, name: &str) -> Option<LimiterSlot> {
        self.core.rate_limiters.borrow().find(name)
    }

    /// 切换当前 Bot 所属的业务阶段（同步更新阶段分布指标与日志/诊断上下文；支持 `&BotCtx` 子流程直接调用）。
    pub fn set_stage(&self, next: Option<StageSlot>) {
        let prev = self.current_stage.get();
        if prev == next {
            return;
        }
        if let Some(prev_slot) = prev {
            self.core.metrics.add_stage_bots(prev_slot, -1);
        }
        if let Some(curr) = next {
            self.core.metrics.add_stage_bots(curr, 1);
        }
        self.current_stage.set(next);
        self.sync_diag();
    }

    /// 标记当前 Bot 进入指定可观测阶段（纯监控/日志标签，不驱动业务状态转移）。
    #[inline]
    pub fn observe_stage(&self, slot: StageSlot) {
        self.set_stage(Some(slot));
    }

    /// 清除当前 Bot 的可观测阶段标记。
    #[inline]
    pub fn clear_stage(&self) {
        self.set_stage(None);
    }

    /// 绑定一个有界异步 RPC 追踪窗口（仅借用 `tracker`，不长期借用 `BotCtx`，Drop 时自动结算过期与中断项）。
    #[inline]
    pub fn track<'work, K: Eq>(
        &self,
        tracker: &'work mut crate::rpc::RpcTracker<K>,
        cfg: crate::rpc::RpcConfig,
    ) -> crate::rpc::Window<'work, K> {
        crate::rpc::Window::new(tracker, Rc::clone(&self.core), cfg)
    }

    /// 异步休眠指定时长（遇停止信号立即提前返回 `Err(MidgeError::Cancelled)`）。
    pub async fn sleep(&self, dur: Duration) -> Result<()> {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(dur.as_nanos().min(u128::from(u64::MAX)) as u64);
        sleep_until_ref(&self.core, deadline, false).await
    }

    /// 异步休眠指定毫秒数。
    pub async fn sleep_ms(&self, ms: u64) -> Result<()> {
        self.sleep(Duration::from_millis(ms)).await
    }

    /// 创建一个锚定到全局单调时钟网格的确定性错峰定时器（解耦于 `spawn_rate`，取消安全）。
    pub fn staggered_ticker(&self, interval: Duration, jitter: Duration) -> StaggeredTicker {
        StaggeredTicker {
            core: Rc::clone(&self.core),
            schedule: StaggeredSchedule::new(
                self.core.cached_now_ns(),
                self.bot_index,
                self.total_bots,
                interval,
                jitter,
            ),
        }
    }

    /// 按句柄通过 O(1) FIFO 预约从共享限速器获取许可（彻底消除万级并发竞争的 $O(N^2)$ 惊群效应）。
    pub async fn acquire_limiter_slot(&self, slot: LimiterSlot) -> Result<()> {
        if self.core.is_stopping() {
            return Err(MidgeError::Cancelled);
        }
        let now = self.core.cached_now_ns();
        let allow_at = self.core.rate_limiters.borrow_mut().reserve_slot(slot, now);
        if let Some(deadline) = allow_at
            && deadline > now
        {
            sleep_until_ref(&self.core, deadline, false).await?;
        }
        Ok(())
    }

    /// 按名称通过 O(1) FIFO 预约从共享限速器获取一次执行许可（若限速器未注册则直接放行）。
    pub async fn acquire_rate_limit(&self, limiter_name: &str) -> Result<()> {
        if self.core.is_stopping() {
            return Err(MidgeError::Cancelled);
        }
        let now = self.core.cached_now_ns();
        let allow_at = self
            .core
            .rate_limiters
            .borrow_mut()
            .reserve_by_name(limiter_name, now);
        if let Some(deadline) = allow_at
            && deadline > now
        {
            sleep_until_ref(&self.core, deadline, false).await?;
        }
        Ok(())
    }

    /// 建立非阻塞 TCP 连接（带超时控制），返回带自动释放语义的 `TcpHandle`。
    pub async fn connect_tcp(&self, addr: SocketAddr, timeout: Duration) -> Result<TcpHandle> {
        if self.core.is_stopping() {
            return Err(MidgeError::Cancelled);
        }
        let id = self
            .core
            .reactor
            .borrow_mut()
            .connect_tcp(addr, &self.core.metrics)?;
        let handle = TcpHandle {
            core: Rc::clone(&self.core),
            id,
        };
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);

        TcpConnectFuture {
            core: &self.core,
            id,
            deadline_ns: deadline,
            timer: None,
            waiter_token: 0,
        }
        .await?;
        Ok(handle)
    }

    /// 创建并连接到远端地址的非阻塞 UDP 句柄（自动匹配 IPv4 / IPv6 本地临时端口）。
    pub fn connect_udp(&self, remote: SocketAddr) -> Result<UdpHandle> {
        let bind_addr: SocketAddr = if remote.is_ipv6() {
            "[::]:0".parse().expect("valid ipv6 wildcard")
        } else {
            "0.0.0.0:0".parse().expect("valid ipv4 wildcard")
        };
        self.open_udp(bind_addr, Some(remote))
    }

    /// 创建并绑定非阻塞 UDP 连接句柄（推荐传入 `remote` 以启用内核无地址直连快速路径）。
    pub fn open_udp(
        &self,
        local_addr: SocketAddr,
        remote: Option<SocketAddr>,
    ) -> Result<UdpHandle> {
        let id = self
            .core
            .reactor
            .borrow_mut()
            .open_udp(local_addr, remote, &self.core.metrics)?;
        Ok(UdpHandle {
            core: Rc::clone(&self.core),
            id,
        })
    }

    /// 建立 HTTP/1.1 Keep-Alive 连接句柄（基于单核 `TcpHandle`，默认以 `addr` 作为 `Host` 头）。
    pub async fn connect_http(&self, addr: SocketAddr, timeout: Duration) -> Result<HttpHandle> {
        let tcp = self.connect_tcp(addr, timeout).await?;
        Ok(HttpHandle::new(tcp, addr.to_string()))
    }

    /// 建立带自定义 `Host` 请求头的 HTTP/1.1 Keep-Alive 连接句柄（适合虚拟主机 / 反向代理场景）。
    pub async fn connect_http_with_host(
        &self,
        addr: SocketAddr,
        host_header: impl Into<String>,
        timeout: Duration,
    ) -> Result<HttpHandle> {
        let tcp = self.connect_tcp(addr, timeout).await?;
        Ok(HttpHandle::new(tcp, host_header.into()))
    }

    /// 建立非阻塞 TLS 连接句柄（需启用 `tls` feature；全流程共用单一 `timeout` 截止时间）。
    #[cfg(feature = "tls")]
    pub async fn connect_tls(
        &self,
        addr: SocketAddr,
        server_name: &str,
        tls_config: &crate::runtime::tls::TlsConfig,
        timeout: Duration,
    ) -> Result<crate::runtime::tls::TlsHandle> {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        let tcp = self.connect_tcp(addr, timeout).await?;
        let cap = self.core.reactor.borrow().conn_buf_cap();
        crate::runtime::tls::TlsHandle::handshake_until(tcp, server_name, tls_config, cap, deadline)
            .await
    }

    /// 建立 HTTPS (HTTP/1.1 over TLS) Keep-Alive 连接句柄（需启用 `tls` feature）。
    #[cfg(feature = "tls")]
    pub async fn connect_https(
        &self,
        addr: SocketAddr,
        server_name: &str,
        tls_config: &crate::runtime::tls::TlsConfig,
        timeout: Duration,
    ) -> Result<HttpHandle> {
        let default_host = format_default_host_header(server_name, addr.port(), 443);
        let tls = self
            .connect_tls(addr, server_name, tls_config, timeout)
            .await?;
        Ok(HttpHandle::from_tls(tls, default_host))
    }

    /// 建立 RFC 6455 明文 WebSocket (`ws://`) 长连接句柄（需启用 `ws` feature）。
    #[cfg(feature = "ws")]
    pub async fn connect_ws(
        &self,
        addr: SocketAddr,
        host_header: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<crate::runtime::ws::WsHandle> {
        crate::runtime::ws::WsHandle::validate_handshake_args(
            host_header,
            path,
            extra_headers,
            false,
        )?;
        let tcp = self.connect_tcp(addr, timeout).await?;
        crate::runtime::ws::WsHandle::connect_plain(tcp, host_header, path, extra_headers, timeout)
            .await
    }

    /// 建立加密 WebSocket (`wss://`) 长连接句柄（需同时启用 `ws` 与 `tls` feature）。
    #[cfg(all(feature = "ws", feature = "tls"))]
    pub async fn connect_wss(
        &self,
        addr: SocketAddr,
        server_name: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        tls_config: &crate::runtime::tls::TlsConfig,
        timeout: Duration,
    ) -> Result<crate::runtime::ws::WsHandle> {
        let mut host_header = format_default_host_header(server_name, addr.port(), 443);
        // 若调用方传入合法 https:// absolute-form 且 authority 与 server_name + addr.port() 等价
        // （含大小写差异或默认端口 `:443` 显式写法），生成与请求目标逐字一致的 `Host`，符合 RFC 6455 §4.1 / RFC 9112 §3.2。
        if let Some(abs_hp) = crate::runtime::http::extract_absolute_uri_host_port(path)
            && !abs_hp.is_empty()
            && (abs_hp.eq_ignore_ascii_case(&host_header)
                || (addr.port() == 443
                    && abs_hp.eq_ignore_ascii_case(&format!("{host_header}:443"))))
        {
            host_header = abs_hp.to_string();
        }
        crate::runtime::ws::WsHandle::validate_handshake_args(
            &host_header,
            path,
            extra_headers,
            true,
        )?;
        let tls = self
            .connect_tls(addr, server_name, tls_config, timeout)
            .await?;
        crate::runtime::ws::WsHandle::connect_tls(tls, &host_header, path, extra_headers, timeout)
            .await
    }

    #[inline]
    fn bot_log_meta(&self, suppressed: u64) -> BotLogMeta {
        BotLogMeta {
            bot_id: self.bot_id,
            bot_index: self.bot_index,
            stage: self.stage_name(),
            suppressed,
        }
    }

    /// 输出机器人业务 `INFO` 日志（自动附带 `scope=bot`、`bot_id`、`bot_index`、`stage`，禁用于高频热循环）。
    #[inline]
    pub fn log_info(&self, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if log::enabled(LogLevel::Info) {
            log::emit_scoped(
                LogLevel::Info,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(0)),
                msg,
            );
        }
    }

    /// 输出机器人业务 `DEBUG` 日志（仅限小规模联调，自动附带机器人元数据）。
    #[inline]
    pub fn log_debug(&self, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if log::enabled(LogLevel::Debug) {
            log::emit_scoped(
                LogLevel::Debug,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(0)),
                msg,
            );
        }
    }

    /// 输出机器人业务 `WARN` 日志（自动附带机器人元数据；高频错误请使用 [`Self::warn_throttled`]）。
    #[inline]
    pub fn log_warn(&self, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if log::enabled(LogLevel::Warn) {
            log::emit_scoped(
                LogLevel::Warn,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(0)),
                msg,
            );
        }
    }

    /// 输出机器人业务 `ERROR` 日志（自动附带机器人元数据；高频错误请使用 [`Self::error_throttled`]）。
    #[inline]
    pub fn log_error(&self, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if log::enabled(LogLevel::Error) {
            log::emit_scoped(
                LogLevel::Error,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(0)),
                msg,
            );
        }
    }

    /// 按业务槽位限频打印机器人 `WARN` 日志（自动附带 `scope=bot`、`bot_id`、`stage` 与 `suppressed`，与框架槽位隔离）。
    pub fn warn_throttled(&self, slot: usize, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if !log::enabled(LogLevel::Warn) {
            return;
        }
        let now = self.core.cached_now_ns();
        if let Some(suppressed) = self.core.log_throttle.borrow_mut().allow_user(slot, now) {
            log::emit_scoped(
                LogLevel::Warn,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(suppressed)),
                msg,
            );
        }
    }

    /// 按业务槽位限频打印机器人 `ERROR` 日志（自动附带机器人元数据与抑制条数）。
    pub fn error_throttled(&self, slot: usize, target: &'static str, msg: std::fmt::Arguments<'_>) {
        if !log::enabled(LogLevel::Error) {
            return;
        }
        let now = self.core.cached_now_ns();
        if let Some(suppressed) = self.core.log_throttle.borrow_mut().allow_user(slot, now) {
            log::emit_scoped(
                LogLevel::Error,
                LogScope::Bot,
                target,
                Some(self.bot_log_meta(suppressed)),
                msg,
            );
        }
    }

    /// 通过本进程共享的单条非阻塞集群总线向外广播跨进程业务事件（例如跨进程匹配组队传递房号）。
    #[cfg(feature = "cluster-bus")]
    pub fn cluster_publish(
        &self,
        topic: impl Into<String>,
        target_role: impl Into<String>,
        body: Vec<u8>,
    ) -> Result<()> {
        let topic = topic.into();
        let target_role = target_role.into();
        // 快速粗检明显超 1 MiB 载荷；编码封包后的精确帧长由总线 publish() 校验。
        let raw_len = topic
            .len()
            .saturating_add(target_role.len())
            .saturating_add(body.len());
        if raw_len > crate::cluster::MAX_CLUSTER_FRAME_BYTES {
            return Err(MidgeError::BufOverflow {
                max_cap: crate::cluster::MAX_CLUSTER_FRAME_BYTES,
                attempted: raw_len,
            });
        }
        let mut q = self.core.cluster_outbox.borrow_mut();
        if q.len() >= 256 {
            return Err(MidgeError::TableFull { capacity: 256 });
        }
        q.push_back(crate::cluster::ClusterBroadcast {
            topic,
            target_role,
            body,
        });
        Ok(())
    }

    /// 抢占式消费一条指定 `topic` 的跨集群事件（工作队列语义：单进程内仅 1 个 Bot 拿到该事件，
    /// 适合跨进程房号/匹配票据领取；若需同进程所有 Bot 都能观察广播，请使用 [`Self::cluster_poll_broadcast`]）。
    #[cfg(feature = "cluster-bus")]
    pub fn cluster_poll_event(&self, topic: &str) -> Option<crate::cluster::ClusterBroadcast> {
        let mut q = self.core.cluster_inbox.borrow_mut();
        if topic.is_empty() {
            return q.pop_front();
        }
        let pos = q.iter().position(|e| e.topic == topic)?;
        q.remove(pos)
    }

    /// 广播扇出式读取下一条指定 `topic` 的跨集群事件（每个 Bot 自持 `cursor: u64` 从 0 开始递增，
    /// 互不抢占，适合全员通知、动态配置推送等广播语义）。
    #[cfg(feature = "cluster-bus")]
    pub fn cluster_poll_broadcast(
        &self,
        cursor: &mut u64,
        topic: &str,
    ) -> Option<crate::cluster::ClusterBroadcast> {
        let log_q = self.core.cluster_broadcast_log.borrow();
        for (seq, ev) in log_q.iter() {
            if *seq > *cursor && (topic.is_empty() || ev.topic == topic) {
                *cursor = *seq;
                return Some(ev.clone());
            }
        }
        None
    }

    /// 读取注册到中央协调服务时下发的共享 KV 配置项（无协调服务或键不存在返回 `None`）。
    #[cfg(feature = "cluster-bus")]
    pub fn cluster_shared_kv(&self, key: &str) -> Option<String> {
        self.core.cluster_shared_kv.borrow().get(key).cloned()
    }
}

impl Drop for BotCtx {
    fn drop(&mut self) {
        if let Some(stage) = self.current_stage.take() {
            self.core.metrics.add_stage_bots(stage, -1);
        }
    }
}

/// 消除周期性发包相位波动的异步错峰节拍器（取消安全，在 `select!` 中被取消不会跳过该拍）。
pub struct StaggeredTicker {
    core: Rc<CoreState>,
    schedule: StaggeredSchedule,
}

impl StaggeredTicker {
    /// 等待下一个抗漂移、全局网格错峰对齐的发包节拍。
    pub async fn tick(&mut self) -> Result<()> {
        let now = self.core.cached_now_ns();
        let deadline = self.schedule.peek_deadline_ns(now);
        sleep_until_ref(&self.core, deadline, false).await?;
        self.schedule.commit_tick();
        Ok(())
    }
}

/// RAII 归还守卫：确保即使业务编码闭包 panic 也能把全局共享写缓冲（或重入池块）安全归还给 Reactor。
struct SharedWriteBufGuard<'a> {
    core: &'a CoreState,
    buf: Option<ReusableBuf>,
    from_shared: bool,
}

impl<'a> SharedWriteBufGuard<'a> {
    fn take(core: &'a CoreState) -> Self {
        let (buf, from_shared) = core
            .reactor
            .borrow_mut()
            .take_shared_write_buf(&core.metrics);
        Self {
            core,
            buf: Some(buf),
            from_shared,
        }
    }

    #[inline]
    fn as_mut(&mut self) -> &mut ReusableBuf {
        self.buf.as_mut().expect("shared write buf present")
    }

    /// 取出已编码缓冲交由单次 `reactor.borrow_mut()` 合并提交与归还（成功后 `Drop` 变为空操作）。
    #[inline]
    fn into_parts(mut self) -> (ReusableBuf, bool) {
        let buf = self.buf.take().expect("shared write buf present");
        (buf, self.from_shared)
    }
}

impl Drop for SharedWriteBufGuard<'_> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.core.reactor.borrow_mut().restore_shared_write_buf(
                buf,
                self.from_shared,
                &self.core.metrics,
            );
        }
    }
}

/// RAII 归还守卫：确保即使业务拆包闭包 panic 也能安全归还租借的读缓冲。
struct TcpReadBufGuard<'a> {
    core: &'a CoreState,
    id: RawConnId,
    buf: Option<ReusableBuf>,
    from_shared: bool,
    extra_skip: usize,
}

impl<'a> TcpReadBufGuard<'a> {
    fn new(core: &'a CoreState, id: RawConnId, buf: ReusableBuf, from_shared: bool) -> Self {
        Self {
            core,
            id,
            buf: Some(buf),
            from_shared,
            extra_skip: 0,
        }
    }

    #[inline]
    fn buf_mut(&mut self) -> &mut ReusableBuf {
        self.buf.as_mut().expect("tcp read buf present")
    }
}

impl Drop for TcpReadBufGuard<'_> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.core.reactor.borrow_mut().finish_tcp_read(
                self.id,
                buf,
                self.from_shared,
                self.extra_skip,
                &self.core.metrics,
            );
        }
    }
}

/// RAII 归还守卫：UDP 共享读缓冲（或重入降级池块）归还保护。
struct UdpReadBufGuard<'a> {
    core: &'a CoreState,
    buf: Option<ReusableBuf>,
    from_shared: bool,
}

impl<'a> UdpReadBufGuard<'a> {
    fn new(core: &'a CoreState, buf: ReusableBuf, from_shared: bool) -> Self {
        Self {
            core,
            buf: Some(buf),
            from_shared,
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        self.buf.as_ref().expect("udp read buf present").as_slice()
    }
}

impl Drop for UdpReadBufGuard<'_> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.core.reactor.borrow_mut().restore_shared_read_buf(
                buf,
                self.from_shared,
                &self.core.metrics,
            );
        }
    }
}

/// 持有 TCP 连接的资源句柄（`gnet` 风格共享热缓冲 + Drop 自动回收，空闲连接 0 字节缓冲占用）。
pub struct TcpHandle {
    core: Rc<CoreState>,
    id: RawConnId,
}

impl TcpHandle {
    /// 通过闭包把待发送字节编码到全局共享热写缓冲并直接尝试写入内核（零 `BufPool` 借用快路径，
    /// 精准记录单连接 wire 发送时间戳；闭包执行期间不持 `RefCell` 借用，完全支持重入读取连接状态；
    /// 闭包返回错误时自动原子丢弃，绝不污染 TCP 帧边界）。
    #[inline]
    pub fn send_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.send_with_mode(writer, true, true)
    }

    /// 高速发送变体：复用本轮循环缓存时间戳（零 `clock_gettime` 系统调用），适合心跳与无回包单向协议。
    #[inline]
    pub fn send_fast_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.send_with_mode(writer, true, false)
    }

    /// 显式入队批处理发送（供需要把多次小发包合进同一轮 flush 的场景使用）。
    #[inline]
    pub fn send_batched_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.send_with_mode(writer, false, false)
    }

    fn send_with_mode<F>(&self, writer: F, immediate_write: bool, exact_ts: bool) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        let mut guard = SharedWriteBufGuard::take(&self.core);
        writer(guard.as_mut())?;
        let now_ns = if exact_ts {
            self.core.exact_now_ns()
        } else {
            self.core.cached_now_ns()
        };
        let (buf, from_shared) = guard.into_parts();
        self.core.reactor.borrow_mut().submit_tcp_write_and_restore(
            self.id,
            buf,
            from_shared,
            now_ns,
            immediate_write,
            &self.core.metrics,
        )
    }

    /// 带停机与实时截止时间复核的编码发送：在编码/掩码完成后、真正向内核或写缓冲提交字节前的最后一刻
    /// 复核停机状态与 `exact_now_ns() >= deadline_ns`，若已逾期则原子丢弃编码缓冲（0 字节提交）返回 `Timeout`。
    pub(crate) fn send_with_deadline<F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        writer: F,
    ) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        if self.is_stopping_for(allow_during_drain) {
            return Err(MidgeError::Cancelled);
        }
        if self.core.cached_now_ns() >= deadline_ns {
            return Err(MidgeError::Timeout);
        }
        let mut guard = SharedWriteBufGuard::take(&self.core);
        writer(guard.as_mut())?;
        if self.is_stopping_for(allow_during_drain) {
            return Err(MidgeError::Cancelled);
        }
        if self.core.cached_now_ns() >= deadline_ns {
            return Err(MidgeError::Timeout);
        }
        let now_ns = self.core.exact_now_ns();
        let (buf, from_shared) = guard.into_parts();
        self.core.reactor.borrow_mut().submit_tcp_write_and_restore(
            self.id,
            buf,
            from_shared,
            now_ns,
            true,
            &self.core.metrics,
        )
    }

    /// 直接发送已有字节切片。
    #[inline]
    pub fn send_bytes(&self, data: &[u8]) -> Result<usize> {
        let now_ns = self.core.exact_now_ns();
        self.core.reactor.borrow_mut().submit_tcp_write(
            self.id,
            data,
            now_ns,
            true,
            &self.core.metrics,
        )
    }

    /// 显式立即冲刷待发写缓冲到内核；返回 `Ok(true)` 表示已全部刷空，`Ok(false)` 表示遇 `WouldBlock` 仍有残余。
    #[inline]
    pub fn flush_now(&self) -> Result<bool> {
        let now = self.core.exact_now_ns();
        let (done, ext_waker) =
            self.core
                .reactor
                .borrow_mut()
                .flush_one(self.id, now, &self.core.metrics)?;
        if let Some(w) = ext_waker {
            w.wake();
        }
        Ok(done)
    }

    /// 按单轮字节配额非阻塞冲刷 TCP 写缓冲，返回 `(是否全部刷空, 本次写出字节数)`。
    #[cfg(any(feature = "tls", feature = "ws"))]
    pub(crate) fn flush_now_capped(&self, max_bytes: usize) -> Result<(bool, usize)> {
        let now = self.core.exact_now_ns();
        let (done, written, ext_waker) = self.core.reactor.borrow_mut().flush_one_capped(
            self.id,
            max_bytes,
            now,
            &self.core.metrics,
        )?;
        if let Some(w) = ext_waker {
            w.wake();
        }
        Ok((done, written))
    }

    /// 异步等待写缓冲全部冲刷到内核（用于处理大包或弱网写背压）。
    pub async fn flush_all(&self, timeout: Duration) -> Result<()> {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.wait_writable_until(0, deadline, false).await
    }

    /// 优雅收尾期专用：在 `Draining` 窗口内仍允许把优雅下线包完整刷入内核（仅超时或强停取消）。
    pub async fn flush_all_draining(&self, timeout: Duration) -> Result<()> {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.wait_writable_until(0, deadline, true).await
    }

    /// 内部使用：等待 `Open` 态连接至少具备 `min_free_bytes` 可写空间（`0` 表示全部刷空），自动遵守执行器级 `coop` 字节配额。
    pub(crate) async fn wait_writable_until(
        &self,
        min_free_bytes: usize,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<()> {
        TcpWritableFuture {
            core: &self.core,
            id: self.id,
            min_free_bytes,
            deadline_ns,
            allow_during_drain,
            timer: None,
            waiter_token: 0,
            yielded_for_budget: false,
        }
        .await
    }

    /// 检查本地读溢出缓冲中是否残余未消费的应用字节。
    #[cfg(feature = "tls")]
    #[inline]
    pub(crate) fn has_buffered_read_bytes(&self) -> bool {
        self.core.reactor.borrow().has_buffered_read_bytes(self.id)
    }

    /// 检查内核是否曾报告该 TCP 连接可读（零 syscall）。
    #[cfg(feature = "tls")]
    #[inline]
    pub(crate) fn has_readable(&self) -> bool {
        self.core.reactor.borrow().tcp_has_readable(self.id)
    }

    /// 零 syscall 快检连接本地是否存在残余读缓冲、对端关闭或套接字错误（供 HTTP 响应结束复核复用性）。
    #[inline]
    pub(crate) fn has_buffered_or_closed(&self) -> bool {
        self.core
            .reactor
            .borrow()
            .tcp_has_buffered_or_closed(self.id)
    }

    /// 非阻塞探测连接是否存在残余缓冲字节、对端关闭/报错或内核套接字未请求字节（仅在 `FLAG_READABLE` 为真时执行 `MSG_PEEK`），
    /// 供 HTTP/1.1 复用前禁止复用含多余字节或异常响应的连接。
    #[inline]
    pub(crate) fn has_unexpected_inbound(&self) -> bool {
        self.core
            .reactor
            .borrow_mut()
            .tcp_has_unexpected_inbound(self.id)
    }

    /// 仅对已滞留在本地 `read_buf` 的字节执行一次非阻塞回调消费（不触发内核 `read()`）。
    #[cfg(feature = "tls")]
    pub(crate) fn consume_buffered_read_bytes<F>(&self, consumer: F) -> Result<()>
    where
        F: FnMut(&[u8]) -> Result<usize>,
    {
        self.core.reactor.borrow_mut().consume_buffered_read_bytes(
            self.id,
            &self.core.metrics,
            consumer,
        )
    }

    /// 非阻塞直接从内核 TCP 套接字读出一小段字节到栈缓冲（遇 `WouldBlock` 返回 `Ok(0)`）。
    #[cfg(feature = "tls")]
    pub(crate) fn try_read_nonblocking(&self, dst: &mut [u8]) -> Result<usize> {
        self.core
            .reactor
            .borrow_mut()
            .try_read_tcp_nonblocking(self.id, dst, &self.core.metrics)
    }

    /// 获取最近一次实际写入内核的 wire 级时间戳（纳秒）。
    #[inline]
    pub fn last_wire_send_ns(&self) -> u64 {
        self.core.reactor.borrow().last_wire_send_ns(self.id)
    }

    /// 获取最近一次内核报告数据到达的 wire 级时间戳（纳秒）。
    #[inline]
    pub fn last_wire_recv_ns(&self) -> u64 {
        self.core.reactor.borrow().last_wire_recv_ns(self.id)
    }

    /// 检查底层写缓冲中是否仍有尚未刷入内核的待发字节。
    #[inline]
    pub fn has_pending_write(&self) -> bool {
        self.core.reactor.borrow().has_pending_write(self.id)
    }

    /// 返回本连接配置的单连接溢出缓冲上限字节数。
    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn conn_buf_cap(&self) -> usize {
        self.core.reactor.borrow().conn_buf_cap()
    }

    /// 返回本连接当前写缓冲剩余可写入字节数。
    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn write_buf_free_bytes(&self) -> usize {
        self.core.reactor.borrow().write_buf_free_bytes(self.id)
    }

    /// 获取最近一次实际从内核读出正数字节的时刻（纳秒），用于全双工读活跃续期判定。
    #[inline]
    pub fn last_rx_progress_ns(&self) -> u64 {
        self.core.reactor.borrow().last_rx_progress_ns(self.id)
    }

    /// 单次借用直接计算最近一次有效 wire 级往返耗时（适用于顺序请求-响应协议；全双工请用 `BoundedTtlMap` 按 seq 关联）。
    #[inline]
    pub fn last_wire_rtt_ns(&self) -> Option<u64> {
        self.core.reactor.borrow().last_wire_rtt_ns(self.id)
    }

    #[inline]
    pub(crate) fn is_stopping_for(&self, allow_during_drain: bool) -> bool {
        if allow_during_drain {
            self.core.is_force_stopping()
        } else {
            self.core.is_stopping()
        }
    }

    /// 读取当前事件循环缓存时间（纳秒，0 系统调用）。
    #[inline]
    pub(crate) fn cached_now_ns(&self) -> u64 {
        self.core.cached_now_ns()
    }

    /// 精确读取底层单调时钟（供低频精确打点使用）。
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn exact_now_ns(&self) -> u64 {
        self.core.exact_now_ns()
    }

    #[cfg(any(feature = "ws", feature = "tls"))]
    #[inline]
    pub(crate) fn sleep_until(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> SleepUntilRefFuture<'_> {
        sleep_until_ref(&self.core, deadline_ns, allow_during_drain)
    }

    /// 记录一次协议层零拷贝跳包（供 TLS 封装层同步指标）。
    #[cfg(feature = "tls")]
    #[inline]
    pub(crate) fn record_rx_skipped(&self) {
        self.core.metrics.record_rx_skipped();
    }

    /// 零拷贝流式拆包接收（完整支持 `ParseDecision::Skip` 与超大包 `SkipStreaming` 零分配跳过）。
    pub async fn recv_decide_with<T, F>(&self, timeout: Duration, parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.recv_decide_until(deadline, false, parser).await
    }

    /// 优雅收尾期专用拆包接收（在 `Draining` 窗口内仍允许等待优雅下线回包，仅超时或二次强停取消）。
    pub async fn recv_decide_draining<T, F>(&self, timeout: Duration, parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.recv_decide_until(deadline, true, parser).await
    }

    /// 兼容简化版流式拆包接收（返回 `Ok(None)` 等半包，`Ok(Some((consumed, value)))` 产出完整帧）。
    pub async fn recv_parse_with<T, F>(&self, timeout: Duration, mut parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<Option<(usize, T)>>,
    {
        self.recv_decide_with(timeout, |slice| match parser(slice)? {
            Some((consumed, value)) => Ok(ParseDecision::Emit(consumed, value)),
            None => Ok(ParseDecision::Incomplete),
        })
        .await
    }

    /// 按统一绝对截止时间 `deadline_ns` 执行流式拆包接收（严格校验 `ParseDecision` 边界并统一遵守执行器级 `coop` 预算）。
    pub(crate) async fn recv_decide_until<T, F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        mut parser: F,
    ) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let mut force_read = false;
        loop {
            if self.is_stopping_for(allow_during_drain) {
                return Err(MidgeError::Cancelled);
            }
            if self.core.cached_now_ns() >= deadline_ns {
                return Err(MidgeError::Timeout);
            }
            if crate::runtime::coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let before_budget = crate::runtime::coop::bytes_remaining();
            let mut skip_bytes_budget = before_budget;
            let prep_res = self.core.reactor.borrow_mut().prepare_tcp_read(
                self.id,
                force_read,
                &mut skip_bytes_budget,
                &self.core.clock,
                &self.core.metrics,
            );
            let drained_in_prep = before_budget.saturating_sub(skip_bytes_budget);
            if drained_in_prep > 0 {
                crate::runtime::coop::consume_bytes(drained_in_prep);
            }
            let prep = prep_res?;

            match prep {
                TcpReadPrep::Ready { buf, from_shared } => {
                    force_read = false;
                    let mut guard = TcpReadBufGuard::new(&self.core, self.id, buf, from_shared);
                    let mut yield_for_budget = false;
                    loop {
                        let avail = guard.buf_mut().len();
                        if avail == 0 {
                            break;
                        }
                        match parser(guard.buf_mut().as_slice())? {
                            ParseDecision::Emit(consumed, value) => {
                                if consumed == 0 || consumed > avail {
                                    return Err(MidgeError::protocol_static(
                                        "ParseDecision::Emit 消费字节数必须满足 0 < n <= slice.len()",
                                    ));
                                }
                                guard.buf_mut().consume(consumed);
                                crate::runtime::coop::consume_ops(1);
                                drop(guard);
                                return Ok(value);
                            }
                            ParseDecision::Skip(consumed) => {
                                if consumed == 0 {
                                    return Err(MidgeError::protocol_static(
                                        "ParseDecision::Skip 跳过字节数不能为 0",
                                    ));
                                }
                                if consumed > avail {
                                    return Err(MidgeError::protocol_static(
                                        "ParseDecision::Skip 超过当前可读字节，半包请返回 Incomplete 或改用 SkipStreaming",
                                    ));
                                }
                                let rem_skip = crate::runtime::coop::bytes_remaining();
                                let take_now = consumed.min(rem_skip);
                                guard.buf_mut().consume(take_now);
                                crate::runtime::coop::consume(1, take_now);
                                let left = consumed - take_now;
                                if left == 0 {
                                    self.core.metrics.record_rx_skipped();
                                    if crate::runtime::coop::is_exhausted() {
                                        yield_for_budget = true;
                                        break;
                                    }
                                    continue;
                                }
                                guard.extra_skip = left;
                                yield_for_budget = true;
                                break;
                            }
                            ParseDecision::SkipStreaming {
                                header_bytes,
                                remaining_body_bytes,
                            } => {
                                if header_bytes > avail {
                                    return Err(MidgeError::protocol_static(
                                        "ParseDecision::SkipStreaming 的 header_bytes 超过当前可读字节",
                                    ));
                                }
                                if header_bytes == 0 && remaining_body_bytes == 0 {
                                    return Err(MidgeError::protocol_static(
                                        "ParseDecision::SkipStreaming 总跳过字节数不能为 0",
                                    ));
                                }
                                let rem_skip = crate::runtime::coop::bytes_remaining();
                                let take_hdr = header_bytes.min(rem_skip);
                                guard.buf_mut().consume(take_hdr);
                                let rem_hdr = header_bytes - take_hdr;
                                let rem_after_hdr = rem_skip - take_hdr;
                                let take_body = if rem_hdr == 0 {
                                    guard
                                        .buf_mut()
                                        .len()
                                        .min(remaining_body_bytes)
                                        .min(rem_after_hdr)
                                } else {
                                    0
                                };
                                guard.buf_mut().consume(take_body);
                                let skipped_here = take_hdr.saturating_add(take_body);
                                crate::runtime::coop::consume(1, skipped_here);
                                let left = rem_hdr.saturating_add(remaining_body_bytes - take_body);
                                if left == 0 {
                                    self.core.metrics.record_rx_skipped();
                                    if crate::runtime::coop::is_exhausted() {
                                        yield_for_budget = true;
                                        break;
                                    }
                                    continue;
                                }
                                guard.extra_skip = left;
                                if crate::runtime::coop::is_exhausted() {
                                    yield_for_budget = true;
                                }
                                break;
                            }
                            ParseDecision::Incomplete => {
                                let max_cap = self.core.reactor.borrow().conn_buf_cap();
                                if avail >= max_cap {
                                    return Err(MidgeError::BufOverflow {
                                        max_cap,
                                        attempted: max_cap + 1,
                                    });
                                }
                                force_read = true;
                                crate::runtime::coop::consume_ops(1);
                                if crate::runtime::coop::is_exhausted() {
                                    yield_for_budget = true;
                                }
                                break;
                            }
                        }
                    }
                    drop(guard);

                    if yield_for_budget {
                        yield_once().await;
                        continue;
                    }

                    if self.core.reactor.borrow().tcp_has_readable(self.id) {
                        continue;
                    }
                }
                TcpReadPrep::Yield => {
                    yield_once().await;
                }
                TcpReadPrep::NeedMore => {
                    force_read = true;
                    ConnReadableFuture {
                        core: &self.core,
                        id: self.id,
                        deadline_ns,
                        allow_during_drain,
                        timer: None,
                        waiter_token: 0,
                    }
                    .await?;
                }
            }
        }
    }

    /// 非阻塞消费读缓冲中已有的完整数据（例如顺手清理服务端主动推送），零阻塞；
    /// 若已有半包返回 0 消费且 socket 已可读，自动补读一次内核字节以完成半包。
    pub fn try_drain_buffered<F>(&self, mut parser: F) -> Result<usize>
    where
        F: FnMut(&[u8]) -> Result<usize>,
    {
        let mut force_read = false;
        let mut skip_budget = crate::runtime::reactor::MAX_SKIP_BYTES_PER_POLL;
        for _ in 0..2 {
            let prep = self.core.reactor.borrow_mut().prepare_tcp_read(
                self.id,
                force_read,
                &mut skip_budget,
                &self.core.clock,
                &self.core.metrics,
            )?;
            match prep {
                TcpReadPrep::Ready { buf, from_shared } => {
                    let mut guard = TcpReadBufGuard::new(&self.core, self.id, buf, from_shared);
                    let avail = guard.buf_mut().len();
                    let consumed = parser(guard.buf_mut().as_slice())?;
                    if consumed > avail {
                        return Err(MidgeError::protocol_static(
                            "try_drain_buffered 消费字节数超过当前可读长度",
                        ));
                    }
                    guard.buf_mut().consume(consumed);
                    drop(guard);
                    if consumed > 0
                        || force_read
                        || !self.core.reactor.borrow().tcp_has_readable(self.id)
                    {
                        return Ok(consumed);
                    }
                    force_read = true;
                }
                TcpReadPrep::NeedMore | TcpReadPrep::Yield => return Ok(0),
            }
        }
        Ok(0)
    }
}

impl Drop for TcpHandle {
    fn drop(&mut self) {
        let (r_ext, w_ext) = self
            .core
            .reactor
            .borrow_mut()
            .close(self.id, &self.core.metrics);
        if let Some(w) = r_ext {
            w.wake();
        }
        if let Some(w) = w_ext {
            w.wake();
        }
    }
}

/// 持有 UDP 连接的资源句柄（保持数据报边界、全尺寸零截断接收、支持直发与 `sendmmsg` 批处理）。
pub struct UdpHandle {
    core: Rc<CoreState>,
    id: RawConnId,
}

impl UdpHandle {
    /// 通过闭包编码一个 UDP 数据报并立即发出（零 `BufPool` 借用快路径，精准记录单包发送时间戳；
    /// 闭包执行期间不持 `RefCell` 借用，完全支持重入）。
    #[inline]
    pub fn send_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.send_with_mode(writer, true)
    }

    /// 显式入队批处理发送一个 UDP 数据报（在 Linux 上由同轮 `sendmmsg` 合并系统调用发出）。
    #[inline]
    pub fn send_batched_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.send_with_mode(writer, false)
    }

    fn send_with_mode<F>(&self, writer: F, immediate_send: bool) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        let mut guard = SharedWriteBufGuard::take(&self.core);
        writer(guard.as_mut())?;
        let now_ns = self.core.exact_now_ns();
        let (buf, from_shared) = guard.into_parts();
        self.core
            .reactor
            .borrow_mut()
            .submit_udp_datagram_and_restore(
                self.id,
                buf,
                from_shared,
                now_ns,
                immediate_send,
                &self.core.metrics,
            )
    }

    /// 直接发送一个字节切片作为完整 UDP 数据报。
    #[inline]
    pub fn send_bytes(&self, data: &[u8]) -> Result<usize> {
        let now_ns = self.core.exact_now_ns();
        self.core.reactor.borrow_mut().submit_udp_datagram(
            self.id,
            data,
            now_ns,
            true,
            &self.core.metrics,
        )
    }

    /// 显式立即冲刷待发 UDP 数据报；返回 `Ok(true)` 表示已全部发出，`Ok(false)` 表示遇 `WouldBlock`。
    #[inline]
    pub fn flush_now(&self) -> Result<bool> {
        let now = self.core.exact_now_ns();
        let (done, ext_waker) =
            self.core
                .reactor
                .borrow_mut()
                .flush_one(self.id, now, &self.core.metrics)?;
        if let Some(w) = ext_waker {
            w.wake();
        }
        Ok(done)
    }

    /// 获取最近一次 UDP 实际发送时间戳（纳秒）。
    #[inline]
    pub fn last_wire_send_ns(&self) -> u64 {
        self.core.reactor.borrow().last_wire_send_ns(self.id)
    }

    /// 获取最近一次 UDP 实际收到数据报的时间戳（纳秒）。
    #[inline]
    pub fn last_wire_recv_ns(&self) -> u64 {
        self.core.reactor.borrow().last_wire_recv_ns(self.id)
    }

    /// 零拷贝接收一个完整 UDP 数据报并交给闭包原地处理（绝不静默截断，支持重入读取时间戳）。
    pub async fn recv_datagram_with<T, F>(&self, timeout: Duration, mut handler: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<T>,
    {
        let deadline = self
            .core
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);

        loop {
            if self.core.is_stopping() {
                return Err(MidgeError::Cancelled);
            }
            if self.core.cached_now_ns() >= deadline {
                return Err(MidgeError::Timeout);
            }
            if crate::runtime::coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            let got = self.core.reactor.borrow_mut().prepare_udp_datagram(
                self.id,
                &self.core.clock,
                &self.core.metrics,
            )?;
            if let Some((buf, from_shared)) = got {
                let guard = UdpReadBufGuard::new(&self.core, buf, from_shared);
                crate::runtime::coop::consume(1, guard.as_slice().len());
                return handler(guard.as_slice());
            }
            ConnReadableFuture {
                core: &self.core,
                id: self.id,
                deadline_ns: deadline,
                allow_during_drain: false,
                timer: None,
                waiter_token: 0,
            }
            .await?;
        }
    }
}

impl Drop for UdpHandle {
    fn drop(&mut self) {
        let (r_ext, w_ext) = self
            .core
            .reactor
            .borrow_mut()
            .close(self.id, &self.core.metrics);
        if let Some(w) = r_ext {
            w.wake();
        }
        if let Some(w) = w_ext {
            w.wake();
        }
    }
}

/// 绑定了当前 Waker 身份的定时器注册记录（遵守 Rust `Future::poll` 契约：父 Waker 变化时自动换绑）。
struct RegisteredTimer {
    handle: TimerHandle,
    native_task_id: u64,
    ext_waker: Option<Waker>,
}

#[inline]
fn arm_or_update_timer(
    slot: &mut Option<RegisteredTimer>,
    core: &CoreState,
    deadline_ns: u64,
    waker: &Waker,
) {
    if deadline_ns == u64::MAX {
        cancel_registered_timer(slot, core);
        return;
    }
    let cur_native = extract_native_task_id(waker);
    if let Some(existing) = slot.as_ref() {
        let same_waker = match cur_native {
            Some(tid) => existing.native_task_id == tid,
            None => existing
                .ext_waker
                .as_ref()
                .is_some_and(|prev| prev.will_wake(waker)),
        };
        if same_waker {
            return;
        }
        core.wheel.borrow_mut().cancel(existing.handle);
    }

    let mut wheel = core.wheel.borrow_mut();
    let reg = if let Some(tid) = cur_native {
        let handle = wheel.schedule(deadline_ns, tid);
        RegisteredTimer {
            handle,
            native_task_id: tid,
            ext_waker: None,
        }
    } else {
        let handle = wheel.schedule_waker(deadline_ns, waker.clone());
        RegisteredTimer {
            handle,
            native_task_id: 0,
            ext_waker: Some(waker.clone()),
        }
    };
    *slot = Some(reg);
}

#[inline]
fn cancel_registered_timer(slot: &mut Option<RegisteredTimer>, core: &CoreState) {
    if let Some(reg) = slot.take() {
        core.wheel.borrow_mut().cancel(reg.handle);
    }
}

/// 按 RFC 9110/3986 格式化默认 HTTP/WS `Host` 头（IPv6 自动加方括号，非默认端口附带 `:port`）。
#[cfg(feature = "tls")]
fn format_default_host_header(server_name: &str, port: u16, default_port: u16) -> String {
    let base = if server_name.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{server_name}]")
    } else {
        server_name.to_string()
    };
    if port != default_port {
        format!("{base}:{port}")
    } else {
        base
    }
}

/// 挂起至指定单调时间戳（纳秒）的借用式 Future（零 `Rc::clone` 开销，Drop 自动取消时间轮条目）。
#[inline]
pub(crate) fn sleep_until_ref(
    core: &CoreState,
    deadline_ns: u64,
    allow_during_drain: bool,
) -> SleepUntilRefFuture<'_> {
    SleepUntilRefFuture {
        core,
        deadline_ns,
        allow_during_drain,
        watch_spawn_gen: None,
        timer: None,
    }
}

/// 专用于平滑拉起等待：一旦 `ResumeSpawn` 递增代数或进入暂停态，立刻注销旧定时器并返回以便统一重预约。
#[inline]
pub(crate) fn sleep_until_spawn_gen(
    core: &CoreState,
    deadline_ns: u64,
    expected_gen: u64,
    wake_on_pause: bool,
) -> SleepUntilRefFuture<'_> {
    SleepUntilRefFuture {
        core,
        deadline_ns,
        allow_during_drain: false,
        watch_spawn_gen: Some((expected_gen, wake_on_pause)),
        timer: None,
    }
}

pub(crate) struct SleepUntilRefFuture<'a> {
    core: &'a CoreState,
    deadline_ns: u64,
    allow_during_drain: bool,
    watch_spawn_gen: Option<(u64, bool)>,
    timer: Option<RegisteredTimer>,
}

impl Future for SleepUntilRefFuture<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let stopped = if self.allow_during_drain {
            self.core.is_force_stopping()
        } else {
            self.core.is_stopping()
        };
        if stopped {
            return Poll::Ready(Err(MidgeError::Cancelled));
        }
        let this = self.get_mut();
        if let Some((expected_gen, wake_on_pause)) = this.watch_spawn_gen
            && (this.core.spawn_resume_gen.get() != expected_gen
                || (wake_on_pause && this.core.spawn_paused.get()))
        {
            cancel_registered_timer(&mut this.timer, this.core);
            return Poll::Ready(Ok(()));
        }
        if this.core.cached_now_ns() >= this.deadline_ns {
            cancel_registered_timer(&mut this.timer, this.core);
            return Poll::Ready(Ok(()));
        }
        arm_or_update_timer(&mut this.timer, this.core, this.deadline_ns, cx.waker());
        Poll::Pending
    }
}

impl Drop for SleepUntilRefFuture<'_> {
    #[inline]
    fn drop(&mut self) {
        cancel_registered_timer(&mut self.timer, self.core);
    }
}

/// 主动让出一次单核调度权（自唤醒并返回 `Pending`），供执行器级 `coop` 预算耗尽后让出防饥饿。
#[inline]
pub(crate) fn yield_once() -> YieldOnceFuture {
    YieldOnceFuture { yielded: false }
}

pub(crate) struct YieldOnceFuture {
    yielded: bool,
}

impl Future for YieldOnceFuture {
    type Output = ();

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            crate::runtime::coop::on_yield_resume();
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

struct TcpConnectFuture<'a> {
    core: &'a CoreState,
    id: RawConnId,
    deadline_ns: u64,
    timer: Option<RegisteredTimer>,
    waiter_token: u32,
}

impl Future for TcpConnectFuture<'_> {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.core.is_stopping() {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_write_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            return Poll::Ready(Err(MidgeError::Cancelled));
        }
        if self.core.cached_now_ns() >= self.deadline_ns {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_write_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            self.core
                .metrics
                .connect_err_total
                .set(self.core.metrics.connect_err_total.get().wrapping_add(1));
            return Poll::Ready(Err(MidgeError::Timeout));
        }
        let (poll_res, token) = self.core.reactor.borrow_mut().poll_tcp_connect(
            self.id,
            cx.waker(),
            &self.core.metrics,
        );
        match poll_res {
            Poll::Ready(res) => {
                self.waiter_token = 0;
                return Poll::Ready(res);
            }
            Poll::Pending => {
                if token != 0 {
                    self.waiter_token = token;
                }
            }
        }

        let this = self.get_mut();
        arm_or_update_timer(&mut this.timer, this.core, this.deadline_ns, cx.waker());
        Poll::Pending
    }
}

impl Drop for TcpConnectFuture<'_> {
    fn drop(&mut self) {
        if self.waiter_token != 0 {
            self.core
                .reactor
                .borrow_mut()
                .clear_write_waker(self.id, self.waiter_token);
        }
        cancel_registered_timer(&mut self.timer, self.core);
    }
}

struct TcpWritableFuture<'a> {
    core: &'a CoreState,
    id: RawConnId,
    min_free_bytes: usize,
    deadline_ns: u64,
    allow_during_drain: bool,
    timer: Option<RegisteredTimer>,
    waiter_token: u32,
    yielded_for_budget: bool,
}

impl Future for TcpWritableFuture<'_> {
    type Output = Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.yielded_for_budget {
            self.yielded_for_budget = false;
            crate::runtime::coop::on_yield_resume();
        }
        let stopped = if self.allow_during_drain {
            self.core.is_force_stopping()
        } else {
            self.core.is_stopping()
        };
        if stopped {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_write_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            return Poll::Ready(Err(MidgeError::Cancelled));
        }

        if self.core.cached_now_ns() >= self.deadline_ns {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_write_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            return Poll::Ready(Err(MidgeError::Timeout));
        }
        let now = self.core.exact_now_ns();
        let max_flush_bytes = crate::runtime::coop::bytes_remaining();
        let (poll_res, written, budget_hit, token, ext_waker) =
            self.core.reactor.borrow_mut().poll_tcp_writable_capped(
                self.id,
                self.min_free_bytes,
                max_flush_bytes,
                Some(cx.waker()),
                now,
                &self.core.metrics,
            );
        if written > 0 {
            crate::runtime::coop::consume_bytes(written);
        }
        if let Some(w) = ext_waker {
            w.wake();
        }
        match poll_res {
            Poll::Ready(res) => {
                if self.waiter_token != 0 {
                    self.core
                        .reactor
                        .borrow_mut()
                        .clear_write_waker(self.id, self.waiter_token);
                    self.waiter_token = 0;
                }
                return Poll::Ready(res);
            }
            Poll::Pending => {
                if token != 0 {
                    self.waiter_token = token;
                }
            }
        }

        let this = self.get_mut();
        if budget_hit {
            // 本轮 coop 字节配额已用尽且内核仍可写：自唤醒让出本轮调度，待下轮 poll 继续冲刷。
            this.yielded_for_budget = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        arm_or_update_timer(&mut this.timer, this.core, this.deadline_ns, cx.waker());
        Poll::Pending
    }
}

impl Drop for TcpWritableFuture<'_> {
    fn drop(&mut self) {
        if self.waiter_token != 0 {
            self.core
                .reactor
                .borrow_mut()
                .clear_write_waker(self.id, self.waiter_token);
        }
        cancel_registered_timer(&mut self.timer, self.core);
    }
}

struct ConnReadableFuture<'a> {
    core: &'a CoreState,
    id: RawConnId,
    deadline_ns: u64,
    allow_during_drain: bool,
    timer: Option<RegisteredTimer>,
    waiter_token: u32,
}

impl Future for ConnReadableFuture<'_> {
    type Output = Result<()>;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let stopped = if self.allow_during_drain {
            self.core.is_force_stopping()
        } else {
            self.core.is_stopping()
        };
        if stopped {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_read_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            return Poll::Ready(Err(MidgeError::Cancelled));
        }
        if self.core.cached_now_ns() >= self.deadline_ns {
            if self.waiter_token != 0 {
                self.core
                    .reactor
                    .borrow_mut()
                    .clear_read_waker(self.id, self.waiter_token);
                self.waiter_token = 0;
            }
            return Poll::Ready(Err(MidgeError::Timeout));
        }
        match self
            .core
            .reactor
            .borrow_mut()
            .poll_read_ready_or_register(self.id, cx.waker(), true)
        {
            Ok(None) => {
                self.waiter_token = 0;
                return Poll::Ready(Ok(()));
            }
            Ok(Some(token)) => {
                if token != 0 {
                    self.waiter_token = token;
                }
            }
            Err(err) => {
                return Poll::Ready(Err(err));
            }
        }
        let this = self.get_mut();
        arm_or_update_timer(&mut this.timer, this.core, this.deadline_ns, cx.waker());
        Poll::Pending
    }
}

impl Drop for ConnReadableFuture<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.waiter_token != 0 {
            self.core
                .reactor
                .borrow_mut()
                .clear_read_waker(self.id, self.waiter_token);
        }
        cancel_registered_timer(&mut self.timer, self.core);
    }
}
