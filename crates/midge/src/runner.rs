//! 单核压测执行引擎、用例注册契约与 Bot 外层调度生命周期。
//!
//! 关键设计：
//! - 严格单进程单核主循环（Linux 支持通过 `MIDGE_CPU_CORE` 绑定主线程，常驻后台线程在主线程绑核前启动，避免经 `pthread_create` 继承主核单一掩码）；
//! - 两阶段 OS 信号停机（`SIGINT`/`SIGTERM`/`SIGHUP` 首次触发优雅收尾，二次触发强制退出，退出自动注销信号句柄）；
//! - 全链路兜底诊断：无锁 `panic` hook、单任务慢 `poll` 监控、分类错误计数与退出错误样本；
//! - 每个 Bot 仅在初始化时构造一次 `BotSession`，出错重启前自动调用 `reset()` 原地复用所有有界缓冲。

use std::cell::Cell;
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Waker;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::data::Resettable;
use crate::env::{EnvSchema, EnvSource, ValidatedEnv};
use crate::error::{ErrorKind, MidgeError, Result};
use crate::log::{
    self, BotLogMeta, LogFormat, LogInitConfig, LogLevel, LogScope, THROTTLE_SLOT_BOT_ERROR,
    THROTTLE_SLOT_SLOW_POLL,
};
use crate::metrics::{MetricRegistry, MetricsSnapshot, MonitorAgent, MonitorConfig};
use crate::runtime::ctx::{BotCtx, CoreState, sleep_until_spawn_gen};
use crate::runtime::executor::{BotDiag, LocalExecutor, current_bot_diag};
use crate::runtime::reactor::DEFAULT_CONN_BUF_CAP;
use crate::time::JitteredBackoff;
use crate::{midge_info, midge_warn};

/// 单 Bot 出错或断线后的框架调度策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorPolicy {
    /// 出错后自动清理并按“带抖动指数退避”原地重启该 Bot（默认，防万人重连风暴）。
    RestartWithBackoff,
    /// 出错后结束该 Bot，不再重启。
    ExitBot,
}

impl ErrorPolicy {
    /// 从命令行或环境变量解析容错策略。
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "restart" | "restart-with-backoff" | "backoff" => Some(Self::RestartWithBackoff),
            "exit" | "exit-bot" => Some(Self::ExitBot),
            _ => None,
        }
    }
}

/// 单个机器人业务会话契约（每个 Bot 仅创建一次，重启时通过 `Resettable::reset` 原地复用状态）。
pub trait BotSession: Resettable {
    /// 执行一轮业务主逻辑（推荐用嵌套 `async fn` 表达分层状态机）。
    ///
    /// - 返回 `Ok(())` 表示该 Bot 正常完成全部业务流程并结束；
    /// - 返回 `Err(MidgeError::Cancelled)` 表示响应框架停止信号优雅退出；
    /// - 返回其他 `Err(_)` 时，框架将按 `ErrorPolicy` 决定退避重启或结束该 Bot。
    fn run<'a>(&'a mut self, ctx: &'a mut BotCtx)
    -> Pin<Box<dyn Future<Output = Result<()>> + 'a>>;
}

/// 业务用例运行器工厂（按校验后的环境变量初始化一次，为每个 Bot 槽位构造独立会话）。
pub trait CaseFactory {
    /// 可选：注册本用例需要的核内共享无锁限速器（如限制单进程登录速率）。
    fn configure_limiters(&self, _register: &mut dyn FnMut(&str, f64, u32)) {}

    /// 为指定槽位创建一个持有有界复用容器的 `BotSession`。
    fn create_session(&self, bot_id: u64, bot_index: u32) -> Box<dyn BotSession>;
}

/// 静态注册压测用例的统一入口契约。
pub trait BotCase: Send + Sync {
    /// 用例唯一标识名（供 `--case <name>` 匹配，并决定 `<CASE_NAME>_*` 环境变量前缀）。
    fn name(&self) -> &'static str;

    /// 简明中文说明（讲清楚测什么、依赖什么服务、单 Bot 行为节奏）。
    fn description(&self) -> &'static str;

    /// 声明本用例强类型环境变量清单（用于启动校验与 `--describe-env` 导出）。
    fn env_schema(&self) -> EnvSchema;

    /// 声明允许展开细粒度包量与耗时直方图的协议白名单（默认空：仅统计总包数与字节）。
    fn metric_whitelist(&self) -> &'static [&'static str] {
        &[]
    }

    /// 可选：声明业务自定义阶段名（供业务侧通过 `ctx.set_stage` 上报各阶段在线人数）。
    fn stage_names(&self) -> &'static [&'static str] {
        &[]
    }

    /// 根据已校验的环境变量与指标注册表构造用例运行工厂。
    fn build_factory(
        &self,
        env: &ValidatedEnv,
        metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>>;
}

/// 静态用例注册表。
#[derive(Default)]
pub struct CaseRegistry {
    cases: Vec<Box<dyn BotCase>>,
}

impl CaseRegistry {
    /// 创建空用例注册表。
    pub fn new() -> Self {
        Self::default()
    }

    /// 注册一个压测用例（同时检查重名）。
    pub fn register<C: BotCase + 'static>(&mut self, case: C) -> &mut Self {
        let name = case.name();
        if let Some(existing) = self.cases.iter_mut().find(|c| c.name() == name) {
            *existing = Box::new(case);
        } else {
            self.cases.push(Box::new(case));
        }
        self
    }

    /// 按名称查找用例。
    pub fn find(&self, name: &str) -> Option<&dyn BotCase> {
        self.cases
            .iter()
            .find(|c| c.name() == name)
            .map(Box::as_ref)
    }

    /// 遍历已注册的全部用例。
    pub fn iter(&self) -> impl Iterator<Item = &dyn BotCase> {
        self.cases.iter().map(Box::as_ref)
    }
}

/// 压测引擎运行参数（与 CLI / `MIDGE_*` 环境变量 1:1 映射）。
#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub run_id: String,
    pub instance_id: String,
    pub bots: u32,
    pub spawn_rate: f64,
    pub duration_sec: u64,
    pub bot_id_start: u64,
    pub cpu_core: Option<usize>,
    pub conn_buf_cap: usize,
    pub error_policy: ErrorPolicy,
    pub backoff_base_ms: u64,
    pub backoff_max_ms: u64,
    pub drain_timeout_ms: u64,
    /// 单次任务 `poll` 超过该阈值（毫秒）触发慢任务告警（0 关闭，默认 5ms）。
    pub slow_poll_warn_ms: u64,
    pub log_level: LogLevel,
    pub log_format: LogFormat,
    pub metrics_addr: Option<SocketAddr>,
    pub pushgateway_url: Option<String>,
    pub push_interval_sec: u64,
    pub summary_interval_sec: u64,
    /// 可选中央协调服务地址（配合 `cluster-bus` feature 自动建立单条非阻塞控制通道）。
    pub cluster_addr: Option<SocketAddr>,
    /// 本实例所属集群角色名（如 `"worker"` / `"host"` / `"joiner"`，用于按角色定向广播）。
    pub cluster_role: String,
    /// 可选退出时将纯事实指标摘要输出为 JSON 文件（不做任何主观阈值评判）。
    pub summary_json_path: Option<String>,
    /// 是否安装进程级 OS 信号钩子（CLI 默认开启，并行集成测试可关闭）。
    pub install_signal_handlers: bool,
}

/// 默认优雅收尾最大等待毫秒数（与 `AGENTS.md` / CLI 帮助文档保持一致）。
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 3_000;

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            run_id: generate_default_run_id(),
            instance_id: default_instance_id(),
            bots: 100,
            spawn_rate: 100.0,
            duration_sec: 10,
            bot_id_start: 1,
            cpu_core: None,
            conn_buf_cap: DEFAULT_CONN_BUF_CAP,
            error_policy: ErrorPolicy::RestartWithBackoff,
            backoff_base_ms: 200,
            backoff_max_ms: 5_000,
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            slow_poll_warn_ms: 5,
            log_level: LogLevel::Info,
            log_format: LogFormat::Json,
            metrics_addr: None,
            pushgateway_url: None,
            push_interval_sec: 5,
            summary_interval_sec: 5,
            cluster_addr: None,
            cluster_role: "worker".to_string(),
            summary_json_path: None,
            install_signal_handlers: true,
        }
    }
}

/// 压测运行结束后的最终结果摘要。
#[derive(Debug, Clone)]
pub struct RunReport {
    pub run_id: String,
    pub case_name: String,
    pub elapsed_ms: u64,
    pub metrics_listen_addr: Option<SocketAddr>,
    pub final_metrics: MetricsSnapshot,
    pub error_samples: Vec<String>,
}

/// 生成默认跑测批次 ID（毫秒时间戳 + PID，便于归类检索）。
pub fn generate_default_run_id() -> String {
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    format!("run-{ts_ms}-p{}", std::process::id())
}

fn default_instance_id() -> String {
    format!("pid-{}", std::process::id())
}

struct PanicRunContext {
    run_id: String,
    case_name: String,
    instance_id: String,
}

static PANIC_CONTEXT: OnceLock<Mutex<PanicRunContext>> = OnceLock::new();
static PANIC_HOOK_INSTALLED: OnceLock<()> = OnceLock::new();

fn install_panic_diagnostics(run_id: &str, case_name: &str, instance_id: &str) {
    let ctx_lock = PANIC_CONTEXT.get_or_init(|| {
        Mutex::new(PanicRunContext {
            run_id: String::new(),
            case_name: String::new(),
            instance_id: String::new(),
        })
    });
    if let Ok(mut g) = ctx_lock.lock() {
        g.run_id.clear();
        g.run_id.push_str(run_id);
        g.case_name.clear();
        g.case_name.push_str(case_name);
        g.instance_id.clear();
        g.instance_id.push_str(instance_id);
    }

    PANIC_HOOK_INSTALLED.get_or_init(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let bot = current_bot_diag();
            let (rid, cname, inst) = PANIC_CONTEXT
                .get()
                .and_then(|m| m.try_lock().ok())
                .map(|g| (g.run_id.clone(), g.case_name.clone(), g.instance_id.clone()))
                .unwrap_or_else(|| ("-".to_string(), "-".to_string(), "-".to_string()));
            let loc = info
                .location()
                .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
                .unwrap_or_else(|| "unknown".to_string());
            let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
                *s
            } else if let Some(s) = info.payload().downcast_ref::<String>() {
                s.as_str()
            } else {
                "non-string panic payload"
            };
            let msg = format!(
                "{{\"level\":\"FATAL\",\"scope\":\"engine\",\"target\":\"panic\",\"run_id\":\"{}\",\"case\":\"{}\",\"instance_id\":\"{}\",\"bot_id\":{},\"bot_index\":{},\"stage\":\"{}\",\"location\":\"{}\",\"msg\":\"{}\"}}\n",
                escape_json(&rid),
                escape_json(&cname),
                escape_json(&inst),
                bot.bot_id,
                bot.bot_index,
                escape_json(bot.stage),
                escape_json(&loc),
                escape_json(payload)
            );
            let mut stderr = std::io::stderr();
            let _ = stderr.write_all(msg.as_bytes());
            let _ = stderr.flush();
            prev(info);
        }));
    });
}

/// RAII OS 信号守卫：捕获 `SIGINT`/`SIGTERM`/`SIGHUP` 两阶段停机，并通过 async-signal-safe 自管道
/// 即时唤醒阻塞在 `epoll_wait`/`kevent` 中的主核；退出时自动注销全部信号句柄。
struct SignalGuard {
    #[cfg(unix)]
    ids: Vec<signal_hook::SigId>,
}

impl SignalGuard {
    fn register(enabled: bool, signal_count: Arc<AtomicUsize>, core: &CoreState) -> Self {
        #[cfg(unix)]
        let mut ids = Vec::new();
        #[cfg(unix)]
        if enabled {
            let wake_writer = std::os::unix::net::UnixStream::pair()
                .and_then(|(r, w)| {
                    w.set_nonblocking(true)?;
                    core.reactor
                        .borrow_mut()
                        .attach_signal_reader(r)
                        .map_err(|err| std::io::Error::other(err.to_string()))?;
                    Ok(w)
                })
                .map_err(|err| {
                    midge_warn!(
                        "engine",
                        "初始化 OS 信号自管道失败（降级为轮询检测）: {err}"
                    );
                    err
                })
                .ok();

            for sig in [
                signal_hook::consts::SIGINT,
                signal_hook::consts::SIGTERM,
                signal_hook::consts::SIGHUP,
            ] {
                let counter = Arc::clone(&signal_count);
                // SAFETY: 回调内仅执行无锁原子自增，严格满足 async-signal-safe 约束。
                match unsafe {
                    signal_hook::low_level::register(sig, move || {
                        counter.fetch_add(1, Ordering::Relaxed);
                    })
                } {
                    Ok(id) => ids.push(id),
                    Err(err) => {
                        midge_warn!("engine", "注册 OS 信号 {sig} 处理器失败: {err}");
                    }
                }
                if let Some(ref w) = wake_writer
                    && let Ok(w_dup) = w.try_clone()
                {
                    match signal_hook::low_level::pipe::register(sig, w_dup) {
                        Ok(pipe_id) => ids.push(pipe_id),
                        Err(err) => {
                            midge_warn!("engine", "注册 OS 信号 {sig} 自管道唤醒失败: {err}");
                        }
                    }
                }
            }
        }
        #[cfg(not(unix))]
        let _ = (enabled, signal_count, core);

        Self {
            #[cfg(unix)]
            ids,
        }
    }
}

impl Drop for SignalGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        for id in self.ids.drain(..) {
            signal_hook::low_level::unregister(id);
        }
    }
}

/// 执行指定压测用例（完整单核生命周期入口）。
pub fn run_case(
    case: &dyn BotCase,
    engine_cfg: EngineConfig,
    env_source: &dyn EnvSource,
) -> Result<RunReport> {
    #[cfg(feature = "cluster-bus")]
    {
        run_case_inner(case, engine_cfg, env_source, None)
    }
    #[cfg(not(feature = "cluster-bus"))]
    {
        run_case_inner(case, engine_cfg, env_source)
    }
}

/// 附带可选跨进程/跨机器集群协同总线的压测入口（仅在启用 `cluster-bus` feature 时可用）。
#[cfg(feature = "cluster-bus")]
pub fn run_case_with_cluster(
    case: &dyn BotCase,
    engine_cfg: EngineConfig,
    env_source: &dyn EnvSource,
    cluster: &mut dyn crate::cluster::ClusterBus,
) -> Result<RunReport> {
    run_case_inner(case, engine_cfg, env_source, Some(cluster))
}

fn run_case_inner(
    case: &dyn BotCase,
    engine_cfg: EngineConfig,
    env_source: &dyn EnvSource,
    #[cfg(feature = "cluster-bus")] mut cluster: Option<&mut dyn crate::cluster::ClusterBus>,
) -> Result<RunReport> {
    let schema = case.env_schema();
    let validated_env = schema.load_from(env_source)?;

    // 1. 先初始化结构化异步日志（RAII 守卫确保任意提前 `?` 返回都能刷空关闭，杜绝死锁）。
    let log_guard = log::init(LogInitConfig {
        level: engine_cfg.log_level,
        format: engine_cfg.log_format,
        run_id: engine_cfg.run_id.clone(),
        case_name: case.name().to_string(),
        instance_id: engine_cfg.instance_id.clone(),
        queue_capacity: 4096,
    });
    install_panic_diagnostics(&engine_cfg.run_id, case.name(), &engine_cfg.instance_id);

    if engine_cfg.bots >= 100 && engine_cfg.log_level >= LogLevel::Debug {
        midge_warn!(
            "engine",
            "当前机器人数量为 {} 且日志级别为 {:?}，批量压测建议改为 info 或 warn 以避免日志开销",
            engine_cfg.bots,
            engine_cfg.log_level
        );
    }

    let metric_registry = MetricRegistry::new(case.metric_whitelist(), case.stage_names());
    let factory: Rc<dyn CaseFactory> =
        Rc::from(case.build_factory(&validated_env, &metric_registry)?);

    let bot_count = engine_cfg.bots.max(1);
    let conn_cap = (bot_count as usize).saturating_mul(2).max(64);
    let timer_prealloc = (bot_count as usize).saturating_mul(2).max(128);
    let core = CoreState::new(
        conn_cap,
        engine_cfg.conn_buf_cap,
        timer_prealloc,
        engine_cfg.spawn_rate,
        metric_registry.clone(),
    )?;

    factory.configure_limiters(&mut |name, rate, burst| {
        core.register_rate_limiter(name, rate, burst);
    });

    // 2. 在压测主线程绑核【之前】启动后台监控线程，防止 Linux `pthread_create` 把主核亲和性继承给 `midge-monitor`！
    let monitor_cfg = MonitorConfig {
        run_id: engine_cfg.run_id.clone(),
        case_name: case.name().to_string(),
        instance_id: engine_cfg.instance_id.clone(),
        metrics_addr: engine_cfg.metrics_addr,
        pushgateway_url: engine_cfg.pushgateway_url.clone(),
        push_interval: Duration::from_secs(engine_cfg.push_interval_sec.max(1)),
        summary_interval: Duration::from_secs(engine_cfg.summary_interval_sec),
    };
    let monitor = MonitorAgent::start(monitor_cfg, metric_registry, core.metrics.snapshot());
    let metrics_listen_addr = monitor.listen_addr();

    // 若命令行/配置指定了 cluster_addr，则在未传入外部 ClusterBus 时自动建立单条非阻塞集群连接。
    #[cfg(feature = "cluster-bus")]
    let mut owned_cluster: Option<crate::cluster::TcpClusterBusClient> = if cluster.is_none()
        && let Some(addr) = engine_cfg.cluster_addr
    {
        use crate::cluster::ClusterBus as _;
        let mut client = crate::cluster::TcpClusterBusClient::connect(
            addr,
            engine_cfg.run_id.clone(),
            engine_cfg.instance_id.clone(),
            Duration::from_secs(5),
        )?;
        let reg_info = crate::cluster::ClusterRegisterInfo {
            run_id: engine_cfg.run_id.clone(),
            instance_id: engine_cfg.instance_id.clone(),
            case_name: case.name().to_string(),
            cluster_role: engine_cfg.cluster_role.clone(),
            bot_id_start: engine_cfg.bot_id_start,
            target_bots: bot_count,
            labels: std::collections::HashMap::new(),
        };
        let shared_kv = client.register(&reg_info)?;
        // 注册期间顺带到达的控制指令在拉起 Bot 前立即执行并发送 ACK（含启动期 GracefulStop/UpdateRate/PauseSpawn）。
        let mut dummy_deadline: Option<u64> = None;
        drain_cluster_commands(
            &mut client,
            &core,
            None,
            &engine_cfg,
            0,
            &mut dummy_deadline,
        );
        if client.has_pending_write() {
            let _ = client.flush_pending_write();
        }
        core.set_cluster_shared_kv(shared_kv);
        midge_info!(
            "cluster",
            "已连接并注册到中央协调服务 addr={addr} role={}",
            engine_cfg.cluster_role
        );
        Some(client)
    } else {
        None
    };
    #[cfg(not(feature = "cluster-bus"))]
    if engine_cfg.cluster_addr.is_some() {
        return Err(MidgeError::InvalidEnv(
            "配置了 MIDGE_CLUSTER_ADDR/--cluster-addr，但编译时未启用 `cluster-bus` feature"
                .to_string(),
        ));
    }

    // 3. 在常驻后台线程（日志/监控）创建完毕后，将压测主线程绑定到目标 CPU 核心
    //    （仅设置主线程亲和性，不约束后台线程或按需 DNS 线程掩码；需要核心隔离请配合 cpuset/cgroup）。
    if let Some(core_id) = engine_cfg.cpu_core {
        pin_current_thread_to_core(core_id);
    }

    let signal_count = Arc::new(AtomicUsize::new(0));
    let _signal_guard = SignalGuard::register(
        engine_cfg.install_signal_handlers,
        Arc::clone(&signal_count),
        &core,
    );

    midge_info!(
        "engine",
        "启动压测 case={} run_id={} instance={} bots={} spawn_rate={}/s duration={}s bot_id_start={} conn_buf_bytes={}",
        case.name(),
        engine_cfg.run_id,
        engine_cfg.instance_id,
        bot_count,
        engine_cfg.spawn_rate,
        engine_cfg.duration_sec,
        engine_cfg.bot_id_start,
        engine_cfg.conn_buf_cap
    );

    let mut executor = LocalExecutor::with_capacity(bot_count as usize + 16);
    executor.attach_poll_waker(core.reactor.borrow().poll_waker());

    // 先构造全部 Bot 会话，再读取 start_ns 排布平滑拉起时间与总时长，避免初始化耗时挤占首波拉起。
    let mut sessions = Vec::with_capacity(bot_count as usize);
    for idx in 0..bot_count {
        let bot_id = engine_cfg.bot_id_start.saturating_add(u64::from(idx));
        sessions.push((bot_id, idx, factory.create_session(bot_id, idx)));
    }

    let start_ns = core.refresh_loop_now();
    let end_deadline_ns = if engine_cfg.duration_sec > 0 {
        Some(start_ns.saturating_add(engine_cfg.duration_sec.saturating_mul(1_000_000_000)))
    } else {
        None
    };

    let spacing_ns = (1_000_000_000.0 / engine_cfg.spawn_rate.max(0.1))
        .round()
        .max(1.0) as u64;
    for (bot_id, idx, session) in sessions {
        let launch_at_ns = start_ns.saturating_add(u64::from(idx).saturating_mul(spacing_ns));
        let core_clone = Rc::clone(&core);
        let diag_cell = Rc::new(Cell::new(BotDiag {
            bot_id,
            bot_index: idx,
            stage: "-",
        }));
        let fut = run_bot_lifecycle(
            core_clone,
            session,
            bot_id,
            idx,
            bot_count,
            launch_at_ns,
            engine_cfg.error_policy,
            engine_cfg.backoff_base_ms,
            engine_cfg.backoff_max_ms,
            Rc::clone(&diag_cell),
        );
        executor.spawn_with_diag(Box::pin(fut), diag_cell);
    }

    let mut expired_tasks: Vec<u64> = Vec::with_capacity(256);
    let mut expired_wakers: Vec<Waker> = Vec::new();
    let mut ext_io_wakers: Vec<Waker> = Vec::new();
    let mut last_publish_ns = start_ns;
    let publish_interval_ns = 250_000_000u64;
    let slow_poll_threshold_ns = engine_cfg.slow_poll_warn_ms.saturating_mul(1_000_000);
    #[cfg(feature = "cluster-bus")]
    let mut last_cluster_hb_ns = start_ns;
    #[cfg(feature = "cluster-bus")]
    let mut last_cluster_pump_ns = start_ns;
    #[cfg(feature = "cluster-bus")]
    let mut cluster_disconnect_logged = false;
    let mut drain_deadline_ns: Option<u64> = core
        .is_stopping()
        .then(|| start_ns.saturating_add(engine_cfg.drain_timeout_ms.saturating_mul(1_000_000)));
    let mut drain_triggered_by_signal = false;
    let mut force_stopped = false;
    let mut tick_start_ns = start_ns;

    let is_force_signal = |draining_by_sig: bool, stopping: bool| -> bool {
        let sig_hits = signal_count.load(Ordering::Relaxed);
        sig_hits >= 2 || (stopping && !draining_by_sig && sig_hits >= 1)
    };

    // 单核主压测循环：时间轮推进 -> 批量 poll 任务 -> 脏连接 flush -> mio poll_io（复用 poll 返回时间戳）。
    while executor.active_count() > 0 {
        let mut did_pre_work = false;
        #[cfg(feature = "cluster-bus")]
        let mut cluster_active = false;

        // 可选集群控制面纯非阻塞推进（单条 TCP 连接复用：心跳、全量 4 类控制指令 + 真实 ControlAck + 跨进程业务事件中转）。
        #[cfg(feature = "cluster-bus")]
        {
            let active_bus: Option<&mut dyn crate::cluster::ClusterBus> =
                match cluster.as_deref_mut() {
                    Some(b) => Some(b),
                    None => owned_cluster
                        .as_mut()
                        .map(|c| c as &mut dyn crate::cluster::ClusterBus),
                };
            if let Some(bus) = active_bus {
                for _ in 0..MAX_CLUSTER_EVENTS_PER_DRAIN {
                    let Some(ev) = bus.poll_event() else {
                        break;
                    };
                    core.push_cluster_inbox(ev);
                }
                if bus.is_disconnected() {
                    if drain_cluster_commands(
                        bus,
                        &core,
                        Some(&mut executor),
                        &engine_cfg,
                        tick_start_ns,
                        &mut drain_deadline_ns,
                    ) {
                        did_pre_work = true;
                    }
                    if bus.can_write() {
                        let submitted = handoff_cluster_outbox(bus, &core);
                        let due = (bus.has_pending_write() || core.has_cluster_outbox())
                            && tick_start_ns.saturating_sub(last_cluster_pump_ns) >= 20_000_000;
                        if submitted || due {
                            did_pre_work = true;
                            let _ = bus.flush_pending_write();
                            last_cluster_pump_ns = tick_start_ns;
                        }
                        if bus.can_write() && (bus.has_pending_write() || core.has_cluster_outbox())
                        {
                            cluster_active = true;
                        }
                    }
                    if !cluster_disconnect_logged {
                        cluster_disconnect_logged = true;
                        midge_warn!("cluster", "集群控制通道已断开，后续不再发送心跳");
                    }
                } else {
                    cluster_active = true;
                    let had_outbound = handoff_cluster_outbox(bus, &core);
                    if had_outbound
                        || core.has_cluster_outbox()
                        || bus.has_pending_write()
                        || tick_start_ns.saturating_sub(last_cluster_pump_ns) >= 20_000_000
                    {
                        did_pre_work = true;
                        if let Err(err) = bus.pump() {
                            core.warn_internal_throttled(
                                crate::log::THROTTLE_SLOT_CLUSTER,
                                LogScope::Cluster,
                                "cluster",
                                None,
                                format_args!("集群控制通道非阻塞读写异常: {err}"),
                            );
                        }
                        for _ in 0..MAX_CLUSTER_EVENTS_PER_DRAIN {
                            let Some(ev) = bus.poll_event() else {
                                break;
                            };
                            core.push_cluster_inbox(ev);
                        }
                        drain_cluster_commands(
                            bus,
                            &core,
                            Some(&mut executor),
                            &engine_cfg,
                            tick_start_ns,
                            &mut drain_deadline_ns,
                        );
                        if bus.has_pending_write() {
                            let _ = bus.flush_pending_write();
                        }
                        last_cluster_pump_ns = tick_start_ns;
                    }

                    let hb_interval_ns =
                        u64::from(bus.heartbeat_interval_ms().max(100)).saturating_mul(1_000_000);
                    if !bus.is_disconnected()
                        && tick_start_ns.saturating_sub(last_cluster_hb_ns) >= hb_interval_ns
                    {
                        did_pre_work = true;
                        let _ = bus.send_heartbeat(crate::cluster::ClusterHeartbeat {
                            active_bots: core.metrics.active_bots.get().max(0) as u32,
                            active_connections: (core.metrics.active_tcp_conns.get()
                                + core.metrics.active_udp_conns.get())
                            .max(0) as u32,
                            tx_packets_total: core.metrics.tx_packets_total.get(),
                            rx_packets_total: core.metrics.rx_packets_total.get(),
                            errors_total: core.metrics.errors_total.get(),
                        });
                        last_cluster_hb_ns = tick_start_ns;
                    }
                }
            }
        }

        // 检查两阶段 OS 信号或压测时长到期（若时长到期已进入 drain，再收到 1 次 Ctrl+C 同样立刻强退）。
        let sig_hits = signal_count.load(Ordering::Relaxed);
        let trigger_force = is_force_signal(drain_triggered_by_signal, core.is_stopping());
        if trigger_force {
            core.draining.set(true);
            core.force_stopping.set(true);
            force_stopped = true;
            midge_warn!(
                "engine",
                "收到强制停止 OS 信号，立即终止剩余 {} 个任务并快速退出",
                executor.active_count()
            );
            executor.clear_all();
            break;
        } else if !core.is_stopping() {
            let expired = end_deadline_ns.is_some_and(|d| tick_start_ns >= d);
            if sig_hits >= 1 || expired {
                core.draining.set(true);
                drain_triggered_by_signal = sig_hits >= 1;
                drain_deadline_ns = Some(
                    tick_start_ns
                        .saturating_add(engine_cfg.drain_timeout_ms.saturating_mul(1_000_000)),
                );
                midge_info!(
                    "engine",
                    "触发优雅收尾（原因: {}），等待存活任务完成下线（最多 {}ms，按 Ctrl+C 强制退出）",
                    if drain_triggered_by_signal {
                        "收到 OS 信号"
                    } else {
                        "压测时长到期"
                    },
                    engine_cfg.drain_timeout_ms
                );
                executor.wake_all();
            }
        } else if let Some(drain_end) = drain_deadline_ns
            && tick_start_ns >= drain_end
        {
            core.force_stopping.set(true);
            force_stopped = true;
            midge_warn!(
                "engine",
                "优雅收尾超时，强制终止剩余 {} 个未退出 Bot 任务",
                executor.active_count()
            );
            executor.clear_all();
            break;
        }

        // 1. 推进分层时间轮，批量单借用唤醒所有到期原生任务与自定义 Waker。
        expired_tasks.clear();
        expired_wakers.clear();
        core.wheel
            .borrow_mut()
            .advance(tick_start_ns, &mut expired_tasks, &mut expired_wakers);
        if !expired_tasks.is_empty() {
            did_pre_work = true;
            executor.wake_local_batch(&expired_tasks);
        }
        if !expired_wakers.is_empty() {
            did_pre_work = true;
            for waker in expired_wakers.drain(..) {
                waker.wake();
            }
        }

        // 2. 批量 FIFO 驱动就绪协程（精准单任务慢 poll 计时并把末次时刻返给主循环复用）。
        let max_polls = (bot_count as usize).saturating_mul(2).max(256);
        let core_ref = &core;
        let (polled, poll_end_ns) = executor.poll_ready_monitored(
            max_polls,
            tick_start_ns,
            Some(&core_ref.clock),
            slow_poll_threshold_ns,
            |ev| {
                core_ref
                    .metrics
                    .slow_poll_total
                    .set(core_ref.metrics.slow_poll_total.get().wrapping_add(1));
                core_ref.warn_internal_throttled(
                    THROTTLE_SLOT_SLOW_POLL,
                    LogScope::Engine,
                    "slow_poll",
                    Some(BotLogMeta {
                        bot_id: ev.diag.bot_id,
                        bot_index: ev.diag.bot_index,
                        stage: ev.diag.stage,
                        suppressed: 0,
                    }),
                    format_args!(
                        "单次任务 poll 耗时 {}us 超过告警阈值 {}ms，请排查同步阻塞或重 CPU 循环",
                        ev.elapsed_ns / 1_000,
                        engine_cfg.slow_poll_warn_ms
                    ),
                );
            },
        );

        // 3. 冲刷所有处于背压或显式批处理排队的脏连接，释放借用后再唤醒外部自定义 Waker。
        let flushed_dirty = if core.reactor.borrow().has_dirty() {
            ext_io_wakers.clear();
            core.reactor
                .borrow_mut()
                .flush_dirty(&core.clock, &core.metrics, &mut ext_io_wakers);
            for w in ext_io_wakers.drain(..) {
                w.wake();
            }
            true
        } else {
            false
        };

        let mut after_work_ns = if polled > 0 || flushed_dirty || did_pre_work {
            core.exact_now_ns()
        } else {
            poll_end_ns
        };

        // 4. 低频非阻塞发布指标快照给后台监控线程（原地覆写，零 Vec 分配）。
        if after_work_ns.saturating_sub(last_publish_ns) >= publish_interval_ns {
            monitor.try_publish(&core.metrics);
            last_publish_ns = after_work_ns;
            after_work_ns = core.exact_now_ns();
        }

        if executor.active_count() == 0 {
            #[cfg(feature = "cluster-bus")]
            let mut exit_drain_sleep_ns = 0u64;
            #[cfg(feature = "cluster-bus")]
            let mut did_exit_cluster_work = false;
            #[cfg(feature = "cluster-bus")]
            if !core.is_force_stopping() {
                if is_force_signal(drain_triggered_by_signal, core.is_stopping()) {
                    core.draining.set(true);
                    core.force_stopping.set(true);
                    force_stopped = true;
                } else {
                    let active_bus: Option<&mut dyn crate::cluster::ClusterBus> =
                        match cluster.as_deref_mut() {
                            Some(b) => Some(b),
                            None => owned_cluster
                                .as_mut()
                                .map(|c| c as &mut dyn crate::cluster::ClusterBus),
                        };
                    if let Some(bus) = active_bus {
                        did_exit_cluster_work = true;
                        exit_drain_sleep_ns = drain_cluster_on_exit(
                            bus,
                            &core,
                            &signal_count,
                            drain_triggered_by_signal,
                            &mut force_stopped,
                        );
                    }
                }
            }
            #[cfg(feature = "cluster-bus")]
            let tick_busy_ns = if did_exit_cluster_work {
                core.exact_now_ns()
                    .saturating_sub(tick_start_ns)
                    .saturating_sub(exit_drain_sleep_ns)
            } else {
                after_work_ns.saturating_sub(tick_start_ns)
            };
            #[cfg(not(feature = "cluster-bus"))]
            let tick_busy_ns = after_work_ns.saturating_sub(tick_start_ns);
            record_tick_metrics(&core, tick_busy_ns);
            break;
        }

        // 5. 计算最优 poll_io 阻塞时长（取指标发布/集群泵送/信号兜底/压测截止与时间轮最近到期者的最小值）。
        let poll_timeout = if executor.has_ready() {
            Some(Duration::ZERO)
        } else {
            let next_publish_rem = last_publish_ns
                .saturating_add(publish_interval_ns)
                .saturating_sub(after_work_ns);
            let mut max_wait = Duration::from_nanos(next_publish_rem).max(Duration::from_millis(1));
            #[cfg(not(unix))]
            {
                max_wait = max_wait.min(Duration::from_millis(50));
            }
            #[cfg(feature = "cluster-bus")]
            if cluster_active {
                let next_cluster_rem = last_cluster_pump_ns
                    .saturating_add(20_000_000)
                    .saturating_sub(after_work_ns);
                max_wait = max_wait.min(Duration::from_nanos(next_cluster_rem));
            }
            if let Some(end_ns) = end_deadline_ns.filter(|_| !core.is_stopping()) {
                let rem_ns = end_ns.saturating_sub(after_work_ns);
                max_wait = max_wait.min(Duration::from_nanos(rem_ns));
            }
            if let Some(drain_ns) = drain_deadline_ns {
                let rem_ns = drain_ns.saturating_sub(after_work_ns);
                max_wait = max_wait.min(Duration::from_nanos(rem_ns));
            }
            Some(
                core.wheel
                    .borrow()
                    .next_poll_timeout_ns(after_work_ns, max_wait),
            )
        };

        ext_io_wakers.clear();
        let (_, io_wait_ns, poll_io_end_ns) =
            core.reactor
                .borrow_mut()
                .poll_io(poll_timeout, &core.clock, &mut ext_io_wakers)?;
        // 严格在释放 reactor.borrow_mut() 作用域后再唤醒外部自定义 Waker，杜绝 BorrowError；
        // 若存在外部唤醒回调，结束后刷新 tick_end_ns，避免唤醒开销漏计或推迟下一次定时唤醒。
        let tick_end_ns = if !ext_io_wakers.is_empty() {
            for w in ext_io_wakers.drain(..) {
                w.wake();
            }
            core.exact_now_ns()
        } else {
            poll_io_end_ns
        };
        // 精准计入 poll_io 事件分发与唤醒开销，仅扣除内核 epoll_wait/kevent 睡眠时间；
        // 直接复用 tick_end_ns 作为下一轮起点。
        let tick_busy_ns = tick_end_ns
            .saturating_sub(tick_start_ns)
            .saturating_sub(io_wait_ns);
        record_tick_metrics(&core, tick_busy_ns);
        tick_start_ns = tick_end_ns;
        core.set_loop_now(tick_end_ns);
    }

    let elapsed_ms = core.exact_now_ns().saturating_sub(start_ns) / 1_000_000;
    let final_metrics = core.metrics.snapshot();
    let error_samples = core.metrics.error_samples();

    midge_info!(
        "engine",
        "压测结束 case={} run_id={} elapsed={}ms tx_pkts={} rx_pkts={} rx_skip={} tx_bytes={} rx_bytes={} errors={} (connect={},timeout={},io={},proto={},overflow={}) slow_poll={} active_bots={} active_tcp={} active_udp={} buf_in_use={}",
        case.name(),
        engine_cfg.run_id,
        elapsed_ms,
        final_metrics.tx_packets_total,
        final_metrics.rx_packets_total,
        final_metrics.rx_skipped_packets_total,
        final_metrics.tx_bytes_total,
        final_metrics.rx_bytes_total,
        final_metrics.errors_total,
        final_metrics.errors_of(ErrorKind::Connect),
        final_metrics.errors_of(ErrorKind::Timeout),
        final_metrics.errors_of(ErrorKind::Io),
        final_metrics.errors_of(ErrorKind::Protocol),
        final_metrics.errors_of(ErrorKind::BufOverflow),
        final_metrics.slow_poll_total,
        final_metrics.active_bots,
        final_metrics.active_tcp_conns,
        final_metrics.active_udp_conns,
        final_metrics.buf_pool_in_use
    );
    if !error_samples.is_empty() {
        midge_warn!(
            "engine",
            "最近去重错误样本（共 {} 类）: {}",
            error_samples.len(),
            error_samples.join(" | ")
        );
    }

    monitor.shutdown(final_metrics.clone(), force_stopped);
    if let Some(ref json_path) = engine_cfg.summary_json_path
        && let Err(err) = write_summary_json(
            json_path,
            &engine_cfg.run_id,
            case.name(),
            &engine_cfg.instance_id,
            elapsed_ms,
            &final_metrics,
            &error_samples,
        )
    {
        midge_warn!("engine", "导出 --summary-json 文件 {json_path} 失败: {err}");
    }
    log_guard.shutdown();

    Ok(RunReport {
        run_id: engine_cfg.run_id,
        case_name: case.name().to_string(),
        elapsed_ms,
        metrics_listen_addr,
        final_metrics,
        error_samples,
    })
}

#[cfg(feature = "cluster-bus")]
const MAX_CLUSTER_CMDS_PER_DRAIN: usize = 64;

#[cfg(feature = "cluster-bus")]
const MAX_CLUSTER_EVENTS_PER_DRAIN: usize = 256;

/// 正常退出前在有界 1s 窗口内把剩余业务广播与已排队的控制 ACK 冲刷出用户态；
/// 不再执行新下发的 `UpdateRate`/`ResumeSpawn`，并持续响应强停信号。
#[cfg(feature = "cluster-bus")]
fn drain_cluster_on_exit(
    bus: &mut dyn crate::cluster::ClusterBus,
    core: &CoreState,
    signal_count: &AtomicUsize,
    drain_triggered_by_signal: bool,
    force_stopped: &mut bool,
) -> u64 {
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    let mut sleep_ns = 0u64;
    loop {
        let sig_hits = signal_count.load(Ordering::Relaxed);
        if core.is_force_stopping()
            || sig_hits >= 2
            || (core.is_stopping() && !drain_triggered_by_signal && sig_hits >= 1)
        {
            core.draining.set(true);
            core.force_stopping.set(true);
            *force_stopped = true;
            break;
        }
        if !bus.can_write() {
            break;
        }
        let _ = handoff_cluster_outbox(bus, core);
        if bus.has_pending_write()
            && let Err(err) = bus.flush_pending_write()
        {
            if !matches!(err, MidgeError::Closed) {
                core.warn_internal_throttled(
                    crate::log::THROTTLE_SLOT_CLUSTER,
                    LogScope::Cluster,
                    "cluster",
                    None,
                    format_args!("退出排空冲刷集群写缓冲失败: {err}"),
                );
            }
            break;
        }
        if !bus.has_pending_write() && !core.has_cluster_outbox() {
            break;
        }
        let Some(rem) = deadline.checked_duration_since(std::time::Instant::now()) else {
            midge_warn!("cluster", "退出 1s 排空窗口已满，仍有未完全刷出的集群写帧");
            break;
        };
        if rem.is_zero() {
            midge_warn!("cluster", "退出 1s 排空窗口已满，仍有未完全刷出的集群写帧");
            break;
        }
        let sleep_start = core.exact_now_ns();
        #[allow(clippy::disallowed_methods)]
        std::thread::sleep(rem.min(Duration::from_millis(2)));
        sleep_ns = sleep_ns.saturating_add(core.exact_now_ns().saturating_sub(sleep_start));
    }
    sleep_ns
}

#[cfg(feature = "cluster-bus")]
fn drain_cluster_commands(
    bus: &mut dyn crate::cluster::ClusterBus,
    core: &CoreState,
    mut executor: Option<&mut LocalExecutor>,
    engine_cfg: &EngineConfig,
    tick_start_ns: u64,
    drain_deadline_ns: &mut Option<u64>,
) -> bool {
    let mut handled_any = false;
    for _ in 0..MAX_CLUSTER_CMDS_PER_DRAIN {
        let Some((cmd_seq, cmd)) = bus.poll_command_with_seq() else {
            break;
        };
        handled_any = true;
        let (ack_ok, ack_msg) = execute_cluster_command(
            cmd,
            core,
            executor.as_deref_mut(),
            engine_cfg,
            tick_start_ns,
            drain_deadline_ns,
        );
        if bus.can_write()
            && let Err(err) = bus.ack_command(cmd_seq, ack_ok, ack_msg)
        {
            core.warn_internal_throttled(
                crate::log::THROTTLE_SLOT_CLUSTER,
                LogScope::Cluster,
                "cluster",
                None,
                format_args!("发送集群指令 ACK (seq={cmd_seq}) 失败: {err}"),
            );
        }
    }
    handled_any
}

#[cfg(feature = "cluster-bus")]
fn execute_cluster_command(
    cmd: crate::cluster::ClusterCommand,
    core: &CoreState,
    executor: Option<&mut LocalExecutor>,
    engine_cfg: &EngineConfig,
    tick_start_ns: u64,
    drain_deadline_ns: &mut Option<u64>,
) -> (bool, &'static str) {
    match cmd {
        crate::cluster::ClusterCommand::GracefulStop { reason } => {
            if !core.is_stopping() {
                core.draining.set(true);
                if tick_start_ns > 0 {
                    *drain_deadline_ns = Some(
                        tick_start_ns
                            .saturating_add(engine_cfg.drain_timeout_ms.saturating_mul(1_000_000)),
                    );
                }
                midge_info!(
                    "cluster",
                    "收到中央协调服务停止指令（原因: {reason}），触发优雅收尾"
                );
                if let Some(exec) = executor {
                    exec.wake_all();
                }
            }
            (true, "draining")
        }
        crate::cluster::ClusterCommand::UpdateRate { rate_limit_per_sec } => {
            if rate_limit_per_sec == 0 {
                (false, "rate_limit_per_sec 必须大于 0")
            } else {
                core.update_all_rate_limiters(rate_limit_per_sec as f64);
                midge_info!(
                    "cluster",
                    "已动态更新核内共享限速器速率为 {rate_limit_per_sec}/s"
                );
                (true, "rate_updated")
            }
        }
        crate::cluster::ClusterCommand::PauseSpawn => {
            core.spawn_paused.set(true);
            midge_info!("cluster", "已暂停拉起尚未启动的机器人");
            (true, "spawn_paused")
        }
        crate::cluster::ClusterCommand::ResumeSpawn => {
            // 仅在确实处于暂停态并切回运行时重建限速器与递增代数，防止重复 ResumeSpawn 突破 spawn_rate。
            if core.spawn_paused.replace(false) {
                *core.spawn_pacer.borrow_mut() =
                    crate::time::RateLimiter::new(engine_cfg.spawn_rate.max(0.1), 1);
                core.spawn_resume_gen
                    .set(core.spawn_resume_gen.get().wrapping_add(1));
                midge_info!("cluster", "已恢复拉起机器人（按 spawn_rate 平滑放行）");
                if let Some(exec) = executor {
                    exec.wake_all();
                }
            }
            (true, "spawn_resumed")
        }
    }
}

#[cfg(feature = "cluster-bus")]
fn handoff_cluster_outbox(bus: &mut dyn crate::cluster::ClusterBus, core: &CoreState) -> bool {
    let mut submitted_any = false;
    while let Some(ev) = core.take_cluster_outbox_front() {
        match bus.publish(&ev) {
            Ok(()) => {
                submitted_any = true;
            }
            Err(MidgeError::BufOverflow { .. }) => {
                core.warn_internal_throttled(
                    crate::log::THROTTLE_SLOT_CLUSTER,
                    LogScope::Cluster,
                    "cluster",
                    None,
                    format_args!("跨集群广播事件超过单帧 1 MiB 上限，已丢弃"),
                );
            }
            Err(MidgeError::Backpressure | MidgeError::TableFull { .. }) => {
                core.push_cluster_outbox_front(ev);
                break;
            }
            Err(err) => {
                core.warn_internal_throttled(
                    crate::log::THROTTLE_SLOT_CLUSTER,
                    LogScope::Cluster,
                    "cluster",
                    None,
                    format_args!("发送跨集群广播事件失败: {err}"),
                );
                if !bus.can_write() {
                    break;
                }
            }
        }
    }
    submitted_any
}

fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

fn write_summary_json(
    path: &str,
    run_id: &str,
    case_name: &str,
    instance_id: &str,
    elapsed_ms: u64,
    m: &MetricsSnapshot,
    error_samples: &[String],
) -> std::io::Result<()> {
    let samples_json: Vec<String> = error_samples
        .iter()
        .map(|s| format!("\"{}\"", escape_json(s)))
        .collect();
    let payload = format!(
        "{{\n  \"run_id\": \"{}\",\n  \"case\": \"{}\",\n  \"instance_id\": \"{}\",\n  \"elapsed_ms\": {},\n  \"active_bots\": {},\n  \"active_tcp_conns\": {},\n  \"active_udp_conns\": {},\n  \"buf_pool_in_use\": {},\n  \"buf_pool_pooled\": {},\n  \"connect_ok_total\": {},\n  \"connect_err_total\": {},\n  \"tx_packets_total\": {},\n  \"rx_packets_total\": {},\n  \"rx_skipped_packets_total\": {},\n  \"tx_bytes_total\": {},\n  \"rx_bytes_total\": {},\n  \"errors_total\": {},\n  \"errors_by_kind\": {{\n    \"connect\": {},\n    \"timeout\": {},\n    \"io\": {},\n    \"protocol\": {},\n    \"buf_overflow\": {},\n    \"cancelled\": {},\n    \"other\": {}\n  }},\n  \"bot_restarts_total\": {},\n  \"slow_poll_total\": {},\n  \"log_dropped_total\": {},\n  \"loop_ticks_total\": {},\n  \"loop_busy_ns_total\": {},\n  \"loop_max_tick_ns\": {},\n  \"error_samples\": [{}]\n}}\n",
        escape_json(run_id),
        escape_json(case_name),
        escape_json(instance_id),
        elapsed_ms,
        m.active_bots,
        m.active_tcp_conns,
        m.active_udp_conns,
        m.buf_pool_in_use,
        m.buf_pool_pooled,
        m.connect_ok_total,
        m.connect_err_total,
        m.tx_packets_total,
        m.rx_packets_total,
        m.rx_skipped_packets_total,
        m.tx_bytes_total,
        m.rx_bytes_total,
        m.errors_total,
        m.errors_of(ErrorKind::Connect),
        m.errors_of(ErrorKind::Timeout),
        m.errors_of(ErrorKind::Io),
        m.errors_of(ErrorKind::Protocol),
        m.errors_of(ErrorKind::BufOverflow),
        m.errors_of(ErrorKind::Cancelled),
        m.errors_of(ErrorKind::Other),
        m.bot_restarts_total,
        m.slow_poll_total,
        m.log_dropped_total,
        m.loop_ticks_total,
        m.loop_busy_ns_total,
        m.loop_max_tick_ns,
        samples_json.join(", ")
    );
    std::fs::write(path, payload)
}

#[inline]
fn record_tick_metrics(core: &CoreState, tick_busy_ns: u64) {
    core.metrics
        .loop_ticks_total
        .set(core.metrics.loop_ticks_total.get().wrapping_add(1));
    core.metrics.loop_busy_ns_total.set(
        core.metrics
            .loop_busy_ns_total
            .get()
            .saturating_add(tick_busy_ns),
    );
    if tick_busy_ns > core.metrics.loop_max_tick_ns.get() {
        core.metrics.loop_max_tick_ns.set(tick_busy_ns);
    }
    if tick_busy_ns > core.metrics.loop_recent_max_tick_ns.get() {
        core.metrics.loop_recent_max_tick_ns.set(tick_busy_ns);
    }
}

/// RAII Bot 状态计数守卫：即使被 `executor.clear_all()` 强杀也能保证 `active_bots`/`backoff_bots` 精确归零。
struct BotStateGuard {
    core: Rc<CoreState>,
    in_backoff: bool,
}

impl BotStateGuard {
    fn enter_active(core: Rc<CoreState>) -> Self {
        core.metrics
            .active_bots
            .set(core.metrics.active_bots.get() + 1);
        Self {
            core,
            in_backoff: false,
        }
    }

    fn set_backoff(&mut self, backoff: bool) {
        if self.in_backoff == backoff {
            return;
        }
        if backoff {
            self.core
                .metrics
                .active_bots
                .set(self.core.metrics.active_bots.get() - 1);
            self.core
                .metrics
                .backoff_bots
                .set(self.core.metrics.backoff_bots.get() + 1);
        } else {
            self.core
                .metrics
                .backoff_bots
                .set(self.core.metrics.backoff_bots.get() - 1);
            self.core
                .metrics
                .active_bots
                .set(self.core.metrics.active_bots.get() + 1);
        }
        self.in_backoff = backoff;
    }
}

impl Drop for BotStateGuard {
    fn drop(&mut self) {
        if self.in_backoff {
            self.core
                .metrics
                .backoff_bots
                .set(self.core.metrics.backoff_bots.get() - 1);
        } else {
            self.core
                .metrics
                .active_bots
                .set(self.core.metrics.active_bots.get() - 1);
        }
    }
}

/// 单 Bot 外层调度状态机：Pending(平滑拉起) -> Running -> Backoff(抖动退避防风暴) -> Stopped。
#[allow(clippy::too_many_arguments)]
async fn run_bot_lifecycle(
    core: Rc<CoreState>,
    mut session: Box<dyn BotSession>,
    bot_id: u64,
    bot_index: u32,
    total_bots: u32,
    launch_at_ns: u64,
    policy: ErrorPolicy,
    backoff_base_ms: u64,
    backoff_max_ms: u64,
    diag_cell: Rc<Cell<BotDiag>>,
) {
    // 统一处理平滑拉起与集群 `PauseSpawn`/`ResumeSpawn`：
    // - 初始采用确定性 `launch_at_ns`，不提前消耗 `spawn_pacer`；
    // - 任意一次暂停/恢复（`spawn_resume_gen` 变化）都会使旧预约失效，确保全部尚未启动的 Bot
    //   统一经同一个 `spawn_pacer` 平滑放行，杜绝两套节奏重叠。
    let mut target_launch_ns = Some(launch_at_ns);
    let mut observed_resume_gen = core.spawn_resume_gen.get();
    loop {
        if core.is_stopping() {
            return;
        }
        let cur_gen = core.spawn_resume_gen.get();
        if cur_gen != observed_resume_gen {
            observed_resume_gen = cur_gen;
            target_launch_ns = None;
        }
        if core.spawn_paused.get() {
            target_launch_ns = None;
            // ResumeSpawn 与停止信号均会通过 executor.wake_all() 立即唤醒，使用 60s 长兜底消除 20Hz 定时器风暴。
            let next_check = core.cached_now_ns().saturating_add(60_000_000_000);
            if sleep_until_spawn_gen(&core, next_check, observed_resume_gen, false)
                .await
                .is_err()
            {
                return;
            }
            continue;
        }
        let now = core.cached_now_ns();
        let launch_at = match target_launch_ns {
            Some(ts) => ts,
            None => {
                let ts = core.spawn_pacer.borrow_mut().reserve(now);
                target_launch_ns = Some(ts);
                ts
            }
        };
        if launch_at > now {
            if sleep_until_spawn_gen(&core, launch_at, observed_resume_gen, true)
                .await
                .is_err()
            {
                return;
            }
            continue;
        }
        break;
    }

    let mut ctx = BotCtx::new(Rc::clone(&core), bot_id, bot_index, total_bots, diag_cell);
    let mut backoff = JitteredBackoff::new(bot_id, backoff_base_ms, backoff_max_ms);
    let mut state_guard = BotStateGuard::enter_active(Rc::clone(&core));

    loop {
        if core.is_stopping() {
            break;
        }
        session.reset();
        ctx.sync_diag();
        let attempt_start_ns = core.cached_now_ns();

        match session.run(&mut ctx).await {
            Ok(()) | Err(MidgeError::Cancelled) => {
                break;
            }
            Err(err) => {
                let kind = err.kind();
                core.metrics.record_error_kind(kind);
                core.metrics
                    .record_error_sample(&format!("[{}] {}", kind.as_str(), err));
                core.warn_internal_throttled(
                    THROTTLE_SLOT_BOT_ERROR,
                    LogScope::Bot,
                    "lifecycle",
                    Some(BotLogMeta {
                        bot_id,
                        bot_index,
                        stage: ctx.stage_name(),
                        suppressed: 0,
                    }),
                    format_args!("执行异常 [{}]: {err}", kind.as_str()),
                );
                if policy == ErrorPolicy::ExitBot || core.is_stopping() {
                    break;
                }

                if core.cached_now_ns().saturating_sub(attempt_start_ns) >= 5_000_000_000 {
                    backoff.reset();
                }

                ctx.set_stage(None);
                state_guard.set_backoff(true);
                core.metrics
                    .bot_restarts_total
                    .set(core.metrics.bot_restarts_total.get().wrapping_add(1));

                let delay = backoff.next_delay();
                let wait_res = ctx.sleep(delay).await;

                state_guard.set_backoff(false);
                if wait_res.is_err() {
                    break;
                }
            }
        }
    }
    ctx.set_stage(None);
    drop(state_guard);
}

#[cfg(target_os = "linux")]
fn pin_current_thread_to_core(core_id: usize) {
    let max_cores = libc::CPU_SETSIZE as usize;
    if core_id >= max_cores {
        midge_warn!(
            "engine",
            "忽略越界 CPU 核心编号 MIDGE_CPU_CORE={core_id}（Linux cpu_set_t 上限为 {max_cores}）"
        );
        return;
    }
    // SAFETY: 已完成 `core_id < CPU_SETSIZE` 边界校验，标准 Linux `sched_setaffinity` 系统调用。
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(core_id, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc == 0 {
            midge_info!("engine", "已将压测主线程绑定到 CPU 核心 #{core_id}");
        } else {
            midge_warn!(
                "engine",
                "绑定 CPU 核心 #{core_id} 失败: {}",
                std::io::Error::last_os_error()
            );
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_current_thread_to_core(core_id: usize) {
    midge_info!(
        "engine",
        "当前操作系统不支持强制 CPU 核绑定（已忽略 MIDGE_CPU_CORE={core_id}，Linux 部署时自动生效）"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;

    #[test]
    fn diag_future_preserves_bot_diag_across_await_resume() {
        let diag_cell = Rc::new(Cell::new(BotDiag {
            bot_id: 42_001,
            bot_index: 7,
            stage: "steady_battle",
        }));
        let observed = Rc::new(Cell::new(BotDiag::NONE));
        let observed_c = Rc::clone(&observed);
        let cell_c = Rc::clone(&diag_cell);

        struct YieldOnce(bool);
        impl Future for YieldOnce {
            type Output = ();
            fn poll(
                mut self: Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                if self.0 {
                    std::task::Poll::Ready(())
                } else {
                    self.0 = true;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }
        }

        let mut exec = LocalExecutor::with_capacity(4);
        exec.spawn_with_diag(
            Box::pin(async move {
                YieldOnce(false).await;
                observed_c.set(crate::runtime::executor::current_bot_diag());
            }),
            cell_c,
        );

        // 第一次 poll：执行到 YieldOnce::Pending 后释放 EXEC_TLS 诊断上下文；
        // 第二次 poll：TaskSlot 内嵌 diag 必须在 poll 前重新恢复 diag_cell 中的诊断上下文。
        exec.poll_ready(1);
        assert_eq!(crate::runtime::executor::current_bot_diag().bot_id, 0);
        exec.poll_ready(4);

        let diag = observed.get();
        assert_eq!(diag.bot_id, 42_001);
        assert_eq!(diag.bot_index, 7);
        assert_eq!(diag.stage, "steady_battle");
    }

    #[cfg(feature = "cluster-bus")]
    #[test]
    fn cluster_handoff_and_exit_drain_respects_backpressure_and_1s_bound() {
        use crate::cluster::{
            BarrierRelease, ClusterBroadcast, ClusterBus, ClusterCommand, ClusterHeartbeat,
            ClusterRegisterInfo,
        };
        use std::collections::HashMap;

        struct StalledWriteBus {
            published: usize,
            backpressure_once: bool,
            always_pending: bool,
            flushes: usize,
        }
        impl ClusterBus for StalledWriteBus {
            fn register(&mut self, _info: &ClusterRegisterInfo) -> Result<HashMap<String, String>> {
                Ok(HashMap::new())
            }
            fn send_heartbeat(&mut self, _hb: ClusterHeartbeat) -> Result<()> {
                Ok(())
            }
            fn wait_barrier(
                &mut self,
                _barrier_name: &str,
                _ready_bots: u32,
                _timeout: Duration,
            ) -> Result<BarrierRelease> {
                Err(MidgeError::Timeout)
            }
            fn publish(&mut self, ev: &ClusterBroadcast) -> Result<()> {
                if ev.topic == "oversize" {
                    return Err(MidgeError::BufOverflow {
                        max_cap: 1024 * 1024,
                        attempted: 2 * 1024 * 1024,
                    });
                }
                if self.backpressure_once {
                    self.backpressure_once = false;
                    return Err(MidgeError::Backpressure);
                }
                self.published += 1;
                Ok(())
            }
            fn poll_command_with_seq(&mut self) -> Option<(u64, ClusterCommand)> {
                None
            }
            fn ack_command(&mut self, _cmd_seq: u64, _accepted: bool, _msg: &str) -> Result<()> {
                Ok(())
            }
            fn pump(&mut self) -> Result<()> {
                Ok(())
            }
            fn poll_event(&mut self) -> Option<ClusterBroadcast> {
                None
            }
            fn has_pending_write(&self) -> bool {
                self.always_pending
            }
            fn flush_pending_write(&mut self) -> Result<()> {
                self.flushes += 1;
                Ok(())
            }
        }

        let core = CoreState::new(16, 4096, 32, 10.0, MetricRegistry::new(&[], &[])).unwrap();
        // 1. BufOverflow 永久丢弃，Backpressure 保留在队首等待重试
        core.push_cluster_outbox_front(ClusterBroadcast {
            target_role: "coord".to_string(),
            topic: "normal".to_string(),
            body: b"ok".to_vec(),
        });
        core.push_cluster_outbox_front(ClusterBroadcast {
            target_role: "coord".to_string(),
            topic: "oversize".to_string(),
            body: vec![0u8; 8],
        });
        let mut bus = StalledWriteBus {
            published: 0,
            backpressure_once: true,
            always_pending: false,
            flushes: 0,
        };
        assert!(!handoff_cluster_outbox(&mut bus, &core));
        assert!(core.has_cluster_outbox(), "Backpressure 时事件必须留队重试");
        assert!(handoff_cluster_outbox(&mut bus, &core));
        assert!(!core.has_cluster_outbox());
        assert_eq!(bus.published, 1);

        // 2. 持续 pending 的写缓冲退出排空严守 1s 上限
        bus.always_pending = true;
        let sig = AtomicUsize::new(0);
        let mut force = false;
        let start = std::time::Instant::now();
        let _ = drain_cluster_on_exit(&mut bus, &core, &sig, false, &mut force);
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(900) && elapsed < Duration::from_millis(2_000),
            "退出排空应严守 1s 窗口（实测 {elapsed:?}）"
        );
        assert!(!force);
        assert!(bus.flushes > 0);
    }

    #[test]
    fn pause_spawn_avoids_timer_storm_and_wakes_immediately_on_resume() {
        let core = CoreState::new(16, 4096, 64, 100.0, MetricRegistry::new(&[], &[])).unwrap();
        core.spawn_paused.set(true);
        let now = core.refresh_loop_now();
        let mut exec = LocalExecutor::with_capacity(16);
        let resumed = Rc::new(Cell::new(false));
        let resumed_c = Rc::clone(&resumed);
        let core_c = Rc::clone(&core);
        exec.spawn(Box::pin(async move {
            let obs_gen = core_c.spawn_resume_gen.get();
            let next_check = core_c.cached_now_ns().saturating_add(60_000_000_000);
            sleep_until_spawn_gen(&core_c, next_check, obs_gen, false)
                .await
                .unwrap();
            resumed_c.set(true);
        }));
        exec.poll_ready(4);
        assert!(!resumed.get());

        // 推进 500ms：若仍是旧 50ms 定时器则会触发 10 次；60s 兜底下应为 0 次唤醒
        let mut expired = Vec::new();
        let mut wakers = Vec::new();
        core.wheel
            .borrow_mut()
            .advance(now + 500_000_000, &mut expired, &mut wakers);
        assert!(
            expired.is_empty() && wakers.is_empty(),
            "PauseSpawn 期间 500ms 内不得触发周期定时器风暴"
        );

        // ResumeSpawn 递增代数并 wake_all，立即唤醒挂起 Bot
        core.spawn_paused.set(false);
        core.spawn_resume_gen
            .set(core.spawn_resume_gen.get().wrapping_add(1));
        exec.wake_all();
        exec.poll_ready(4);
        assert!(resumed.get(), "ResumeSpawn 必须立刻唤醒等待中的 Bot");
    }
}
