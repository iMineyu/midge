//! 高性能非阻塞异步日志模块（默认输出 JSON 到 `stdout`，适配容器 / Loki / AI 分析）。
//!
//! 关键设计：
//! 1. 主线程仅做原子级别判断与非阻塞有界通道投递，格式化发生在锁外，绝不阻塞单核事件循环；
//! 2. 强制分域隔离：
//!    - `engine` / `cluster` / `metrics`：框架与集群控制面日志（带 `run_id` / `case` / `instance_id`）；
//!    - `bot`：机器人业务日志（通过 `BotCtx` 自动附加 `bot_id` / `bot_index` / `stage` / `suppressed`）；
//! 3. 后台写线程仅在批量刷盘瞬间短持 `stdout` 锁，绝不长持锁，且通过 RAII `LogGuard` 保证早退也优雅刷空；
//! 4. 异常日志必须配合 `LogThrottle` 按槽位限频（框架内部槽位与业务槽位物理分段隔离，互不冲突）。

use std::io::{self, Write};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// 框架内部保留的限频槽位数量（`0..FRAMEWORK_THROTTLE_SLOTS` 归框架自用，业务槽位自动偏移避让）。
pub const FRAMEWORK_THROTTLE_SLOTS: usize = 16;

/// 框架内置保留槽位常量。
pub const THROTTLE_SLOT_BOT_ERROR: usize = 0;
pub const THROTTLE_SLOT_SLOW_POLL: usize = 1;
pub const THROTTLE_SLOT_CLUSTER: usize = 2;

/// 日志级别（数值越大输出越细）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum LogLevel {
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
}

impl LogLevel {
    /// 从字符串解析日志级别（不区分大小写）。
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "error" => Some(Self::Error),
            "warn" | "warning" => Some(Self::Warn),
            "info" => Some(Self::Info),
            "debug" => Some(Self::Debug),
            _ => None,
        }
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
        }
    }
}

/// 日志输出格式（默认 `Json`，适配容器 stdout + Loki + AI 检索）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    Json,
    Text,
}

impl LogFormat {
    /// 从字符串解析日志格式。
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "json" => Some(Self::Json),
            "text" | "plain" => Some(Self::Text),
            _ => None,
        }
    }
}

/// 日志归属域：明确区分框架/集群控制面日志与机器人业务日志。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogScope {
    Engine,
    Cluster,
    Metrics,
    Bot,
}

impl LogScope {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Engine => "engine",
            Self::Cluster => "cluster",
            Self::Metrics => "metrics",
            Self::Bot => "bot",
        }
    }
}

/// 机器人业务日志自动附带的上下文元数据。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BotLogMeta {
    pub bot_id: u64,
    pub bot_index: u32,
    pub stage: &'static str,
    pub suppressed: u64,
}

/// 日志初始化配置。
#[derive(Debug, Clone)]
pub struct LogInitConfig {
    pub level: LogLevel,
    pub format: LogFormat,
    pub run_id: String,
    pub case_name: String,
    pub instance_id: String,
    pub queue_capacity: usize,
}

struct LogRecord {
    ts_ms: u64,
    level: LogLevel,
    scope: LogScope,
    target: &'static str,
    bot: Option<BotLogMeta>,
    message: String,
}

struct LoggerState {
    tx: SyncSender<LogRecord>,
    worker: Option<JoinHandle<()>>,
}

static MAX_LEVEL: AtomicU8 = AtomicU8::new(LogLevel::Info as u8);
static DROPPED_TOTAL: AtomicU64 = AtomicU64::new(0);
static GLOBAL_LOGGER: OnceLock<Mutex<Option<LoggerState>>> = OnceLock::new();

/// RAII 日志生命周期守卫：离开作用域（含提前 `?` 返回）自动刷空并安全退出日志线程。
pub struct LogGuard {
    active: bool,
}

impl LogGuard {
    /// 提前显式关闭并刷空日志。
    pub fn shutdown(mut self) {
        if self.active {
            self.active = false;
            shutdown();
        }
    }
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            shutdown();
        }
    }
}

/// 初始化全局非阻塞日志系统（由框架启动期调用，返回 RAII 守卫确保退出刷盘）。
pub fn init(cfg: LogInitConfig) -> LogGuard {
    MAX_LEVEL.store(cfg.level as u8, Ordering::Relaxed);
    DROPPED_TOTAL.store(0, Ordering::Relaxed);

    let cell = GLOBAL_LOGGER.get_or_init(|| Mutex::new(None));
    let mut guard = match cell.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };

    // 若已存在旧日志线程（如同进程连续跑多个测试），先平滑刷空再替换。
    if let Some(mut old) = guard.take() {
        drop(old.tx);
        if let Some(worker) = old.worker.take() {
            let _ = worker.join();
        }
    }

    let (tx, rx) = mpsc::sync_channel::<LogRecord>(cfg.queue_capacity.max(64));
    let format = cfg.format;
    let run_id = cfg.run_id;
    let case_name = cfg.case_name;
    let instance_id = cfg.instance_id;

    let worker = thread::Builder::new()
        .name("midge-log".to_string())
        .spawn(move || {
            let mut batch_buf = Vec::<u8>::with_capacity(64 * 1024);
            let mut batch = Vec::<LogRecord>::with_capacity(256);

            loop {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(first) => {
                        batch.push(first);
                        for _ in 0..255 {
                            match rx.try_recv() {
                                Ok(rec) => batch.push(rec),
                                Err(_) => break,
                            }
                        }
                        flush_batch(
                            &mut batch_buf,
                            &batch,
                            format,
                            &run_id,
                            &case_name,
                            &instance_id,
                        );
                        batch.clear();
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        break;
                    }
                }
            }
        })
        .ok();

    *guard = Some(LoggerState { tx, worker });
    LogGuard { active: true }
}

fn flush_batch(
    batch_buf: &mut Vec<u8>,
    batch: &[LogRecord],
    format: LogFormat,
    run_id: &str,
    case_name: &str,
    instance_id: &str,
) {
    if batch.is_empty() {
        return;
    }
    batch_buf.clear();
    for rec in batch {
        format_record(batch_buf, format, run_id, case_name, instance_id, rec);
    }
    // 仅在写入瞬间短持 stdout 锁，绝不跨等待持锁，彻底杜绝死锁风险。
    let stdout = io::stdout();
    let mut lock = stdout.lock();
    let _ = lock.write_all(batch_buf);
    let _ = lock.flush();
}

/// 优雅刷新并关闭后台日志线程。
pub fn shutdown() {
    if let Some(cell) = GLOBAL_LOGGER.get() {
        let mut guard = match cell.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(mut state) = guard.take() {
            drop(state.tx);
            if let Some(worker) = state.worker.take() {
                let _ = worker.join();
            }
        }
    }
}

/// 快速判断指定日志级别是否开启（单条原子读，极低开销）。
#[inline]
pub fn enabled(level: LogLevel) -> bool {
    (level as u8) <= MAX_LEVEL.load(Ordering::Relaxed)
}

/// 返回因通道满被丢弃的日志总条数（纯原子读，零锁，供主线程指标快照直接读取）。
#[inline]
pub fn dropped_total() -> u64 {
    DROPPED_TOTAL.load(Ordering::Relaxed)
}

/// 非阻塞写入一条带域与可选机器人元数据的日志记录。
pub fn emit_scoped(
    level: LogLevel,
    scope: LogScope,
    target: &'static str,
    bot: Option<BotLogMeta>,
    args: std::fmt::Arguments<'_>,
) {
    if !enabled(level) {
        return;
    }
    let Some(cell) = GLOBAL_LOGGER.get() else {
        return;
    };

    // 格式化与取时间均在锁外完成，把临界区压到单次非阻塞 `try_send`。
    let ts_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let record = LogRecord {
        ts_ms,
        level,
        scope,
        target,
        bot,
        message: format!("{args}"),
    };

    let guard = match cell.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let Some(state) = guard.as_ref() else {
        return;
    };
    match state.tx.try_send(record) {
        Ok(()) => {}
        Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
            DROPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// 兼容便捷接口：按 `target` 自动推断框架域（`cluster` / `metrics` / `engine`）。
pub fn emit(level: LogLevel, target: &'static str, args: std::fmt::Arguments<'_>) {
    let scope = match target {
        "cluster" => LogScope::Cluster,
        "metrics" => LogScope::Metrics,
        _ => LogScope::Engine,
    };
    emit_scoped(level, scope, target, None, args);
}

fn format_record(
    out: &mut Vec<u8>,
    format: LogFormat,
    run_id: &str,
    case_name: &str,
    instance_id: &str,
    rec: &LogRecord,
) {
    match format {
        LogFormat::Text => {
            if let Some(bot) = rec.bot {
                if bot.suppressed > 0 {
                    let _ = writeln!(
                        out,
                        "{} [{}] [run={}] [case={}] [inst={}] [scope=bot] [bot={} idx={} stage={}] [{}] {} (suppressed={})",
                        rec.ts_ms,
                        rec.level.as_str(),
                        run_id,
                        case_name,
                        instance_id,
                        bot.bot_id,
                        bot.bot_index,
                        bot.stage,
                        rec.target,
                        rec.message,
                        bot.suppressed
                    );
                } else {
                    let _ = writeln!(
                        out,
                        "{} [{}] [run={}] [case={}] [inst={}] [scope=bot] [bot={} idx={} stage={}] [{}] {}",
                        rec.ts_ms,
                        rec.level.as_str(),
                        run_id,
                        case_name,
                        instance_id,
                        bot.bot_id,
                        bot.bot_index,
                        bot.stage,
                        rec.target,
                        rec.message
                    );
                }
            } else {
                let _ = writeln!(
                    out,
                    "{} [{}] [run={}] [case={}] [inst={}] [scope={}] [{}] {}",
                    rec.ts_ms,
                    rec.level.as_str(),
                    run_id,
                    case_name,
                    instance_id,
                    rec.scope.as_str(),
                    rec.target,
                    rec.message
                );
            }
        }
        LogFormat::Json => {
            let _ = write!(
                out,
                "{{\"ts_ms\":{},\"level\":\"{}\",\"run_id\":\"",
                rec.ts_ms,
                rec.level.as_str()
            );
            write_json_escaped(out, run_id);
            let _ = write!(out, "\",\"case\":\"");
            write_json_escaped(out, case_name);
            let _ = write!(out, "\",\"instance_id\":\"");
            write_json_escaped(out, instance_id);
            let _ = write!(out, "\",\"scope\":\"{}\",\"target\":\"", rec.scope.as_str());
            write_json_escaped(out, rec.target);
            if let Some(bot) = rec.bot {
                let _ = write!(
                    out,
                    "\",\"bot_id\":{},\"bot_index\":{},\"stage\":\"",
                    bot.bot_id, bot.bot_index
                );
                write_json_escaped(out, bot.stage);
                if bot.suppressed > 0 {
                    let _ = write!(out, "\",\"suppressed\":{},\"msg\":\"", bot.suppressed);
                } else {
                    let _ = write!(out, "\",\"msg\":\"");
                }
            } else {
                let _ = write!(out, "\",\"msg\":\"");
            }
            write_json_escaped(out, &rec.message);
            let _ = writeln!(out, "\"}}");
        }
    }
}

fn write_json_escaped(out: &mut Vec<u8>, s: &str) {
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if c.is_control() => {}
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
}

/// 异常日志采样限频器：按固定槽位键限制相同错误的刷屏速率，并统计被抑制条数。
#[derive(Debug)]
pub struct LogThrottle {
    interval_ns: u64,
    last_emit_ns: Vec<u64>,
    suppressed: Vec<u64>,
}

impl LogThrottle {
    /// 创建固定槽位数量的限频器（零热路径堆分配）。
    ///
    /// 前 `FRAMEWORK_THROTTLE_SLOTS` 个槽位归框架保留，后续 `user_slots` 个归业务用例使用。
    pub fn new(user_slots: usize, interval: Duration) -> Self {
        let count = FRAMEWORK_THROTTLE_SLOTS + user_slots.max(1);
        let interval_ns = interval.as_nanos().min(u128::from(u64::MAX)) as u64;
        Self {
            interval_ns,
            last_emit_ns: vec![0; count],
            suppressed: vec![0; count],
        }
    }

    /// 框架内部槽位限频检查（槽位范围 `0..FRAMEWORK_THROTTLE_SLOTS`）。
    #[inline]
    pub fn allow_internal(&mut self, slot: usize, now_ns: u64) -> Option<u64> {
        let idx = slot % FRAMEWORK_THROTTLE_SLOTS;
        self.allow_raw(idx, now_ns)
    }

    /// 业务侧槽位限频检查（自动跳过框架保留段，与框架槽位永不冲突）。
    #[inline]
    pub fn allow_user(&mut self, slot: usize, now_ns: u64) -> Option<u64> {
        let user_count = self.last_emit_ns.len() - FRAMEWORK_THROTTLE_SLOTS;
        let idx = FRAMEWORK_THROTTLE_SLOTS + (slot % user_count);
        self.allow_raw(idx, now_ns)
    }

    /// 兼容旧调用（映射到业务槽位段）。
    #[inline]
    pub fn allow(&mut self, slot: usize, now_ns: u64) -> Option<u64> {
        self.allow_user(slot, now_ns)
    }

    #[inline]
    fn allow_raw(&mut self, idx: usize, now_ns: u64) -> Option<u64> {
        let last = self.last_emit_ns[idx];
        if last == 0 || now_ns.saturating_sub(last) >= self.interval_ns {
            self.last_emit_ns[idx] = now_ns.max(1);
            let sup = self.suppressed[idx];
            self.suppressed[idx] = 0;
            Some(sup)
        } else {
            self.suppressed[idx] = self.suppressed[idx].saturating_add(1);
            None
        }
    }
}

/// 输出框架/集群错误日志（业务机器人请使用 `ctx.log_error` / `ctx.error_throttled`）。
#[macro_export]
macro_rules! midge_error {
    ($target:expr, $($arg:tt)+) => {
        if $crate::log::enabled($crate::log::LogLevel::Error) {
            $crate::log::emit($crate::log::LogLevel::Error, $target, format_args!($($arg)+));
        }
    };
}

/// 输出框架/集群警告日志（业务机器人请使用 `ctx.log_warn` / `ctx.warn_throttled`）。
#[macro_export]
macro_rules! midge_warn {
    ($target:expr, $($arg:tt)+) => {
        if $crate::log::enabled($crate::log::LogLevel::Warn) {
            $crate::log::emit($crate::log::LogLevel::Warn, $target, format_args!($($arg)+));
        }
    };
}

/// 输出框架/集群常规运行日志（禁止在收发包热循环内使用）。
#[macro_export]
macro_rules! midge_info {
    ($target:expr, $($arg:tt)+) => {
        if $crate::log::enabled($crate::log::LogLevel::Info) {
            $crate::log::emit($crate::log::LogLevel::Info, $target, format_args!($($arg)+));
        }
    };
}

/// 输出框架/集群调试日志（仅限小规模联调，批量跑测禁止开启 debug 级别）。
#[macro_export]
macro_rules! midge_debug {
    ($target:expr, $($arg:tt)+) => {
        if $crate::log::enabled($crate::log::LogLevel::Debug) {
            $crate::log::emit($crate::log::LogLevel::Debug, $target, format_args!($($arg)+));
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_throttle_isolates_framework_and_user_slots() {
        let mut throttle = LogThrottle::new(4, Duration::from_secs(1));
        assert_eq!(throttle.allow_internal(0, 100), Some(0));
        // 业务槽位 0 与框架槽位 0 隔离，不应被抑制。
        assert_eq!(throttle.allow_user(0, 100), Some(0));
        assert_eq!(throttle.allow_user(0, 200_000_000), None);
        assert_eq!(throttle.allow_user(0, 500_000_000), None);
        assert_eq!(throttle.allow_user(0, 1_100_000_000), Some(2));
    }

    #[test]
    fn json_format_includes_scope_case_and_bot_context() {
        let mut out = Vec::new();
        let rec = LogRecord {
            ts_ms: 123456,
            level: LogLevel::Warn,
            scope: LogScope::Bot,
            target: "combat",
            bot: Some(BotLogMeta {
                bot_id: 10042,
                bot_index: 42,
                stage: "battle",
                suppressed: 7,
            }),
            message: "skill \"timeout\"\nline2".to_string(),
        };
        format_record(
            &mut out,
            LogFormat::Json,
            "run-1",
            "login_smoke",
            "node-01",
            &rec,
        );
        let line = String::from_utf8(out).unwrap();
        assert!(line.contains("\"run_id\":\"run-1\""));
        assert!(line.contains("\"case\":\"login_smoke\""));
        assert!(line.contains("\"instance_id\":\"node-01\""));
        assert!(line.contains("\"scope\":\"bot\""));
        assert!(line.contains("\"bot_id\":10042"));
        assert!(line.contains("\"bot_index\":42"));
        assert!(line.contains("\"stage\":\"battle\""));
        assert!(line.contains("\"suppressed\":7"));
        assert!(line.contains("skill \\\"timeout\\\"\\nline2"));
    }
}
