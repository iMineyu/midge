//! 统一命令行入口与 `MIDGE_*` 框架环境变量解析。
//!
//! 优先级规则：命令行参数 > `MIDGE_*` 环境变量 > 默认值。
//! `--help` / `--list-cases` / `--describe-env` 及命令行显式覆盖的参数不会受无效环境变量干扰。

use std::io::{self, Write};
use std::net::SocketAddr;

use crate::env::{EnvSource, OsEnv};
use crate::error::{MidgeError, Result};
use crate::log::{LogFormat, LogLevel};
use crate::runner::{CaseRegistry, EngineConfig, ErrorPolicy, run_case};

/// 解析后的命令行动作。
#[derive(Debug)]
pub enum CliAction {
    Help,
    ListCases,
    DescribeEnv {
        case_name: String,
    },
    Run {
        case_name: String,
        config: Box<EngineConfig>,
    },
}

/// 执行统一 CLI 入口（供业务二进制 `main()` 直接调用）。
pub fn run_cli(registry: &CaseRegistry) -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let action = parse_cli_args(&args, &OsEnv)?;
    let mut stdout = io::stdout().lock();

    match action {
        CliAction::Help => {
            let _ = write!(stdout, "{}", render_help());
            Ok(())
        }
        CliAction::ListCases => {
            let _ = writeln!(stdout, "已注册的压测用例:");
            for case in registry.iter() {
                let _ = writeln!(stdout, "  - {}: {}", case.name(), case.description());
            }
            Ok(())
        }
        CliAction::DescribeEnv { case_name } => {
            let case = registry
                .find(&case_name)
                .ok_or_else(|| MidgeError::CaseNotFound(case_name.clone()))?;
            let schema = case.env_schema();
            schema.validate_schema()?;
            let _ = write!(stdout, "{}", schema.render_description(case.description()));
            Ok(())
        }
        CliAction::Run { case_name, config } => {
            let case = registry
                .find(&case_name)
                .ok_or_else(|| MidgeError::CaseNotFound(case_name.clone()))?;
            drop(stdout);
            let _report = run_case(case, *config, &OsEnv)?;
            Ok(())
        }
    }
}

#[derive(Default)]
struct CliOverrides {
    case_name: Option<String>,
    run_id: Option<String>,
    instance_id: Option<String>,
    bots: Option<u32>,
    spawn_rate: Option<f64>,
    duration_sec: Option<u64>,
    bot_id_start: Option<u64>,
    cpu_core: Option<usize>,
    conn_buf_cap: Option<usize>,
    slow_poll_warn_ms: Option<u64>,
    drain_timeout_ms: Option<u64>,
    log_level: Option<LogLevel>,
    log_format: Option<LogFormat>,
    metrics_addr: Option<SocketAddr>,
    pushgateway_url: Option<String>,
    summary_interval_sec: Option<u64>,
    cluster_addr: Option<SocketAddr>,
    cluster_role: Option<String>,
    summary_json_path: Option<String>,
    error_policy: Option<ErrorPolicy>,
    list_cases: bool,
    describe_env: bool,
}

/// 纯函数解析命令行参数与 `MIDGE_*` 环境变量（命令行优先，且不被无关坏环境变量阻断）。
pub fn parse_cli_args(args: &[String], env: &dyn EnvSource) -> Result<CliAction> {
    // 1. 先解析命令行参数：遇到 --help / --list-cases / --describe-env 立刻响应，不被无关环境变量阻断。
    let mut cli = CliOverrides::default();
    let mut i = 0usize;

    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => return Ok(CliAction::Help),
            "--list-cases" => cli.list_cases = true,
            "--describe-env" => cli.describe_env = true,
            "--case" => {
                cli.case_name = Some(next_val(args, &mut i, "--case")?.to_string());
            }
            "--run-id" => {
                cli.run_id = Some(next_val(args, &mut i, "--run-id")?.to_string());
            }
            "--instance-id" => {
                cli.instance_id = Some(next_val(args, &mut i, "--instance-id")?.to_string());
            }
            "--bots" => {
                cli.bots = Some(parse_u32("--bots", next_val(args, &mut i, "--bots")?)?);
            }
            "--spawn-rate" => {
                cli.spawn_rate = Some(parse_f64(
                    "--spawn-rate",
                    next_val(args, &mut i, "--spawn-rate")?,
                )?);
            }
            "--duration-sec" => {
                cli.duration_sec = Some(parse_u64(
                    "--duration-sec",
                    next_val(args, &mut i, "--duration-sec")?,
                )?);
            }
            "--bot-id-start" => {
                cli.bot_id_start = Some(parse_u64(
                    "--bot-id-start",
                    next_val(args, &mut i, "--bot-id-start")?,
                )?);
            }
            "--cpu-core" => {
                cli.cpu_core =
                    Some(parse_u32("--cpu-core", next_val(args, &mut i, "--cpu-core")?)? as usize);
            }
            "--conn-buf-bytes" => {
                cli.conn_buf_cap = Some(parse_u32(
                    "--conn-buf-bytes",
                    next_val(args, &mut i, "--conn-buf-bytes")?,
                )? as usize);
            }
            "--slow-poll-warn-ms" => {
                cli.slow_poll_warn_ms = Some(parse_u64(
                    "--slow-poll-warn-ms",
                    next_val(args, &mut i, "--slow-poll-warn-ms")?,
                )?);
            }
            "--drain-timeout-ms" => {
                cli.drain_timeout_ms = Some(parse_u64(
                    "--drain-timeout-ms",
                    next_val(args, &mut i, "--drain-timeout-ms")?,
                )?);
            }
            "--log-level" => {
                let raw = next_val(args, &mut i, "--log-level")?;
                cli.log_level =
                    Some(LogLevel::parse(raw).ok_or_else(|| {
                        MidgeError::InvalidEnv(format!("无效 --log-level: {raw}"))
                    })?);
            }
            "--log-format" => {
                let raw = next_val(args, &mut i, "--log-format")?;
                cli.log_format =
                    Some(LogFormat::parse(raw).ok_or_else(|| {
                        MidgeError::InvalidEnv(format!("无效 --log-format: {raw}"))
                    })?);
            }
            "--metrics-addr" => {
                let raw = next_val(args, &mut i, "--metrics-addr")?;
                cli.metrics_addr = Some(parse_addr("--metrics-addr", raw)?);
            }
            "--pushgateway-url" => {
                cli.pushgateway_url =
                    Some(next_val(args, &mut i, "--pushgateway-url")?.to_string());
            }
            "--summary-interval-sec" => {
                cli.summary_interval_sec = Some(parse_u64(
                    "--summary-interval-sec",
                    next_val(args, &mut i, "--summary-interval-sec")?,
                )?);
            }
            "--cluster-addr" => {
                let raw = next_val(args, &mut i, "--cluster-addr")?;
                cli.cluster_addr = Some(parse_addr("--cluster-addr", raw)?);
            }
            "--cluster-role" => {
                cli.cluster_role = Some(next_val(args, &mut i, "--cluster-role")?.to_string());
            }
            "--summary-json" => {
                cli.summary_json_path = Some(next_val(args, &mut i, "--summary-json")?.to_string());
            }
            "--on-error" => {
                let raw = next_val(args, &mut i, "--on-error")?;
                cli.error_policy =
                    Some(ErrorPolicy::parse(raw).ok_or_else(|| {
                        MidgeError::InvalidEnv(format!("无效 --on-error: {raw}"))
                    })?);
            }
            other => {
                return Err(MidgeError::InvalidEnv(format!(
                    "未知命令行参数 `{other}`，请使用 --help 查看用法"
                )));
            }
        }
        i += 1;
    }

    if cli.list_cases {
        return Ok(CliAction::ListCases);
    }

    let selected = cli
        .case_name
        .or_else(|| env.get("MIDGE_CASE"))
        .ok_or_else(|| {
            MidgeError::InvalidEnv(
                "未指定压测用例，请传入 --case <name> 或设置环境变量 MIDGE_CASE（可用 --list-cases 查看）"
                    .to_string(),
            )
        })?;

    if cli.describe_env {
        return Ok(CliAction::DescribeEnv {
            case_name: selected,
        });
    }

    // 2. 仅对未被命令行显式覆盖的字段读取并校验对应 MIDGE_* 环境变量。
    let mut cfg = EngineConfig::default();

    if let Some(v) = cli.run_id {
        cfg.run_id = v;
    } else if let Some(v) = env.get("MIDGE_RUN_ID")
        && !v.trim().is_empty()
    {
        cfg.run_id = v;
    }

    if let Some(v) = cli.instance_id {
        cfg.instance_id = v;
    } else if let Some(v) = env.get("MIDGE_INSTANCE_ID")
        && !v.trim().is_empty()
    {
        cfg.instance_id = v;
    }

    if let Some(v) = cli.bots {
        cfg.bots = v;
    } else if let Some(v) = env.get("MIDGE_BOTS") {
        cfg.bots = parse_u32("MIDGE_BOTS", &v)?;
    }

    if let Some(v) = cli.spawn_rate {
        cfg.spawn_rate = v;
    } else if let Some(v) = env.get("MIDGE_SPAWN_RATE") {
        cfg.spawn_rate = parse_f64("MIDGE_SPAWN_RATE", &v)?;
    }

    if let Some(v) = cli.duration_sec {
        cfg.duration_sec = v;
    } else if let Some(v) = env.get("MIDGE_DURATION_SEC") {
        cfg.duration_sec = parse_u64("MIDGE_DURATION_SEC", &v)?;
    }

    if let Some(v) = cli.bot_id_start {
        cfg.bot_id_start = v;
    } else if let Some(v) = env.get("MIDGE_BOT_ID_START") {
        cfg.bot_id_start = parse_u64("MIDGE_BOT_ID_START", &v)?;
    }

    if let Some(v) = cli.cpu_core {
        cfg.cpu_core = Some(v);
    } else if let Some(v) = env.get("MIDGE_CPU_CORE") {
        cfg.cpu_core = Some(parse_u32("MIDGE_CPU_CORE", &v)? as usize);
    }

    if let Some(v) = cli.conn_buf_cap {
        cfg.conn_buf_cap = v;
    } else if let Some(v) = env.get("MIDGE_CONN_BUF_BYTES") {
        cfg.conn_buf_cap = parse_u32("MIDGE_CONN_BUF_BYTES", &v)? as usize;
    }

    if let Some(v) = cli.slow_poll_warn_ms {
        cfg.slow_poll_warn_ms = v;
    } else if let Some(v) = env.get("MIDGE_SLOW_POLL_WARN_MS") {
        cfg.slow_poll_warn_ms = parse_u64("MIDGE_SLOW_POLL_WARN_MS", &v)?;
    }

    if let Some(v) = cli.drain_timeout_ms {
        cfg.drain_timeout_ms = v;
    } else if let Some(v) = env.get("MIDGE_DRAIN_TIMEOUT_MS") {
        cfg.drain_timeout_ms = parse_u64("MIDGE_DRAIN_TIMEOUT_MS", &v)?;
    }

    if let Some(v) = cli.log_level {
        cfg.log_level = v;
    } else if let Some(v) = env.get("MIDGE_LOG_LEVEL") {
        cfg.log_level = LogLevel::parse(&v)
            .ok_or_else(|| MidgeError::InvalidEnv(format!("无效 MIDGE_LOG_LEVEL: {v}")))?;
    }

    if let Some(v) = cli.log_format {
        cfg.log_format = v;
    } else if let Some(v) = env.get("MIDGE_LOG_FORMAT") {
        cfg.log_format = LogFormat::parse(&v)
            .ok_or_else(|| MidgeError::InvalidEnv(format!("无效 MIDGE_LOG_FORMAT: {v}")))?;
    }

    if let Some(v) = cli.metrics_addr {
        cfg.metrics_addr = Some(v);
    } else if let Some(v) = env.get("MIDGE_METRICS_ADDR")
        && !v.trim().is_empty()
    {
        cfg.metrics_addr = Some(parse_addr("MIDGE_METRICS_ADDR", &v)?);
    }

    if let Some(v) = cli.pushgateway_url {
        cfg.pushgateway_url = Some(v);
    } else if let Some(v) = env.get("MIDGE_PUSHGATEWAY_URL")
        && !v.trim().is_empty()
    {
        cfg.pushgateway_url = Some(v);
    }

    if let Some(v) = cli.summary_interval_sec {
        cfg.summary_interval_sec = v;
    } else if let Some(v) = env.get("MIDGE_SUMMARY_INTERVAL_SEC") {
        cfg.summary_interval_sec = parse_u64("MIDGE_SUMMARY_INTERVAL_SEC", &v)?;
    }

    if let Some(v) = cli.cluster_addr {
        cfg.cluster_addr = Some(v);
    } else if let Some(v) = env.get("MIDGE_CLUSTER_ADDR")
        && !v.trim().is_empty()
    {
        cfg.cluster_addr = Some(parse_addr("MIDGE_CLUSTER_ADDR", &v)?);
    }

    if let Some(v) = cli.cluster_role {
        cfg.cluster_role = v;
    } else if let Some(v) = env.get("MIDGE_CLUSTER_ROLE")
        && !v.trim().is_empty()
    {
        cfg.cluster_role = v;
    }

    if let Some(v) = cli.summary_json_path {
        cfg.summary_json_path = Some(v);
    } else if let Some(v) = env.get("MIDGE_SUMMARY_JSON")
        && !v.trim().is_empty()
    {
        cfg.summary_json_path = Some(v);
    }

    if let Some(v) = cli.error_policy {
        cfg.error_policy = v;
    } else if let Some(v) = env.get("MIDGE_ON_ERROR") {
        cfg.error_policy = ErrorPolicy::parse(&v)
            .ok_or_else(|| MidgeError::InvalidEnv(format!("无效 MIDGE_ON_ERROR: {v}")))?;
    }

    Ok(CliAction::Run {
        case_name: selected,
        config: Box::new(cfg),
    })
}

fn next_val<'a>(args: &'a [String], i: &mut usize, flag: &str) -> Result<&'a str> {
    *i += 1;
    args.get(*i)
        .map(String::as_str)
        .ok_or_else(|| MidgeError::InvalidEnv(format!("参数 `{flag}` 缺少取值")))
}

fn parse_u32(name: &str, raw: &str) -> Result<u32> {
    raw.trim()
        .parse::<u32>()
        .map_err(|_| MidgeError::InvalidEnv(format!("`{name}` 需要 u32 整数，收到 `{raw}`")))
}

fn parse_u64(name: &str, raw: &str) -> Result<u64> {
    raw.trim()
        .parse::<u64>()
        .map_err(|_| MidgeError::InvalidEnv(format!("`{name}` 需要 u64 整数，收到 `{raw}`")))
}

fn parse_f64(name: &str, raw: &str) -> Result<f64> {
    raw.trim()
        .parse::<f64>()
        .map_err(|_| MidgeError::InvalidEnv(format!("`{name}` 需要浮点数，收到 `{raw}`")))
}

fn parse_addr(name: &str, raw: &str) -> Result<SocketAddr> {
    crate::env::resolve_socket_addr(raw).map_err(|_| {
        MidgeError::InvalidEnv(format!(
            "`{name}` 需要合法 IP:PORT 或 HOST:PORT 地址，收到 `{raw}`"
        ))
    })
}

fn render_help() -> &'static str {
    "midge - 单核高性能有状态长连接压测机器人框架

常用命令:
  --list-cases                      列出全部已注册的压测用例
  --case <name> --describe-env      打印指定用例的环境变量参数说明
  --case <name> [运行参数...]        启动压测用例

框架运行参数（均支持同名 MIDGE_* 环境变量，命令行优先）:
  --case <name>                     压测用例名（MIDGE_CASE）
  --run-id <id>                     跑测批次 ID，用于指标与日志归类（MIDGE_RUN_ID）
  --instance-id <id>                当前进程/容器实例标识（MIDGE_INSTANCE_ID）
  --bots <u32>                      单进程机器人总数，默认 100（MIDGE_BOTS）
  --spawn-rate <f64>                每秒平滑拉起机器人速率，默认 100（MIDGE_SPAWN_RATE）
  --duration-sec <u64>              压测时长秒数，0 表示持续运行直到收到停止信号（MIDGE_DURATION_SEC）
  --bot-id-start <u64>              起始 Bot ID，多进程水平扩展时错开账号段（MIDGE_BOT_ID_START）
  --cpu-core <u32>                  绑定的 CPU 核心编号，Linux 生效（MIDGE_CPU_CORE）
  --conn-buf-bytes <u32>            单连接溢出缓冲硬上限字节数，默认 8192（MIDGE_CONN_BUF_BYTES）
  --slow-poll-warn-ms <u64>         单任务 poll 慢卡顿告警阈值毫秒，0 关闭，默认 5（MIDGE_SLOW_POLL_WARN_MS）
  --drain-timeout-ms <u64>          优雅收尾最大等待毫秒数，默认 3000（MIDGE_DRAIN_TIMEOUT_MS）
  --on-error <restart|exit>         Bot 出错策略，默认 restart 带抖动指数退避（MIDGE_ON_ERROR）
  --log-level <level>               日志级别 error/warn/info/debug，默认 info（MIDGE_LOG_LEVEL）
  --log-format <json|text>          日志格式（输出到 stdout），默认 json（MIDGE_LOG_FORMAT）
  --metrics-addr <host:port>        Prometheus /metrics Pull 监听地址，支持域名（MIDGE_METRICS_ADDR）
  --pushgateway-url <url>           可选 Pushgateway 推送地址（MIDGE_PUSHGATEWAY_URL）
  --cluster-addr <host:port>        可选中央协调服务 TCP 地址，支持域名，需启用 cluster-bus（MIDGE_CLUSTER_ADDR）
  --cluster-role <role>             集群实例角色名，默认 worker（MIDGE_CLUSTER_ROLE）
  --summary-json <path>             可选退出时将原始运行统计导出为 JSON 文件（MIDGE_SUMMARY_JSON）
  --summary-interval-sec <u64>      定时摘要打印间隔秒数，0 关闭，默认 5（MIDGE_SUMMARY_INTERVAL_SEC）
"
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[test]
    fn cli_flags_override_invalid_midge_env_and_help_never_fails() {
        let mut env = MapEnv::new();
        env.insert("MIDGE_CASE", "tcp_echo")
            .insert("MIDGE_BOTS", "not-a-number")
            .insert("MIDGE_RUN_ID", "env-run-1");

        // --help 即使存在非法 MIDGE_BOTS 也不能报错，且默认收尾窗口常量与帮助文本保持一致。
        let help = parse_cli_args(&["--help".to_string()], &env).unwrap();
        assert!(matches!(help, CliAction::Help));
        let expected_drain = format!("默认 {}", crate::runner::DEFAULT_DRAIN_TIMEOUT_MS);
        assert!(
            render_help().contains(&expected_drain),
            "CLI 帮助文本默认收尾时间与 DEFAULT_DRAIN_TIMEOUT_MS 不一致"
        );
        assert_eq!(
            EngineConfig::default().drain_timeout_ms,
            crate::runner::DEFAULT_DRAIN_TIMEOUT_MS
        );

        // 命令行显式传入 --bots 时，覆盖非法 MIDGE_BOTS 环境变量并成功解析。
        let args = vec![
            "--bots".to_string(),
            "2000".to_string(),
            "--duration-sec".to_string(),
            "30".to_string(),
        ];
        let action = parse_cli_args(&args, &env).unwrap();
        match action {
            CliAction::Run { case_name, config } => {
                assert_eq!(case_name, "tcp_echo");
                assert_eq!(config.bots, 2000);
                assert_eq!(config.duration_sec, 30);
                assert_eq!(config.run_id, "env-run-1");
                assert_eq!(config.log_format, LogFormat::Json);
            }
            _ => panic!("expected Run action"),
        }
    }
}
