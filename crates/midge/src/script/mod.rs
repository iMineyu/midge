//! Ergonomic scripted case authoring layer (`async fn` scripts + `case_spec!` / `env_group!`).
//!
//! Preserves zero hot-path allocation and compiles down to the existing `BotCase` / `CaseFactory`
//! / `BotSession` runtime contracts without OOP boilerplate or fluent builder chains.

#![deny(missing_docs)]

mod adapter;
mod macros;
mod param;

pub use adapter::{
    CaseSpec, EnvGroup, require_metric_slot, require_stage_slot, script, validate_declared_slots,
};
pub use param::{
    Param, ParamDefault, ParamKind, SharedRate, build_env_var_name, duration_unit_code,
    format_param_default, is_valid_param_field, join_doc_lines, trim_ascii_const,
};

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use crate::env::MapEnv;
    use crate::log::LogLevel;
    use crate::runner::{BotCase, CaseRegistry, EngineConfig, run_case};
    use crate::runtime::BotCtx;
    use crate::{MidgeError, Result, case_spec, env_group};

    use super::*;

    env_group! {
        pub TestGatewayEnv {
            /// Target TCP server address
            target_addr: SocketAddr,
            /// Zone number
            zone_id: u32 = 1,
            /// Shared login rate (ops/sec)
            login_rate: SharedRate<16> = 500.0,
            /// Heartbeat interval (ms)
            heartbeat_ms: Duration = 500,
        }
    }

    fn validate_battle(cfg: &BattleCfg) -> Result<()> {
        if cfg.match_sec < Duration::from_secs(1) {
            return Err(MidgeError::InvalidEnv("match_sec too small".into()));
        }
        Ok(())
    }

    case_spec! {
        /// Battle load test with stages before metrics and trailing commas.
        battle_rev as BattleCfg {
            group gateway: TestGatewayEnv;
            env {
                /// Match wait deadline (sec)
                match_sec: Duration = 30,
                /// Action interval (ms)
                action_ms: Duration = "200",
                /// Enable flag
                enable_extra: bool = true,
                /// Label tag
                tag: String = "alpha",
            },
            stages { login, battle, },
            metrics { login, skill, },
            validate validate_battle,
        }
    }

    case_spec! {
        /// Minimal spec with empty env and no metrics/stages blocks.
        minimal_empty as MinimalCfg {
            env {}
        }
    }

    mod vis_check {
        use crate::case_spec;

        case_spec! {
            /// Visibility check for pub(crate) Config sharing across modules.
            vis_demo as pub(crate) VisCfg {
                env {}
                metrics { ping }
                stages { ready }
            }
        }
    }

    #[test]
    fn case_spec_and_env_group_bind_schema_units_and_slots() {
        let vis_env = vis_check::VisCfg::env_schema()
            .load_from(&MapEnv::new())
            .unwrap();
        let vis_reg = crate::metrics::MetricRegistry::new(
            vis_check::VisCfg::METRIC_WHITELIST,
            vis_check::VisCfg::STAGE_NAMES,
        );
        let vis_cfg = vis_check::VisCfg::from_env(&vis_env, &vis_reg).unwrap();
        assert_eq!(vis_cfg.metrics.ping.0, 0);
        assert_eq!(vis_cfg.stages.ready.0, 0);
        let schema = BattleCfg::env_schema();
        schema.validate_schema().unwrap();
        let rendered = schema.render_description(BattleCfg::DESCRIPTION);
        assert!(rendered.contains("BATTLE_REV_TARGET_ADDR"));
        assert!(rendered.contains("BATTLE_REV_MATCH_SEC"));
        assert!(rendered.contains("BATTLE_REV_ENABLE_EXTRA"));
        assert!(rendered.contains("BATTLE_REV_TAG"));
        assert!(rendered.contains("default: alpha"));
        assert!(!rendered.contains("default: \"alpha\""));

        let mut env_map = MapEnv::new();
        env_map.insert("BATTLE_REV_TARGET_ADDR", "127.0.0.1:19001");
        let validated = schema.load_from(&env_map).unwrap();
        let reg = crate::metrics::MetricRegistry::new(
            BattleCfg::METRIC_WHITELIST,
            BattleCfg::STAGE_NAMES,
        );
        let cfg = BattleCfg::from_env(&validated, &reg).unwrap();

        assert_eq!(
            cfg.gateway.target_addr,
            "127.0.0.1:19001".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(cfg.gateway.zone_id, 1);
        assert_eq!(cfg.gateway.login_rate.name(), "login_rate");
        assert_eq!(cfg.gateway.login_rate.burst(), 16);
        assert_eq!(cfg.gateway.heartbeat_ms, Duration::from_millis(500));
        assert_eq!(cfg.match_sec, Duration::from_secs(30));
        assert_eq!(cfg.action_ms, Duration::from_millis(200));
        assert!(cfg.enable_extra);
        assert_eq!(cfg.tag, "alpha");
        assert_eq!(cfg.metrics.login.0, 0);
        assert_eq!(cfg.metrics.skill.0, 1);
        assert_eq!(cfg.stages.login.0, 0);
        assert_eq!(cfg.stages.battle.0, 1);

        let mut registered_limiters = Vec::new();
        cfg.configure_limiters(&mut |name, rate, burst| {
            registered_limiters.push((name.to_string(), rate, burst));
        });
        assert_eq!(registered_limiters.len(), 1);
        assert_eq!(registered_limiters[0].0, "login_rate");
        assert_eq!(registered_limiters[0].2, 16);

        assert!(MinimalCfg::env_schema().validate_schema().is_ok());
    }

    #[test]
    fn try_register_rejects_duplicate_case_names_and_script_runs() {
        static RUNS: AtomicUsize = AtomicUsize::new(0);

        async fn run_minimal(ctx: &mut BotCtx, _cfg: &MinimalCfg) -> Result<()> {
            RUNS.fetch_add(1, Ordering::Relaxed);
            ctx.sleep_ms(1).await?;
            Ok(())
        }

        let mut reg = CaseRegistry::new();
        reg.try_register(script(run_minimal)).unwrap();
        assert!(reg.try_register(script(run_minimal)).is_err());

        let case = script(run_minimal);
        let cfg = EngineConfig {
            run_id: "test-script-stateless".to_string(),
            bots: 2,
            spawn_rate: 100.0,
            duration_sec: 2,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&case, cfg, &MapEnv::new()).unwrap();
        assert_eq!(report.final_metrics.errors_total, 0);
        assert_eq!(RUNS.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn script_runs_once_exposes_ctx_primitives_and_does_not_implicitly_restart() {
        static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
        static SAW_CONN_BUF: AtomicUsize = AtomicUsize::new(0);

        async fn run_once(ctx: &mut BotCtx, _cfg: &MinimalCfg) -> Result<()> {
            assert!(ctx.bot_id() >= 100);
            SAW_CONN_BUF.store(ctx.conn_buf_bytes(), Ordering::Relaxed);
            let mut backoff = ctx.backoff(10, 40);
            assert!(backoff.next_delay() >= Duration::from_millis(5));
            ATTEMPTS.fetch_add(1, Ordering::Relaxed);
            Err(MidgeError::custom_static("fatal business error"))
        }

        let case = script(run_once);
        assert_eq!(case.name(), "minimal_empty");
        let cfg = EngineConfig {
            run_id: "test-script-no-implicit-restart".to_string(),
            bots: 1,
            bot_id_start: 100,
            conn_buf_cap: 16384,
            spawn_rate: 100.0,
            duration_sec: 2,
            log_level: LogLevel::Warn,
            summary_interval_sec: 0,
            install_signal_handlers: false,
            ..EngineConfig::default()
        };
        let report = run_case(&case, cfg, &MapEnv::new()).unwrap();
        assert_eq!(ATTEMPTS.load(Ordering::Relaxed), 1);
        assert_eq!(SAW_CONN_BUF.load(Ordering::Relaxed), 16384);
        assert_eq!(report.final_metrics.errors_total, 1);
        assert_eq!(report.final_metrics.active_bots, 0);
    }
}
