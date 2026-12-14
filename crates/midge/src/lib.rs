//! `midge`：面向有状态长连接（游戏服 / IM / 实时通信）的单核高性能压测机器人框架。
//!
//! 详细工程规范与 AI 业务接入契约见仓库根目录 `AGENTS.md` 与 `docs/DESIGN.md`。

pub mod cli;
#[cfg(feature = "cluster-bus")]
pub mod cluster;
pub mod data;
pub mod env;
pub mod error;
pub mod log;
pub mod metrics;
pub mod pb_wire;
pub mod rpc;
pub mod runner;
pub mod runtime;
pub mod script;
pub mod time;

#[cfg(feature = "cluster-bus")]
pub use cluster::ClusterBroadcast;
pub use data::{BoundedTtlMap, Resettable, ReusableBuf, RingQueue};
pub use env::MapEnv;
pub use error::{ErrorKind, MidgeError, Result};
pub use log::{LogFormat, LogLevel};
pub use metrics::{MetricSlot, StageSlot};
pub use rpc::{OnFull, RpcConfig, RpcTracker, Submit, Window as RpcWindow};
pub use runner::{
    BotCase, BotSession, CaseFactory, CaseRegistry, EngineConfig, RunReport, run_case,
};
pub use runtime::events;
pub use runtime::{
    BotCtx, Deadline, Either2, Either3, Event, EventsConfig, HeartbeatConfig, HttpHandle,
    HttpResponseMeta, LimiterSlot, LoopControl, ParseDecision, StaggeredTicker, TcpEvents,
    TcpHandle, UdpHandle, run_tcp_duplex, select2, select3, select3_fair,
};
#[cfg(feature = "tls")]
pub use runtime::{TlsConfig, TlsEvents, TlsHandle, run_tls_duplex};
#[cfg(feature = "ws")]
pub use runtime::{WsEvents, WsHandle, WsOpcode, run_ws_duplex};
pub use script::{CaseSpec, EnvGroup, Param, SharedRate, script};
pub use time::JitteredBackoff;
