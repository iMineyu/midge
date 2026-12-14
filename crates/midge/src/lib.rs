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
pub mod runner;
pub mod runtime;
pub mod time;

pub use error::{ErrorKind, MidgeError, Result};
pub use runner::{
    BotCase, BotSession, CaseFactory, CaseRegistry, EngineConfig, ErrorPolicy, RunReport,
};
pub use runtime::{
    BotCtx, Either2, Either3, HeartbeatConfig, HttpHandle, HttpResponseMeta, LimiterSlot,
    LoopControl, ParseDecision, StaggeredTicker, TcpHandle, UdpHandle, run_tcp_duplex, select2,
    select3, select3_fair,
};
#[cfg(feature = "tls")]
pub use runtime::{TlsConfig, TlsHandle, run_tls_duplex};
#[cfg(feature = "ws")]
pub use runtime::{WsHandle, WsOpcode, run_ws_duplex};
