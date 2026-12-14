//! 单核异步运行时与连接资源模块。

pub(crate) mod coop;
pub(crate) mod ctx;
pub(crate) mod duplex;
pub mod events;
pub(crate) mod executor;
pub(crate) mod http;
pub(crate) mod reactor;
#[cfg(feature = "tls")]
pub(crate) mod tls;
#[cfg(feature = "ws")]
pub(crate) mod ws;

pub use ctx::{BotCtx, LimiterSlot, StaggeredTicker, TcpHandle, UdpHandle};
#[cfg(feature = "tls")]
pub use duplex::run_tls_duplex;
#[cfg(feature = "ws")]
pub use duplex::run_ws_duplex;
pub use duplex::{
    Either2, Either3, HeartbeatConfig, LoopControl, Select2, Select3, run_tcp_duplex, select2,
    select3, select3_fair,
};
#[cfg(feature = "tls")]
pub use events::TlsEvents;
#[cfg(feature = "ws")]
pub use events::WsEvents;
pub use events::{Deadline, Event, EventsConfig, TcpEvents};
pub use http::{HttpHandle, HttpResponseMeta};
pub use reactor::{DEFAULT_CONN_BUF_CAP, MAX_UDP_DATAGRAM_BYTES};
#[cfg(feature = "tls")]
pub use tls::{TlsConfig, TlsHandle};
#[cfg(feature = "ws")]
pub use ws::{WsHandle, WsOpcode};

/// 零拷贝流式拆包决策（协议无关的快速丢包与按需解析原语）。
///
/// 业务拆包闭包仅需读取包头关键字节即可做出三态决策：
/// - `Incomplete`：当前字节不足完整帧，等待后续网络数据；
/// - `Skip(n)`：帧已完整在缓冲中但不关心（如未入白名单广播包），零拷贝原地推进游标 `n` 字节并继续解下一帧；
/// - `SkipStreaming { header_bytes, remaining_body_bytes }`：已读包头确认是不关心的超大包（如 256 KiB 全量快照），
///   框架原地跳过包头并在共享热缓冲中直接流式丢弃后续 `remaining_body_bytes` 字节，连 `BufPool` 都不借用；
/// - `Emit(n, value)`：命中关心的协议包，消费 `n` 字节并返回部分解析结果 `value`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseDecision<T> {
    Incomplete,
    Skip(usize),
    SkipStreaming {
        header_bytes: usize,
        remaining_body_bytes: usize,
    },
    Emit(usize, T),
}
