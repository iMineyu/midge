//! 可复用的 TCP 网关连接与登录公共环境变量组。
//!
//! 通过单层 `env_group!` 在多个长连接用例间共享参数定义，展开时自动冠以各自用例前缀
//! （例如 `TCP_ECHO_TARGET_ADDR`、`GAME_DUPLEX_TARGET_ADDR`），消除跨用例复制漂移。

use std::net::SocketAddr;
use std::time::Duration;

use midge::{SharedRate, env_group};

env_group! {
    /// TCP 游戏网关基础连接与登录限速配置组。
    pub TcpGatewayEnv {
        /// Target TCP gateway address (IP:PORT or HOST:PORT, e.g. 127.0.0.1:19001)
        target_addr: SocketAddr,
        /// Target login zone ID
        zone_id: u32 = 1,
        /// Connect, read-idle, and per-request timeout in milliseconds
        timeout_ms: Duration = 3000,
        /// Per-process shared login rate limit (logins/sec, burst 16)
        login_rate: SharedRate<16> = 500.0,
    }
}
