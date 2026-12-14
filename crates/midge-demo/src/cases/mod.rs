//! 业务压测用例集合（通过静态注册暴露给 CLI `--case <name>`）。

pub mod game_duplex;
pub mod http_login;
pub mod tcp_echo;
pub mod udp_burst;
