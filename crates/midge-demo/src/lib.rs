//! `midge-demo`：业务接入黄金模板库，导出示例公共流程（`flows/`）与静态用例注册表。

pub mod cases;
pub mod flows;
pub mod proto;

use midge::CaseRegistry;

/// 构建包含全部示例用例的静态注册表。
pub fn build_demo_registry() -> CaseRegistry {
    let mut registry = CaseRegistry::new();
    registry
        .register(cases::tcp_echo::TcpEchoCase)
        .register(cases::game_duplex::GameDuplexCase)
        .register(cases::udp_burst::UdpBurstCase)
        .register(cases::http_login::HttpLoginCase);
    registry
}
