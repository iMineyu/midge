//! `midge-demo`：业务接入黄金模板库，示范 `proto/` + `client/` + `flows/` + `cases/` 四层分工。

pub mod cases;
pub mod client;
pub mod flows;
pub mod proto;

use midge::CaseRegistry;

/// 构建包含全部示例用例的静态注册表（使用 `try_register` 严禁重名覆盖）。
pub fn build_demo_registry() -> CaseRegistry {
    let mut registry = CaseRegistry::new();
    registry
        .try_register(cases::tcp_echo::case())
        .expect("register tcp_echo");
    registry
        .try_register(cases::game_duplex::case())
        .expect("register game_duplex");
    registry
        .try_register(cases::udp_burst::case())
        .expect("register udp_burst");
    registry
        .try_register(cases::http_login::case())
        .expect("register http_login");
    registry
}
