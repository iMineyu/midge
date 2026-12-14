//! 可复用的业务公共子流程（如登录鉴权、网关参数组、优雅登出等）。
//!
//! 规范要求：会在多个用例中复用的流程一律沉淀到 `flows/`，禁止在 `cases/` 间复制粘贴。

pub mod gateway;
pub mod login;
pub mod logout;
