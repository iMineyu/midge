//! `midge-demo` 命令行入口：静态注册业务用例并交由 `midge::cli` 统一启动。

use std::io::Write;
use std::process::ExitCode;

fn main() -> ExitCode {
    let registry = midge_demo::build_demo_registry();
    match midge::cli::run_cli(&registry) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(std::io::stderr(), "启动失败: {err}");
            ExitCode::FAILURE
        }
    }
}
