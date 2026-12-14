#!/usr/bin/env bash
set -euo pipefail

# midge 全量质量门禁脚本：格式检查 + Clippy 静态检查（全 feature 矩阵）+ 单元测试/集成测试。
export PATH="$HOME/.cargo/bin:$PATH"

echo "==> [1/3] cargo fmt check"
cargo fmt --all -- --check

echo "==> [2/3] cargo clippy (workspace + tls + ws + cluster-bus + all-features)"
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p midge --all-targets --features cluster-bus -- -D warnings
cargo clippy -p midge --all-targets --features tls -- -D warnings
cargo clippy -p midge --all-targets --features ws -- -D warnings
cargo clippy -p midge --all-targets --all-features -- -D warnings

echo "==> [3/3] cargo test (workspace + all-features)"
cargo test --workspace
cargo test -p midge --all-features

echo "==> 全部质量门禁通过"
