#!/usr/bin/env bash
set -euo pipefail

# midge 单核本地基准回归脚本：自动编译 Release、启动本地 Mock 服务端并跑四组代表性场景。
export PATH="$HOME/.cargo/bin:$PATH"

# 尝试调高本 shell 的文件描述符软上限，避免 macOS 默认 256 限制高并发连接数。
ulimit -n 8192 2>/dev/null || true

echo "==> 编译 Release 二进制"
cargo build --release --workspace

./target/release/midge-bench-server >/tmp/midge_bench_srv.log 2>&1 &
SRV_PID=$!
trap 'kill $SRV_PID 2>/dev/null || true; wait $SRV_PID 2>/dev/null || true; rm -f /tmp/midge_bench_srv.log' EXIT
perl -e 'select(undef,undef,undef,0.2)'

echo ""
echo "=== [1/4] TCP 有状态长连接：1000 Bots / 10ms 周期 / 5s（含登录限速 + 无回包 TTL 表） ==="
TCP_ECHO_TARGET_ADDR=127.0.0.1:19001 \
TCP_ECHO_INTERVAL_MS=10 \
TCP_ECHO_LOGIN_RATE=2000 \
./target/release/midge-demo \
  --case tcp_echo \
  --run-id bench-tcp-1k \
  --bots 1000 \
  --spawn-rate 800 \
  --duration-sec 5 \
  --log-format text \
  --summary-interval-sec 1

echo ""
echo "=== [2/4] TCP 高密度连接：2000 Bots / 25ms 周期 / 5s ==="
TCP_ECHO_TARGET_ADDR=127.0.0.1:19001 \
TCP_ECHO_INTERVAL_MS=25 \
TCP_ECHO_LOGIN_RATE=2000 \
./target/release/midge-demo \
  --case tcp_echo \
  --run-id bench-tcp-2k \
  --bots 2000 \
  --spawn-rate 1000 \
  --duration-sec 5 \
  --log-format text \
  --summary-interval-sec 1

echo ""
echo "=== [3/4] UDP 高频批处理：500 Bots / batch=4 / 10ms 周期 / 4s ==="
UDP_BURST_TARGET_ADDR=127.0.0.1:19002 \
UDP_BURST_INTERVAL_MS=10 \
UDP_BURST_BATCH_COUNT=4 \
UDP_BURST_WAIT_REPLY=false \
./target/release/midge-demo \
  --case udp_burst \
  --run-id bench-udp-burst \
  --bots 500 \
  --spawn-rate 5000 \
  --duration-sec 4 \
  --log-format text \
  --summary-interval-sec 1

echo ""
echo "=== [4/4] HTTP/1.1 Keep-Alive：500 Bots / 20ms 周期 / 4s ==="
HTTP_LOGIN_TARGET_ADDR=127.0.0.1:19003 \
HTTP_LOGIN_INTERVAL_MS=20 \
./target/release/midge-demo \
  --case http_login \
  --run-id bench-http-ka \
  --bots 500 \
  --spawn-rate 800 \
  --duration-sec 4 \
  --log-format text \
  --summary-interval-sec 1
