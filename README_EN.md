# midge

English | [简体中文](README.md)

**midge** is a single-core, high-density stateful long-connection load-testing bot framework written in Rust, purpose-built for game servers, IM systems, real-time streaming backends, and H5/mini-game WebSocket workloads.

## Highlights

- **Strict Single-Process, Single-Core (Share-Nothing)**: The load loop runs on a single OS thread (optional Linux `MIDGE_CPU_CORE` pinning applied *after* background monitor/log threads spawn), eliminating cross-core task stealing, cache bouncing, and mutex contention. Scale horizontally by launching multiple pinned processes with staggered `MIDGE_BOT_ID_START` ranges and a shared `MIDGE_RUN_ID`.
- **`gnet`-Style Shared Hot Buffers + Lazy Read + 32-Byte `ConnHot` / `TaskSlot`**:
  - Idle connections hold **0 bytes** of read/write buffers.
  - Complete packets are parsed directly inside process-wide L1/L2-hot scratch buffers; only partial frames or socket backpressure check out buffers from a two-tier `BufPool` and return them immediately once drained.
  - At 4,000 live stateful TCP bots (~86k pkt/s with per-packet timeouts, RTT histograms, TTL map, slow-poll attribution, and async JSON logging enabled): `0` errors, `0` slow polls, and **26.9 MB** macOS `peak memory footprint` (see [docs/BENCHMARK.md](docs/BENCHMARK.md) for local baselines, historical comparison notes, and reproduction caveats).
- **Script-First Authoring & Pull-Based Full-Duplex**: Write cases through a single `midge::script(run)` entry (plain `async fn`) paired with zero-dependency declarative `case_spec!` / `env_group!` macros (compile-time `_ms`/`_sec`/`_addr`/`_rate` unit checks, strongly-bound metric/stage slots, no OOP factory shells or fluent chains). The engine never implicitly restarts bots on error—one-time setup and reconnect loops (`ctx.backoff`, `err.is_transient_network()`) remain explicit in business code. Drive multi-stage full-duplex protocols with single-future pull event loops (`TcpEvents` / `TlsEvents` / `WsEvents` + flat `EventsConfig`) and bounded `RpcTracker<K>` (per-protocol `midge_rpc_*` counters + exact in-flight conservation; legacy `select2`/`select3_fair` and `run_*_duplex` remain supported — see `crates/midge-demo/src/client.rs` and `crates/midge-demo/src/cases/game_duplex.rs`).
- **Zero-Copy Frame Skipping & Partial Protobuf Decoding**: Skip uninteresting broadcasts (`Skip(n)`) or stream-discard giant snapshots (`SkipStreaming` — e.g., 2,000 full-duplex bots skipping **565.1 MB** of 24 KiB snapshot payloads out of **591.9 MB** total RX in 10s at **10.6 MB** macOS `peak memory footprint`), paired with built-in zero-alloc `midge::pb_wire::PbCursor` for partial wire-format Protobuf field decoding.
- **Anti-Distortion Scheduling & Observability**: Globally-anchored cancellation-safe `StaggeredTicker`, O(1) FIFO GCRA `RateLimiter` (zero thundering herd), 64-bit bitmapped `TimingWheel`, per-socket wire timestamps, whitelisted fixed-bucket Prometheus Histograms, categorized error counters, inline per-task slow-poll attribution (`TaskSlot`), Unix self-pipe async-signal-safe draining, and a ready-to-import Grafana dashboard (`deploy/grafana/midge-dashboard.json`).
- **Container / Loki / AI-Native Logging**: Defaults to NDJSON on `stdout` with explicit `scope` isolation (`engine` / `cluster` / `metrics` vs `bot`), automatically injecting `run_id`, `case`, `instance_id`, `bot_id`, `bot_index`, and `stage`.
- **AI-First Guardrails & Onboarding Skill**: Single source of truth in [AGENTS.md](AGENTS.md), portable onboarding workflow in [.agents/skills/midge-onboard/SKILL.md](.agents/skills/midge-onboard/SKILL.md), dual-layer `clippy.toml` rules, and self-describing `EnvSchema` (`--describe-env`).

## Quick Start

> **Prerequisite (macOS / Linux)**: Raise the open file descriptor limit (`ulimit -n 8192`) before running 2,000+ concurrent connections.

```bash
ulimit -n 8192

# Run full quality gate (fmt + clippy across all feature matrices + unit/adversarial/e2e tests)
./scripts/check.sh

# Build release binaries
cargo build --release --workspace

# List registered cases & inspect typed env var schema
./target/release/midge-demo --list-cases
./target/release/midge-demo --case game_duplex --describe-env

# Optional (start BEFORE the run so Prometheus scrapes live metrics; bound to 127.0.0.1 only):
docker compose -f deploy/docker-compose.yml up -d

# Start local mock server + run 2,000 full-duplex game bots
# Note: on macOS / Windows Docker Desktop, 127.0.0.1:9100 is reachable via host.docker.internal.
# On Linux Docker bridge networks, bind --metrics-addr 0.0.0.0:9100 (or your docker0 bridge IP) instead.
./target/release/midge-bench-server &
GAME_DUPLEX_TARGET_ADDR=127.0.0.1:19001 GAME_DUPLEX_LOGIN_RATE=5000 \
  ./target/release/midge-demo \
    --case game_duplex \
    --run-id demo-001 \
    --bots 2000 \
    --spawn-rate 1000 \
    --duration-sec 30 \
    --metrics-addr 127.0.0.1:9100
```

## Troubleshooting

| Symptom / Error | Typical Cause | Resolution |
|---|---|---|
| `Too many open files` (`EMFILE`) | Process FD limit below `bots` | Run `ulimit -n 8192` (or set container `nofile` limit) |
| `BufOverflow` | Frame exceeds default 8 KiB overflow cap | Raise `--conn-buf-bytes` / `MIDGE_CONN_BUF_BYTES` for frames you must parse; use `ParseDecision::SkipStreaming` for large frames you skip |
| `TableFull` | `BoundedTtlMap` in-flight slots exhausted | Investigate server packet drops/timeouts, or raise map capacity / shorten per-request TTL |
| `slow_poll` (`midge_slow_poll_total > 0`) | Single task `poll` exceeded `MIDGE_SLOW_POLL_WARN_MS` (default 5ms) | Inspect `bot_id` / `stage` in warning logs for blocking I/O, DNS calls, full PB decode, or heavy CPU loops |

## Optional Cargo Features

Zero unused dependencies by default:

- `tls`: Non-blocking single-core `TlsHandle` & `connect_https` (`rustls` + `ring`, `&self` full-duplex friendly, single `state_waker`, cancel-safe atomic enqueue for normal writes `<= pending_plain_cap`, full 16 KiB TLS record drain, and `Draining`-safe graceful flush).
- `ws`: Zero-`unsafe` RFC 6455 WebSocket client with `getrandom` CSPRNG masking (`connect_ws`, `run_ws_duplex`, plus `connect_wss` when combined with `tls`; `recv_message*`, `run_ws_duplex`, and normal frames `<= 256 KiB` are cancel-safe—including waking an already-parked `recv_message` to flush a cancelled concurrent normal send—while only mid-stream cancellation of oversized `> 256 KiB` frames poisons the connection; non-standard peer Close frames close cleanly as `Closed`).
- `cluster-bus`: Single non-blocking TCP control & cross-process broadcast channel compatible with `proto/midge_cluster.proto` (`--cluster-addr`, `UpdateRate`, `PauseSpawn`/`ResumeSpawn`, `GracefulStop`, truthful `ControlAck`, `Barrier`, and batched `BroadcastEvent` publishing).

## Documentation

- Engineering & AI Contract: [AGENTS.md](AGENTS.md)
- Architecture & Cache Layout: [docs/DESIGN.md](docs/DESIGN.md)
- Benchmarks & Reference Notes: [docs/BENCHMARK.md](docs/BENCHMARK.md)

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution details.
