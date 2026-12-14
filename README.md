# midge

[English](README_EN.md) | 简体中文

面向有状态长连接（游戏服、IM、实时通信、小游戏/H5 WebSocket）的**单核高密度压测机器人框架**（Rust）。

## 核心特性

- **严格单进程单核（Share-Nothing）**：主压测循环运行在单个 OS 线程（Linux 通过 `MIDGE_CPU_CORE` 绑定主线程，常驻后台线程在主线程绑核前创建以避免继承单一核掩码），彻底规避跨核任务窃取与锁竞争；单核跑满由外部水平多进程分片（`MIDGE_BOT_ID_START` 错开账号段，`MIDGE_RUN_ID` 统一归类指标与日志）。
- **`gnet` 式共享热缓冲 + Lazy Read + 32B `ConnHot` / `TaskSlot`**：空闲连接缓冲占用为 **0 字节**；常规整包收发全在常驻 L1/L2 Cache 的全局共享热缓冲完成，仅半包/背压按需向两档 `BufPool` 借块并即时归还。4,000 个活跃有状态 TCP 机器人单核实测（`~86k pkt/s`，全功能开启每包超时、RTT 直方图、TTL 在途表、慢 `poll` 监控与异步 JSON 日志）下零错误、零慢 poll，macOS `peak memory footprint` 仅 **26.9 MB**（详细本地基准、历史对照记录与边界说明见 [docs/BENCHMARK.md](docs/BENCHMARK.md)）。
- **脚本优先与拉取式全双工**：所有用例统一用单一 `midge::script(run)`（普通 `async fn`）+ 零额外依赖声明宏 `case_spec!` / `env_group!` 编写（编译期校验时间/地址/速率单位后缀、强绑定监控/阶段槽位、零 OOP 壳子与链式样板）；引擎绝不隐式重启 Bot，一次性初始化与断线重连策略由业务脚本通过 `ctx.backoff` / `err.is_transient_network()` 显式掌控；全双工默认采用单 Future 拉取事件循环 `TcpEvents` / `TlsEvents` / `WsEvents` + 平铺 `EventsConfig` 与 `RpcTracker<K>`（自动按协议白名单导出 `midge_rpc_*` 指标并保证在途计数守恒；同时保留 `select2` / `select3_fair` 与 `run_*_duplex` 兼容，黄金模板见 `crates/midge-demo/src/client.rs` 与 `crates/midge-demo/src/cases/game_duplex.rs`）。
- **协议无关零拷贝丢包与 Protobuf 零分配部分解析**：支持 `ParseDecision::Skip(n)` 与超大包流式跳过 `SkipStreaming`（2,000 机器人 10 秒跳过 **565.1 MB** 的 24 KiB 快照载荷 / 总下行 **591.9 MB**，macOS `peak memory footprint` 仅 **10.6 MB**），并内置公开的 `midge::pb_wire::PbCursor` 按 wire-format 只解析业务关心字段。
- **反相位波动与精准监控**：全局时钟网格锚定的 `StaggeredTicker`（取消安全）、O(1) FIFO 预约 `RateLimiter`（消除万级惊群）、wire 级收发时间戳、白名单固定桶 Prometheus Histogram、分类错误统计、慢 `poll` 监控（跨 `.await` 精准归属 `bot_id`/`stage`）、Unix self-pipe 异步信号安全停机与开箱即用的 Grafana Dashboard JSON。
- **容器 / Loki / AI 友好的结构化日志**：默认输出 **NDJSON 到 `stdout`**，强制区分 `scope="engine" | "cluster" | "metrics"` 与 `scope="bot"`（业务日志通过 `BotCtx` 自动附带 `run_id`、`case`、`instance_id`、`bot_id`、`bot_index`、`stage`）。
- **面向 AI 规范化接入**：通过根目录唯一规范真源 [AGENTS.md](AGENTS.md) + 业务接入 Skill [.agents/skills/midge-onboard/SKILL.md](.agents/skills/midge-onboard/SKILL.md) + 双层 `clippy.toml` 静态门禁 + 强类型 `EnvSchema`，确保 Claude / GPT / Gemini 稳定接入业务协议与编写用例。

## 仓库结构

```text
AGENTS.md                      # 唯一 AI 与工程规范真源（Claude / GPT / Gemini 通用）
.agents/skills/midge-onboard/  # AI 业务接入工作流 Skill（含 6 步接入指南与四级验收门禁）
LICENSE / NOTICE               # Apache-2.0 许可与署名声明
clippy.toml                    # 静态质量门禁规则（业务层额外禁用无界容器）
proto/midge_cluster.proto      # 可选单连接跨集群协同 Proto3 协议规范
deploy/                        # 开箱即用的 Grafana Dashboard JSON 与 Prometheus docker-compose
docs/DESIGN.md                 # 架构与 L1/L2 缓存设计文档
docs/BENCHMARK.md              # 单核性能基线、历史对照记录与云端 vCPU 容量参考
scripts/check.sh               # 一键全量质量门禁（fmt + clippy 全 feature + 单元/对抗/端到端测试）
scripts/bench.sh               # 一键本地 Release 压测基准脚本
crates/
  midge/                       # 框架核心 crate
  midge-demo/                  # 业务接入黄金模板（client + flows + tcp_echo/game_duplex/udp_burst/http_login + 对抗与注释契约测试）
  midge-bench-server/          # 本地轻量 Mock TCP/UDP/HTTP 服务端
```

## 快速开始

### 1. 运行全量质量门禁

```bash
./scripts/check.sh
```

### 2. 查看已注册用例与环境变量清单

```bash
cargo build --release --workspace

# 列出全部静态注册用例
./target/release/midge-demo --list-cases

# 导出指定用例的全部环境变量定义与中文说明（例如全双工游戏客户端黄金模板）
./target/release/midge-demo --case game_duplex --describe-env
```

### 3. 运行压测并接入 Grafana

> **前置条件（macOS / Linux）**：运行 2,000+ 长连接机器人前，请先放宽当前 shell 的文件描述符上限（`ulimit -n 8192`），避免触及默认 256 / 1024 FD 上限。

```bash
ulimit -n 8192

# 可选（需先启动，以便压测期间实时采集）：拉起仅绑定 127.0.0.1 的本地 Prometheus + Pushgateway + Grafana 预置看板（http://127.0.0.1:3000）
docker compose -f deploy/docker-compose.yml up -d

# 终端 1：启动本地 Mock TCP/UDP/HTTP 服务端
./target/release/midge-bench-server

# 终端 2：启动 2,000 个全双工游戏机器人（含托管心跳、PB 部分解析、24 KiB SkipStreaming 与优雅登出）
# 注：macOS / Windows Docker Desktop 可监听 127.0.0.1:9100；标准 Linux Docker bridge 环境请改为 --metrics-addr 0.0.0.0:9100（或 docker0 网桥 IP，例如 172.17.0.1:9100）以便 Prometheus 容器通过 host.docker.internal:9100 抓取。
GAME_DUPLEX_TARGET_ADDR=127.0.0.1:19001 \
GAME_DUPLEX_LOGIN_RATE=5000 \
./target/release/midge-demo \
  --case game_duplex \
  --run-id demo-001 \
  --bots 2000 \
  --spawn-rate 1000 \
  --duration-sec 30 \
  --metrics-addr 127.0.0.1:9100
```

## 常见故障排查

| 现象 / 错误 | 常见原因 | 处理方式 |
|---|---|---|
| `Too many open files` (`EMFILE`) | 进程 FD 上限低于 `bots` | 启动前执行 `ulimit -n 8192`（容器设置 `nofile` ulimit） |
| `BufOverflow` | 单帧长度超过默认 8 KiB 溢出缓冲上限 | 对必须完整接收的大包调大 `--conn-buf-bytes` / `MIDGE_CONN_BUF_BYTES`；对无需解析的超大推送改用 `ParseDecision::SkipStreaming` |
| `TableFull` | `BoundedTtlMap` 在途请求槽位满 | 排查服务端是否丢包/超时，或适当增大表容量 / 调短单请求 TTL |
| `slow_poll` 告警（`midge_slow_poll_total > 0`） | 某 Bot 单次 `poll` 超过 `MIDGE_SLOW_POLL_WARN_MS`（默认 5ms） | 根据告警日志自带的 `bot_id` / `stage` 排查同步阻塞、DNS 查询、大包全量反序列化或重 CPU 循环 |

## 可选 Cargo Features

默认构建零多余依赖，按需开启：

- `tls`：基于 `rustls`（`ring` 后端）的非阻塞单核 `TlsHandle` 与 `BotCtx::connect_https`（`&self` 全双工友好，单 `state_waker`，常规写入 `<= pending_plain_cap` 原子入队并取消安全，支持 16 KiB TLS Record 持续排空与 `Draining` 优雅收尾）。
- `ws`：零 `unsafe`、基于 `getrandom` CSPRNG 掩码的 RFC 6455 WebSocket 客户端（`BotCtx::connect_ws` / `run_ws_duplex`，配合 `tls` 自动启用 `BotCtx::connect_wss`；接收端、`run_ws_duplex` 与常规帧发送 `<= 256 KiB` 均取消安全——含接收挂起期间并发常规发送被取消的自动唤醒排空——仅超 256 KiB 流式大帧中途取消时毒化连接，且对非标准服务端 Close 帧优雅关闭不误报 `Protocol`）。
- `cluster-bus`：单条纯非阻塞 TCP 集群控制总线（兼容 `proto/midge_cluster.proto`，支持 `--cluster-addr` / `MIDGE_CLUSTER_ADDR`、注册、心跳、`UpdateRate`、`PauseSpawn`/`ResumeSpawn`、`GracefulStop`、真实 `ControlAck`、`Barrier` 与跨进程 `BroadcastEvent` 批量广播中转）。

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution details.
