# midge 工程与 AI 接入规范

本文档是 `midge` 仓库的**唯一规范真源**，同时面向 Claude、GPT/Codex、Gemini 等主流 AI 编程助手与人类开发者。新增框架代码、接入业务协议或编写压测用例时，必须严格遵守本规范。

## 1. 核心定位与红线

`midge` 是面向有状态长连接（游戏服、IM、实时通信）的单核高性能压测机器人框架。框架负责把 I/O、共享热缓冲、调度、内存复用、限速、相位平滑、全双工驱动与监控做到极致；业务协议解包、加密与业务逻辑由业务侧（或 AI）按本规范实现。

**不可违反的底线：**

1. **严守单进程单核**：压测主循环永远跑在单个 OS 线程上（可选 Linux `MIDGE_CPU_CORE` 绑定主线程到指定核心），禁止在压测热路径引入多线程池、`Arc<Mutex<...>>` 或跨线程任务窃取。单核跑满时由外部拆分量级再起独立进程，不在进程内做多核并发。
2. **框架不碰业务协议**：不要把具体业务的解包、加解密、Protobuf 结构体或特定 `seq_id` 假设塞进 `crates/midge`。TCP 发包不能假设一定有包 ID，也不能假设成功后一定有回包。
3. **热路径零无谓分配**：收发包高频循环中，禁止反复 `Vec::new()`、`String::from()`、`format!()`、`Box::new()`。必须复用连接共享热缓冲与 Bot 自身持有的有界容器。
4. **严防内存泄漏**：禁止在 Bot 状态中存放无容量上限、只增不减的 `Vec`、`HashMap`、`BTreeMap`、`VecDeque`。必须使用框架提供的有界/可淘汰容器（`ReusableBuf`、`RingQueue`、`BoundedTtlMap`、`RpcTracker`），并在业务显式重连前清空会话级缓冲原地复用。
5. **严禁在单核主循环内阻塞**：禁止调用 `std::thread::sleep`、阻塞 DNS 解析或长耗时同步死循环。域名解析须在 `build_factory` 启动期通过 `midge::env::resolve_socket_addr` 完成一次；单次任务 `poll` 超过 `MIDGE_SLOW_POLL_WARN_MS`（默认 5ms）会触发慢任务告警与 `midge_slow_poll_total` 计数。
6. **所有文档与注释必须说人话（不限定自然语言语种）**：使用团队统一的偏好语言（如中文或英文）写清“干什么用、前置条件是什么、发压行为与副作用是什么”，禁止写空洞废话、只复述代码字面的噪音注释或无条件绝对性能承诺。

## 2. 目录结构与复用规范

```text
crates/
  midge/               # 框架核心（LocalExecutor、gnet 式 mio Reactor、全双工、pb_wire、有界容器、限速、日志、监控、可选 TLS/WS/Cluster）
  midge-demo/          # 业务接入示例与 AI 黄金模板（含 tcp_echo / game_duplex / udp_burst / http_login）
    src/flows/         # 可复用的公共业务子流程（如登录、选服、心跳）
    src/cases/         # 可执行压测用例，通过静态注册暴露给 CLI
  midge-bench-server/  # 本地轻量 Mock TCP/UDP/HTTP 服务端，用于自验吞吐与正确性回归
.agents/skills/        # AI 业务接入工作流 Skill（midge-onboard）
proto/                 # 可选跨集群协同 Proto 定义（默认不启用）
deploy/                # 开箱即用的 Grafana Dashboard JSON 与 Prometheus docker-compose
docs/                  # 架构设计与单核性能基线文档
scripts/               # 质量门禁与基准脚本
```

**用例编写、分层与注释规范（v0.2 推荐范式）：**

- **四层业务仓分工与扩展分层**：
  - 业务仓按 `proto/`（帧头、PB 局部解码、加解密）→ `client/`（包装 `TcpEvents`/`TlsEvents`/`WsEvents` 与心跳收发）→ `flows/`（`env_group!` 公共参数组、登录、重连封装、优雅登出）→ `cases/`（纯压测剧本，单文件通常 60–180 行）分层，禁止在多个用例间复制粘贴登录/拆包/登出逻辑；
  - **上游框架规范与业务局部规则分层**：业务仓接入后应在其自身仓库维护本地 `AGENTS.md`（及可选 `.agents/skills/<biz>-loadtest/SKILL.md`），记录本业务协议约定、账号池/环境规则、已沉淀的 `flows/` 清单、允许忽略的业务错误码及扩展的用例注释字段；不要直接修改上游 `midge-onboard` Skill，避免同步框架更新时冲突。
- **单一脚本优先入口（无引擎隐式重启，无 OOP 壳子与链式 Builder）**：
  - 所有用例统一使用 `midge::script(run)`（普通 `async fn run(&mut BotCtx, &Config) -> Result<()>`）；每个 Bot 在其生命周期内**仅运行一次 `run`**，引擎绝不在 `Err` 后静默重跑脚本（避免账号初始化/创角被误重做或引发协议状态错乱）；
  - 一次性初始化（如账号初始化、长期凭证）和复用有界容器（`ReusableBuf`、`RpcTracker`、`BoundedTtlMap`，可按 `ctx.conn_buf_bytes()` 定容）直接声明为 `run()` 顶部的局部变量（每 Bot 分配一次，热路径零分配）；
  - 静态注册优先使用 `CaseRegistry::try_register` 防止重名覆盖；旧版 `BotCase`/`CaseFactory`/`BotSession` 仍保留作为底层扩展接口。
- **显式业务重连与非线性多阶段流转**：
  - 断线重连（带 Token 热恢复、重登网关、主动断连压测）和非线性阶段跳转（如 `Lobby ⇄ Matching ⇄ Battle`、切服）一律在业务代码内通过普通 Rust 控制流（`while !ctx.is_stopping()`、`enum Phase` + `loop`）显式表达；
  - 瞬时网络异常重连使用 `err.is_transient_network()` 配合 `ctx.backoff(base_ms, max_ms)` 抖动指数退避与显式上限，单次连接的句柄、加密态与局部序号放在会话子函数作用域内随断线自动销毁，重连前仅清空会话级复用容器（`scratch.clear(); rpcs.reset();`），不动 Bot 级一次性状态；协议破坏、缓冲溢出等不可恢复异常直接 `return Err(err)` 让该 Bot 终止并暴露故障（完整示范见 `crates/midge-demo/src/cases/game_duplex.rs`）。
- **拉取式全双工事件循环（推荐默认模型）**：
  - 简单串行请求-响应直接使用 `send_with` + `recv_decide_with`；
  - 真实游戏/IM 全双工及多阶段剧本（如 登录 → 等匹配推送 → 战斗循环 → 登出）优先使用单 Future 拉取驱动 `TcpEvents` / `TlsEvents` / `WsEvents` + 平铺 `EventsConfig`（零链式、零多闭包 `&mut` 冲突，切阶段用 `set_action` 保留心跳相位与读进度，完整示范见 `crates/midge-demo/src/client.rs` 与 `crates/midge-demo/src/cases/game_duplex.rs`）；
  - **保活红线**：在需要持续心跳与收包的在线阶段，严禁在拉取循环的 `match` 分支里直接长 `ctx.sleep_ms(...)` 或独占读通道等待单一回包，阶段等待与思考时间一律通过 `Deadline` 或节拍在 `next()` 循环内驱动；
  - 不要在每个 Bot 状态里各自新建 `HashMap<CmdId, Box<dyn Fn>>` 路由表，优先用静态 `match` 或进程级只读共享表。
- **可观测阶段标签**：框架不定义业务状态机，业务流程由普通 Rust `async/await` 控制流表达；如需在 Prometheus 与日志中统计各阶段人数分布，在 `case_spec!` 声明 `stages { ... }` 并调用 `ctx.observe_stage(cfg.stages.xxx)`（旧 `ctx.set_stage` 兼容保留）。
- **优雅收尾下线**：`TcpEvents`/`TlsEvents`/`WsEvents` 在进入 `Draining` 时返回 `Event::Stopping`，紧接着在 `if ctx.is_draining()` 分支中用共享 `Deadline` + `flush_all_draining` / `recv_decide_draining` 完成优雅登出并继续结算在途 RPC 回包（示范见 `crates/midge-demo/src/flows/logout.rs`）。
- **四级注释规范（语种中立，保留扩展空间）**：
  1. **文件头四要素（强制，由 `case_contract.rs` 自动门禁检查）**：每个 `cases/*.rs` 顶部以连续 `//!` 写明 **Goal/目标**、**Dependencies/依赖**、**Pace/节奏**、**Side effects/副作用**；可在同一连续 `//!` 块内自由追加任意业务扩展字段（如 `//! 重连策略:`、`//! Owner:`、`//! Protocol:`；块内如需空行分隔须写 `//!` 避免截断），业务仓也可在自身 `tests/case_contract.rs` 的 `HEADER_FIELDS` 中追加团队自定义必填项；
  2. **剧本分段置顶布局**：打开 `cases/*.rs` 应先见 `pub fn case()` 与 `async fn run()` 主剧本，并在各业务阶段前加一行意图注释，将辅助配置校验与 `case_spec!` 置于文件底部；
  3. **高风险边界解释 Why**：凡涉及 `SkipStreaming`、加密重入、RPC 计时口径、写背压排空、收尾截止与重连重置范围，必须说明原因；
  4. **禁止噪音注释**：严禁复述字面（如 `// 序号加 1`）或无条件绝对性能断言。

## 3. 环境变量命名与校验规范

用例参数**优先且鼓励**通过环境变量注入，方便 Docker Swarm / K8s / 压测平台批量下发与编排。

### 3.1 框架参数（保留前缀 `MIDGE_`）

由框架统一解析，支持命令行参数与环境变量 1:1 映射（命令行优先于环境变量）：

- `MIDGE_CASE`：要执行的用例名（如 `tcp_echo`）
- `MIDGE_RUN_ID`：跑测批次 ID，贯穿 JSON 日志与 Prometheus 指标归类（未传时自动生成）
- `MIDGE_INSTANCE_ID`：当前单核实例/容器标识
- `MIDGE_BOTS`：单进程机器人总数
- `MIDGE_SPAWN_RATE`：每秒平滑拉起的机器人数量（防瞬时建连风暴）
- `MIDGE_DURATION_SEC`：压测持续时长（秒，0 表示持续运行直到收到停止信号）
- `MIDGE_BOT_ID_START`：起始 Bot ID（多进程水平扩展时错开账号段）
- `MIDGE_CPU_CORE`：压测主线程绑定的 CPU 核心编号（Linux 生效，仅设置主线程亲和性，不约束后台线程或按需 DNS 线程掩码；需要核心隔离请配合容器 `cpuset`/cgroup）
- `MIDGE_CONN_BUF_BYTES`：单连接溢出缓冲硬上限字节数（默认 8192；空闲连接占 0 字节，仅半包/背压按需借用；**大包协议如全量家具/背包快照务必按最大单包调大**）
- `MIDGE_SLOW_POLL_WARN_MS`：单次任务 `poll` 阻塞告警阈值毫秒数（默认 5，0 关闭）
- `MIDGE_DRAIN_TIMEOUT_MS`：优雅收尾最大等待毫秒数（默认 3000，CLI 为 `--drain-timeout-ms`）
- `MIDGE_LOG_LEVEL`：日志级别（默认 `info`，大批量跑测禁止设 `debug`）
- `MIDGE_LOG_FORMAT`：日志格式（默认 `json` 输出到 `stdout`，适配容器 / Loki / AI 分析；本地单 Bot 调试可切 `text`）
- `MIDGE_METRICS_ADDR`：Prometheus Pull `/metrics` 监听地址
- `MIDGE_PUSHGATEWAY_URL`：可选 Pushgateway 上报地址
- `MIDGE_CLUSTER_ADDR` / `MIDGE_CLUSTER_ROLE`：可选单条非阻塞集群控制总线地址与实例角色（需启用 `cluster-bus` feature）
- `MIDGE_SUMMARY_JSON`：可选退出时导出的纯事实指标快照 JSON 文件路径

### 3.2 业务用例参数（强制 `<CASE_NAME>_<PARAM>[_<UNIT>]`）

- 全部使用 `UPPER_SNAKE_CASE`，**不加 `MIDGE_` 前缀**，通过用例名前缀隔离系统环境变量。
- 涉及时间、大小、频率、地址的参数**必须显式带单位后缀**：
  - 时间：`_MS`、`_SEC`
  - 体积：`_BYTES`、`_KB`
  - 速率/数量：`_RATE`、`_COUNT`
  - 网络地址：`_ADDR`、`_URL`
- 正确示例：`LOGIN_TARGET_ADDR`、`LOGIN_ZONE_ID`、`LOGIN_TIMEOUT_MS`、`BATTLE_MOVE_INTERVAL_MS`。
- 反例（禁止）：`ADDR`、`TIMEOUT`、`ZONE`、`MIDGE_CASE_LOGIN_TIMEOUT`。
- `EnvValueType::SocketAddr` 支持直接填 `IP:PORT` 或 `HOST:PORT`（启动期自动完成一次 DNS 解析，热路径零阻塞）。
- **单源强类型声明（推荐 `case_spec!` / `env_group!`）**：字段 `///` 注释直接生成 `--describe-env` 说明（不限自然语言），支持无引号原生默认值（如 `interval_ms: Duration = 200`），并在编译期强制校验 `Duration`（`_ms`/`_sec`）、`SocketAddr`（`_addr`）与 `SharedRate`（`_rate`）单位后缀，同时把 `metrics` 与 `stages` 强绑定为非 `Option` 槽位。

## 4. 数据管理、零拷贝丢包与大包避坑规范

1. **优先使用框架内置有界容器**：
   - `ReusableBuf`：固定上限双游标字节缓冲，热路径零 `memset`、零扩容，超限直接返回 `BufOverflow`。
   - `RingQueue<T>`：固定容量环形队列，用于缓存最近 N 条推送或事件。
   - `BoundedTtlMap<K, V>`：紧凑预分配槽位 + TTL 过期淘汰表（面向每 Bot ≤ 64 条在途请求的 L1 Cache 线性扫描甜点区）。针对“可能无回包”的协议，禁止用无界 `HashMap`。
2. **协议无关零拷贝丢包与 Protobuf 按需部分解析（强烈推荐优化范式）**：
   - 拆包优先使用 `recv_decide_with` + `ParseDecision<T>`，**必须严格遵守字节边界约束**（框架会强制校验，违反立返 `MidgeError::Protocol`）：
     - `ParseDecision::Incomplete`：当前 `slice` 连包头或完整帧都不足时返回，等待后续字节到达后**重新从头调用同一解析闭包**；
     - `ParseDecision::Emit(consumed, val)` / `ParseDecision::Skip(n)`：**严格要求 `0 < n <= slice.len()`**。严禁返回 `0` 字节，也严禁在半包状态下返回大于 `slice.len()` 的 `Skip(frame_len)`（半包丢弃必须用 `SkipStreaming` 或先返回 `Incomplete`）；
     - `ParseDecision::SkipStreaming { header_bytes, remaining_body_bytes }`：要求 `header_bytes <= slice.len()` 且 `header_bytes + remaining_body_bytes > 0`。面向不关心的**超大推送包**（如 24 KiB–256 KiB 全量家具/场景快照），读完包头即可立刻流式边读边丢，**连 `BufPool` 都不借、不攒整包、不解压、不反序列化**。
   - **Protobuf 零分配部分解析**：直接使用框架公开的 `midge::pb_wire::PbCursor` / `skip_field` 与 `write_*` 工具函数，在 `&[u8]` 上按 wire-format 只匹配关心的几个 field tag 并跳过其余字段，禁止热路径每次全量 `decode` 分配无关 `String`/`Vec`。
3. **加密协议与超大包协议避坑指南**：
   - **流密码重入陷阱（务必注意）**：`recv_decide_with` 的拆包闭包在返回 `Incomplete` 后会被**以同一段前缀字节重复调用**。
     - **逐帧独立加解密（如每包独立 nonce 的 AES-GCM / ChaCha20-Poly1305）**：**仅在同时满足以下三项前提时**才可对不关心帧直接 `SkipStreaming`：① 帧长度边界本身可信；② 协议在压测模式下允许省略被忽略帧的 AEAD 认证标签校验；③ 若 nonce 包含隐式帧序号，跳包时业务状态仍正确推进该序号；否则须完成该帧认证后再丢弃载荷；
     - **明文包头 + 加密包体**：同时满足上述三项前提且密钥流不跨包连续时，读完明文 `cmd_id + body_len` 后不关心的包可直接 `SkipStreaming`；
     - **连续流密码（如跨包共享密钥流的 RC4 / CTR / 自定义流加密）**：**严禁在拆包闭包返回 `Incomplete` 前推进密钥流状态**，也**严禁对未同步推进密钥流的密文直接调用 `SkipStreaming`**；必须把连续解密游标与未消费明文分离在 Bot 自身的有界 `ReusableBuf` 中，按已读字节一次性解密推进。
   - **必须完整接收的大包（如全量家具 + LZ4 压缩）**：
     - 须显式将 `MIDGE_CONN_BUF_BYTES` 设为大于最大单包字节数（默认 8192 超限直接报 `BufOverflow`，绝不静默截断或无限扩容）；
     - 解压缓冲应复用 Bot 自身的有界 `ReusableBuf`，禁止热路径每次 `Vec::new()`；
     - 用 `MIDGE_SPAWN_RATE` 或共享限速器错开全量快照拉取高峰，避免数百 Bot 在同一毫秒同时挂大包半包与集中解压。
4. **业务显式重连的状态隔离**：单次连接的句柄、加密状态与序号须放在会话子函数局部作用域内随断线自动销毁；跨重连复用的会话级容器（`ReusableBuf`、`RpcTracker`）在业务重连前显式调用 `.clear()` / `.reset()`，一次性 Bot 级状态（如账号凭证）留在重连循环外层保持不变。

## 5. 发包节奏、限速与监控规范

1. **消除发包相位波动**：凡是周期性发包（心跳、位置同步、轮询请求），一律使用 `StaggeredTicker`（相位全局锚定到单调时钟网格，解耦于 `MIDGE_SPAWN_RATE` 且取消安全），禁止所有 Bot 同时 `sleep(fixed_duration)`。
2. **核内限速防惊群**：共享限速通过 `ctx.limiter_slot` / `ctx.acquire_limiter_slot`（内部采用 O(1) GCRA `reserve()` FIFO 预约，彻底消除万级并发抢令牌的惊群效应）。
3. **耗时统计与白名单监控**：
   - 简单顺序请求-响应优先使用受检的 `conn.last_wire_rtt_ns()`（仅在 `send_ns > 0 && recv_ns >= send_ns` 时返回 `Some`，避免首次写遇背压排队导致 `send_ns == 0` 失真）；
   - **全双工连接（心跳、主动发包、被动推送交错）严禁直接用 `last_wire_send_ns` 算业务 RTT**（容易被并发心跳覆写），优先使用框架内置有界 `RpcTracker<K>` + `ctx.track(&mut work.rpcs, RpcConfig { ... })`（自动在发送前预检重键与表满策略、按同源 `exact_now_ns()` 统计 submit-to-recv 耗时、自动导出按协议白名单槽位展开的 `midge_rpc_expired_total` / `aborted` / `untracked_tx` / `unmatched_rx` 指标与 `--summary-json` 明细，且在 `Drop` 时自动结算剩余在途请求，详见 `crates/midge-demo/src/cases/game_duplex.rs`）；
   - 细分协议包量与直方图必须通过初始化白名单注册 `MetricSlot(u16)`，严禁动态拼接字符串做指标标签；
   - 框架不内置主观 CI 压测阈值，仅导出纯净的 Prometheus 指标与可选 `--summary-json` 原始快照。

## 6. 日志打印规范

1. **禁止使用 `println!` / `eprintln!` / `dbg!`**，全部走框架高性能异步日志管道（默认输出 NDJSON 到 `stdout`，便于容器 / Loki 采集与 AI 检索）。
2. **强制区分进程/集群日志与机器人自身日志**：
   - 框架与集群控制面日志自动携带 `scope="engine" | "cluster" | "metrics"`、`run_id`、`case`、`instance_id`；
   - **机器人业务代码一律通过 `ctx.log_info` / `ctx.log_warn` / `ctx.log_error` / `ctx.log_debug` 及限频版 `ctx.warn_throttled` / `ctx.error_throttled` 打印**，框架自动注入 `scope="bot"`、`bot_id`、`bot_index`、`stage` 与 `suppressed`，严禁绕过 `ctx` 直接打无上下文业务日志。
3. **热路径零常规日志 & 异常必须限频**：收发包循环内禁止打 `info`/`debug`；批量跑测保持 `info`/`warn`；可能突发数万次的异常必须走 `warn_throttled` / `error_throttled`（业务槽位与框架保留槽位物理隔离）。

## 7. 独立业务仓库接入最小模板

业务方应在独立仓库中以库依赖方式引用 `midge`（不修改 `crates/midge` 核心），并复制 `crates/midge-demo/clippy.toml` 到业务 crate 根目录作为静态防线。下面给出可直接编译并运行 `--list-cases` / `--case ping_demo --describe-env` 的最小自包含入口（`v0.2` 脚本优先风格）：

```toml
# Cargo.toml
[package]
name = "my-load-bots"
version = "0.1.0"
edition = "2024"

[dependencies]
# 默认零多余依赖，按需开启 tls / ws / cluster-bus
midge = { git = "https://github.com/iMineyu/midge.git", features = ["tls", "ws"] }
```

```rust
// src/main.rs
//! Goal: Measure 4-byte TCP echo round-trip latency and verify packet ordering.
//! Dependencies: A TCP echo server echoing 4-byte big-endian u32 sequences.
//! Pace: Staggered send per bot with at most one in-flight request at a time.
//! Side effects: Network traffic only; no persistent server state modified.

use std::io::Write;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::time::Duration;

use midge::{BotCtx, CaseRegistry, MidgeError, ParseDecision, Result, case_spec, script};

async fn run_ping(ctx: &mut BotCtx, cfg: &PingCfg) -> Result<()> {
    let timeout = Duration::from_secs(3);
    let conn = ctx.connect_tcp(cfg.target_addr, timeout).await?;
    let mut ticker = ctx.staggered_ticker(cfg.interval_ms, Duration::ZERO);
    let slot = cfg.metrics.ping;
    let mut seq = 0_u32;

    // 串行一发一收：仅单条在途请求，可直接采用连接级受检 wire RTT。
    while !ctx.is_stopping() {
        ticker.tick().await?;
        seq = seq.wrapping_add(1);

        conn.send_with(|wb| wb.try_put_u32_be(seq))?;
        ctx.metrics().record_tx_packet(Some(slot));

        let echoed = conn.recv_decide_with(timeout, decode_u32).await?;
        ctx.metrics().record_rx_packet(Some(slot));

        // 错序回包直接判定协议异常，不污染成功延迟直方图。
        if echoed != seq {
            return Err(MidgeError::protocol_static("echo sequence mismatch"));
        }
        if let Some(rtt_ns) = conn.last_wire_rtt_ns() {
            ctx.metrics().record_latency_ns(slot, rtt_ns);
        }
    }
    Ok(())
}

// 半包返回 Incomplete 保留前缀字节，满 4 字节后再消费。
fn decode_u32(buf: &[u8]) -> Result<ParseDecision<u32>> {
    let Some(bytes) = buf.first_chunk::<4>() else {
        return Ok(ParseDecision::Incomplete);
    };
    Ok(ParseDecision::Emit(4, u32::from_be_bytes(*bytes)))
}

case_spec! {
    /// Minimal TCP echo example: staggered 4-byte sequence roundtrip with order check
    ping_demo as PingCfg {
        env {
            /// Target TCP echo service address (IP:PORT or HOST:PORT)
            target_addr: SocketAddr,
            /// Per-bot staggered send interval in milliseconds
            interval_ms: Duration = 1000,
        }
        metrics { ping }
    }
}

fn main() -> ExitCode {
    let mut registry = CaseRegistry::new();
    if let Err(err) = registry.try_register(script(run_ping)) {
        let _ = writeln!(std::io::stderr(), "registration failed: {err}");
        return ExitCode::FAILURE;
    }
    match midge::cli::run_cli(&registry) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(std::io::stderr(), "run failed: {err}");
            ExitCode::FAILURE
        }
    }
}
```

若需要迁移本仓库的完整全双工游戏示例 `game_duplex`，须一并复制 `crates/midge-demo/src/` 下的 `proto.rs`、`client.rs`、`flows/` 与 `cases/game_duplex.rs`（以及可选 `tests/case_contract.rs` 门禁测试），并在入口声明 `mod proto; mod client; mod flows; mod cases;`。

AI 协助接入新游戏/IM 协议时，可直接按仓库内 `.agents/skills/midge-onboard/SKILL.md` 的 6 步流程与四级验收门禁执行。

## 8. 质量门禁（提交前必过）

所有代码改动完成前，必须执行 `./scripts/check.sh` 且全部通过，包括：

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings` 及全 feature 矩阵（`cluster-bus` / `tls` / `ws` / `--all-features`）
- `cargo test --workspace` 与 `cargo test -p midge --all-features`（含 32B `ConnHot` / 32B `TimerNode` 体积断言、对抗性拆包/粘包/非法 `ParseDecision`/流式跳包/独立读超时/大包 UDP/HTTP RFC 9112/TLS 16KiB 记录/WS 取消安全/全双工/共享缓冲同步重入/集群非阻塞回归测试）
