---
name: midge-onboard
description: 指导 AI 按 midge 单核高密度压测框架规范接入新业务协议并编写压测用例（覆盖 TCP/TLS/WS/UDP/HTTP、全双工、midge::pb_wire 零分配部分解析、SkipStreaming 与四级验收门禁）。
---

# midge 业务协议接入指南（AI Skill）

在开始为新游戏服、IM 或实时通信业务编写 `midge` 压测机器人前，先通读仓库根目录唯一规范真源 `AGENTS.md`，并参考黄金模板 `crates/midge-demo/src/cases/game_duplex.rs`。

---

## 一、编码前 6 问（协议契约核对）

动笔前必须向用户或目标仓库代码核实以下 6 项，禁止拍脑袋假设：

1. **传输层与建连方式**：TCP / TLS / WebSocket（`ws` / `wss`）/ UDP / HTTP(S)，是否有多段跳转（例如 HTTP 登录拿 token → TCP/WS 连网关）。
2. **帧定界与最大单包体积**：
   - 包头长度、长度字段字节序、长度是否包含包头本身；
   - 是否存在超大推送包（如 24 KiB–512 KiB 全量场景/家具/背包快照）：**无需解析且满足跳包前提**的直接规划 `ParseDecision::SkipStreaming`，**必须解析**的记录最大包体以便设置 `MIDGE_CONN_BUF_BYTES`。
3. **加解密与压缩模式**：
   - 无加密 / 逐帧独立 AEAD（每包独立 nonce；仅在同时满足三项前提——① 长度边界可信、② 协议在压测模式下允许省略该帧认证校验、③ 隐式 nonce 序号仍正确推进——时才可直接 `SkipStreaming`，否则须先完成认证再丢弃载荷）/ 明文包头 + 独立加密体 / **连续流密码（RC4 / CTR 等跨包共享密钥流）**；
   - 是否带 LZ4 / Zstd / Gzip 压缩，解压缓冲上限多大。
4. **心跳与保活规则**：客户端发心跳周期、服务端是否回包、读静默多久判定死连接（`read_timeout` 必须严格大于服务端最长正常静默窗口）。
5. **业务消息模型与无回包协议**：哪些协议有明确 `seq` 与回包、哪些是单向通知（fire-and-forget）或服务端异步推送（必须用 `BoundedTtlMap` 而非无界 `HashMap`）。
6. **业务阶段与优雅下线**：需要观测的阶段列表（如 `login` / `enter_scene` / `steady` / `logout`），以及收到停止信号（`ctx.is_draining()`）时是否需要发登出包并等回包。

---

## 二、6 步标准接入流水线

### Step 1：工程与静态护栏准备

- 独立业务仓库在 `Cargo.toml` 中按需引入 `midge` 及最小 feature 集（默认零冗余依赖，按需加 `features = ["tls"]` / `["ws"]` / `["cluster-bus"]`）。
- 直接复制 `crates/midge-demo/clippy.toml` 到业务 crate 根目录，编译期禁用无界 `HashMap` / `BTreeMap` / `VecDeque`、`std::thread::sleep`、`println!`、`eprintln!`、`dbg!`。

### Step 2：实现零分配协议编解码（`src/proto/`）

- 包头读取只在 `&[u8]` 上切片完成，绝不 `to_vec()` 或 `String::from()`。
- 编码函数直接写入框架传入的 `&mut ReusableBuf`（失败时框架自动原子回滚，不污染 TCP 字节流）。
- 对 Protobuf 响应优先使用框架内置 `midge::pb_wire::PbCursor` + `skip_field`，只读取当前压测关心的少数 field tag，跳过其余大字段；编码使用 `midge::pb_wire::write_*` 直写 `ReusableBuf`。
- 拆包闭包严格遵守 `ParseDecision` 字节契约：
  - `Incomplete`：不足包头或不足整帧；
  - `Emit(consumed, pkt)` / `Skip(n)`：**严格满足 `0 < n <= slice.len()`**；
  - `SkipStreaming { header_bytes, remaining_body_bytes }`：满足 `header_bytes <= slice.len()` 且总长度 `> 0`。

### Step 3：下沉公共子流程（`src/flows/`）

- 凡是会被多个压测用例复用的逻辑（登录鉴权、选服、拉角色、HTTP 换 Token 等），一律抽到 `src/flows/<name>.rs`，禁止在多个 `cases/*.rs` 间复制粘贴。
- 共享限速（如防登录洪峰）在 `CaseFactory::configure_limiters` 中注册，业务运行期通过 `ctx.limiter_slot(...)` 缓存 `LimiterSlot` 后调用 `ctx.acquire_limiter_slot(slot).await`。

### Step 4：定义 `BotCase` 与强类型 `EnvSchema`

- 每个 `cases/<case_name>.rs` 顶部写明简短中文注释：测试目标、依赖服务、单 Bot 行为节奏、特殊副作用。
- 业务环境变量**强制**遵循 `<CASE_NAME>_<PARAM>[_<UNIT>]`（如 `BATTLE_TARGET_ADDR`、`BATTLE_ACTION_MS`、`BATTLE_LOGIN_RATE`、`BATTLE_TARGET_COUNT`），**严禁**加 `MIDGE_` 前缀，时间/大小/速率/数量/地址必须显式带单位后缀。
- 目标地址统一声明为 `EnvValueType::SocketAddr`（支持 `IP:PORT` 与 `HOST:PORT`，启动期完成一次 DNS 解析，热路径零阻塞）。
- 在 `metric_whitelist()` 注册固定核心协议名，在 `stage_names()` 注册静态业务阶段名，在 `build_factory()` 中将 `MetricSlot`、`StageSlot` 查好存入只读配置结构（热路径零字符串查找）。

### Step 5：编写有界 `BotSession` 与 `Resettable`

- Session 结构体所有容器必须有容量上限：`ReusableBuf`、`RingQueue<T>`、`BoundedTtlMap<K, V>`。
- 简单顺序请求-响应直接用 `send_with` + `recv_decide_with`；真实游戏 / IM / WebSocket 全双工客户端优先用 `run_tcp_duplex` / `run_tls_duplex` / `run_ws_duplex`：
  - 将共享状态 `&mut S` 传给驱动，框架并发调度**被动收包 + 托管错峰心跳（`HeartbeatConfig`）+ 主动发包**；
  - 心跳与单向包优先用 `TcpHandle::send_fast_with` 避免多余时钟读取；
  - 异步业务 RPC 在发包时记录 `let submit_ns = c.exact_now_ns(); pending_rpcs.insert(seq, submit_ns, submit_ns, ttl_ns)`；收包完成时用同源单调时钟 `let eval_ns = c.exact_now_ns();` 执行 `pending_rpcs.remove(&seq, eval_ns)` 并计算 `eval_ns.saturating_sub(submit_ns)`（表满未登记与过期样本应单独计数，避免污染直方图）；
  - 全双工驱动在进入 `Draining` 时统一返回 `Ok(())`，紧接着在 `if ctx.is_draining()` 分支中用 `flush_all_draining` + `recv_decide_draining` 完成优雅登出。
- 在 `Resettable::reset(&mut self)` 中彻底清空所有 `ReusableBuf`、`BoundedTtlMap`、自增序号、加密上下文与状态标志，确保断线重连后无任何脏状态残留。

### Step 6：静态注册与 CLI 入口

- 在 `CaseRegistry` 中静态注册全部 `BotCase`，主函数调用 `midge::cli::run_cli(&registry)`。

---

## 三、AI 接入高频反模式黑名单（严禁触碰）

1. **半包误用 `Skip(frame_len)`**：当 `slice.len() < frame_len` 时返回 `ParseDecision::Skip(frame_len)` 会被框架直接判为 `MidgeError::Protocol`。半包想跳过必须用 `SkipStreaming { header_bytes, remaining_body_bytes }`，或先返回 `Incomplete`。
2. **返回 0 字节决策**：`Emit(0, _)`、`Skip(0)`、`SkipStreaming { header_bytes: 0, remaining_body_bytes: 0 }` 均会被拒绝，禁止用 0 字节试探。
3. **连续流密码重入破坏密钥流**：`recv_decide_with` 闭包在返回 `Incomplete` 后会被**以相同前缀字节重入调用**。对 RC4 / CTR 等跨包连续流密码，严禁在 `Incomplete` 前推进密钥流，也严禁跳过密文而不推进密钥流；应把连续解密后的明文放进 Bot 自持的 `ReusableBuf` 再拆帧。
4. **全双工下直接用 `last_wire_send_ns` 算 RTT**：并发心跳会覆写 `last_wire_send_ns`，导致业务 RTT 失真。全双工必须用 `BoundedTtlMap` 记录 `seq -> send_ns`。
5. **热路径全量 Protobuf 反序列化 / 临时堆分配**：禁止在高频循环里使用 `prost::Message::decode` 分配大量无关 `String`/`Vec` 或 `format!()`；必须使用 `midge::pb_wire::PbCursor` 部分解析。
6. **绕过 `BotCtx` 打印日志或热路径刷屏**：严禁使用 `println!`/`eprintln!`/`dbg!`；业务日志一律走 `ctx.log_*`，可能突发大量失败的分支必须走 `ctx.warn_throttled` / `ctx.error_throttled`。
7. **未给必须解析的大包调大 `MIDGE_CONN_BUF_BYTES`**：默认单连接溢出缓冲硬上限为 `8192` 字节；若业务必须完整接收 64 KiB 全量快照，必须在运行命令与文档中显式调大 `--conn-buf-bytes`（如 `131072`）。
8. **遗漏 `Resettable::reset()` 清理**：任何带状态字段未在 `reset()` 清零都会在断线退避重连后引发偶发协议错乱或内存泄漏。

---

## 四、四级验收门禁（缺一不可）

完成业务接入代码后，按顺序执行以下 4 级验证：

### Level 1：静态检查与参数自检

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo run -- --list-cases
cargo run -- --case <case_name> --describe-env
```

核对所有业务环境变量命名符合 `<CASE_NAME>_<PARAM>[_<UNIT>]`（时间/大小/速率/数量/地址参数必须带单位后缀）且中文说明清晰。

### Level 2：单 Bot 文本模式逐帧联调

```bash
<CASE_ENVS> cargo run -- \
  --case <case_name> \
  --bots 1 \
  --duration-sec 10 \
  --on-error exit \
  --log-level debug \
  --log-format text
```

人工/AI 逐行确认：建连成功、登录与业务阶段切换正确、心跳与主动 RPC 正常收发、超大推送被 `SkipStreaming` 跳过、收到定时停机信号后顺利完成优雅登出且 `errors_total == 0`。

### Level 3：异常重连与无泄漏验证

以 16 Bots 运行（附带 `--summary-json level3_summary.json`），主动断开或重启被测服务，核对：

- Bot 按抖动指数退避重连，无惊群风暴；
- `reset()` 后协议状态完全恢复；
- `level3_summary.json` 与退出日志中 `active_bots == 0`、`active_tcp_conns == 0`、`active_udp_conns == 0`、`buf_pool_in_use == 0`，错误准确归类到 `errors_by_kind`。

### Level 4：2,000 Bots Release 稳态压测验收

```bash
ulimit -n 8192
cargo build --release
<CASE_ENVS> ./target/release/<your_bin> \
  --case <case_name> \
  --run-id verify-2k-01 \
  --bots 2000 \
  --spawn-rate 1000 \
  --duration-sec 30 \
  --log-level warn \
  --log-format json \
  --summary-json summary.json
```

核对 `summary.json` 与监控指标：

- `connect_ok_total >= 2000` 且 `errors_total == 0`；
- `slow_poll_total == 0`（若 `> 0`，按日志中 `bot_id`/`stage` 定位同步卡顿）；
- `log_dropped_total == 0`；
- `rx_skipped_packets_total` 符合预期，稳态物理内存（RSS）无单调上涨趋势。

---

## 五、黄金参考索引

- 规范真源：`AGENTS.md`
- 全双工游戏客户端完整范例：`crates/midge-demo/src/cases/game_duplex.rs`
- 简单 TCP + 无回包 TTL 范例：`crates/midge-demo/src/cases/tcp_echo.rs`
- 公共子流程复用范例：`crates/midge-demo/src/flows/login.rs`
- 业务静态门禁配置：`crates/midge-demo/clippy.toml`
- 架构与性能基线：`docs/DESIGN.md`、`docs/BENCHMARK.md`
