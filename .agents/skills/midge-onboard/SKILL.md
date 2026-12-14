---
name: midge-onboard
description: 指导 AI 按 midge 单核高密度压测框架规范接入新业务协议并编写压测用例（覆盖 TCP/TLS/WS/UDP/HTTP、全双工、midge::pb_wire 零分配部分解析、SkipStreaming、业务显式重连、业务仓扩展分层与四级验收门禁）。
---

# midge 业务协议接入指南（AI Skill）

在开始为新游戏服、IM 或实时通信业务编写 `midge` 压测机器人前，先按以下**两层规则优先级**加载上下文：

1. **先读当前业务仓本地扩展规则（若已存在，优先于框架通用示范）**：
   - 优先读取目标业务仓根目录的 `AGENTS.md`、本地业务专属 Skill（如 `.agents/skills/<game>-loadtest/SKILL.md`），以及已沉淀的 `src/proto/`、`src/client.rs`、`src/flows/` 与 `tests/case_contract.rs`；
   - 遵循本业务特有的账号池/创角规则、加密签名细节、可忽略的业务错误码、已有 `env_group!` 和团队追加的 `//!` 文件头必填项；
   - **禁止直接修改上游 `midge-onboard` 来塞业务私货**，所有业务演进规则沉淀在业务仓本地 `AGENTS.md` 或独立业务 Skill 中，以便平滑同步上游框架更新。
2. **再遵循 `midge` 框架通用红线**：
   - 通读框架唯一规范真源 `AGENTS.md`（单核、零热路径分配、有界容器、不阻塞主循环、无引擎隐式重启），参考黄金模板 `crates/midge-demo/src/cases/game_duplex.rs`。

---

## 一、编码前 7 问（协议与生命周期契约核对）

动笔前必须向用户或目标仓库代码核实以下 7 项，禁止拍脑袋假设：

1. **传输层与建连方式**：TCP / TLS / WebSocket（`ws` / `wss`）/ UDP / HTTP(S)，是否有多段跳转（例如 HTTP 登录拿 token → TCP/WS 连网关 → 切战斗服）。
2. **帧定界与最大单包体积**：
   - 包头长度、长度字段字节序、长度是否包含包头本身；
   - 是否存在超大推送包（如 24 KiB–512 KiB 全量场景/家具/背包快照）：**无需解析且满足跳包前提**的直接规划 `ParseDecision::SkipStreaming`，**必须解析**的记录最大包体以便设置 `MIDGE_CONN_BUF_BYTES`。
3. **加解密与压缩模式**：
   - 无加密 / 逐帧独立 AEAD（每包独立 nonce；仅在同时满足三项前提——① 长度边界可信、② 协议在压测模式下允许省略该帧认证校验、③ 隐式 nonce 序号仍正确推进——时才可直接 `SkipStreaming`，否则须先完成认证再丢弃载荷）/ 明文包头 + 独立加密体 / **连续流密码（RC4 / CTR 等跨包共享密钥流）**；
   - 是否带 LZ4 / Zstd / Gzip 压缩，解压缓冲上限多大。
4. **心跳与保活规则**：客户端发心跳周期、服务端是否回包、读静默多久判定死连接（`idle_timeout` 必须严格大于服务端最长正常静默窗口）。
5. **业务消息模型与无回包协议**：哪些协议有明确 `seq` 与回包、哪些是单向通知（fire-and-forget）或服务端异步推送（必须用 `RpcTracker` / `BoundedTtlMap` 而非无界 `HashMap`）。
6. **一次性初始化与断线重连策略**：
   - 哪些动作每个 Bot 只做一次（如账号注册、创角、GM 刷初始化数据、获取长期凭证）——**必须放在重连循环外层**；
   - 断线后是需要**携 `session_token` 热恢复**、**重新走登录服**、**主动周期断连压测**，还是**首错直接退出**（`midge` 引擎不会在 `Err` 时静默重跑脚本，重连策略完全由业务显式决定）。
7. **业务阶段、非线性流转与优雅下线**：需要观测的阶段列表（如 `login` / `lobby` / `battle` / `reconnecting` / `logout`）、是否存在跨阶段环路/切服，以及收到停止信号（`ctx.is_draining()`）时是否需要发登出包并等回包。

---

## 二、6 步标准接入流水线

### Step 1：工程、静态护栏与业务扩展配置

- 独立业务仓库在 `Cargo.toml` 中按需引入 `midge` 及最小 feature 集（默认零冗余依赖，按需加 `features = ["tls"]` / `["ws"]` / `["cluster-bus"]`）。
- 复制 `crates/midge-demo/clippy.toml` 到业务 crate 根目录（编译期禁用无界 `HashMap` / `BTreeMap` / `VecDeque`、`std::thread::sleep`、`println!`、`eprintln!`、`dbg!`）与 `crates/midge-demo/tests/case_contract.rs` 到 `tests/`。
- 在业务仓根目录创建本业务自己的 `AGENTS.md`，记录本项目的协议规范、环境地址约定、公共 `flows/` 目录索引与业务专属扩展规则，供后续新增用例持续复用。

### Step 2：实现零分配协议编解码（`src/proto/`）

- 包头读取只在 `&[u8]` 上切片完成，绝不 `to_vec()` 或 `String::from()`。
- 编码函数直接写入框架传入的 `&mut ReusableBuf`（失败时框架自动原子回滚，不污染 TCP 字节流）。
- 对 Protobuf 响应优先使用框架内置 `midge::pb_wire::PbCursor` + `skip_field`，只读取当前压测关心的少数 field tag，跳过其余大字段；编码使用 `midge::pb_wire::write_*` 直写 `ReusableBuf`。
- 拆包闭包严格遵守 `ParseDecision` 字节契约：
  - `Incomplete`：不足包头或不足整帧；
  - `Emit(consumed, pkt)` / `Skip(n)`：**严格满足 `0 < n <= slice.len()`**；
  - `SkipStreaming { header_bytes, remaining_body_bytes }`：满足 `header_bytes <= slice.len()` 且总长度 `> 0`。

### Step 3：下沉公共协议客户端与子流程（`src/client.rs`、`src/flows/`）

- 凡是会被多个压测用例复用的逻辑一律下沉，禁止在多个 `cases/*.rs` 间复制粘贴：
  - `src/flows/gateway.rs`：用单层 `env_group!` 声明跨用例共享的网关地址/超时/登录限速（`SharedRate<BURST>`）字段组；
  - `src/client.rs`：封装 `TcpEvents` / `TlsEvents` / `WsEvents`、错峰心跳收发与零拷贝帧映射（若有状态解码器需随客户端持有，使用字段拆借 `let Client { io, codec, .. } = self; io.next(ctx, end, |b| codec.parse(b)).await?` 避免借用冲突）；在复杂多阶段场景下，跨阶段全局推送（如属性同步、红点、公告）应直接在 `Client` 内吸收并更新共享玩家状态，避免在每个 `Phase` 里重复 `match`；
  - `src/flows/login.rs` / `src/flows/logout.rs`（及可选公共重连辅助）：沉淀登录鉴权与共享 `Deadline` 优雅登出（登出期间继续 `rpcs.complete(seq)` 结算在途回包）。

### Step 4：用 `case_spec!` 与单一 `midge::script(run)` 编写压测剧本（`src/cases/`）

- **文件头四要素（强制，语种中立，支持扩展）**：
  - 每个 `cases/<case_name>.rs` 顶部以连续 `//!` 写明 **Goal/目标**、**Dependencies/依赖**、**Pace/节奏**、**Side effects/副作用**（使用项目偏好自然语言即可，由 `case_contract.rs` 自动门禁校验）；
  - 可在同一连续 `//!` 块内追加业务扩展字段（如 `//! 重连策略:`、`//! Owner:`、`//! Protocol:`；块内分隔段落须写 `//!` 而不是裸空行）；如需把团队自定义字段设为必填，直接扩展业务仓 `tests/case_contract.rs` 中的 `HEADER_FIELDS`。
- **剧本置顶、声明置底**：顶部紧接 `pub fn case() -> impl BotCase { script(run) }` 与 `async fn run(ctx: &mut BotCtx, cfg: &Config) -> Result<()>` 主剧本（各业务阶段前加一行意图注释，高风险处解释 Why，禁止复述字面废话）；文件底部放配置校验函数与 `case_spec!`。
- **单源强类型配置**：在 `case_spec!` 中一次声明 `group`、`env`（`///` 注释直接生成 `--describe-env` 说明，支持无引号原生默认值如 `action_ms: Duration = 200`）、`metrics`、`stages` 与可选 `validate`。`Duration`（`_ms`/`_sec`）、`SocketAddr`（`_addr`）、`SharedRate`（`_rate`）的单位后缀在编译期强校验，指标与阶段直接强绑定为非 `Option` 槽位。若需要将生成的 `Config` 共享给同 crate 下的 `flows/` 子模块，直接写可见性修饰符（如 `my_case as pub(crate) Config`），默认不写则为模块私有。

### Step 5：生命周期分层、拉取式事件循环、业务显式重连与 `RpcTracker`

- **Bot 级 vs 会话级清晰分层**：
  - 每个 Bot 仅运行一次 `run()`，引擎绝不隐式重启；
  - 一次性初始化（账号创建、长期凭证）和有界复用容器（`ReusableBuf`、`RpcTracker<K>`、`RingQueue<T>`，按 `cfg` 或 `ctx.conn_buf_bytes()` 定容）放在 `run()` 顶部循环外；
  - 单次连接的 `TcpHandle` / `GameClient` / `seq` / 加密上下文放在独立会话子函数作用域内，断线退出该作用域即自动销毁，绝不串状态。
- **业务显式断线重连**：
  - 需要断线恢复的用例，在 `run()` 内用 `while !ctx.is_stopping()` 捕获 `err.is_transient_network()`，配合 `ctx.backoff(base_ms, max_ms)` 抖动指数退避与显式重连上限（如 `max_reconnect_count`）；
  - 重连前仅清空会话级复用容器（`scratch.clear(); rpcs.reset();`），并在至少完成一次稳态往返后再重置退避与失败计数，防止“登完即踢”死循环；
  - 协议错误、缓冲溢出等不可恢复异常直接 `return Err(err)` 让该 Bot 终止并暴露到 `errors_by_kind`；不需要自动重连的用例直接 `?` 抛出即可。
- **非线性多阶段与拉取式全双工**：
  - 优先使用 `TcpEvents` / `TlsEvents` / `WsEvents` + 平铺 `EventsConfig`，在 `loop { match game.next(ctx, deadline).await? { ... } }` 中驱动收发包；
  - 存在多阶段循环或切服（如 `Lobby ⇄ Matching ⇄ Battle`、被推送踢回大厅）时，用普通 Rust `enum Phase` + 外层 `loop { match phase { ... } }` 组合各阶段函数，切阶段时用 `set_action` 保留心跳相位与读进度；多连接并发时（如大厅 + 战斗服同时保活）用 `midge::select2` 组合取消安全的 `next()`，**先绑定再匹配**（`let ev = select2(...).await; match ev { ... }`）避免临时可变借用延续到分支内，并在次级连接的 `connect`/`recv` 处留意 `err.is_cancelled()`，确保进入 `Draining` 时不跳过主连接的优雅登出；
  - 复杂玩法决策（技能 CD、喝药、躲避 AoE 等）抽成纯同步函数（无 `.await`、易单测），在 `Action` 或状态推包到达时调用；客户端严格冷却计时优先用即时单调时钟 `ctx.exact_now_ns()`，常规低频判定用轮次缓存时钟 `ctx.now_ns()`；
  - 异步业务 RPC 统一通过 `let mut rpcs = ctx.track(&mut rpcs_store, RpcConfig { ttl, slot, full });` 提交与结算，窗口放在在线循环外层使优雅登出可继续结算在途回包，且 `Drop` 自动把剩余未完成项记入 `midge_rpc_aborted_total`；**凡启用 `RpcTracker` 的事件循环务必把 `rpcs.deadline()`（或 `Deadline::earliest(rpcs.deadline(), Some(phase_end))`）传入 `next()`**，确保丢包时在稳态及时触发 TTL 过期；
  - 可观测阶段标记使用 `ctx.observe_stage(cfg.stages.xxx)`（仅需 `&BotCtx`，子流程 `flows/` 可直接调用）；日志接口签名为 `ctx.log_info("target", format_args!(...))` / `ctx.warn_throttled(slot, "target", format_args!(...))`。

### Step 6：严格静态注册与 CLI 入口

- 在 `CaseRegistry` 中用 `registry.try_register(cases::xxx::case())?` 静态注册全部用例（杜绝复制模板导致重名覆盖），主函数调用 `midge::cli::run_cli(&registry)`。

---

## 三、AI 接入高频反模式黑名单（严禁触碰）

1. **半包误用 `Skip(frame_len)`**：当 `slice.len() < frame_len` 时返回 `ParseDecision::Skip(frame_len)` 会被框架直接判为 `MidgeError::Protocol`。半包想跳过必须用 `SkipStreaming { header_bytes, remaining_body_bytes }`，或先返回 `Incomplete`。
2. **返回 0 字节决策**：`Emit(0, _)`、`Skip(0)`、`SkipStreaming { header_bytes: 0, remaining_body_bytes: 0 }` 均会被拒绝，禁止用 0 字节试探。
3. **连续流密码重入破坏密钥流**：`recv_decide_with` / `TcpEvents::next` 的拆包闭包在返回 `Incomplete` 后会被**以相同前缀字节重入调用**。对 RC4 / CTR 等跨包连续流密码，严禁在 `Incomplete` 前推进密钥流，也严禁跳过密文而不推进密钥流；应把连续解密后的明文放进 Bot 自持的 `ReusableBuf` 再拆帧。
4. **全双工下直接用 `last_wire_send_ns` 算 RTT**：并发心跳会覆写 `last_wire_send_ns`，导致业务 RTT 失真。全双工必须用 `RpcTracker` / `BoundedTtlMap` 按 `seq` 关联耗时。
5. **在 Pull 事件循环分支里长 `.await` 阻塞心跳**：在需要持续保活的在线阶段，严禁在 `match game.next(...)` 分支里调用长时间 `ctx.sleep_ms(...)` 或独占读通道等待单一回包，所有思考时间与阶段等待必须用 `Deadline` 或 `set_action` 交回事件循环驱动。
6. **热路径全量 Protobuf 反序列化 / 临时堆分配**：禁止在高频循环里使用 `prost::Message::decode` 分配大量无关 `String`/`Vec` 或 `format!()`；必须使用 `midge::pb_wire::PbCursor` 部分解析。
7. **绕过 `BotCtx` 打印日志或热路径刷屏**：严禁使用 `println!`/`eprintln!`/`dbg!`；业务日志一律走 `ctx.log_*`，可能突发大量失败的分支必须走 `ctx.warn_throttled` / `ctx.error_throttled`。
8. **未给必须解析的大包调大 `MIDGE_CONN_BUF_BYTES`**：默认单连接溢出缓冲硬上限为 `8192` 字节；若业务必须完整接收 64 KiB 全量快照，必须在运行命令与文档中显式调大 `--conn-buf-bytes`（如 `131072`）。
9. **业务重连循环缺少退避、停机判断或把一次性初始化写进重连循环**：写业务重连循环时，必须① 用 `ctx.backoff(...)` 退避防惊群、② 检查 `!ctx.is_stopping()`、③ 限制连续失败次数并仅在稳态往返成功后重置计数、④ 把账号初始化等一次性逻辑放在循环外且重连前清空 `scratch`/`rpcs`。

---

## 四、四级验收门禁（缺一不可）

完成业务接入代码后，按顺序执行以下 4 级验证：

### Level 1：静态检查与参数自检

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --test case_contract
cargo run -- --list-cases
cargo run -- --case <case_name> --describe-env
```

核对所有业务环境变量命名符合 `<CASE_NAME>_<PARAM>[_<UNIT>]`（时间/大小/速率/数量/地址参数必须带单位后缀），且参数描述清晰准确（使用项目偏好语言即可）。

### Level 2：单 Bot 文本模式逐帧联调

```bash
<CASE_ENVS> cargo run -- \
  --case <case_name> \
  --bots 1 \
  --duration-sec 10 \
  --log-level debug \
  --log-format text
```

人工/AI 逐行确认：一次性初始化只执行一次、建连登录与业务阶段切换正确、心跳与主动 RPC 正常收发、超大推送被 `SkipStreaming` 跳过、收到定时停机信号后顺利完成优雅登出且 `errors_total == 0`。

### Level 3：断线重连与无泄漏验证

以 16 Bots 运行（附带 `--summary-json level3_summary.json`），主动踢断或重启被测服务，核对：

- 业务重连循环按 `ctx.backoff` 抖动指数退避重连，无惊群风暴，且未重复执行一次性账号初始化；
- 重连后会话状态完全干净，超过重连上限时干净终止不空转；
- `level3_summary.json` 与退出日志中 `active_bots == 0`、`active_tcp_conns == 0`、`active_udp_conns == 0`、`buf_pool_in_use == 0`，异常准确归类到 `errors_by_kind`。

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

## 五、高频核心 API 签名速查

避免跨协议盲猜参数，以下为最易混淆的高频方法精确签名：

- **建连（均在 `BotCtx` 上）**：
  - `ctx.connect_tcp(addr: SocketAddr, timeout: Duration) -> Result<TcpHandle>`（`async`）
  - `ctx.connect_udp(remote: SocketAddr) -> Result<UdpHandle>`（同步，无需 `.await`）
  - `ctx.connect_http(addr: SocketAddr, timeout: Duration) -> Result<HttpHandle>`（`async`）
  - `ctx.connect_https(addr: SocketAddr, server_name: &str, tls_cfg: &TlsConfig, timeout: Duration) -> Result<HttpHandle>`（`async`，需 `tls` feature）
  - `ctx.connect_tls(addr, server_name: &str, tls_cfg: &TlsConfig, timeout) -> Result<TlsHandle>`（`async`，需 `tls` feature；自签环境用 `TlsConfig::insecure_skip_verify()`，公网校验用 `TlsConfig::with_webpki_roots()`）
  - `ctx.connect_ws(addr, host: &str, path: &str, extra_headers: &[(&str, &str)], timeout) -> Result<WsHandle>`（`async`，**5 参数**，需 `ws` feature）
  - `ctx.connect_wss(addr, server_name: &str, path: &str, extra_headers: &[(&str, &str)], tls_cfg: &TlsConfig, timeout) -> Result<WsHandle>`（`async`，需 `tls` + `ws`）
- **WebSocket（`WsHandle` & `WsEvents`，均需 `ws` feature）**：
  - 发送均为异步：`ws.send_text(text: &str, timeout: Duration).await -> Result<usize>`、`ws.send_binary(bytes: &[u8], timeout: Duration).await -> Result<usize>`、`ws.send_ping(payload: &[u8], timeout).await`；
  - 关闭（均支持在 `Draining` 窗口调用）：`ws.send_close(timeout).await` / `ws.send_close_with(code: u16, reason: &[u8], timeout).await`（`reason.len() <= 123`）；服务端回 Close 后读端返回 `MidgeError::Closed` 属正常关闭；
  - 拉取事件循环（**4 参数**）：`ws_events.next(ctx, deadline, &mut msg_buf, |opcode: WsOpcode, payload: &[u8]| -> Result<P>).await`（自动应答服务端 `Ping`）。
- **TLS（`TlsHandle` & `TlsEvents`，需 `tls` feature）**：
  - 同步入队发包：`tls.send_with(|wb| ...)` / `tls.send_bytes(data)`；带背压异步全量发送：`tls.send_all_bytes(data, timeout).await`；
  - 拉取事件循环：`tls_events.next(ctx, deadline, |slice: &[u8]| -> Result<ParseDecision<P>>).await`。
- **异步 RPC 追踪（`RpcWindow`）**：
  - 同步发送（TCP/UDP/TLS `send_with`）：`rpcs.submit(key, || tcp.send_fast_with(...))?`；
  - 异步发送（WS `send_binary`/`send_text`、TLS `send_all_bytes`）：**使用 `rpcs.submit_async(key, || ws.send_binary(body, timeout)).await?`**（发前预检重键/满表、发前采样 `exact_now_ns()`，发送失败或取消不泄漏槽位）；
  - 结算与过期：`rpcs.complete(key) -> Option<u64>`、`rpcs.expire() -> u64`、`rpcs.deadline() -> Option<Deadline>`。
- **有界 TTL 表（`midge::BoundedTtlMap<K, V>`）**：
  - 插入：`map.insert(key, value, now_ns, ttl_ns)`；
  - 取出删除（**2 参数，必传当前时间戳 `now_ns`**）：`map.remove(&key, now_ns) -> Option<V>`；
  - 查询过期淘汰计数：`map.evicted_total() -> u64`（增量计入 `ctx.metrics().add_container_evictions(delta)`）。
- **跨进程集群协同（`cluster-bus` feature）**：
  - 发布事件：`ctx.cluster_publish(topic: impl Into<String>, target_role: impl Into<String>, body: Vec<u8>) -> Result<()>`；
  - 抢占式单消费（工作队列，如跨实例认领房号）：`ctx.cluster_poll_event(topic: &str) -> Option<ClusterBroadcast>`；
  - 扇出式全员广播（每 Bot 自持 `cursor: u64`）：`ctx.cluster_poll_broadcast(cursor: &mut u64, topic: &str) -> Option<ClusterBroadcast>`；
  - **`ClusterBroadcast` 字段**：`topic: String`、`target_role: String`、`body: Vec<u8>`（载荷字段名为 `body`，不是 `payload`）；
  - 读取协调服务下发的共享配置：`ctx.cluster_shared_kv(key: &str) -> Option<String>`。

---

## 六、黄金参考索引

- 规范真源：`AGENTS.md`
- 全双工游戏客户端完整范例（含业务显式重连、托管心跳、`RpcTracker`、24 KiB `SkipStreaming` 与优雅登出）：`crates/midge-demo/src/client.rs`、`crates/midge-demo/src/cases/game_duplex.rs`
- 简单 TCP + 无回包 TTL 范例：`crates/midge-demo/src/cases/tcp_echo.rs`
- 公共子流程与参数组范例：`crates/midge-demo/src/flows/gateway.rs`、`crates/midge-demo/src/flows/login.rs`、`crates/midge-demo/src/flows/logout.rs`
- 用例契约与注释自动门禁：`crates/midge-demo/tests/case_contract.rs`
- 业务静态门禁配置：`crates/midge-demo/clippy.toml`
- 架构与性能基线：`docs/DESIGN.md`、`docs/BENCHMARK.md`
