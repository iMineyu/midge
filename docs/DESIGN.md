# midge 架构设计文档

本文档记录 `midge`（单核高性能有状态长连接压测机器人框架）的实际架构、内存与缓存行布局、运行时模型及模块边界，与代码实现保持严格一致。

## 1. 目标与非目标

### 核心目标

- **场景定位**：面向有状态长连接（游戏服、IM、实时通信、H5/小游戏 WebSocket）的高密度单核压测机器人框架。
- **极限密度与缓存友好**：采用 `gnet` 风格单核共享热缓冲 + Lazy Read + 32 字节半缓存行 `ConnHot`，空闲连接缓冲占用为 **0 字节**，单进程 2,000 个活跃有状态 TCP 机器人实测仅占 **~13.5 MB RSS**（约 6.75 KiB/Bot）。
- **面向 AI 设计**：框架承担底层 I/O、内存复用、错峰、全双工、限速、监控与异常兜底复杂度；通过 `AGENTS.md` + 双层 `clippy.toml` + `EnvSchema` 编译期护栏确保 AI 能稳定接入业务协议。

### 明确的非目标

- **不做压测管理平台与主观 SLO 判定**：框架只负责精准发压与导出客观事实（Prometheus `/metrics`、Pushgateway、JSON `stdout` 日志与可选 `--summary-json`），分析告警与验收标准交由 Grafana / Prometheus / 业务脚本。
- **不做进程内多核并发**：严格单进程单核运行，彻底消灭跨核缓存抖动与锁竞争；单核跑满由外部起多进程分片水平扩展（通过 `MIDGE_BOT_ID_START` 错开账号段，`MIDGE_RUN_ID` 统一归类指标）。
- **不做业务协议解包与加密**：框架不预设消息头、包 ID 或必然回包假设，通过 `ParseDecision` 提供协议无关的零拷贝拆包与跳过原语。

---

## 2. 总体架构

一个 `midge` 进程由一条**严格单核的主压测线程**、两条**常驻低频后台线程**（`midge-log` 日志写盘与 `midge-monitor` Prometheus 监控），以及**默认关闭的可选单连接集群控制总线**组成。后台常驻线程在主线程绑定 `MIDGE_CPU_CORE` 前创建，避免经 `pthread_create` 继承主核的单一 CPU 掩码（未额外修改后台线程自身的默认调度 CPU 集合）：

```text
+-----------------------------------------------------------------------+
| midge 单核主压测线程（可选 Linux MIDGE_CPU_CORE 主线程绑核，无锁 !Send） |
|                                                                       |
|  CLI & EnvSchema 校验 -> 静态 CaseRegistry -> BotRunner（双阶段收尾）   |
|         |                                                             |
|         +-> LocalExecutor（32B 对齐 TaskSlot + 单 TLS + 统一 coop 预算）|
|         +-> TimingWheel（32B TimerNode + 64位占有位图 + 网格 StaggeredTicker）|
|         +-> RateLimiterTable（LimiterSlot 连续数组 + GCRA FIFO 预约）  |
|         +-> MioReactor（Linux epoll / macOS kqueue，gnet 共享热缓冲）   |
|         |     +-> ConnHot（严格 32B，2 槽位 / 64B Cache Line，0% 跨行） |
|         |     +-> Single-Read-First + 批量 I/O 唤醒 + 重入降级/同句柄防重入|
|         |     +-> BufPool（小块/大块两档溢出缓冲池，空闲连接 0 占用）    |
|         |     +-> TcpHandle / UdpHandle / HttpHandle / TlsHandle / Ws  |
|         +-> Duplex（select2_fair / select3_fair + 托管心跳 + 读写并发驱动）|
|         +-> pb_wire（公开零分配 Protobuf wire 部分解析与编码）          |
|         +-> LocalMetrics（无锁 Cell + 白名单直方图 + 分类错误/样本）     |
+------------------------------------+----------------------------------+
                                     | 每 250ms try_lock 原地覆写快照（零分配）
                                     v
+-----------------------------------------------------------------------+
| 后台监控与日志线程（常驻线程在主线程绑核前创建，避免继承主核单一掩码）    |
|  - midge-monitor：事件驱动 mio::Poll（1Hz 采样 + `/metrics` + 可选 Push） |
|  - midge-log：短持锁批量 NDJSON 写入 stdout（分域隔离 + 丢弃原子计数）   |
+-----------------------------------------------------------------------+

[可选 feature: cluster-bus，默认关闭零开销]
  - 单条纯非阻塞 TCP 长连接（proto/midge_cluster.proto 标准 Proto3 线格式）
  - 支持注册、心跳、UpdateRate、PauseSpawn/ResumeSpawn、GracefulStop、Barrier、扇出广播与 shared_kv
```

---

## 3. 核心数据结构与 L1/L2 Cache 设计

### 3.1 `gnet` 风格共享热缓冲、Single-Read-First 与 Lazy Read（`MioReactor`）

- **`ConnHot` 严格 32 字节（`#[repr(align(32))]`）**：
  - 字段：`read_waker_task: u64`、`write_waker_task: u64`、`last_wire_recv_ns: u64`、`generation: u32`、`state/proto/flags/_pad: 4B`；
  - 保留完整 64 位 `TaskId`（0 位截断、0 溢出风险），同时每条 64B L1 Cache Line 精确容纳 2 个连接热状态，**0% 缓存行跨行**。
- **单趟事件直派 + Single-Read-First**：
  - `poll_io` 收到内核事件后**单趟直接派发**（零 `event_batch` 二次拷贝）：热表 `ConnHot` 保存事件标志、接收时间戳、状态与原生任务 ID；冷表 `ConnCold` 保存底层 socket、发送时间戳、错误、外部自定义 `Waker`、写等待令牌与按需借用的溢出缓冲（事件分发按需清零等待令牌并取走已登记的外部 `Waker`，不分配或搬移堆缓冲）；
  - 借鉴 Tokio 的 Single-Read-First 策略：协程读到短包时单次 `read()` 立即返回并交给业务拆包，避免立刻追加一次必然返回 `EAGAIN` 的冗余 `recvfrom` 系统调用（仅在 `read()` 填满缓冲或半包需继续拉取时再读），同时严格保持 `mio` 边沿触发语义；
  - 常规整包消费完后连接 `read_buf` 保持 `None`（**0 字节滞留**）；仅出现半包/粘包残余时按需向两档 `BufPool` 借块，消费清空立即归还；
  - 写路径同理：编码到全局 `shared_write_buf`（闭包失败自动原子回滚），直写内核并记录精准单连接 `last_wire_send_ns`（若遇 `WouldBlock` 排队则归零，防虚假 RTT）；心跳与无回包协议可通过 `send_fast_with` 复用轮次缓存时钟实现零 `clock_gettime`；
  - **同步重入安全守卫**：全局共享热读/写缓冲带有 `shared_read_in_use` / `shared_write_in_use` 标志，跨连接嵌套自动降级至 `BufPool` 或栈临时缓冲；同一 `TcpHandle` 额外带有 `read_locked` 防重入守卫，拒绝同句柄回调内嵌套读以杜绝覆盖尾部未消费字节；
  - **外部 `Waker` 借用安全**：所有外部自定义 `Waker::wake()` 均收集到调用方临时缓冲，退出 `MioReactor` 可变借用作用域后再触发，杜绝 `RefCell` 重入 `BorrowError`。
- **零拷贝跳过与超大包流式丢弃（`ParseDecision<T>`）**：
  - 严格边界校验：`Emit(n, v)` 与 `Skip(n)` 必须满足 `0 < n <= slice.len()`，`SkipStreaming` 必须满足 `header_bytes <= slice.len()` 且总长度 `> 0`，杜绝 0 字节死循环或静默截断；
  - 公平性预算统一收口到执行器级线程局部 `coop`（每次外层任务 `poll` 重置为 `64 ops / 256 KiB`）：TCP 跳包、HTTP 1xx/chunked、TLS/WS 读写与 `run_*_duplex` 循环共享同一预算，耗尽后通过 `yield_once().await` 主动让出并复核截止时间，避免持续就绪连接饿死同核其他 Bot；
  - `SkipStreaming` 直接在 `shared_read_buf`（单次新鲜拉取受 `min(conn_buf_cap, coop::bytes_remaining())` 约束，不超过 256 KiB）中边读边丢超大快照（如 24 KiB–256 KiB 家具/场景包），已落入共享缓冲的跳过载荷 $O(1)$ 前移指针消耗，即便跨多次分段读也不为被跳过的载荷借用 `BufPool` 大块。
- **分级 `BufPool` 防大块滞留**：
  - 小块档（≤ 8 KiB）最多缓存 256 块高速复用；大块档（> 8 KiB，上限 `MIDGE_CONN_BUF_BYTES`）最多缓存 8 块，超出立即释放回 OS，避免偶发全量快照大包永久钉住数百 MB 内存。
- **全平台完整错误与边界语义**：
  - `EV_ERROR` 不跳过 `EV_READABLE`，先排空对端最后可读字节再通过 `take_error()` 透出真实 `SO_ERROR`；
  - UDP 全尺寸接收（≥ 65,507B）并在 Linux（`recv` + `MSG_TRUNC`）及 macOS/BSD（`recvmsg` + `msg_flags & MSG_TRUNC`）全平台启用截断检测，绝不静默截断数据报；
  - `Open` 态接入写事件唤醒，且连接读写等待槽位带单调 `waiter_token` 防止旧 Future `Drop` 误清后续等待者。

### 3.2 单核执行器与分层时间轮（`LocalExecutor` + `TimingWheel`）

- **`LocalExecutor`**：
  - `TaskSlot` 编译期锁死 **32 字节（`#[repr(align(32))]`，2 槽位 / 64B 缓存行）**，将 `diag: Option<Rc<Cell<BotDiag>>>` 直接内联到任务槽位；热路径唤醒仅查单一聚合 `EXEC_TLS` 线程局部指针；
  - 每次 `poll` 入口通过 `coop::enter_executor_poll()` 自动重置协作式预算（`64 ops / 256 KiB`），单核内所有协议层共享同一公平让出机制；
  - 本地就绪队列存 4B `index: u32` + `live_gens: Vec<u32>` + 位图 O(1) 去重（简洁 `pop_front()`），且 `poll_io` 批量直推原生任务 ID（消除每事件重复 TLS 查找）；
  - 64 位 `TaskId` 编码 `(exec_slot: 6bit | exec_epoch: 10bit | task_gen: 24bit | index: 24bit)`，入队前校验 `exec_epoch` 与 `live_gens[index]`；跨线程远程队列满时置 `overflowed` 标志并在主线程排空时补唤醒全部存活任务，绝不静默丢唤醒；
  - 开启慢 `poll` 检测（`MIDGE_SLOW_POLL_WARN_MS > 0`）时采用**链式单读计时**（批初取基线，此后每任务仅返回后读 1 次单调时钟，较双读减半）精准归属到对应 `bot_id`/`stage`；设为 `0` 时关闭逐任务测时以换取最低用户态指令开销；
  - 自动识别原生零分配 `Waker` 与子 Future 组合子自定义 `Waker`（所有定时器 Future 均遵守 `Future::poll` Waker 变更更新契约）。
- **`TimingWheel`**：
  - 两级分层时间轮（L0: 1024×1ms，L1: 256×1024ms）+ overflow 链 + **64 位槽位占有位图（`l0_occ: [u64; 16]` / `l1_occ: [u64; 4]`）**；`TimerNode` 编译期锁死 **32 字节**（2 节点 / 64B 缓存行）；
  - `next_poll_timeout_ns` 通过 `trailing_zeros` 在 $O(1)$ 位运算内按绝对截止点 `now_ns + max_timeout` 跨 L0 / L1 / overflow 级联边界查找最近到期点，空闲实例仅按最近指标发布周期（约 4 次/秒）唤醒而非 100 次/秒空转。
- **抗失真调度原语**：
  - `StaggeredTicker`：相位锚定到全局单调时钟网格（解耦 `MIDGE_SPAWN_RATE` 与登录耗时），两阶段 `peek`/`commit` 确保在 `select2`/`select3_fair` 取消时不跳拍；
  - `RateLimiter`：标准 GCRA 算法（`burst_tolerance = emission * (burst - 1)`），统一使用 `LimiterSlot(u16)` 数组下标 + `reserve()` O(1) FIFO 预约消除万级并发惊群；
  - `JitteredBackoff`：防御 `0ms` 退避配置死转。

### 3.3 全双工并发原语、Protobuf 部分解析与多协议栈

- **全双工原语（`duplex`）**：提供零堆分配栈固定 `select2` / `select3_fair` 组合子，以及协议无关的 `run_tcp_duplex` / `run_tls_duplex` / `run_ws_duplex`：
  - 共享 `&mut S` 状态与 `&mut BotCtx`，读静默超时严格按底层**真实读入正数字节时刻（`last_rx_progress_ns`）**续期并在传播 `Timeout` 前复核，杜绝连续跳包/控制帧被误判为读静默；
  - TLS 与 WS 在写背压期间将待发帧及偏移保存在连接内，自动切换至 `select2_fair` **并发推进读端与写冲刷**，消除双向接收窗口填满死锁；
  - 收到停机/收尾信号（`ctx.is_stopping()`）时统一返回 `Ok(())`，以便业务紧接着在 `Draining` 窗口完成优雅登出。
- **零分配 Protobuf 部分解析（`midge::pb_wire`）**：公开 `PbCursor<'a>`、`WireType`、`skip_field` 及 `write_*` 函数，收发统一校验 29 位合法字段号范围（`1..=0x1fff_ffff`）与 64 位 varint 溢出，支持在 `&[u8]` 上按需局部解码。
- **协议覆盖**：
  - **TCP**（零拷贝流式拆包 + 零拷贝跳过 + `send_fast_with` + 受检 `last_wire_rtt_ns`）
  - **UDP**（全尺寸防截断接收 + 直发与 Linux `sendmmsg` 批量发送）
  - **HTTP/1.1**（单一总 `deadline_ns`、两阶段 $O(N)$ 增量头/chunked 扫描；拦截 CR/LF/NUL 注入并由框架统一生成请求定界头，对请求 URI 放行真实业务常见的 `[]{}|"\^` 与 UTF-8 查询参数；严格保留帧边界检查：`Content-Length` 冲突、`TE+CL` 禁止复用、chunk 长度溢出、粘性 `Connection: close` 与中途取消毒化；响应结束使用零 syscall `has_buffered_or_closed()`，仅在连接复用前按 `FLAG_READABLE` 条件探测多余字节，稳态 Keep-Alive 每次请求减少 2 次多余 `MSG_PEEK` 系统调用）
  - **可选 `tls` feature**（基于 `rustls` + `ring`，`&self` 全双工友好 + 单 `state_waker` + `check_live()`：常规写入 `<= pending_plain_cap` 原子入队并可取消冲刷，在 `select2` 背压期取消绝不毒化连接，队满返回 `MidgeError::Backpressure`；超限流式写与普通写入在已提交数据后均允许在 `Draining` 窗口完成冲刷，支持优雅登出；大块 `pending_plain`（> 16 KiB）排空后自动释放防单连接长期占内存）
  - **可选 `ws` feature**（零 `unsafe`，基于 `getrandom` CSPRNG 掩码的 `&self` RFC 6455 客户端：单 `state_waker` + `check_live()`；接收端 `recv_message*`、`run_ws_duplex` 与常规帧发送（`<= 256 KiB` 原子入队）均**完全取消安全**，仅超 256 KiB 的流式大帧中途取消时毒化连接；对端发送含非标准关闭码或非 UTF-8 原因文本的 Close 帧时优雅回复 `1000` 并返回 `MidgeError::Closed` 而不误报 `Protocol`；超 16 KiB 的临时 `partial_msg`/`pending_tx` 用完即释放）

### 3.4 紧凑有界数据容器

- `ReusableBuf`：固定上限双游标字节缓冲，热路径零 `memset`、零扩容。
- `RingQueue<T>`：固定容量环形队列（支持严格模式与覆盖最旧模式）。
- `BoundedTtlMap<K, V>`：连续预分配数组 + TTL 过期惰性回收；针对单 Bot 典型在途请求量（≤ 64）采用高 L1 Cache 命中的紧凑线性扫描，零堆增长。

### 3.5 分域结构化日志、可观测性与异常兜底

- **日志层（`midge-log`）**：默认输出 **NDJSON 到 `stdout`**（适配容器 / Loki / AI 分析，保留 `text` 格式），短持锁批量刷盘 + RAII `LogGuard` 杜绝死锁；严格区分 `scope="engine" | "cluster" | "metrics"` 与 `scope="bot"`（通过 `BotCtx` 自动注入 `bot_id`、`bot_index`、`stage`、`suppressed`），所有日志必带 `run_id`、`case`、`instance_id`。
- **监控层（`midge-monitor`）**：主线程每 250ms `try_lock` 原地覆写共享快照（零 `Vec` 分配、零日志锁）；后台线程使用事件驱动 `mio::Poll` + `mio::Waker` + 监听端口（单轮最多接受 16 个连接、最多尝试 32 次 `accept` 且逐次检查停机标志、poll 连续出错自动退避降级；Pushgateway 复用缓存 `SocketAddr` + 阻塞 `TcpStream::connect_timeout` 按 200ms 读切片检查 `stop_flag` 且总超时 2s，无需额外后台 DNS 线程）；Linux 读 `/proc/self/statm`、macOS 读 `proc_pid_rusage(ri_phys_footprint)` 实时物理内存；支持 Prometheus `/metrics`、Pushgateway 以及 `--summary-json` 纯事实导出。
- **两阶段 OS 信号与兜底诊断**：Unix 捕获 `SIGINT`/`SIGTERM`/`SIGHUP` 并通过**异步信号安全的 self-pipe（`SIGNAL_TOKEN`）**瞬时唤醒主核 `MioReactor`（首次进入 `Draining` 放行优雅下线，二次立刻强退，RAII 自动注销信号句柄）；安装无锁 `panic` hook（JSON 转义安全）输出崩溃时精确的 `run_id`、`case`、`bot_id`、`stage` 与位置；退出汇总输出分类错误统计与去重错误样本。

### 3.6 可选单连接跨集群协同总线（`cluster-bus`）

- 默认关闭零开销；开启后通过 `--cluster-addr` / `MIDGE_CLUSTER_ADDR` 维护**单条纯非阻塞 TCP 长连接**（统一复用 `midge::pb_wire::PbCursor` 解码，严格兼容 `proto/midge_cluster.proto` 标准 Proto3 线格式；单帧超 1 MiB 返回 `BufOverflow`、普通写队列满 2 MiB 返回 `Backpressure`；`publish` 只入队由主循环每 tick 批量刷出；ACK 走独立高优先级队列；命令队列满 64 条施加真实 TCP 读背压；坏帧先推进游标再报错绝不卡死后续 `GracefulStop`；已注册连接禁止切换身份；对端读半关闭时保留写半边排空尾条 ACK 与广播；退出前通过独立 `drain_cluster_on_exit` 在 1s 窗口内冲刷剩余写缓冲）；
- 支持中央协调服务注册、心跳、实时执行 `UpdateRate` / `PauseSpawn`（60s 长睡眠兜底消除 20Hz 定时器风暴，收到 `ResumeSpawn` 通过 `wake_all()` 立即唤醒）/ `ResumeSpawn` / `GracefulStop` 并回复真实 `ControlAck`、跨集群 `Barrier`，以及通过 `ctx.cluster_publish` / `ctx.cluster_poll_broadcast`（游标扇出，多 Bot 不互相抢走）与 `ctx.cluster_shared_kv` 在多进程 Bot 间同步自定义业务事件。
