# midge 单核性能基线与云端 vCPU 容量参考

本文档记录 `midge` 在多组真实环境下的单核 Release 基准数据（构建参数：`opt-level = 3`，`lto = "thin"`，`codegen-units = 1`，默认连接缓冲上限 `MIDGE_CONN_BUF_BYTES = 8192`），包含：

1. **本机单核基准（4,000 Bots `tcp_echo`、2,000 Bots `game_duplex` 与 `http_login`）及历史单核 `Tokio current_thread` 参考对照**；
2. **2,000 Bots 常用量级的历史云端 Linux vCPU 实测与生产容量参考**；
3. **跨局域网与多协议吞吐参考**；
4. **本地复现命令与 Linux 生产发压机调优清单**。

---

## 1. 本机单核基准与历史 `Tokio current_thread` 参考对照

> **范围与复现边界说明**：本节中 `midge` 的三组实测均可通过本仓库 `midge-demo` + `midge-bench-server` 直接复现（完整命令见第 4 节）。表中两行 `tokio current_thread`（`full` / `bare`）来自研发期在同机同协议下运行的外部对照原型，其源码尚未合入当前 `v0.1` 仓库（计划后续作为独立基准 crate 补齐并附多轮统计分布），因此请仅将 Tokio 两行视为**绑定于该具体缓冲与业务实现的历史同机参考**，不应泛化为 Tokio 运行时本身的通用下界。

测试环境：Apple M3 Max（macOS `kqueue`，使用 `/usr/bin/time -l` 硬件计数器采集进程累计 `user` / `sys` CPU 时间、`instructions retired`、`cycles elapsed` 与 `peak memory footprint`），同机直打 `midge-bench-server`（TCP 登录 + `100 ms` 周期 64B 回显 + 25% 单向无回包协议；零错误、零超时）。注：macOS 上进程累计 `user`/`sys` CPU 秒数会直接受 Apple Silicon DVFS 主频变化影响，因此同时汇报**硬件退役指令数（及按实测总包数归一化的单包指令数；不直接按主频缩放，但仍受收包合并与唤醒次数等运行时序影响）**与**硬件周期数**作为同机参考。

`midge` 4,000 Bots 组完整启动参数（显式覆盖 CLI 默认 `--spawn-rate 100` 与 `TCP_ECHO_LOGIN_RATE=500`，防止登录限速拉长建连期）：

```bash
TCP_ECHO_TARGET_ADDR=127.0.0.1:19001 \
TCP_ECHO_INTERVAL_MS=100 \
TCP_ECHO_LOGIN_RATE=10000 \
./target/release/midge-demo \
  --case tcp_echo \
  --bots 4000 \
  --spawn-rate 4000 \
  --duration-sec 10
```

对照实现口径：
- **`midge`（默认 `slow_poll=5ms`）**：`gnet` 式共享热缓冲 + Single-Read-First + 单趟批量唤醒 `poll_io` + 32B `ConnHot` + 32B 对齐 `TaskSlot`（内联诊断）+ 统一执行器级 `coop` 预算 + 64 位位图 `TimingWheel` + 分级 `BufPool`（**空闲连接 0 字节缓冲**），**全功能开启**：每包 `recv_timeout`、wire RTT 直方图分桶、`BoundedTtlMap` 在途表、**链式单读逐任务慢 `poll` 监控**、事件驱动 `midge-monitor` 与异步 JSON 日志线程。
- **`midge`（`--slow-poll-warn-ms 0`）**：与上相同，仅关闭逐任务 `poll` 耗时时钟读取（适合极限纯吞吐模式）。
- **`tokio current_thread`（历史同功能 `full` 原型）**：单核 Tokio，开启等价的每包 `tokio::time::timeout`、RTT 直方图与在途 TTL 表；采用常规**每连接独立 8 KiB 读 + 8 KiB 写缓冲**（4,000 连接名义缓冲容量约 `62.5 MiB`），无监控/日志后台线程。
- **`tokio current_thread`（历史裸跑 `bare` 原型）**：极简回显循环（每连接独立缓冲，关闭单包超时、无 RTT 直方图、无 TTL 表、无监控与日志线程）。

| 场景（4,000 Bots / 10s） | 实现 | 累计包量（TX / RX） | `user + sys` CPU | 硬件指令数（单包） | 硬件周期数（单包） | 峰值物理内存 `footprint` | 错误 / 慢 poll |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| **4,000 Bots / 10s** | **`midge`（默认 `slow_poll=5ms`）** | 477,266 / 383,853 | `0.62 + 2.83 = 3.45s` | **14.853B** (`17.25k/pkt`) | **8.469B** (`9.83k/pkt`) | **26.9 MB** | `0 / 0` |
| **4,000 Bots / 10s** | **`midge`（`slow_poll=0`）** | 477,232 / 383,859 | `0.59 + 2.88 = 3.47s` | **14.727B** (`17.10k/pkt`) | **8.645B** (`10.04k/pkt`) | **26.9 MB** | `0 / 0` |
| **4,000 Bots / 10s** | `tokio current_thread`（历史 `full` 原型） | 482,471 / 387,851 | `0.36 + 3.18 = 3.54s` | 15.651B (`17.98k/pkt`) | 10.760B (`12.36k/pkt`) | 71.9 MB | `0 / —` |
| **4,000 Bots / 10s** | `tokio current_thread`（历史 `bare` 原型） | 482,457 / 387,847 | `0.33 + 3.12 = 3.45s` | 15.099B (`17.35k/pkt`) | 10.161B (`11.67k/pkt`) | 68.0 MB | `0 / —` |

*(注：`midge` 显式传入 `--spawn-rate 4000` 平滑拉起与 `TCP_ECHO_LOGIN_RATE=10000`，10s 内总包量比瞬时全拉起的 Tokio 原型略少 ~1.1%，表格已按实测总包数 `TX + RX` 同步归一化为单包 `instructions/pkt` 与 `cycles/pkt`。)*

### 全双工游戏模板 + 24 KiB 超大推送 `SkipStreaming` 与 HTTP Keep-Alive 实测

- **`game_duplex`（2,000 Bots / 10s）**：`500ms` 托管错峰心跳 + `200ms` 异步 Protobuf RPC 部分解析 + 每 4 次 RPC 触发服务端推送 1 个 **24 KiB** 快照包并经 `SkipStreaming` 原地流式跳过 + 停机优雅登出与客户端 ACK 校验；
- **`http_login`（500 Bots / 5s）**：HTTP/1.1 Keep-Alive（响应末尾零 syscall 检查，复用前按 `FLAG_READABLE` 条件探测多余字节）。

| 场景 | 累计业务包（TX / RX） | 跳过快照帧与总下行 | `user + sys` CPU | 硬件指令数 / 周期数 | 峰值物理内存 `footprint` | 错误数 |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: |
| **2,000 Bots / 10s** (`game_duplex`) | 136,975 / 136,975 | **22,995 帧（565.1 MB 载荷），总 RX 591.9 MB** | `0.42 + 2.18 = 2.60s` | 6.245B / 4.643B | **10.6 MB** | `0` |
| **500 Bots / 5s** (`http_login`) | 118,061 / 118,061（**23.6k req/s**） | —（总 RX 11.6 MB） | `0.22 + 1.42 = 1.64s` | 5.345B / 3.687B | **4.75 MB** | `0` |

**客观分析与 CPU 拆解结论：**

1. **该组实测中 82%–90% 的进程 CPU 时间位于内核态（`sys`）**：按上表 `/usr/bin/time -l` 进程级 `user`/`sys` 统计，4,000 Bots 场景下 `midge` 内核态占比约 `82%–83%`（`2.83 / 3.45s`、`2.88 / 3.47s`），`tokio` 约 `89.8%–90.4%`（`3.18 / 3.54s`、`3.12 / 3.45s`），用户态总占比约 `10%–18%`（以上为进程级 `user/sys` 汇总，未另行做内核系统调用或用户态函数级火焰图采样拆分）。
2. **与历史 `tokio full` 原型对照（按单配置分开呈现）**：开启等价单包超时、RTT 直方图与 TTL 在途表后，`midge` 默认配置（`slow_poll=5ms`）单包指令数为 `17.25k/pkt`、单包周期为 `9.83k/pkt`（对照 `tokio full` 原型 `17.98k/pkt` / `12.36k/pkt`）；关闭慢任务监控（`slow_poll=0`）时为 `17.10k/pkt` / `10.04k/pkt`。峰值物理内存 `26.9 MB` vs `71.9 MB` 的差距主要来自 `midge` 的共享热缓冲（空闲连接 0 字节）对比传统每连接 `8 KiB + 8 KiB` 独立缓冲设计；若 Tokio 应用侧同样引入自定义池化缓冲，其内存差距会相应收窄。
3. **与历史裸跑 `tokio bare` 原型对照（如实呈现取舍）**：在 `midge` 仍承载完整超时/直方图/TTL/监控/日志的前提下，单包硬件指令数与周期数略低于裸 `tokio bare` 原型（指令 `17.10k–17.25k` vs `17.35k`，周期 `9.83k–10.04k` vs `11.67k`）；进程级 `user` 时间 `midge` 略高（`0.59–0.62s` vs `0.33s`），而 `sys` 时间更低（`2.83–2.88s` vs `3.12s`，两项合计总 CPU 耗时基本持平），峰值物理内存为 `26.9 MB` vs `68.0 MB`。
4. **大包流式跳过与高密度内存优势**：`game_duplex` 2,000 连接 10 秒内流式跳过 **22,995 帧（565.1 MB 快照载荷；叠加业务回包总下行 591.9 MB）**，总 CPU 仅 `2.60s`，峰值物理内存仅 **10.6 MB**（`buf_pool_in_use = 0`），彻底规避每连接固定大缓冲带来的内存膨胀。

---

## 2. 2,000 Bots 云厂商标准 Linux vCPU 历史实测与容量参考

以下为共享热缓冲重构前版本在云端 Linux 实例上的实测单核 CPU 占用基线，仅供评估云端 1 vCPU 的发包吞吐水位（重构后的 Linux 云端内存尚未在同批实例上重测，暂不作倍数外推）：

- **云端标准 vCPU A（Intel）**：Azure Linux x86_64 **`Intel Xeon 6975P-C`**（`midge-demo` 主线程绑核 `vCPU #0`，被测服隔离在 `vCPU #1`）
- **云端标准 vCPU B（AMD）**：Azure Linux x86_64 **`AMD EPYC 9V74`**（同样主线程绑核 `vCPU #0`）

| 场景（2,000 有状态 TCP Bots） | 稳态吞吐 | 云端 Intel Xeon 6975P-C | 云端 AMD EPYC 9V74 | 错误数 |
| :--- | :--- | :--- | :--- | ---: |
| 200 ms 周期（常规交互） | **22.5k pkt/s** | **9.7%** | **17.1%** (`max_tick=4.7ms`) | 0 |
| 100 ms 周期（中高频活跃） | **44.8k~45.0k pkt/s** | **19.7%** | **33.5%** (`max_tick=3.5ms`) | 0 |
| 50 ms 周期（高频同步） | **89.5k pkt/s** | **38.3%** | **67.4%** (`max_tick=2.9ms`) | 0 |

### 主流云服务商标准 1 vCPU 生产容量换算（2,000 Bots）

面向老一代普通云主机（阿里云 `c6` / AWS `c5` / 腾讯云 `S5`，单核保守折算 `1.4x~1.6x`）并叠加真实业务 Protobuf 部分解码与对称加密（`1.5x~2.5x`）：

- **内存占用参考**：结合本机重构后实测（2,000 `game_duplex` Bots 峰值 `10.6 MB`、4,000 `tcp_echo` Bots 峰值 `26.9 MB`），在关闭每连接常驻大缓冲后，2,000 Bots 叠加常规业务状态的单进程内存通常处于数十 MB 量级，Linux 生产环境仍建议按实际业务状态体积实测验收；
- **单 vCPU 保守水位**：
  - **200 ms 周期（~22.5k pkt/s）**：预计占单 vCPU **20%~35%**；
  - **100 ms 周期（~45k pkt/s）**：预计占单 vCPU **40%~65%**；
  - **50 ms 周期（~90k pkt/s）**：叠加加密/解包可能逼近 **75%~100%**，建议拆成 **2 个单核进程（各 1,000 Bots）**。

---

## 3. 跨局域网与多协议吞吐参考

- **Mac (Wi-Fi) → Windows i9-14900KF (2.5G 有线)**：
  - TCP 500 Bots / 50 ms：**22.4k pkt/s**，均值 RTT 4.78 ms，0 错误；
  - UDP 500 Bots / batch=4 / 20 ms：**100.3k pkt/s**（单向），0 错误；
  - HTTP/1.1 Keep-Alive 500 Bots / 50 ms：**9.97k req/s**，均值 RTT 5.00 ms，0 错误。
- **Linux 绑核高吞吐参考**（`ubuntu-latest`）：TCP 500 Bots / 10 ms 达 **112k pkt/s**；UDP `sendmmsg` 500 Bots 达 **171.3k pkt/s**。
- **Windows 原生说明**：受限于 Windows `wepoll` 模拟与 15.6 ms 默认时钟粒度，生产发压机只推荐部署在 **Linux**。

---

## 4. 本地复现命令与 Linux 生产调优

```bash
# 运行全量质量门禁（fmt + clippy 全 feature 矩阵 + 单元测试/对抗测试/端到端测试）
./scripts/check.sh

# 运行本机四组 midge Release 回归基准（tcp_echo 1000/2000 Bots、udp_burst、http_login；不含第 1 节历史 Tokio 对照）
./scripts/bench.sh

# 单独复现第 1 节 2,000 Bots 全双工 + 24 KiB SkipStreaming 场景（先启动 ./target/release/midge-bench-server）
GAME_DUPLEX_TARGET_ADDR=127.0.0.1:19001 \
GAME_DUPLEX_LOGIN_RATE=5000 \
./target/release/midge-demo \
  --case game_duplex \
  --bots 2000 \
  --spawn-rate 2000 \
  --duration-sec 10
```

Linux 单核跑满（单核 CPU > 80%）后，按单进程单核原则水平起多进程分片（统一按 `MIDGE_RUN_ID` 归类上报，默认输出 JSON 日志到 `stdout` 适配容器 / Loki 采集）：

```bash
# 系统参数建议
ulimit -n 65535
sysctl -w net.ipv4.ip_local_port_range="10000 65535"
sysctl -w net.core.somaxconn=32768
sysctl -w net.ipv4.tcp_tw_reuse=1

# 4 核水平扩展 20,000 TCP Bots 示例
export MIDGE_RUN_ID="stress-20261210-01"
export MIDGE_PUSHGATEWAY_URL="http://10.0.0.10:9091"
export TCP_ECHO_TARGET_ADDR="10.0.0.20:19001"
export TCP_ECHO_INTERVAL_MS="100"

for i in 0 1 2 3; do
  BOT_START=$((i * 5000 + 1))
  ./midge-demo \
    --case tcp_echo \
    --instance-id "worker-core-${i}" \
    --cpu-core "${i}" \
    --bot-id-start "${BOT_START}" \
    --bots 5000 \
    --spawn-rate 500 \
    --duration-sec 600 &
done
wait
```

在 Prometheus / Grafana（导入 `deploy/grafana/midge-dashboard.json`）跨多进程聚合全局 P99：

```promql
histogram_quantile(
  0.99,
  sum by (le, protocol) (
    rate(midge_protocol_latency_seconds_bucket{run_id="stress-20261210-01"}[1m])
  )
)
```
