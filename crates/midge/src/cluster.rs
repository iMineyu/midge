//! 可选跨进程 / 跨机器机器人集群协同总线（默认不启用）。
//!
//! 启用方式：在 Cargo 依赖中开启 `features = ["cluster-bus"]`。
//! 线协议严格兼容仓库根目录 `proto/midge_cluster.proto`（标准 Proto3 二进制线格式 + 4 字节大端帧长前缀），
//! 无需安装 `protoc` 即可与任意 Go / Java / Python / Rust 中央协调服务直接互通。

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::error::{MidgeError, Result};
use crate::pb_wire::{PbCursor, WireType};

/// 单帧集群控制消息最大允许长度（1 MiB，收发端执行同一上限，防止畸形帧撑爆内存或对端拒收）。
pub(crate) const MAX_CLUSTER_FRAME_BYTES: usize = 1024 * 1024;
/// 普通出站帧写队列硬上限（2 MiB，防止对端卡死时本地内存无限增长；高优先级控制 ACK 走独立优先队列）。
const MAX_CLUSTER_WRITE_BUF_BYTES: usize = 2 * 1024 * 1024;
/// 对端读半关闭后允许继续排空尾条控制 ACK 的最大窗口时长。
const CLUSTER_HALF_CLOSE_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_QUEUED_COMMANDS: usize = 64;
const MAX_PENDING_ACKS: usize = 64;
const MAX_QUEUED_EVENTS: usize = 256;
const MAX_QUEUED_BARRIERS: usize = 64;

/// 机器人实例向中央协调服务注册时的身份信息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterRegisterInfo {
    pub run_id: String,
    pub instance_id: String,
    pub case_name: String,
    pub cluster_role: String,
    pub bot_id_start: u64,
    pub target_bots: u32,
    pub labels: HashMap<String, String>,
}

/// 跨集群周期性心跳摘要（低频上报，建议 1~5 秒一次）。
#[derive(Debug, Clone, Copy, Default)]
pub struct ClusterHeartbeat {
    pub active_bots: u32,
    pub active_connections: u32,
    pub tx_packets_total: u64,
    pub rx_packets_total: u64,
    pub errors_total: u64,
}

/// 跨集群同步栅栏放行结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BarrierRelease {
    pub barrier_name: String,
    pub total_ready_bots: u32,
    pub attachment: Vec<u8>,
}

/// 集群间广播的自定义业务事件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterBroadcast {
    pub topic: String,
    pub target_role: String,
    pub body: Vec<u8>,
}

/// 中央协调服务下发的运行控制指令。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterCommand {
    /// 优雅停止压测。
    GracefulStop { reason: String },
    /// 动态调整限速阈值。
    UpdateRate { rate_limit_per_sec: u64 },
    /// 暂停新拉起机器人。
    PauseSpawn,
    /// 恢复拉起机器人。
    ResumeSpawn,
}

/// 跨进程 / 跨机器集群协同总线统一契约。
///
/// 未启用 `cluster-bus` feature 时本模块完全不参与编译，零运行时开销。
pub trait ClusterBus {
    /// 向中央协调服务注册本实例，并返回初始共享键值对配置。
    fn register(&mut self, info: &ClusterRegisterInfo) -> Result<HashMap<String, String>>;

    /// 低频上报心跳与汇总状态。
    fn send_heartbeat(&mut self, hb: ClusterHeartbeat) -> Result<()>;

    /// 报告本实例已到达某个同步栅栏并等待中央放行（如“全集群登录完毕后统一开火”）。
    fn wait_barrier(
        &mut self,
        barrier_name: &str,
        ready_bots: u32,
        timeout: Duration,
    ) -> Result<BarrierRelease>;

    /// 向同 `run_id` 下的目标角色集群广播一条业务事件（只入队，待 `pump`/`flush_pending_write` 批量刷出）。
    fn publish(&mut self, event: &ClusterBroadcast) -> Result<()>;

    /// 非阻塞轮询一条来自中央服务或其它集群的控制指令（附带原始消息序号，供真实执行后回复 `ControlAck`）。
    fn poll_command_with_seq(&mut self) -> Option<(u64, ClusterCommand)>;

    /// 回复一条已处理控制指令的真实执行结果。
    fn ack_command(&mut self, command_seq: u64, ok: bool, message: &str) -> Result<()>;

    /// 非阻塞推进控制通道读写（冲刷待发帧并接收新帧，绝不阻塞压测主核）。
    fn pump(&mut self) -> Result<()>;

    /// 非阻塞轮询一条控制指令（忽略序号的便捷接口）。
    fn poll_command(&mut self) -> Option<ClusterCommand> {
        self.poll_command_with_seq().map(|(_, cmd)| cmd)
    }

    /// 非阻塞轮询一条广播业务事件。
    fn poll_event(&mut self) -> Option<ClusterBroadcast>;

    /// 中央协调服务在 `RegisterResp` 中下发的建议心跳周期（毫秒，默认 1000ms）。
    fn heartbeat_interval_ms(&self) -> u32 {
        1000
    }

    /// 检查控制面读端或连接是否已经断开（断开后引擎停止向死连接持续发心跳与读泵送）。
    fn is_disconnected(&self) -> bool {
        false
    }

    /// 检查控制面写半边是否仍可发送尾条广播与 `ControlAck`（对端仅读半关闭但仍可接收时返回 `true`）。
    fn can_write(&self) -> bool {
        !self.is_disconnected()
    }

    /// 检查用户态写缓冲中是否仍有待刷出的控制帧/ACK（供退出前有界排空）。
    fn has_pending_write(&self) -> bool {
        false
    }

    /// 仅非阻塞冲刷用户态待发写缓冲（不读取新入站帧）。
    fn flush_pending_write(&mut self) -> Result<()> {
        Ok(())
    }
}

/// 内部协议载荷枚举（与 `proto/midge_cluster.proto` 中 `ClusterEnvelope.payload` 一一对应）。
#[derive(Debug, Clone)]
pub enum EnvelopePayload {
    RegisterReq(ClusterRegisterInfo),
    RegisterResp {
        accepted: bool,
        error_message: String,
        heartbeat_interval_ms: u32,
        shared_kv: HashMap<String, String>,
    },
    HeartbeatReq(ClusterHeartbeat),
    HeartbeatResp {
        server_time_ms: i64,
    },
    BarrierArriveReq {
        barrier_name: String,
        ready_bots: u32,
    },
    BarrierReleased(BarrierRelease),
    BroadcastEvent(ClusterBroadcast),
    ControlCommand(ClusterCommand),
    ControlAck {
        command_seq: u64,
        ok: bool,
        message: String,
    },
}

/// 对应 `proto/midge_cluster.proto` 的顶层控制面封包。
#[derive(Debug, Clone)]
pub struct ClusterEnvelope {
    pub seq: u64,
    pub timestamp_ms: i64,
    pub run_id: String,
    pub instance_id: String,
    pub payload: EnvelopePayload,
}

/// 基于单条非阻塞 TCP 长连接 + 4 字节长度前缀 + 标准 Proto3 线格式的集群协同客户端。
///
/// 全程保持非阻塞模式（绝不在压测主核切回阻塞写），所有收发队列均设严格容量上限防 OOM。
pub struct TcpClusterBusClient {
    stream: TcpStream,
    run_id: String,
    instance_id: String,
    registered: bool,
    next_seq: u64,
    heartbeat_interval_ms: u32,
    read_buf: Vec<u8>,
    /// 当前正在写入内核的单一完整帧（仅在完整帧边界切换下一帧，确保不会打断半帧）。
    current_tx_frame: Vec<u8>,
    current_tx_offset: usize,
    current_tx_is_ack: bool,
    /// 高优先级控制指令 ACK 队列：在每个完整帧边界优先于普通广播发出，绝不被广播积压阻塞。
    ack_tx_frames: VecDeque<Vec<u8>>,
    /// 普通出站帧队列（注册、心跳、栅栏、业务广播），受 `MAX_CLUSTER_WRITE_BUF_BYTES` 约束。
    normal_tx_frames: VecDeque<Vec<u8>>,
    normal_tx_queued_bytes: usize,
    read_eof: bool,
    /// 对端读半关闭后写端遇 `WouldBlock` 零进展停滞的起始时刻。
    half_close_write_stall_since: Option<Instant>,
    write_closed: bool,
    commands: VecDeque<(u64, ClusterCommand)>,
    events: VecDeque<ClusterBroadcast>,
    barriers: VecDeque<BarrierRelease>,
    pending_barriers: VecDeque<(String, u32)>,
}

impl TcpClusterBusClient {
    /// 连接到中央协调服务地址并初始化纯非阻塞控制通道。
    pub fn connect(
        addr: SocketAddr,
        run_id: impl Into<String>,
        instance_id: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self> {
        let stream = TcpStream::connect_timeout(&addr, timeout).map_err(MidgeError::Connect)?;
        let _ = stream.set_nodelay(true);
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            run_id: run_id.into(),
            instance_id: instance_id.into(),
            registered: false,
            next_seq: 1,
            heartbeat_interval_ms: 1000,
            read_buf: Vec::with_capacity(4096),
            current_tx_frame: Vec::new(),
            current_tx_offset: 0,
            current_tx_is_ack: false,
            ack_tx_frames: VecDeque::with_capacity(8),
            normal_tx_frames: VecDeque::with_capacity(16),
            normal_tx_queued_bytes: 0,
            read_eof: false,
            half_close_write_stall_since: None,
            write_closed: false,
            commands: VecDeque::with_capacity(16),
            events: VecDeque::with_capacity(32),
            barriers: VecDeque::with_capacity(8),
            pending_barriers: VecDeque::with_capacity(4),
        })
    }

    #[inline]
    fn normal_tx_in_flight_bytes(&self) -> usize {
        let in_flight = if self.current_tx_is_ack {
            0
        } else {
            self.current_tx_frame
                .len()
                .saturating_sub(self.current_tx_offset)
        };
        in_flight.saturating_add(self.normal_tx_queued_bytes)
    }

    #[inline]
    fn has_pending_write_inner(&self) -> bool {
        self.current_tx_offset < self.current_tx_frame.len()
            || !self.ack_tx_frames.is_empty()
            || !self.normal_tx_frames.is_empty()
    }

    fn encode_framed_sub(&self, seq: u64, field_num: u32, sub: &[u8]) -> Result<Vec<u8>> {
        let mut framed =
            Vec::with_capacity(4 + 24 + self.run_id.len() + self.instance_id.len() + sub.len() + 8);
        framed.extend_from_slice(&[0u8; 4]);
        put_u64_field(&mut framed, 1, seq);
        put_u64_field(&mut framed, 2, now_unix_ms() as u64);
        put_string(&mut framed, 3, &self.run_id);
        put_string(&mut framed, 4, &self.instance_id);
        put_tag(&mut framed, field_num, WT_LEN);
        put_varint(&mut framed, sub.len() as u64);
        framed.extend_from_slice(sub);

        let payload_len = framed.len() - 4;
        if payload_len > MAX_CLUSTER_FRAME_BYTES {
            return Err(MidgeError::BufOverflow {
                max_cap: MAX_CLUSTER_FRAME_BYTES,
                attempted: payload_len,
            });
        }
        framed[..4].copy_from_slice(&(payload_len as u32).to_be_bytes());
        Ok(framed)
    }

    fn enqueue_normal_frame(&mut self, field_num: u32, sub: &[u8]) -> Result<u64> {
        let seq = self.next_seq;
        let framed = self.encode_framed_sub(seq, field_num, sub)?;
        let queued = self.normal_tx_in_flight_bytes();
        if queued.saturating_add(framed.len()) > MAX_CLUSTER_WRITE_BUF_BYTES {
            return Err(MidgeError::Backpressure);
        }
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        self.normal_tx_queued_bytes = self.normal_tx_queued_bytes.saturating_add(framed.len());
        self.normal_tx_frames.push_back(framed);
        Ok(seq)
    }

    /// 入队并立即尝试非阻塞冲刷（用于低频控制消息：注册、心跳、栅栏）。
    fn send_and_flush(&mut self, field_num: u32, sub: &[u8]) -> Result<u64> {
        if self.write_closed {
            return Err(MidgeError::Closed);
        }
        let seq = self.enqueue_normal_frame(field_num, sub)?;
        if let Err(err) = self.flush_write_inner(false) {
            self.write_closed = true;
            return Err(err);
        }
        Ok(seq)
    }

    /// 若当前已选中的普通帧尚未向内核写出任何字节（`current_tx_offset == 0`），且存在高优先级 ACK，
    /// 将该普通帧无损退回 `normal_tx_frames` 队首，让 ACK 立刻插队写出。
    #[inline]
    fn preempt_unstarted_normal_for_ack(&mut self) {
        if self.current_tx_offset == 0
            && !self.current_tx_frame.is_empty()
            && !self.current_tx_is_ack
            && !self.ack_tx_frames.is_empty()
        {
            let preempted = std::mem::take(&mut self.current_tx_frame);
            self.normal_tx_queued_bytes =
                self.normal_tx_queued_bytes.saturating_add(preempted.len());
            self.normal_tx_frames.push_front(preempted);
        }
    }

    fn flush_write_inner(&mut self, acks_only: bool) -> Result<()> {
        let mut wrote_any = false;
        loop {
            self.preempt_unstarted_normal_for_ack();
            if self.current_tx_offset >= self.current_tx_frame.len() {
                self.current_tx_frame.clear();
                self.current_tx_offset = 0;
                self.current_tx_is_ack = false;
                if let Some(ack_frame) = self.ack_tx_frames.pop_front() {
                    self.current_tx_frame = ack_frame;
                    self.current_tx_is_ack = true;
                } else if !acks_only && let Some(norm_frame) = self.normal_tx_frames.pop_front() {
                    self.normal_tx_queued_bytes =
                        self.normal_tx_queued_bytes.saturating_sub(norm_frame.len());
                    self.current_tx_frame = norm_frame;
                    self.current_tx_is_ack = false;
                } else {
                    if !self.has_pending_write_inner() {
                        self.half_close_write_stall_since = None;
                    }
                    return Ok(());
                }
            } else if acks_only && self.current_tx_offset == 0 && !self.current_tx_is_ack {
                return Ok(());
            }
            while self.current_tx_offset < self.current_tx_frame.len() {
                match self
                    .stream
                    .write(&self.current_tx_frame[self.current_tx_offset..])
                {
                    Ok(0) => {
                        return Err(MidgeError::Io(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "集群控制通道写返回 0 字节",
                        )));
                    }
                    Ok(n) => {
                        self.current_tx_offset += n;
                        wrote_any = true;
                        self.half_close_write_stall_since = None;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        if self.read_eof && !wrote_any {
                            let since = self
                                .half_close_write_stall_since
                                .get_or_insert_with(Instant::now);
                            if since.elapsed() >= CLUSTER_HALF_CLOSE_DRAIN_TIMEOUT {
                                return Err(MidgeError::Closed);
                            }
                        }
                        return Ok(());
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => return Err(MidgeError::Io(err)),
                }
            }
        }
    }

    /// 从本地 `read_buf` 批量解码已到达的完整帧，批末单次压实游标消除 O(N^2) 搬移：
    /// - 命令队列满 64 条时施加背压并保留未消费字节；
    /// - 单帧解码失败前必定推进游标消费该帧字节，绝不卡死后续 `GracefulStop`；
    /// - 对端读半关闭后若残余无法凑成整帧的截断半帧，清理后报告一次 `UnexpectedEof`。
    fn decode_buffered_frames(&mut self) -> (bool, Option<MidgeError>) {
        let mut first_err: Option<MidgeError> = None;
        let mut cursor = 0usize;
        let mut decoded_any = false;
        while self.read_buf.len().saturating_sub(cursor) >= 4
            && self.commands.len() < MAX_QUEUED_COMMANDS
        {
            let frame_len = u32::from_be_bytes([
                self.read_buf[cursor],
                self.read_buf[cursor + 1],
                self.read_buf[cursor + 2],
                self.read_buf[cursor + 3],
            ]) as usize;
            if frame_len > MAX_CLUSTER_FRAME_BYTES {
                self.read_buf.clear();
                cursor = 0;
                self.read_eof = true;
                self.write_closed = true;
                if first_err.is_none() {
                    first_err = Some(MidgeError::protocol_static("集群协同帧超出长度上限"));
                }
                break;
            }
            let total_frame = 4usize.saturating_add(frame_len);
            if self.read_buf.len().saturating_sub(cursor) < total_frame {
                break;
            }
            let decode_res = decode_envelope(&self.read_buf[cursor + 4..cursor + total_frame]);
            cursor += total_frame;
            decoded_any = true;
            match decode_res {
                Ok(env) => {
                    if let Err(err) = self.dispatch_incoming(env)
                        && first_err.is_none()
                    {
                        first_err = Some(err);
                    }
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        if cursor > 0 {
            if cursor == self.read_buf.len() {
                self.read_buf.clear();
            } else {
                self.read_buf.drain(..cursor);
            }
        }
        if (self.read_eof || self.write_closed)
            && !self.read_buf.is_empty()
            && self.commands.len() < MAX_QUEUED_COMMANDS
        {
            self.read_buf.clear();
            if first_err.is_none() {
                first_err = Some(MidgeError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "集群控制通道对端关闭时存在截断半帧",
                )));
            }
        }
        (decoded_any, first_err)
    }

    fn pump_nonblocking(&mut self) -> Result<()> {
        if self.write_closed {
            if !self.read_buf.is_empty() && self.commands.len() < MAX_QUEUED_COMMANDS {
                let (_, decode_err) = self.decode_buffered_frames();
                if let Some(err) = decode_err {
                    return Err(err);
                }
                return Ok(());
            }
            return Err(MidgeError::Closed);
        }

        let mut first_err: Option<MidgeError> = None;
        if let Err(err) = self.flush_write_inner(false) {
            self.write_closed = true;
            first_err = Some(err);
        }

        let mut tmp = [0u8; 4096];
        const MAX_PUMP_ROUNDS: usize = 64;

        for _ in 0..MAX_PUMP_ROUNDS {
            if self.commands.len() >= MAX_QUEUED_COMMANDS {
                break;
            }
            let mut got_bytes = false;
            if !self.read_eof && !self.write_closed {
                let mut round_read = 0usize;
                while round_read < 16 * 1024 {
                    let allow = (MAX_CLUSTER_FRAME_BYTES * 2).saturating_sub(self.read_buf.len());
                    if allow == 0 {
                        break;
                    }
                    let want = allow.min(tmp.len());
                    match self.stream.read(&mut tmp[..want]) {
                        Ok(0) => {
                            self.read_eof = true;
                            break;
                        }
                        Ok(n) => {
                            self.read_buf.extend_from_slice(&tmp[..n]);
                            round_read += n;
                            got_bytes = true;
                        }
                        Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => break,
                        Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            self.read_eof = true;
                            self.write_closed = true;
                            if first_err.is_none() {
                                first_err = Some(MidgeError::Io(err));
                            }
                            break;
                        }
                    }
                }
            }

            let (decoded_any, decode_err) = self.decode_buffered_frames();
            if let Some(err) = decode_err
                && first_err.is_none()
            {
                first_err = Some(err);
            }

            if (!got_bytes && !decoded_any) || self.read_eof || self.write_closed {
                break;
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    #[inline]
    fn matches_current_run(&self, env_run_id: &str) -> bool {
        env_run_id.is_empty() || self.run_id.is_empty() || env_run_id == self.run_id
    }

    fn dispatch_incoming(&mut self, env: ClusterEnvelope) -> Result<()> {
        if !self.matches_current_run(&env.run_id) {
            return Ok(());
        }
        match env.payload {
            EnvelopePayload::ControlCommand(cmd) => {
                if self.commands.len() >= MAX_QUEUED_COMMANDS {
                    return Err(MidgeError::TableFull {
                        capacity: MAX_QUEUED_COMMANDS,
                    });
                }
                self.commands.push_back((env.seq, cmd));
            }
            EnvelopePayload::BroadcastEvent(ev) => {
                if self.events.len() >= MAX_QUEUED_EVENTS {
                    self.events.pop_front();
                }
                self.events.push_back(ev);
            }
            EnvelopePayload::BarrierReleased(rel) => {
                if let Some(existing) = self
                    .barriers
                    .iter_mut()
                    .find(|b| b.barrier_name == rel.barrier_name)
                {
                    *existing = rel;
                } else {
                    if self.barriers.len() >= MAX_QUEUED_BARRIERS {
                        let _ = self.barriers.pop_front();
                    }
                    self.barriers.push_back(rel);
                }
            }
            EnvelopePayload::RegisterResp { .. }
            | EnvelopePayload::HeartbeatResp { .. }
            | EnvelopePayload::ControlAck { .. }
            | EnvelopePayload::RegisterReq(_)
            | EnvelopePayload::HeartbeatReq(_)
            | EnvelopePayload::BarrierArriveReq { .. } => {}
        }
        Ok(())
    }

    #[inline]
    fn compute_deadline(timeout: Duration) -> Option<Instant> {
        Instant::now().checked_add(timeout)
    }

    #[inline]
    fn is_deadline_expired(deadline: Option<Instant>) -> bool {
        deadline.is_some_and(|dl| Instant::now() >= dl)
    }

    /// 仅用于启动期 `register` / 显式同步栅栏 `wait_barrier` 的非阻塞轮询等待：
    /// 窥视并解码完整帧，返回 `(env, total_frame_bytes)` 且暂不移除 `read_buf` 字节。
    fn peek_wait_for_frame(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(ClusterEnvelope, usize)> {
        loop {
            if self.write_closed {
                return Err(MidgeError::Closed);
            }
            if Self::is_deadline_expired(deadline) {
                return Err(MidgeError::Timeout);
            }
            if let Err(err) = self.flush_write_inner(false) {
                self.write_closed = true;
                return Err(err);
            }

            if self.read_buf.len() >= 4 {
                let frame_len = u32::from_be_bytes([
                    self.read_buf[0],
                    self.read_buf[1],
                    self.read_buf[2],
                    self.read_buf[3],
                ]) as usize;
                if frame_len > MAX_CLUSTER_FRAME_BYTES {
                    self.read_buf.clear();
                    self.read_eof = true;
                    self.write_closed = true;
                    return Err(MidgeError::protocol_static("集群协同帧超出长度上限"));
                }
                let total_frame = 4usize.saturating_add(frame_len);
                if self.read_buf.len() >= total_frame {
                    match decode_envelope(&self.read_buf[4..total_frame]) {
                        Ok(env) => return Ok((env, total_frame)),
                        Err(err) => {
                            self.read_buf.drain(..total_frame);
                            return Err(err);
                        }
                    }
                }
            }

            if self.read_eof {
                if !self.read_buf.is_empty() {
                    self.read_buf.clear();
                    return Err(MidgeError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "集群控制通道对端关闭时存在截断半帧",
                    )));
                }
                return Err(MidgeError::Closed);
            }
            if Self::is_deadline_expired(deadline) {
                return Err(MidgeError::Timeout);
            }

            let mut tmp = [0u8; 4096];
            let allow = (MAX_CLUSTER_FRAME_BYTES * 2).saturating_sub(self.read_buf.len());
            if allow == 0 {
                return Err(MidgeError::BufOverflow {
                    max_cap: MAX_CLUSTER_FRAME_BYTES * 2,
                    attempted: self.read_buf.len().saturating_add(1),
                });
            }
            let want = allow.min(tmp.len());
            match self.stream.read(&mut tmp[..want]) {
                Ok(0) => {
                    self.read_eof = true;
                }
                Ok(n) => {
                    self.read_buf.extend_from_slice(&tmp[..n]);
                }
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    #[allow(clippy::disallowed_methods)]
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.read_eof = true;
                    self.write_closed = true;
                    return Err(MidgeError::Io(err));
                }
            }
        }
    }
}

impl ClusterBus for TcpClusterBusClient {
    fn register(&mut self, info: &ClusterRegisterInfo) -> Result<HashMap<String, String>> {
        if self.write_closed {
            return Err(MidgeError::Closed);
        }
        if self.registered && (info.run_id != self.run_id || info.instance_id != self.instance_id) {
            return Err(MidgeError::protocol_static(
                "已注册的集群连接禁止切换 run_id 或 instance_id",
            ));
        }
        if !self.registered {
            self.run_id = info.run_id.clone();
            self.instance_id = info.instance_id.clone();
        }

        let deadline = Self::compute_deadline(Duration::from_secs(5));
        let sub = encode_register_req_sub(info);
        let req_seq = self.send_and_flush(10, &sub)?;

        loop {
            let (env, total_frame) = self.peek_wait_for_frame(deadline)?;
            if !self.matches_current_run(&env.run_id) {
                self.read_buf.drain(..total_frame);
                continue;
            }
            match env.payload {
                EnvelopePayload::RegisterResp {
                    accepted,
                    error_message,
                    heartbeat_interval_ms,
                    shared_kv,
                } if env.seq == req_seq || env.seq == 0 => {
                    self.read_buf.drain(..total_frame);
                    if !accepted {
                        return Err(MidgeError::custom(format!(
                            "中央协调服务拒绝注册: {error_message}"
                        )));
                    }
                    self.registered = true;
                    if heartbeat_interval_ms > 0 {
                        self.heartbeat_interval_ms = heartbeat_interval_ms.clamp(100, 60_000);
                    }
                    return Ok(shared_kv);
                }
                other => {
                    self.dispatch_incoming(ClusterEnvelope {
                        payload: other,
                        ..env
                    })?;
                    self.read_buf.drain(..total_frame);
                }
            }
        }
    }

    fn send_heartbeat(&mut self, hb: ClusterHeartbeat) -> Result<()> {
        if self.write_closed || self.read_eof {
            return Err(MidgeError::Closed);
        }
        let sub = encode_heartbeat_req_sub(&hb);
        self.send_and_flush(12, &sub)?;
        Ok(())
    }

    fn wait_barrier(
        &mut self,
        barrier_name: &str,
        ready_bots: u32,
        timeout: Duration,
    ) -> Result<BarrierRelease> {
        if self.write_closed {
            return Err(MidgeError::Closed);
        }
        let deadline = Self::compute_deadline(timeout);
        if Self::is_deadline_expired(deadline) {
            return Err(MidgeError::Timeout);
        }
        if let Some(pos) = self
            .barriers
            .iter()
            .position(|b| b.barrier_name == barrier_name)
            && let Some(rel) = self.barriers.remove(pos)
        {
            if let Some(p) = self
                .pending_barriers
                .iter()
                .position(|(name, _)| name == barrier_name)
            {
                self.pending_barriers.remove(p);
            }
            return Ok(rel);
        }

        if let Some(pos) = self
            .pending_barriers
            .iter()
            .position(|(name, _)| name == barrier_name)
        {
            if self.pending_barriers[pos].1 != ready_bots {
                let sub = encode_barrier_arrive_sub(barrier_name, ready_bots);
                self.send_and_flush(20, &sub)?;
                self.pending_barriers[pos].1 = ready_bots;
            }
        } else {
            if self.pending_barriers.len() >= MAX_QUEUED_BARRIERS {
                return Err(MidgeError::TableFull {
                    capacity: MAX_QUEUED_BARRIERS,
                });
            }
            let sub = encode_barrier_arrive_sub(barrier_name, ready_bots);
            self.send_and_flush(20, &sub)?;
            self.pending_barriers
                .push_back((barrier_name.to_string(), ready_bots));
        }

        loop {
            if let Some(pos) = self
                .barriers
                .iter()
                .position(|b| b.barrier_name == barrier_name)
                && let Some(rel) = self.barriers.remove(pos)
            {
                if let Some(p) = self
                    .pending_barriers
                    .iter()
                    .position(|(name, _)| name == barrier_name)
                {
                    self.pending_barriers.remove(p);
                }
                return Ok(rel);
            }
            let (env, total_frame) = match self.peek_wait_for_frame(deadline) {
                Ok(v) => v,
                Err(err) => {
                    if self.write_closed || self.read_eof {
                        self.pending_barriers.clear();
                    }
                    return Err(err);
                }
            };
            if !self.matches_current_run(&env.run_id) {
                self.read_buf.drain(..total_frame);
                continue;
            }
            match env.payload {
                EnvelopePayload::BarrierReleased(rel) if rel.barrier_name == barrier_name => {
                    self.read_buf.drain(..total_frame);
                    if let Some(p) = self
                        .pending_barriers
                        .iter()
                        .position(|(name, _)| name == barrier_name)
                    {
                        self.pending_barriers.remove(p);
                    }
                    return Ok(rel);
                }
                other => {
                    self.dispatch_incoming(ClusterEnvelope {
                        payload: other,
                        ..env
                    })?;
                    self.read_buf.drain(..total_frame);
                }
            }
        }
    }

    fn publish(&mut self, event: &ClusterBroadcast) -> Result<()> {
        // 对端仅读半关闭但写半边仍健康时，允许继续送达尾条业务广播；只入队不逐条 write(2)。
        if self.write_closed {
            return Err(MidgeError::Closed);
        }
        let raw_len = event
            .topic
            .len()
            .saturating_add(event.target_role.len())
            .saturating_add(event.body.len());
        if raw_len > MAX_CLUSTER_FRAME_BYTES {
            return Err(MidgeError::BufOverflow {
                max_cap: MAX_CLUSTER_FRAME_BYTES,
                attempted: raw_len,
            });
        }
        let sub = encode_broadcast_sub(event);
        self.enqueue_normal_frame(30, &sub)?;
        Ok(())
    }

    fn poll_command_with_seq(&mut self) -> Option<(u64, ClusterCommand)> {
        self.commands.pop_front()
    }

    fn ack_command(&mut self, command_seq: u64, ok: bool, message: &str) -> Result<()> {
        if self.write_closed {
            return Err(MidgeError::Closed);
        }
        let sub = encode_ack_sub(command_seq, ok, message);
        let framed = self.encode_framed_sub(self.next_seq, 32, &sub)?;
        if self.ack_tx_frames.len() >= MAX_PENDING_ACKS {
            if let Err(err) = self.flush_write_inner(true) {
                self.write_closed = true;
                return Err(err);
            }
            if self.ack_tx_frames.len() >= MAX_PENDING_ACKS {
                return Err(MidgeError::TableFull {
                    capacity: MAX_PENDING_ACKS,
                });
            }
        }
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        self.ack_tx_frames.push_back(framed);
        if let Err(err) = self.flush_write_inner(true) {
            self.write_closed = true;
            return Err(err);
        }
        Ok(())
    }

    fn pump(&mut self) -> Result<()> {
        self.pump_nonblocking()
    }

    fn poll_event(&mut self) -> Option<ClusterBroadcast> {
        self.events.pop_front()
    }

    fn heartbeat_interval_ms(&self) -> u32 {
        self.heartbeat_interval_ms
    }

    fn is_disconnected(&self) -> bool {
        self.write_closed || (self.read_eof && self.commands.is_empty() && self.read_buf.is_empty())
    }

    fn can_write(&self) -> bool {
        !self.write_closed
    }

    fn has_pending_write(&self) -> bool {
        !self.write_closed && self.has_pending_write_inner()
    }

    fn flush_pending_write(&mut self) -> Result<()> {
        if self.write_closed {
            return Ok(());
        }
        if let Err(err) = self.flush_write_inner(false) {
            self.write_closed = true;
            return Err(err);
        }
        Ok(())
    }
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

// ============================================================================
// 零依赖标准 Proto3 二进制线格式编解码（严格对齐 proto/midge_cluster.proto）
// ============================================================================

const WT_VARINT: u32 = 0;
const WT_LEN: u32 = 2;

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_tag(out: &mut Vec<u8>, field_num: u32, wire_type: u32) {
    put_varint(out, u64::from((field_num << 3) | wire_type));
}

fn put_bytes(out: &mut Vec<u8>, field_num: u32, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    put_tag(out, field_num, WT_LEN);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn put_string(out: &mut Vec<u8>, field_num: u32, s: &str) {
    put_bytes(out, field_num, s.as_bytes());
}

fn put_u64_field(out: &mut Vec<u8>, field_num: u32, v: u64) {
    if v != 0 {
        put_tag(out, field_num, WT_VARINT);
        put_varint(out, v);
    }
}

fn put_map_entry(out: &mut Vec<u8>, field_num: u32, k: &str, v: &str) {
    let mut entry = Vec::with_capacity(k.len() + v.len() + 8);
    put_string(&mut entry, 1, k);
    put_string(&mut entry, 2, v);
    put_tag(out, field_num, WT_LEN);
    put_varint(out, entry.len() as u64);
    out.extend_from_slice(&entry);
}

fn encode_register_req_sub(info: &ClusterRegisterInfo) -> Vec<u8> {
    let mut b = Vec::with_capacity(64);
    put_string(&mut b, 1, &info.case_name);
    put_string(&mut b, 2, &info.cluster_role);
    put_u64_field(&mut b, 3, info.bot_id_start);
    put_u64_field(&mut b, 4, u64::from(info.target_bots));
    for (k, v) in &info.labels {
        put_map_entry(&mut b, 5, k, v);
    }
    b
}

fn encode_heartbeat_req_sub(hb: &ClusterHeartbeat) -> Vec<u8> {
    let mut b = Vec::with_capacity(40);
    put_u64_field(&mut b, 1, u64::from(hb.active_bots));
    put_u64_field(&mut b, 2, u64::from(hb.active_connections));
    put_u64_field(&mut b, 3, hb.tx_packets_total);
    put_u64_field(&mut b, 4, hb.rx_packets_total);
    put_u64_field(&mut b, 5, hb.errors_total);
    b
}

fn encode_barrier_arrive_sub(barrier_name: &str, ready_bots: u32) -> Vec<u8> {
    let mut b = Vec::with_capacity(32);
    put_string(&mut b, 1, barrier_name);
    put_u64_field(&mut b, 2, u64::from(ready_bots));
    b
}

fn encode_broadcast_sub(ev: &ClusterBroadcast) -> Vec<u8> {
    let mut b = Vec::with_capacity(32 + ev.topic.len() + ev.target_role.len() + ev.body.len());
    put_string(&mut b, 1, &ev.topic);
    put_string(&mut b, 2, &ev.target_role);
    put_bytes(&mut b, 3, &ev.body);
    b
}

fn encode_ack_sub(command_seq: u64, ok: bool, message: &str) -> Vec<u8> {
    let mut b = Vec::with_capacity(32 + message.len());
    put_u64_field(&mut b, 1, command_seq);
    if ok {
        put_u64_field(&mut b, 2, 1);
    }
    put_string(&mut b, 3, message);
    b
}

/// 将 `ClusterEnvelope` 编码为标准 Proto3 字节流（完全兼容 `proto/midge_cluster.proto`）。
pub fn encode_envelope(env: &ClusterEnvelope) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    put_u64_field(&mut out, 1, env.seq);
    put_u64_field(&mut out, 2, env.timestamp_ms as u64);
    put_string(&mut out, 3, &env.run_id);
    put_string(&mut out, 4, &env.instance_id);

    let (field_num, sub) = match &env.payload {
        EnvelopePayload::RegisterReq(info) => (10, encode_register_req_sub(info)),
        EnvelopePayload::RegisterResp {
            accepted,
            error_message,
            heartbeat_interval_ms,
            shared_kv,
        } => {
            let mut b = Vec::with_capacity(64);
            if *accepted {
                put_u64_field(&mut b, 1, 1);
            }
            put_string(&mut b, 2, error_message);
            put_u64_field(&mut b, 3, u64::from(*heartbeat_interval_ms));
            for (k, v) in shared_kv {
                put_map_entry(&mut b, 4, k, v);
            }
            (11, b)
        }
        EnvelopePayload::HeartbeatReq(hb) => (12, encode_heartbeat_req_sub(hb)),
        EnvelopePayload::HeartbeatResp { server_time_ms } => {
            let mut b = Vec::with_capacity(16);
            put_u64_field(&mut b, 1, *server_time_ms as u64);
            (13, b)
        }
        EnvelopePayload::BarrierArriveReq {
            barrier_name,
            ready_bots,
        } => (20, encode_barrier_arrive_sub(barrier_name, *ready_bots)),
        EnvelopePayload::BarrierReleased(rel) => {
            let mut b = Vec::with_capacity(32 + rel.attachment.len());
            put_string(&mut b, 1, &rel.barrier_name);
            put_u64_field(&mut b, 2, u64::from(rel.total_ready_bots));
            put_bytes(&mut b, 3, &rel.attachment);
            (21, b)
        }
        EnvelopePayload::BroadcastEvent(ev) => (30, encode_broadcast_sub(ev)),
        EnvelopePayload::ControlCommand(cmd) => {
            let mut b = Vec::with_capacity(32);
            match cmd {
                ClusterCommand::GracefulStop { reason } => {
                    put_u64_field(&mut b, 1, 1);
                    put_string(&mut b, 3, reason);
                }
                ClusterCommand::UpdateRate { rate_limit_per_sec } => {
                    put_u64_field(&mut b, 1, 2);
                    put_u64_field(&mut b, 2, *rate_limit_per_sec);
                }
                ClusterCommand::PauseSpawn => put_u64_field(&mut b, 1, 3),
                ClusterCommand::ResumeSpawn => put_u64_field(&mut b, 1, 4),
            }
            (31, b)
        }
        EnvelopePayload::ControlAck {
            command_seq,
            ok,
            message,
        } => (32, encode_ack_sub(*command_seq, *ok, message)),
    };

    put_tag(&mut out, field_num, WT_LEN);
    put_varint(&mut out, sub.len() as u64);
    out.extend_from_slice(&sub);
    out
}

#[inline]
fn decode_utf8_string(bytes: &[u8]) -> Result<String> {
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| MidgeError::protocol_static("ClusterEnvelope 字符串字段包含非法 UTF-8"))
}

fn decode_map_entry(slice: &[u8]) -> Result<(String, String)> {
    let mut cur = PbCursor::new(slice);
    let mut key = String::new();
    let mut val = String::new();
    while let Some((field, wt)) = cur.next_field()? {
        match (field, wt) {
            (1, WireType::LengthDelimited) => key = decode_utf8_string(cur.read_bytes()?)?,
            (2, WireType::LengthDelimited) => val = decode_utf8_string(cur.read_bytes()?)?,
            _ => cur.skip_field(wt)?,
        }
    }
    Ok((key, val))
}

/// 从标准 Proto3 字节流解码 `ClusterEnvelope`（统一复用 `crate::pb_wire::PbCursor` 受检解码器，
/// 严格遵循 Protobuf `oneof` 同成员消息合并与跨成员 last-one-wins 语义）。
pub fn decode_envelope(buf: &[u8]) -> Result<ClusterEnvelope> {
    enum RawPayload {
        RegisterReq(ClusterRegisterInfo),
        RegisterResp {
            accepted: bool,
            error_message: String,
            heartbeat_interval_ms: u32,
            shared_kv: HashMap<String, String>,
        },
        HeartbeatReq(ClusterHeartbeat),
        HeartbeatResp {
            server_time_ms: i64,
        },
        BarrierArriveReq {
            barrier_name: String,
            ready_bots: u32,
        },
        BarrierReleased(BarrierRelease),
        BroadcastEvent(ClusterBroadcast),
        ControlCommand {
            action: u64,
            rate_limit_per_sec: u64,
            reason: String,
        },
        ControlAck {
            command_seq: u64,
            ok: bool,
            message: String,
        },
    }

    let mut cur = PbCursor::new(buf);
    let mut seq = 0u64;
    let mut timestamp_ms = 0i64;
    let mut run_id = String::new();
    let mut instance_id = String::new();
    let mut raw_payload: Option<RawPayload> = None;

    while let Some((field, wt)) = cur.next_field()? {
        match (field, wt) {
            (1, WireType::Varint) => seq = cur.read_u64()?,
            (2, WireType::Varint) => timestamp_ms = cur.read_i64()?,
            (3, WireType::LengthDelimited) => run_id = decode_utf8_string(cur.read_bytes()?)?,
            (4, WireType::LengthDelimited) => {
                instance_id = decode_utf8_string(cur.read_bytes()?)?;
            }
            (10, WireType::LengthDelimited) => {
                let sub = cur.read_bytes()?;
                if !matches!(raw_payload, Some(RawPayload::RegisterReq(_))) {
                    raw_payload = Some(RawPayload::RegisterReq(ClusterRegisterInfo {
                        run_id: String::new(),
                        instance_id: String::new(),
                        case_name: String::new(),
                        cluster_role: String::new(),
                        bot_id_start: 0,
                        target_bots: 0,
                        labels: HashMap::new(),
                    }));
                }
                if let Some(RawPayload::RegisterReq(ref mut info)) = raw_payload {
                    merge_register_req(sub, info)?;
                }
            }
            (11, WireType::LengthDelimited) => {
                let sub = cur.read_bytes()?;
                if !matches!(raw_payload, Some(RawPayload::RegisterResp { .. })) {
                    raw_payload = Some(RawPayload::RegisterResp {
                        accepted: false,
                        error_message: String::new(),
                        heartbeat_interval_ms: 0,
                        shared_kv: HashMap::new(),
                    });
                }
                if let Some(RawPayload::RegisterResp {
                    ref mut accepted,
                    ref mut error_message,
                    ref mut heartbeat_interval_ms,
                    ref mut shared_kv,
                }) = raw_payload
                {
                    merge_register_resp(
                        sub,
                        accepted,
                        error_message,
                        heartbeat_interval_ms,
                        shared_kv,
                    )?;
                }
            }
            (12, WireType::LengthDelimited) => {
                let sub = cur.read_bytes()?;
                if !matches!(raw_payload, Some(RawPayload::HeartbeatReq(_))) {
                    raw_payload = Some(RawPayload::HeartbeatReq(ClusterHeartbeat::default()));
                }
                if let Some(RawPayload::HeartbeatReq(ref mut hb)) = raw_payload {
                    merge_heartbeat_req(sub, hb)?;
                }
            }
            (13, WireType::LengthDelimited) => {
                let mut sub = cur.read_submessage()?;
                if !matches!(raw_payload, Some(RawPayload::HeartbeatResp { .. })) {
                    raw_payload = Some(RawPayload::HeartbeatResp { server_time_ms: 0 });
                }
                if let Some(RawPayload::HeartbeatResp {
                    ref mut server_time_ms,
                }) = raw_payload
                {
                    while let Some((sf, swt)) = sub.next_field()? {
                        if (sf, swt) == (1, WireType::Varint) {
                            *server_time_ms = sub.read_i64()?;
                        } else {
                            sub.skip_field(swt)?;
                        }
                    }
                }
            }
            (20, WireType::LengthDelimited) => {
                let mut sub = cur.read_submessage()?;
                if !matches!(raw_payload, Some(RawPayload::BarrierArriveReq { .. })) {
                    raw_payload = Some(RawPayload::BarrierArriveReq {
                        barrier_name: String::new(),
                        ready_bots: 0,
                    });
                }
                if let Some(RawPayload::BarrierArriveReq {
                    ref mut barrier_name,
                    ref mut ready_bots,
                }) = raw_payload
                {
                    while let Some((sf, swt)) = sub.next_field()? {
                        match (sf, swt) {
                            (1, WireType::LengthDelimited) => {
                                *barrier_name = decode_utf8_string(sub.read_bytes()?)?;
                            }
                            (2, WireType::Varint) => *ready_bots = sub.read_u32()?,
                            _ => sub.skip_field(swt)?,
                        }
                    }
                }
            }
            (21, WireType::LengthDelimited) => {
                let mut sub = cur.read_submessage()?;
                if !matches!(raw_payload, Some(RawPayload::BarrierReleased(_))) {
                    raw_payload = Some(RawPayload::BarrierReleased(BarrierRelease {
                        barrier_name: String::new(),
                        total_ready_bots: 0,
                        attachment: Vec::new(),
                    }));
                }
                if let Some(RawPayload::BarrierReleased(ref mut rel)) = raw_payload {
                    while let Some((sf, swt)) = sub.next_field()? {
                        match (sf, swt) {
                            (1, WireType::LengthDelimited) => {
                                rel.barrier_name = decode_utf8_string(sub.read_bytes()?)?;
                            }
                            (2, WireType::Varint) => rel.total_ready_bots = sub.read_u32()?,
                            (3, WireType::LengthDelimited) => {
                                rel.attachment = sub.read_bytes()?.to_vec();
                            }
                            _ => sub.skip_field(swt)?,
                        }
                    }
                }
            }
            (30, WireType::LengthDelimited) => {
                let mut sub = cur.read_submessage()?;
                if !matches!(raw_payload, Some(RawPayload::BroadcastEvent(_))) {
                    raw_payload = Some(RawPayload::BroadcastEvent(ClusterBroadcast {
                        topic: String::new(),
                        target_role: String::new(),
                        body: Vec::new(),
                    }));
                }
                if let Some(RawPayload::BroadcastEvent(ref mut ev)) = raw_payload {
                    while let Some((sf, swt)) = sub.next_field()? {
                        match (sf, swt) {
                            (1, WireType::LengthDelimited) => {
                                ev.topic = decode_utf8_string(sub.read_bytes()?)?;
                            }
                            (2, WireType::LengthDelimited) => {
                                ev.target_role = decode_utf8_string(sub.read_bytes()?)?;
                            }
                            (3, WireType::LengthDelimited) => ev.body = sub.read_bytes()?.to_vec(),
                            _ => sub.skip_field(swt)?,
                        }
                    }
                }
            }
            (31, WireType::LengthDelimited) => {
                let sub = cur.read_bytes()?;
                if !matches!(raw_payload, Some(RawPayload::ControlCommand { .. })) {
                    raw_payload = Some(RawPayload::ControlCommand {
                        action: 0,
                        rate_limit_per_sec: 0,
                        reason: String::new(),
                    });
                }
                if let Some(RawPayload::ControlCommand {
                    ref mut action,
                    ref mut rate_limit_per_sec,
                    ref mut reason,
                }) = raw_payload
                {
                    merge_control_cmd(sub, action, rate_limit_per_sec, reason)?;
                }
            }
            (32, WireType::LengthDelimited) => {
                let mut sub = cur.read_submessage()?;
                if !matches!(raw_payload, Some(RawPayload::ControlAck { .. })) {
                    raw_payload = Some(RawPayload::ControlAck {
                        command_seq: 0,
                        ok: false,
                        message: String::new(),
                    });
                }
                if let Some(RawPayload::ControlAck {
                    ref mut command_seq,
                    ref mut ok,
                    ref mut message,
                }) = raw_payload
                {
                    while let Some((sf, swt)) = sub.next_field()? {
                        match (sf, swt) {
                            (1, WireType::Varint) => *command_seq = sub.read_u64()?,
                            (2, WireType::Varint) => *ok = sub.read_bool()?,
                            (3, WireType::LengthDelimited) => {
                                *message = decode_utf8_string(sub.read_bytes()?)?;
                            }
                            _ => sub.skip_field(swt)?,
                        }
                    }
                }
            }
            _ => cur.skip_field(wt)?,
        }
    }

    let raw_payload =
        raw_payload.ok_or_else(|| MidgeError::custom_static("ClusterEnvelope 缺少 payload"))?;
    let payload = match raw_payload {
        RawPayload::RegisterReq(mut info) => {
            info.run_id = run_id.clone();
            info.instance_id = instance_id.clone();
            EnvelopePayload::RegisterReq(info)
        }
        RawPayload::RegisterResp {
            accepted,
            error_message,
            heartbeat_interval_ms,
            shared_kv,
        } => EnvelopePayload::RegisterResp {
            accepted,
            error_message,
            heartbeat_interval_ms,
            shared_kv,
        },
        RawPayload::HeartbeatReq(hb) => EnvelopePayload::HeartbeatReq(hb),
        RawPayload::HeartbeatResp { server_time_ms } => {
            EnvelopePayload::HeartbeatResp { server_time_ms }
        }
        RawPayload::BarrierArriveReq {
            barrier_name,
            ready_bots,
        } => EnvelopePayload::BarrierArriveReq {
            barrier_name,
            ready_bots,
        },
        RawPayload::BarrierReleased(rel) => EnvelopePayload::BarrierReleased(rel),
        RawPayload::BroadcastEvent(ev) => EnvelopePayload::BroadcastEvent(ev),
        RawPayload::ControlCommand {
            action,
            rate_limit_per_sec,
            reason,
        } => {
            let cmd = match action {
                1 => ClusterCommand::GracefulStop { reason },
                2 => ClusterCommand::UpdateRate { rate_limit_per_sec },
                3 => ClusterCommand::PauseSpawn,
                4 => ClusterCommand::ResumeSpawn,
                _ => {
                    return Err(MidgeError::custom_static(
                        "收到未定义的 ControlCommand Action",
                    ));
                }
            };
            EnvelopePayload::ControlCommand(cmd)
        }
        RawPayload::ControlAck {
            command_seq,
            ok,
            message,
        } => EnvelopePayload::ControlAck {
            command_seq,
            ok,
            message,
        },
    };
    Ok(ClusterEnvelope {
        seq,
        timestamp_ms,
        run_id,
        instance_id,
        payload,
    })
}

fn merge_register_req(sub: &[u8], info: &mut ClusterRegisterInfo) -> Result<()> {
    let mut cur = PbCursor::new(sub);
    while let Some((sf, swt)) = cur.next_field()? {
        match (sf, swt) {
            (1, WireType::LengthDelimited) => {
                info.case_name = decode_utf8_string(cur.read_bytes()?)?;
            }
            (2, WireType::LengthDelimited) => {
                info.cluster_role = decode_utf8_string(cur.read_bytes()?)?;
            }
            (3, WireType::Varint) => info.bot_id_start = cur.read_u64()?,
            (4, WireType::Varint) => info.target_bots = cur.read_u32()?,
            (5, WireType::LengthDelimited) => {
                let (k, v) = decode_map_entry(cur.read_bytes()?)?;
                info.labels.insert(k, v);
            }
            _ => cur.skip_field(swt)?,
        }
    }
    Ok(())
}

fn merge_register_resp(
    sub: &[u8],
    accepted: &mut bool,
    error_message: &mut String,
    heartbeat_interval_ms: &mut u32,
    shared_kv: &mut HashMap<String, String>,
) -> Result<()> {
    let mut cur = PbCursor::new(sub);
    while let Some((sf, swt)) = cur.next_field()? {
        match (sf, swt) {
            (1, WireType::Varint) => *accepted = cur.read_bool()?,
            (2, WireType::LengthDelimited) => {
                *error_message = decode_utf8_string(cur.read_bytes()?)?;
            }
            (3, WireType::Varint) => *heartbeat_interval_ms = cur.read_u32()?,
            (4, WireType::LengthDelimited) => {
                let (k, v) = decode_map_entry(cur.read_bytes()?)?;
                shared_kv.insert(k, v);
            }
            _ => cur.skip_field(swt)?,
        }
    }
    Ok(())
}

fn merge_heartbeat_req(sub: &[u8], hb: &mut ClusterHeartbeat) -> Result<()> {
    let mut cur = PbCursor::new(sub);
    while let Some((sf, swt)) = cur.next_field()? {
        match (sf, swt) {
            (1, WireType::Varint) => hb.active_bots = cur.read_u32()?,
            (2, WireType::Varint) => hb.active_connections = cur.read_u32()?,
            (3, WireType::Varint) => hb.tx_packets_total = cur.read_u64()?,
            (4, WireType::Varint) => hb.rx_packets_total = cur.read_u64()?,
            (5, WireType::Varint) => hb.errors_total = cur.read_u64()?,
            _ => cur.skip_field(swt)?,
        }
    }
    Ok(())
}

fn merge_control_cmd(
    sub: &[u8],
    action: &mut u64,
    rate_limit_per_sec: &mut u64,
    reason: &mut String,
) -> Result<()> {
    let mut cur = PbCursor::new(sub);
    while let Some((sf, swt)) = cur.next_field()? {
        match (sf, swt) {
            (1, WireType::Varint) => *action = cur.read_u64()?,
            (2, WireType::Varint) => *rate_limit_per_sec = cur.read_u64()?,
            (3, WireType::LengthDelimited) => {
                *reason = decode_utf8_string(cur.read_bytes()?)?;
            }
            _ => cur.skip_field(swt)?,
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "cluster_tests.rs"]
mod tests;
