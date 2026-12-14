//! 单核 `mio` 多路复用 Reactor 与 `gnet` 风格共享热缓冲架构。
//!
//! 关键性能与正确性设计：
//! 1. **严格 32 字节 `ConnHot`**：每条 64B L1 Cache Line 精确容纳 2 个连接热状态，零跨行、零位截断；
//! 2. **Lazy Read**：`poll_io` 仅碰 32B `ConnHot`（不碰 `ConnCold` 与堆缓冲），等对应 Bot 协程调度时才直接读入全局共享热读缓冲；
//! 3. **空闲连接 0 字节缓冲**：常规整包与直写路径全部在进程唯一的 `shared_read_buf` / `shared_write_buf`（常驻 L1/L2）内完成，
//!    仅出现半包、粘包或内核 `WouldBlock` 写背压时才向分级 `BufPool` 按需借块，消费/刷空立刻归还；
//! 4. **重入与原子性安全**：所有用户编码/拆包闭包均在释放 `RefCell` 借用后执行；编码失败自动回滚，绝不破坏 TCP 帧边界；
//! 5. **全平台完整错误语义**：`EV_ERROR` 不丢可读尾包并正确提取 `SO_ERROR`；UDP 全长度接收并检测 `MSG_TRUNC` 杜绝静默截断。

use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::{Poll as TaskPoll, Waker};
use std::time::Duration;

use mio::net::{TcpStream, UdpSocket};
use mio::{Events, Interest, Poll, Token};

use crate::data::{BufPool, ReusableBuf};
use crate::error::{MidgeError, Result};
use crate::metrics::LocalMetrics;
use crate::runtime::executor::{
    LocalReadyQueue, NO_TASK, extract_native_task_id, wake_task, with_local_wake_batch,
};
use crate::time::Clock;

/// 单个连接默认读/写缓冲硬上限（8 KiB；仅在半包/背压时按需借用，空闲连接占 0 字节；
/// 大包协议如全量家具/背包快照请按最大单包调大 `MIDGE_CONN_BUF_BYTES`）。
pub const DEFAULT_CONN_BUF_CAP: usize = 8 * 1024;
/// 全局共享热缓冲最小尺寸（64 KiB，足以容纳任意合法 UDP 数据报且常驻 L1/L2 Cache）。
const MIN_SHARED_SCRATCH_BYTES: usize = 64 * 1024;
/// 单次 UDP 数据报最大支持字节数。
pub const MAX_UDP_DATAGRAM_BYTES: usize = 65_507;
/// 用于跨线程 `Waker::wake` 即时唤醒 `mio::Poll` 的保留 Token。
const WAKE_TOKEN: Token = Token(usize::MAX);
/// 用于 Unix OS 信号自管道（async-signal-safe）即时唤醒 `mio::Poll` 的保留 Token。
#[cfg(unix)]
const SIGNAL_TOKEN: Token = Token(usize::MAX - 1);

const FLAG_DIRTY: u8 = 1 << 0;
const FLAG_READABLE: u8 = 1 << 1;
const FLAG_WRITABLE: u8 = 1 << 2;
const FLAG_PEER_CLOSED: u8 = 1 << 3;
const FLAG_HAS_ERR: u8 = 1 << 4;
const FLAG_HAS_WRITE_BUF: u8 = 1 << 5;
const FLAG_READ_EXT_WAKER: u8 = 1 << 6;
const FLAG_WRITE_EXT_WAKER: u8 = 1 << 7;

/// 连接状态机（1 字节紧凑表示）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ConnState {
    Free = 0,
    Connecting = 1,
    Open = 2,
}

/// 连接底层传输类型（1 字节）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ConnProto {
    Tcp = 0,
    Udp = 1,
}

/// 紧凑连接热结构：严格 32 字节（2 槽位 / 64B Cache Line，0% 跨行，完整 64 位 TaskId 零溢出风险）。
#[derive(Debug)]
#[repr(align(32))]
pub(crate) struct ConnHot {
    pub read_waker_task: u64,
    pub write_waker_task: u64,
    pub last_wire_recv_ns: u64,
    pub generation: u32,
    pub state: ConnState,
    pub proto: ConnProto,
    pub flags: u8,
    pub _pad: u8,
}

// 静态门禁断言：严格守住 32 字节（每条 64B L1 Cache Line 精确放 2 个连接热状态，零跨行）。
const _: () = assert!(
    std::mem::size_of::<ConnHot>() == 32,
    "ConnHot 体积偏离 32 字节缓存行对齐预算，请检查字段或移至 ConnCold"
);

impl ConnHot {
    #[inline]
    fn flag(&self, bit: u8) -> bool {
        (self.flags & bit) != 0
    }

    #[inline]
    fn set_flag(&mut self, bit: u8, enabled: bool) {
        if enabled {
            self.flags |= bit;
        } else {
            self.flags &= !bit;
        }
    }
}

enum SocketKind {
    Tcp(TcpStream),
    Udp(UdpSocket),
}

/// 单次接收 `poll` 中流式跳过大包的最大字节预算（256 KiB），超限后让出避免饿死同核其他 Bot。
pub(crate) const MAX_SKIP_BYTES_PER_POLL: usize = 256 * 1024;

/// 连接冷结构：存放 socket、按需借用的溢出缓冲（空闲连接为 `None`）、流式丢包计数与错误详情。
pub(crate) struct ConnCold {
    socket: Option<SocketKind>,
    pub read_buf: Option<ReusableBuf>,
    pub write_buf: Option<ReusableBuf>,
    pub skip_remaining: usize,
    pub last_wire_send_ns: u64,
    /// 最近一次从内核实际读出正数字节（`Ok(n > 0)`）的精确单调时刻（用于 duplex 真实读活跃判定）。
    pub last_rx_progress_ns: u64,
    pub last_error: Option<io::Error>,
    pub read_ext_waker: Option<Waker>,
    pub write_ext_waker: Option<Waker>,
    /// 单连接同步读重入锁：防止同一 `TcpHandle` 在拆包回调内再次读自己覆盖尾部缓冲。
    pub read_locked: bool,
    /// 读/写等待者在本连接代内单调递增的分配序列（注销时绝不清零，防止 A/B/C 代号复用误注销）。
    pub read_waiter_seq: u32,
    pub write_waiter_seq: u32,
    /// 当前槽位有效等待者代号（0 表示无有效等待者）。
    pub read_waiter_token: u32,
    pub write_waiter_token: u32,
}

/// 紧凑 8 字节连接槽位句柄。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RawConnId {
    pub index: u32,
    pub generation: u32,
}

const _: () = assert!(std::mem::size_of::<RawConnId>() == 8);

/// 供 `TcpHandle` 在释放 `RefCell` 借用后执行同步拆包的临时缓冲租借结果。
pub(crate) enum TcpReadPrep {
    /// 已有可读字节（来源可能是全局共享热缓冲或连接溢出缓冲），释放借用后直接调用业务 `parser`。
    Ready { buf: ReusableBuf, from_shared: bool },
    /// 当前无足够数据可读，且 socket 已无可读就绪字节，需挂起等待 `EV_READABLE`。
    NeedMore,
    /// 流式跳过大包已达本轮字节预算，应先让出执行器刷新时钟与停机状态再继续。
    Yield,
}

/// 单核 `mio` Reactor（`gnet` 风格共享热缓冲 + Lazy Read + 分级溢出 `BufPool`）。
pub struct MioReactor {
    poll: Poll,
    poll_waker: Arc<mio::Waker>,
    events: Events,
    #[cfg(unix)]
    signal_rx: Option<mio::net::UnixStream>,
    hot: Vec<ConnHot>,
    cold: Vec<ConnCold>,
    free_list: Vec<u32>,
    dirty_conns: Vec<u32>,
    conn_buf_cap: usize,
    shared_read_buf: ReusableBuf,
    shared_write_buf: ReusableBuf,
    shared_read_in_use: bool,
    shared_write_in_use: bool,
    buf_pool: BufPool,
}

impl MioReactor {
    /// 创建单核 Reactor 并预分配连接表与共享热缓冲。
    pub fn with_capacity(conn_capacity: usize, conn_buf_cap: usize) -> Result<Self> {
        let cap = conn_capacity.max(16);
        let buf_cap = conn_buf_cap.max(4096);
        let shared_cap = buf_cap.max(MIN_SHARED_SCRATCH_BYTES);
        let poll = Poll::new()?;
        let poll_waker = Arc::new(mio::Waker::new(poll.registry(), WAKE_TOKEN)?);
        Ok(Self {
            poll,
            poll_waker,
            events: Events::with_capacity(1024),
            #[cfg(unix)]
            signal_rx: None,
            hot: Vec::with_capacity(cap),
            cold: Vec::with_capacity(cap),
            free_list: Vec::with_capacity(cap),
            dirty_conns: Vec::with_capacity(cap),
            conn_buf_cap: buf_cap,
            shared_read_buf: ReusableBuf::with_capacity(shared_cap),
            shared_write_buf: ReusableBuf::with_capacity(shared_cap),
            shared_read_in_use: false,
            shared_write_in_use: false,
            buf_pool: BufPool::new(buf_cap),
        })
    }

    /// 绑定 Unix 信号自管道读端到 `mio::Poll`，使 `SIGINT`/`SIGTERM` 在微秒内唤醒阻塞中的 `poll_io`。
    #[cfg(unix)]
    pub(crate) fn attach_signal_reader(
        &mut self,
        reader: std::os::unix::net::UnixStream,
    ) -> Result<()> {
        // 必须确保非阻塞设置成功后才注册，否则信号排空循环的第二次 read() 可能永久阻塞主线程。
        reader.set_nonblocking(true)?;
        let mut mio_rx = mio::net::UnixStream::from_std(reader);
        if let Some(mut old) = self.signal_rx.take() {
            let _ = self.poll.registry().deregister(&mut old);
        }
        self.poll
            .registry()
            .register(&mut mio_rx, SIGNAL_TOKEN, Interest::READABLE)?;
        self.signal_rx = Some(mio_rx);
        Ok(())
    }

    /// 获取绑定到本 `mio::Poll` 的跨线程唤醒器（供 `LocalExecutor` 跨线程 `Waker` 即时唤醒主核）。
    pub fn poll_waker(&self) -> Arc<mio::Waker> {
        Arc::clone(&self.poll_waker)
    }

    /// 是否存在待冲刷的写缓冲连接。
    #[inline]
    pub fn has_dirty(&self) -> bool {
        !self.dirty_conns.is_empty()
    }

    /// 单连接读/写复用缓冲硬上限（字节）。
    #[inline]
    pub(crate) fn conn_buf_cap(&self) -> usize {
        self.conn_buf_cap
    }

    /// 同步 `BufPool` 监控计数到 `LocalMetrics`。
    #[inline]
    fn sync_pool_metrics(&self, metrics: &LocalMetrics) {
        metrics
            .buf_pool_in_use
            .set(self.buf_pool.in_use_count() as u64);
        metrics
            .buf_pool_pooled
            .set(self.buf_pool.pooled_count() as u64);
    }

    /// 取出全局共享写缓冲供用户在释放 `RefCell` 借用后编码（支持同步重入自动降级到 `BufPool`，绝不交付零容量占位）。
    #[inline]
    pub(crate) fn take_shared_write_buf(&mut self, metrics: &LocalMetrics) -> (ReusableBuf, bool) {
        if !self.shared_write_in_use {
            self.shared_write_in_use = true;
            let mut buf = std::mem::take(&mut self.shared_write_buf);
            buf.clear();
            (buf, true)
        } else {
            let mut buf = self.buf_pool.checkout(self.conn_buf_cap);
            buf.clear();
            self.sync_pool_metrics(metrics);
            (buf, false)
        }
    }

    /// 归还全局共享写缓冲或重入降级借出的池块。
    #[inline]
    pub(crate) fn restore_shared_write_buf(
        &mut self,
        mut buf: ReusableBuf,
        from_shared: bool,
        metrics: &LocalMetrics,
    ) {
        buf.clear();
        if from_shared {
            self.shared_write_buf = buf;
            self.shared_write_in_use = false;
        } else {
            self.buf_pool.checkin(buf);
            self.sync_pool_metrics(metrics);
        }
    }

    /// 合并“提交 TCP 写入 + 归还共享热写缓冲”为单次 `RefCell::borrow_mut()`，减少热路径借用开销。
    #[inline]
    pub(crate) fn submit_tcp_write_and_restore(
        &mut self,
        id: RawConnId,
        buf: ReusableBuf,
        from_shared: bool,
        now_ns: u64,
        immediate_write: bool,
        metrics: &LocalMetrics,
    ) -> Result<usize> {
        let res = self.submit_tcp_write(id, buf.as_slice(), now_ns, immediate_write, metrics);
        self.restore_shared_write_buf(buf, from_shared, metrics);
        res
    }

    /// 合并“提交 UDP 写入 + 归还共享热写缓冲”为单次 `RefCell::borrow_mut()`。
    #[inline]
    pub(crate) fn submit_udp_datagram_and_restore(
        &mut self,
        id: RawConnId,
        buf: ReusableBuf,
        from_shared: bool,
        now_ns: u64,
        immediate_send: bool,
        metrics: &LocalMetrics,
    ) -> Result<usize> {
        let res = self.submit_udp_datagram(id, buf.as_slice(), now_ns, immediate_send, metrics);
        self.restore_shared_write_buf(buf, from_shared, metrics);
        res
    }

    /// 发起非阻塞 TCP 建连，返回紧凑槽位句柄。
    pub(crate) fn connect_tcp(
        &mut self,
        addr: SocketAddr,
        metrics: &LocalMetrics,
    ) -> Result<RawConnId> {
        let mut stream = TcpStream::connect(addr).map_err(|err| {
            metrics
                .connect_err_total
                .set(metrics.connect_err_total.get().wrapping_add(1));
            MidgeError::Connect(err)
        })?;
        let _ = stream.set_nodelay(true);
        let id = self.alloc_slot(ConnProto::Tcp, ConnState::Connecting);
        let token = Token(id.index as usize);
        if let Err(err) = self.poll.registry().register(
            &mut stream,
            token,
            Interest::READABLE | Interest::WRITABLE,
        ) {
            self.release_slot_only(id);
            metrics
                .connect_err_total
                .set(metrics.connect_err_total.get().wrapping_add(1));
            return Err(MidgeError::Connect(err));
        }
        self.cold[id.index as usize].socket = Some(SocketKind::Tcp(stream));
        metrics
            .active_tcp_conns
            .set(metrics.active_tcp_conns.get() + 1);
        Ok(id)
    }

    /// 创建并绑定非阻塞 UDP socket（若提供 `remote`，则执行 `connect` 以启用无地址快速收发）。
    pub(crate) fn open_udp(
        &mut self,
        local_addr: SocketAddr,
        remote: Option<SocketAddr>,
        metrics: &LocalMetrics,
    ) -> Result<RawConnId> {
        let mut socket = UdpSocket::bind(local_addr).map_err(|err| {
            metrics
                .connect_err_total
                .set(metrics.connect_err_total.get().wrapping_add(1));
            MidgeError::Connect(err)
        })?;
        if let Some(target) = remote {
            socket.connect(target).map_err(|err| {
                metrics
                    .connect_err_total
                    .set(metrics.connect_err_total.get().wrapping_add(1));
                MidgeError::Connect(err)
            })?;
        }
        let id = self.alloc_slot(ConnProto::Udp, ConnState::Open);
        let token = Token(id.index as usize);
        if let Err(err) = self.poll.registry().register(
            &mut socket,
            token,
            Interest::READABLE | Interest::WRITABLE,
        ) {
            self.release_slot_only(id);
            metrics
                .connect_err_total
                .set(metrics.connect_err_total.get().wrapping_add(1));
            return Err(MidgeError::Connect(err));
        }
        let h = &mut self.hot[id.index as usize];
        h.set_flag(FLAG_WRITABLE, true);
        self.cold[id.index as usize].socket = Some(SocketKind::Udp(socket));
        metrics
            .active_udp_conns
            .set(metrics.active_udp_conns.get() + 1);
        metrics
            .connect_ok_total
            .set(metrics.connect_ok_total.get().wrapping_add(1));
        Ok(id)
    }

    /// 关闭连接并归还所有溢出缓冲到 `BufPool`（保证零 FD 与零缓冲泄漏）。
    ///
    /// 返回需要由调用方在释放 `RefCell` 借用后再唤醒的外部自定义 `(read_waker, write_waker)`，
    /// 杜绝自定义 `Waker` 同步访问本线程句柄引发 `BorrowError`。
    pub(crate) fn close(
        &mut self,
        id: RawConnId,
        metrics: &LocalMetrics,
    ) -> (Option<Waker>, Option<Waker>) {
        let idx = id.index as usize;
        if idx >= self.hot.len() {
            return (None, None);
        }
        let h = &mut self.hot[idx];
        if h.generation != id.generation || h.state == ConnState::Free {
            return (None, None);
        }
        let proto = h.proto;
        h.state = ConnState::Free;
        h.generation = h.generation.wrapping_add(1).max(1);
        h.flags = 0;
        let r_wake = std::mem::replace(&mut h.read_waker_task, NO_TASK);
        let w_wake = std::mem::replace(&mut h.write_waker_task, NO_TASK);

        let (r_ext, w_ext, read_buf, write_buf) = {
            let c = &mut self.cold[idx];
            if let Some(mut sock) = c.socket.take() {
                match &mut sock {
                    SocketKind::Tcp(s) => {
                        let _ = self.poll.registry().deregister(s);
                    }
                    SocketKind::Udp(s) => {
                        let _ = self.poll.registry().deregister(s);
                    }
                }
            }
            c.skip_remaining = 0;
            c.last_rx_progress_ns = 0;
            c.last_error = None;
            c.read_locked = false;
            c.read_waiter_seq = 0;
            c.write_waiter_seq = 0;
            c.read_waiter_token = 0;
            c.write_waiter_token = 0;
            (
                c.read_ext_waker.take(),
                c.write_ext_waker.take(),
                c.read_buf.take(),
                c.write_buf.take(),
            )
        };
        if let Some(rb) = read_buf {
            self.buf_pool.checkin(rb);
        }
        if let Some(wb) = write_buf {
            self.buf_pool.checkin(wb);
        }
        self.sync_pool_metrics(metrics);
        self.free_list.push(id.index);

        match proto {
            ConnProto::Tcp => metrics
                .active_tcp_conns
                .set(metrics.active_tcp_conns.get() - 1),
            ConnProto::Udp => metrics
                .active_udp_conns
                .set(metrics.active_udp_conns.get() - 1),
        }
        if r_wake != NO_TASK {
            wake_task(r_wake);
        }
        if w_wake != NO_TASK && w_wake != r_wake {
            wake_task(w_wake);
        }
        (r_ext, w_ext)
    }

    /// 检查 TCP 建连是否完成；若尚在握手则登记 `waker` 等待可写/错误事件并返回登记代号。
    pub(crate) fn poll_tcp_connect(
        &mut self,
        id: RawConnId,
        waker: &Waker,
        metrics: &LocalMetrics,
    ) -> (TaskPoll<Result<()>>, u32) {
        let idx = id.index as usize;
        let Some(h) = self.hot.get_mut(idx) else {
            return (TaskPoll::Ready(Err(MidgeError::InvalidHandle)), 0);
        };
        if h.generation != id.generation || h.state == ConnState::Free {
            return (TaskPoll::Ready(Err(MidgeError::InvalidHandle)), 0);
        }
        if h.state == ConnState::Open {
            return (TaskPoll::Ready(Ok(())), 0);
        }
        if h.flag(FLAG_HAS_ERR) {
            let err = self.take_socket_or_saved_error(idx).unwrap_or_else(|| {
                io::Error::new(io::ErrorKind::ConnectionRefused, "TCP 建连失败")
            });
            metrics
                .connect_err_total
                .set(metrics.connect_err_total.get().wrapping_add(1));
            return (TaskPoll::Ready(Err(MidgeError::Connect(err))), 0);
        }

        if let Some(SocketKind::Tcp(ref stream)) = self.cold[idx].socket {
            match stream.take_error() {
                Ok(Some(err)) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    metrics
                        .connect_err_total
                        .set(metrics.connect_err_total.get().wrapping_add(1));
                    return (TaskPoll::Ready(Err(MidgeError::Connect(err))), 0);
                }
                Ok(None) => {
                    if self.hot[idx].flag(FLAG_WRITABLE) && stream.peer_addr().is_ok() {
                        self.hot[idx].state = ConnState::Open;
                        metrics
                            .connect_ok_total
                            .set(metrics.connect_ok_total.get().wrapping_add(1));
                        return (TaskPoll::Ready(Ok(())), 0);
                    }
                }
                Err(err) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    metrics
                        .connect_err_total
                        .set(metrics.connect_err_total.get().wrapping_add(1));
                    return (TaskPoll::Ready(Err(MidgeError::Connect(err))), 0);
                }
            }
        }

        let token = self.register_write_waker_idx(idx, waker);
        (TaskPoll::Pending, token)
    }

    /// 按登记代号清除建连/写等待者（仅当代号匹配时生效，防旧 Future Drop 误注销新等待者）。
    pub(crate) fn clear_write_waker(&mut self, id: RawConnId, token: u32) {
        if token == 0 {
            return;
        }
        let idx = id.index as usize;
        if let Some(h) = self.hot.get_mut(idx)
            && h.generation == id.generation
            && h.state != ConnState::Free
            && self.cold[idx].write_waiter_token == token
        {
            h.write_waker_task = NO_TASK;
            h.set_flag(FLAG_WRITE_EXT_WAKER, false);
            self.cold[idx].write_ext_waker = None;
            self.cold[idx].write_waiter_token = 0;
        }
    }

    /// 按登记代号清除读等待者（仅当代号匹配时生效，防旧 Future Drop 误注销新等待者）。
    pub(crate) fn clear_read_waker(&mut self, id: RawConnId, token: u32) {
        if token == 0 {
            return;
        }
        let idx = id.index as usize;
        if let Some(h) = self.hot.get_mut(idx)
            && h.generation == id.generation
            && h.state != ConnState::Free
            && self.cold[idx].read_waiter_token == token
        {
            h.read_waker_task = NO_TASK;
            h.set_flag(FLAG_READ_EXT_WAKER, false);
            self.cold[idx].read_ext_waker = None;
            self.cold[idx].read_waiter_token = 0;
        }
    }

    /// 将已在共享写缓冲编码好的 TCP 数据直写内核（零 `BufPool` 借用快路径）；
    /// 若遇 `WouldBlock` 或已有排队背压，仅将未写出尾部暂存进按需借用的 `BufPool` 缓冲。
    pub(crate) fn submit_tcp_write(
        &mut self,
        id: RawConnId,
        data: &[u8],
        now_ns: u64,
        immediate_write: bool,
        metrics: &LocalMetrics,
    ) -> Result<usize> {
        let idx = self.validate_open_slot(id, ConnProto::Tcp)?;
        if data.is_empty() {
            return Ok(0);
        }
        if data.len() > self.conn_buf_cap {
            return Err(MidgeError::BufOverflow {
                max_cap: self.conn_buf_cap,
                attempted: data.len(),
            });
        }

        // 快路径：无历史背压队列且 socket 可写时直接写入内核，0 BufPool 借用 + 精准单连接 wire 时间戳。
        if immediate_write
            && self.cold[idx].write_buf.is_none()
            && self.hot[idx].flag(FLAG_WRITABLE)
        {
            let mut offset = 0usize;
            let mut hit_would_block = false;
            while offset < data.len() {
                let write_res = match self.cold[idx].socket {
                    Some(SocketKind::Tcp(ref mut stream)) => stream.write(&data[offset..]),
                    _ => return Err(MidgeError::InvalidHandle),
                };
                match write_res {
                    Ok(0) => {
                        return Err(MidgeError::Io(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "TCP write 返回 0 字节",
                        )));
                    }
                    Ok(n) => {
                        offset += n;
                        self.cold[idx].last_wire_send_ns = now_ns;
                        metrics
                            .tx_bytes_total
                            .set(metrics.tx_bytes_total.get().wrapping_add(n as u64));
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        self.hot[idx].set_flag(FLAG_WRITABLE, false);
                        hit_would_block = true;
                        break;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                        self.cold[idx].last_error = Some(err);
                        return Err(MidgeError::Io(
                            self.cold[idx]
                                .last_error
                                .take()
                                .unwrap_or_else(|| io::Error::other("TCP 写失败")),
                        ));
                    }
                }
            }
            if offset == data.len() {
                return Ok(data.len());
            }
            if offset == 0 {
                // 尚未写出任何字节，清零发送时间戳防止调用方误读上一包旧时间造成 RTT 虚高。
                self.cold[idx].last_wire_send_ns = 0;
            }
            // 仅把未写完的尾部放进按需借用的 BufPool 缓冲，挂起等待 EV_WRITABLE 续写。
            let tail = &data[offset..];
            let mut wb = self.buf_pool.checkout(tail.len());
            wb.try_extend_from_slice(tail)?;
            self.cold[idx].write_buf = Some(wb);
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, true);
            if !hit_would_block {
                self.mark_dirty(id.index);
            }
            self.sync_pool_metrics(metrics);
            return Ok(data.len());
        }

        // 排队/批处理路径：尚未真正落盘到内核前清零单连接 wire 发送时间戳，待 flush 实写时刷新。
        self.append_write_buf(idx, data, metrics)?;
        self.cold[idx].last_wire_send_ns = 0;
        if self.hot[idx].flag(FLAG_WRITABLE) {
            self.mark_dirty(id.index);
        }
        Ok(data.len())
    }

    /// 将已在共享写缓冲编码好的单个 UDP 数据报发送（直发或入队 `sendmmsg` 批处理）。
    pub(crate) fn submit_udp_datagram(
        &mut self,
        id: RawConnId,
        payload: &[u8],
        now_ns: u64,
        immediate_send: bool,
        metrics: &LocalMetrics,
    ) -> Result<usize> {
        let idx = self.validate_open_slot(id, ConnProto::Udp)?;
        if payload.is_empty() || payload.len() > MAX_UDP_DATAGRAM_BYTES {
            return Err(MidgeError::protocol_static(
                "UDP 数据报长度为 0 或超过最大允许长度 65507 字节",
            ));
        }

        if immediate_send && self.cold[idx].write_buf.is_none() && self.hot[idx].flag(FLAG_WRITABLE)
        {
            loop {
                let send_res = match self.cold[idx].socket {
                    Some(SocketKind::Udp(ref mut sock)) => sock.send(payload),
                    _ => return Err(MidgeError::InvalidHandle),
                };
                match send_res {
                    Ok(n) => {
                        self.cold[idx].last_wire_send_ns = now_ns;
                        metrics
                            .tx_bytes_total
                            .set(metrics.tx_bytes_total.get().wrapping_add(n as u64));
                        return Ok(payload.len());
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        self.hot[idx].set_flag(FLAG_WRITABLE, false);
                        break;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                        return Err(MidgeError::Io(err));
                    }
                }
            }
        }

        // 入队带 4 字节长度头的数据报（供同轮 `sendmmsg` 批量发送或 `WouldBlock` 重试）。
        let frame_len = payload.len().saturating_add(4);
        let existing_len = self.cold[idx]
            .write_buf
            .as_ref()
            .map_or(0, ReusableBuf::len);
        let needed = existing_len.saturating_add(frame_len);
        if needed > self.conn_buf_cap {
            return Err(MidgeError::BufOverflow {
                max_cap: self.conn_buf_cap,
                attempted: needed,
            });
        }
        let mut wb = match self.cold[idx].write_buf.take() {
            Some(existing) if existing.max_cap() >= needed => existing,
            Some(existing) => self.buf_pool.upgrade_to_large(existing),
            None => self.buf_pool.checkout(needed),
        };
        let hdr_pos = wb.len();
        if let Err(err) = wb
            .try_put_u32_be(payload.len() as u32)
            .and_then(|()| wb.try_extend_from_slice(payload))
        {
            wb.truncate(hdr_pos);
            if wb.is_empty() {
                self.buf_pool.checkin(wb);
                self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
            } else {
                self.cold[idx].write_buf = Some(wb);
            }
            self.sync_pool_metrics(metrics);
            return Err(err);
        }
        self.cold[idx].write_buf = Some(wb);
        self.cold[idx].last_wire_send_ns = 0;
        self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, true);
        if self.hot[idx].flag(FLAG_WRITABLE) {
            self.mark_dirty(id.index);
        }
        self.sync_pool_metrics(metrics);
        Ok(payload.len())
    }

    fn append_write_buf(&mut self, idx: usize, data: &[u8], metrics: &LocalMetrics) -> Result<()> {
        let existing_len = self.cold[idx]
            .write_buf
            .as_ref()
            .map_or(0, ReusableBuf::len);
        let needed = existing_len.saturating_add(data.len());
        if needed > self.conn_buf_cap {
            return Err(MidgeError::BufOverflow {
                max_cap: self.conn_buf_cap,
                attempted: needed,
            });
        }
        let mut wb = match self.cold[idx].write_buf.take() {
            Some(existing) if existing.max_cap() >= needed => existing,
            Some(existing) => self.buf_pool.upgrade_to_large(existing),
            None => self.buf_pool.checkout(needed),
        };
        let res = wb.try_extend_from_slice(data);
        if wb.is_empty() {
            self.buf_pool.checkin(wb);
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
        } else {
            self.cold[idx].write_buf = Some(wb);
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, true);
        }
        self.sync_pool_metrics(metrics);
        res
    }

    /// 显式立即冲刷指定连接写缓冲；返回 `Ok((已全部写完, 待在借用外唤醒的外部 Waker))`。
    pub(crate) fn flush_one(
        &mut self,
        id: RawConnId,
        now_ns: u64,
        metrics: &LocalMetrics,
    ) -> Result<(bool, Option<Waker>)> {
        let (done, _, ext_waker) = self.flush_one_capped(id, usize::MAX, now_ns, metrics)?;
        Ok((done, ext_waker))
    }

    /// 按单轮字节配额冲刷 TCP 写缓冲，返回 `(是否全部刷空, 本次写出字节数, 外部 Waker)`（供 TLS 共享 256 KiB 写预算）。
    pub(crate) fn flush_one_capped(
        &mut self,
        id: RawConnId,
        max_bytes: usize,
        now_ns: u64,
        metrics: &LocalMetrics,
    ) -> Result<(bool, usize, Option<Waker>)> {
        let idx = id.index as usize;
        let Some(h) = self.hot.get(idx) else {
            return Err(MidgeError::InvalidHandle);
        };
        if h.generation != id.generation || h.state != ConnState::Open {
            return Err(MidgeError::InvalidHandle);
        }
        let (ext_waker, written) = self.flush_slot_capped(idx, max_bytes, now_ns, metrics);
        if self.hot[idx].flag(FLAG_HAS_ERR) {
            let err = self
                .take_socket_or_saved_error(idx)
                .unwrap_or_else(|| io::Error::other("连接写冲刷错误"));
            return Err(MidgeError::Io(err));
        }
        Ok((!self.hot[idx].flag(FLAG_HAS_WRITE_BUF), written, ext_waker))
    }

    /// 检查 `Open` 态连接写缓冲是否已冲刷完毕（或具备剩余写入空间），否则按 `register_waker` 决定是否登记写唤醒。
    /// 异步等待 TCP 写缓冲腾出至少 `min_free_bytes` 空间（0 表示完全排空）；
    /// `max_flush_bytes` 限制单次 poll 冲刷字节配额，返回 `(Poll 结果, 本次写出字节数, 是否触发预算截断, 写等待代号, 外部 Waker)`；
    /// 单任务模型下同连接多个等待分支共享同一 task waker，按代号隔离防旧 Future Drop 误注销。
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn poll_tcp_writable_capped(
        &mut self,
        id: RawConnId,
        min_free_bytes: usize,
        max_flush_bytes: usize,
        register_waker: Option<&Waker>,
        now_ns: u64,
        metrics: &LocalMetrics,
    ) -> (TaskPoll<Result<()>>, usize, bool, u32, Option<Waker>) {
        let idx = match self.validate_open_slot(id, ConnProto::Tcp) {
            Ok(i) => i,
            Err(err) => return (TaskPoll::Ready(Err(err)), 0, false, 0, None),
        };

        let mut ext_waker = None;
        let mut written = 0usize;
        let mut budget_hit = false;
        if self.hot[idx].flag(FLAG_HAS_WRITE_BUF) && self.hot[idx].flag(FLAG_WRITABLE) {
            if max_flush_bytes == 0 {
                budget_hit = true;
            } else {
                let (ew, w) = self.flush_slot_capped(idx, max_flush_bytes, now_ns, metrics);
                ext_waker = ew;
                written = w;
                if self.hot[idx].flag(FLAG_HAS_WRITE_BUF) && self.hot[idx].flag(FLAG_WRITABLE) {
                    budget_hit = true;
                }
            }
        }
        if self.hot[idx].flag(FLAG_HAS_ERR) {
            let err = self
                .take_socket_or_saved_error(idx)
                .unwrap_or_else(|| io::Error::other("TCP 写通道异常"));
            return (
                TaskPoll::Ready(Err(MidgeError::Io(err))),
                written,
                false,
                0,
                ext_waker,
            );
        }

        let used = self.cold[idx]
            .write_buf
            .as_ref()
            .map_or(0, ReusableBuf::len);
        let free = self.conn_buf_cap.saturating_sub(used);
        let ready = if min_free_bytes == 0 {
            used == 0
        } else {
            !budget_hit
                && free >= min_free_bytes
                && (used == 0 || self.hot[idx].flag(FLAG_WRITABLE))
        };
        if ready {
            (TaskPoll::Ready(Ok(())), written, false, 0, ext_waker)
        } else if let Some(waker) = register_waker {
            let token = self.register_write_waker_idx(idx, waker);
            (TaskPoll::Pending, written, budget_hit, token, ext_waker)
        } else {
            (TaskPoll::Pending, written, budget_hit, 0, ext_waker)
        }
    }

    #[cfg(test)]
    pub(crate) fn poll_tcp_writable(
        &mut self,
        id: RawConnId,
        min_free_bytes: usize,
        register_waker: Option<&Waker>,
        now_ns: u64,
        metrics: &LocalMetrics,
    ) -> (TaskPoll<Result<()>>, u32, Option<Waker>) {
        let (res, _, _, tok, ext) = self.poll_tcp_writable_capped(
            id,
            min_free_bytes,
            usize::MAX,
            register_waker,
            now_ns,
            metrics,
        );
        (res, tok, ext)
    }

    /// TCP 延迟读准备（`gnet` 风格）：
    /// - 拒绝同一 `TcpHandle` 在拆包回调内同步重入读自己（跨连接重入仍安全走 `BufPool` 降级）；
    /// - 优先处理 `SkipStreaming` 残余字节丢弃（受本轮字节预算约束防饿死其他 Bot）；
    /// - 空闲连接直接读入全局唯一 `shared_read_buf`，释放 `RefCell` 后给业务原地拆包；
    /// - 若已有半包/粘包残余缓冲，可先直接解析已有数据，仅在 `force_read_socket` 时续读。
    pub(crate) fn prepare_tcp_read(
        &mut self,
        id: RawConnId,
        force_read_socket: bool,
        skip_bytes_budget: &mut usize,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> Result<TcpReadPrep> {
        let idx = id.index as usize;
        let Some(h) = self.hot.get(idx) else {
            return Err(MidgeError::InvalidHandle);
        };
        if h.generation != id.generation || h.state != ConnState::Open || h.proto != ConnProto::Tcp
        {
            return Err(MidgeError::InvalidHandle);
        }
        if self.cold[idx].read_locked {
            return Err(MidgeError::protocol_static(
                "禁止在同一 TCP 连接的拆包回调内同步重入读取该连接",
            ));
        }

        // 1. 若正处于超大包流式丢弃状态，先在共享热缓冲里直接读空需跳过的字节（0 BufPool 借用，跨帧共享本轮字节预算）。
        if self.cold[idx].skip_remaining > 0 {
            if let Some(mut rb) = self.cold[idx].read_buf.take() {
                // 已驻留缓冲中的待丢弃字节按本轮剩余跳包字节预算 O(1) 指针前移消耗，避免单轮突破 256 KiB。
                let take = rb
                    .len()
                    .min(self.cold[idx].skip_remaining)
                    .min(*skip_bytes_budget);
                rb.consume(take);
                self.cold[idx].skip_remaining -= take;
                *skip_bytes_budget = (*skip_bytes_budget).saturating_sub(take);
                if rb.is_empty() {
                    self.buf_pool.checkin(rb);
                } else {
                    self.cold[idx].read_buf = Some(rb);
                }
                self.sync_pool_metrics(metrics);
            }
            while self.cold[idx].skip_remaining > 0
                && self.hot[idx].flag(FLAG_READABLE)
                && *skip_bytes_budget > 0
            {
                let budget_left = *skip_bytes_budget;
                let read_res = if !self.shared_read_in_use {
                    let to_discard = self.cold[idx]
                        .skip_remaining
                        .min(self.shared_read_buf.max_cap())
                        .min(budget_left);
                    self.shared_read_buf.clear();
                    match self.cold[idx].socket {
                        Some(SocketKind::Tcp(ref mut stream)) => {
                            let dst = self.shared_read_buf.spare_slice_mut(to_discard);
                            stream.read(dst)
                        }
                        _ => return Err(MidgeError::InvalidHandle),
                    }
                } else {
                    // 同步重入保护：外层 parser 持有共享读缓冲时，使用栈上 4 KiB 临时块丢弃，绝不以 0 长度读误判 EOF。
                    let mut stack_discard = [0u8; 4096];
                    let to_discard = self.cold[idx]
                        .skip_remaining
                        .min(stack_discard.len())
                        .min(budget_left);
                    match self.cold[idx].socket {
                        Some(SocketKind::Tcp(ref mut stream)) => {
                            stream.read(&mut stack_discard[..to_discard])
                        }
                        _ => return Err(MidgeError::InvalidHandle),
                    }
                };
                match read_res {
                    Ok(0) => {
                        self.hot[idx].set_flag(FLAG_PEER_CLOSED, true);
                        self.hot[idx].set_flag(FLAG_READABLE, false);
                        break;
                    }
                    Ok(n) => {
                        self.cold[idx].skip_remaining -= n;
                        *skip_bytes_budget = (*skip_bytes_budget).saturating_sub(n);
                        let rx_now_ns = clock.now_ns();
                        self.cold[idx].last_rx_progress_ns = rx_now_ns;
                        if self.hot[idx].last_wire_recv_ns == 0
                            || self.hot[idx].last_wire_recv_ns < self.cold[idx].last_wire_send_ns
                        {
                            self.hot[idx].last_wire_recv_ns = rx_now_ns;
                        }
                        metrics
                            .rx_bytes_total
                            .set(metrics.rx_bytes_total.get().wrapping_add(n as u64));
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                        self.hot[idx].set_flag(FLAG_READABLE, false);
                        break;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                        self.hot[idx].set_flag(FLAG_READABLE, false);
                        self.cold[idx].last_error = Some(err);
                        break;
                    }
                }
            }
            if self.cold[idx].skip_remaining > 0 {
                let has_more_local = self.cold[idx]
                    .read_buf
                    .as_ref()
                    .is_some_and(|rb| !rb.is_empty());
                if *skip_bytes_budget == 0 && (self.hot[idx].flag(FLAG_READABLE) || has_more_local)
                {
                    return Ok(TcpReadPrep::Yield);
                }
                if self.hot[idx].flag(FLAG_HAS_ERR) && !self.hot[idx].flag(FLAG_READABLE) {
                    let err = self
                        .take_socket_or_saved_error(idx)
                        .unwrap_or_else(|| io::Error::other("TCP 读错误"));
                    return Err(MidgeError::Io(err));
                }
                if self.hot[idx].flag(FLAG_PEER_CLOSED) {
                    return Err(MidgeError::Closed);
                }
                return Ok(TcpReadPrep::NeedMore);
            }
            // 超大包流式丢弃完成，记入跳过包统计；若此时本轮跳包字节预算已耗尽且仍有可读数据，立刻让出防饥饿。
            metrics.record_rx_skipped();
            let has_more_local = self.cold[idx]
                .read_buf
                .as_ref()
                .is_some_and(|rb| !rb.is_empty());
            if *skip_bytes_budget == 0 && (self.hot[idx].flag(FLAG_READABLE) || has_more_local) {
                return Ok(TcpReadPrep::Yield);
            }
        }

        // 2. 若连接已有半包/粘包缓冲：未要求强读时直接交出解析；要求强读时从内核续读。
        if let Some(mut rb) = self.cold[idx].read_buf.take() {
            if !force_read_socket && !rb.is_empty() {
                self.cold[idx].read_locked = true;
                return Ok(TcpReadPrep::Ready {
                    buf: rb,
                    from_shared: false,
                });
            }
            if self.hot[idx].flag(FLAG_READABLE) {
                if rb.remaining() == 0 {
                    if rb.max_cap() < self.conn_buf_cap {
                        rb = self.buf_pool.upgrade_to_large(rb);
                        self.sync_pool_metrics(metrics);
                    } else {
                        self.cold[idx].read_buf = Some(rb);
                        return Err(MidgeError::BufOverflow {
                            max_cap: self.conn_buf_cap,
                            attempted: self.conn_buf_cap + 1,
                        });
                    }
                }
                // 常规半包续读按完整 conn_buf_cap 读取，绝不受残余 skip_bytes_budget 截断成逐字节系统调用。
                let got = self.read_tcp_into_buf(idx, &mut rb, self.conn_buf_cap, clock, metrics);
                if got > 0 {
                    self.cold[idx].read_locked = true;
                    return Ok(TcpReadPrep::Ready {
                        buf: rb,
                        from_shared: false,
                    });
                }
            }
            // 没有新字节读入：先放回缓冲，检查对端关闭/错误状态。
            let empty = rb.is_empty();
            if empty {
                self.buf_pool.checkin(rb);
                self.sync_pool_metrics(metrics);
            } else {
                self.cold[idx].read_buf = Some(rb);
            }
            if self.hot[idx].flag(FLAG_HAS_ERR) && !self.hot[idx].flag(FLAG_READABLE) {
                let err = self
                    .take_socket_or_saved_error(idx)
                    .unwrap_or_else(|| io::Error::other("TCP 读错误"));
                return Err(MidgeError::Io(err));
            }
            if self.hot[idx].flag(FLAG_PEER_CLOSED) {
                return Err(MidgeError::Closed);
            }
            return Ok(TcpReadPrep::NeedMore);
        }

        // 3. 快路径（空闲/整包连接）：直接读入全局唯一 `shared_read_buf`（常驻 L1/L2 Cache）；
        // 若外层同步重入已借走共享读块，自动降级从 BufPool 借用有界块，绝不交出 0 容量占位。
        // 单次新鲜拉取上限 `min(conn_buf_cap, remaining_skip_budget)`（<= 256 KiB）：既保证大块系统调用绝不退化为逐字节读，
        // 又确保即便前一读段只读回半截（如 160 KiB + 96 KiB）也不会把超预算的后续帧拉进共享缓冲并溢入 512 KiB 池块。
        if self.hot[idx].flag(FLAG_READABLE) {
            let (mut buf, from_shared) = if !self.shared_read_in_use {
                self.shared_read_in_use = true;
                let mut shared = std::mem::take(&mut self.shared_read_buf);
                shared.clear();
                (shared, true)
            } else {
                let mut pooled = self.buf_pool.checkout(self.conn_buf_cap);
                pooled.clear();
                self.sync_pool_metrics(metrics);
                (pooled, false)
            };
            let fresh_cap = self.conn_buf_cap.min((*skip_bytes_budget).max(1));
            let got = self.read_tcp_into_buf(idx, &mut buf, fresh_cap, clock, metrics);
            if got > 0 {
                self.cold[idx].read_locked = true;
                return Ok(TcpReadPrep::Ready { buf, from_shared });
            }
            // 无新字节：立刻归还共享块或池块。
            buf.clear();
            if from_shared {
                self.shared_read_buf = buf;
                self.shared_read_in_use = false;
            } else {
                self.buf_pool.checkin(buf);
                self.sync_pool_metrics(metrics);
            }
        }

        if self.hot[idx].flag(FLAG_HAS_ERR) && !self.hot[idx].flag(FLAG_READABLE) {
            let err = self
                .take_socket_or_saved_error(idx)
                .unwrap_or_else(|| io::Error::other("TCP 读错误"));
            return Err(MidgeError::Io(err));
        }
        if self.hot[idx].flag(FLAG_PEER_CLOSED) {
            return Err(MidgeError::Closed);
        }
        Ok(TcpReadPrep::NeedMore)
    }

    /// 单次读优先策略（参考 Tokio `poll_read_priv`）：
    /// 读到有效字节后立即交回业务解析，避免每条短包后无谓追加一次必败的 `EAGAIN` 系统调用；
    /// 严格遵守 `mio` edge-triggered 契约，仅在明确收到 `WouldBlock` / `EOF` / 错误时才清除 `FLAG_READABLE`。
    fn read_tcp_into_buf(
        &mut self,
        idx: usize,
        buf: &mut ReusableBuf,
        max_len: usize,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> usize {
        loop {
            let allow = max_len.saturating_sub(buf.len());
            if allow == 0 {
                return 0;
            }
            let read_res = match self.cold[idx].socket {
                Some(SocketKind::Tcp(ref mut stream)) => buf.read_from_capped(stream, allow),
                _ => return 0,
            };
            match read_res {
                Ok(0) => {
                    self.hot[idx].set_flag(FLAG_PEER_CLOSED, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return 0;
                }
                Ok(n) => {
                    // 优先复用 poll_io 刚记录的新鲜到达时刻（常规快路径 0 次 clock_gettime），
                    // 仅在首次读取、早于最近发包或同 tick 连续多次读取时补取精确单调时钟。
                    let prev_rx_progress_ns = self.cold[idx].last_rx_progress_ns;
                    let wire_recv_ns = self.hot[idx].last_wire_recv_ns;
                    let rx_now_ns = if wire_recv_ns == 0
                        || wire_recv_ns < self.cold[idx].last_wire_send_ns
                        || prev_rx_progress_ns >= wire_recv_ns
                    {
                        let t = clock.now_ns();
                        self.hot[idx].last_wire_recv_ns = t;
                        t
                    } else {
                        wire_recv_ns
                    };
                    self.cold[idx].last_rx_progress_ns = rx_now_ns;
                    metrics
                        .rx_bytes_total
                        .set(metrics.rx_bytes_total.get().wrapping_add(n as u64));
                    return n;
                }
                Err(MidgeError::Io(ref err)) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return 0;
                }
                Err(MidgeError::Io(ref err)) if err.kind() == io::ErrorKind::Interrupted => {
                    continue;
                }
                Err(MidgeError::Io(err)) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    self.cold[idx].last_error = Some(err);
                    return 0;
                }
                Err(_) => return 0,
            }
        }
    }

    /// TCP 拆包完成后归还临时缓冲并释放单连接读重入锁。
    pub(crate) fn finish_tcp_read(
        &mut self,
        id: RawConnId,
        mut buf: ReusableBuf,
        from_shared: bool,
        extra_skip: usize,
        metrics: &LocalMetrics,
    ) {
        let idx = id.index as usize;
        let valid = self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation && h.state == ConnState::Open);

        if !valid {
            buf.clear();
            if from_shared {
                self.shared_read_buf = buf;
                self.shared_read_in_use = false;
            } else {
                self.buf_pool.checkin(buf);
                self.sync_pool_metrics(metrics);
            }
            return;
        }

        self.cold[idx].read_locked = false;
        if extra_skip > 0 {
            self.cold[idx].skip_remaining =
                self.cold[idx].skip_remaining.saturating_add(extra_skip);
        }

        if from_shared {
            if !buf.is_empty() {
                let leftover = buf.as_slice();
                let mut pooled = self.buf_pool.checkout(leftover.len());
                let _ = pooled.try_extend_from_slice(leftover);
                self.cold[idx].read_buf = Some(pooled);
                self.sync_pool_metrics(metrics);
            }
            buf.clear();
            self.shared_read_buf = buf;
            self.shared_read_in_use = false;
        } else if buf.is_empty() {
            self.buf_pool.checkin(buf);
            self.sync_pool_metrics(metrics);
        } else {
            self.cold[idx].read_buf = Some(buf);
        }
    }

    /// 检查 TCP 连接是否仍有尚未排空的内核可读事件。
    #[inline]
    pub(crate) fn tcp_has_readable(&self, id: RawConnId) -> bool {
        let idx = id.index as usize;
        self.hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation && h.flag(FLAG_READABLE))
    }

    /// 检查 TCP 连接本地读溢出缓冲中是否残余尚未消费的应用字节。
    #[cfg(feature = "tls")]
    #[inline]
    pub(crate) fn has_buffered_read_bytes(&self, id: RawConnId) -> bool {
        let idx = id.index as usize;
        self.hot.get(idx).is_some_and(|h| {
            h.generation == id.generation
                && h.state == ConnState::Open
                && self.cold[idx]
                    .read_buf
                    .as_ref()
                    .is_some_and(|rb| !rb.is_empty())
        })
    }

    /// 非阻塞探测 TCP 连接是否存在未消费缓冲字节、对端已关闭/报错或内核套接字已到达的未请求字节（`MSG_PEEK`）；
    /// 供 HTTP/1.1 在响应结束或复用前按 RFC 9112 §6.3 立即禁用含多余/粘连响应连接的 Keep-Alive。
    pub(crate) fn tcp_has_unexpected_inbound(&mut self, id: RawConnId) -> bool {
        let idx = id.index as usize;
        let valid = self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation && h.state == ConnState::Open);
        if !valid {
            return true;
        }
        if self.cold[idx]
            .read_buf
            .as_ref()
            .is_some_and(|rb| !rb.is_empty())
            || self.hot[idx].flag(FLAG_PEER_CLOSED)
            || self.hot[idx].flag(FLAG_HAS_ERR)
        {
            return true;
        }
        // 热路径零 syscall 优化：本地缓冲已空且 reactor 未报告可读事件时，直接判定无意外入站字节。
        if !self.hot[idx].flag(FLAG_READABLE) {
            return false;
        }
        let mut peek_byte = [0u8; 1];
        loop {
            let peek_res = match self.cold[idx].socket {
                Some(SocketKind::Tcp(ref stream)) => stream.peek(&mut peek_byte),
                _ => return true,
            };
            match peek_res {
                Ok(0) => {
                    self.hot[idx].set_flag(FLAG_PEER_CLOSED, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return true;
                }
                Ok(_) => return true,
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return false;
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return true,
            }
        }
    }

    /// 零 syscall 探测本地是否已有未消费的入站缓冲字节、对端已关闭或出错（供 HTTP 响应末尾快速检查）。
    #[inline]
    pub(crate) fn tcp_has_buffered_or_closed(&self, id: RawConnId) -> bool {
        let idx = id.index as usize;
        let Some(h) = self.hot.get(idx) else {
            return true;
        };
        if h.generation != id.generation || h.state != ConnState::Open {
            return true;
        }
        self.cold[idx]
            .read_buf
            .as_ref()
            .is_some_and(|rb| !rb.is_empty())
            || h.flag(FLAG_PEER_CLOSED)
            || h.flag(FLAG_HAS_ERR)
    }

    /// 仅对已滞留在本地 `read_buf` 的字节执行一次非阻塞回调消费（不触发内核 `read()` 系统调用），
    /// 供 HTTPS 在 HTTP 响应末尾辨别滞留密文是无害 TLS 1.3 控制消息还是重复 HTTP 响应。
    #[cfg(feature = "tls")]
    pub(crate) fn consume_buffered_read_bytes<F>(
        &mut self,
        id: RawConnId,
        metrics: &LocalMetrics,
        mut consumer: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8]) -> Result<usize>,
    {
        let idx = id.index as usize;
        let valid = self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation && h.state == ConnState::Open);
        if !valid || self.cold[idx].read_locked {
            return Ok(());
        }
        let Some(mut rb) = self.cold[idx].read_buf.take() else {
            return Ok(());
        };
        let res = if rb.is_empty() {
            Ok(())
        } else {
            match consumer(rb.as_slice()) {
                Ok(consumed) => {
                    let take = consumed.min(rb.len());
                    rb.consume(take);
                    Ok(())
                }
                Err(err) => Err(err),
            }
        };
        if rb.is_empty() {
            self.buf_pool.checkin(rb);
        } else {
            self.cold[idx].read_buf = Some(rb);
        }
        self.sync_pool_metrics(metrics);
        res
    }

    /// 非阻塞直接从内核 TCP 套接字尝试读出一小段字节到调用方栈缓冲（遇 `WouldBlock` 返回 `Ok(0)`，遇 EOF 返回 `Closed`），
    /// 供 HTTPS 在 HTTP 响应结束或复用前分类可能滞留在内核套接字的 TLS 记录（放行 `NewSessionTicket`，拦截重复响应）。
    #[cfg(feature = "tls")]
    pub(crate) fn try_read_tcp_nonblocking(
        &mut self,
        id: RawConnId,
        dst: &mut [u8],
        metrics: &LocalMetrics,
    ) -> Result<usize> {
        let idx = self.validate_open_slot(id, ConnProto::Tcp)?;
        if self.hot[idx].flag(FLAG_HAS_ERR) {
            let err = self
                .take_socket_or_saved_error(idx)
                .unwrap_or_else(|| io::Error::other("TCP 读错误"));
            return Err(MidgeError::Io(err));
        }
        if self.hot[idx].flag(FLAG_PEER_CLOSED) {
            return Err(MidgeError::Closed);
        }
        if dst.is_empty() {
            return Ok(0);
        }
        loop {
            let read_res = match self.cold[idx].socket {
                Some(SocketKind::Tcp(ref mut stream)) => stream.read(dst),
                _ => return Err(MidgeError::InvalidHandle),
            };
            match read_res {
                Ok(0) => {
                    self.hot[idx].set_flag(FLAG_PEER_CLOSED, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Err(MidgeError::Closed);
                }
                Ok(n) => {
                    metrics
                        .rx_bytes_total
                        .set(metrics.rx_bytes_total.get().wrapping_add(n as u64));
                    return Ok(n);
                }
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Ok(0);
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Err(MidgeError::Io(err));
                }
            }
        }
    }

    /// 取出一条完整 UDP 数据报（放入共享热缓冲供用户释放 `RefCell` 后消费，杜绝静默截断）。
    pub(crate) fn prepare_udp_datagram(
        &mut self,
        id: RawConnId,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> Result<Option<(ReusableBuf, bool)>> {
        let idx = id.index as usize;
        let Some(h) = self.hot.get(idx) else {
            return Err(MidgeError::InvalidHandle);
        };
        if h.generation != id.generation || h.state != ConnState::Open || h.proto != ConnProto::Udp
        {
            return Err(MidgeError::InvalidHandle);
        }

        // 1. 若有批量 recvmmsg 暂存的队列数据报，先从队列头部取出一条拷入临时缓冲交出。
        if let Some(mut rb) = self.cold[idx].read_buf.take() {
            if rb.len() >= 4 {
                let raw = rb.as_slice();
                let pkt_len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
                if raw.len() >= 4 + pkt_len {
                    let (mut out, from_shared) = if !self.shared_read_in_use {
                        self.shared_read_in_use = true;
                        let mut s = std::mem::take(&mut self.shared_read_buf);
                        s.clear();
                        (s, true)
                    } else {
                        let mut p = self.buf_pool.checkout(pkt_len.max(self.conn_buf_cap));
                        p.clear();
                        self.sync_pool_metrics(metrics);
                        (p, false)
                    };
                    if let Err(err) = out.try_extend_from_slice(&raw[4..4 + pkt_len]) {
                        self.restore_shared_read_buf(out, from_shared, metrics);
                        self.cold[idx].read_buf = Some(rb);
                        return Err(err);
                    }
                    rb.consume(4 + pkt_len);
                    if rb.is_empty() {
                        self.buf_pool.checkin(rb);
                        self.sync_pool_metrics(metrics);
                    } else {
                        self.cold[idx].read_buf = Some(rb);
                    }
                    return Ok(Some((out, from_shared)));
                }
            }
            rb.clear();
            self.buf_pool.checkin(rb);
            self.sync_pool_metrics(metrics);
        }

        // 2. 快路径：直接用全尺寸 shared_read_buf（>= 65536B）接收完整 UDP 数据报并检测 MSG_TRUNC。
        if self.hot[idx].flag(FLAG_READABLE) {
            let (mut out, from_shared) = if !self.shared_read_in_use {
                self.shared_read_in_use = true;
                let mut s = std::mem::take(&mut self.shared_read_buf);
                s.clear();
                (s, true)
            } else {
                let mut p = self.buf_pool.checkout(self.conn_buf_cap);
                p.clear();
                self.sync_pool_metrics(metrics);
                (p, false)
            };
            let recv_cap = out.max_cap().min(MAX_UDP_DATAGRAM_BYTES);
            let res = self.recv_single_udp_datagram(idx, &mut out, recv_cap, clock, metrics);
            match res {
                Ok(true) => return Ok(Some((out, from_shared))),
                Ok(false) => {
                    self.restore_shared_read_buf(out, from_shared, metrics);
                }
                Err(err) => {
                    self.restore_shared_read_buf(out, from_shared, metrics);
                    return Err(err);
                }
            }
        }

        if self.hot[idx].flag(FLAG_HAS_ERR) {
            let err = self
                .take_socket_or_saved_error(idx)
                .unwrap_or_else(|| io::Error::other("UDP 接收错误"));
            return Err(MidgeError::Io(err));
        }
        Ok(None)
    }

    #[cfg(target_os = "linux")]
    fn recv_single_udp_datagram(
        &mut self,
        idx: usize,
        out: &mut ReusableBuf,
        recv_cap: usize,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> Result<bool> {
        use std::os::fd::AsRawFd;

        let fd = match self.cold[idx].socket {
            Some(SocketKind::Udp(ref sock)) => sock.as_raw_fd(),
            _ => return Err(MidgeError::InvalidHandle),
        };
        let dst = out.spare_slice_mut(recv_cap);
        loop {
            // SAFETY: `fd` 为有效非阻塞 UDP fd，`dst` 指向可写内存且长度 <= `recv_cap`。
            // 使用 `MSG_TRUNC` 确保任何超过接收切片的异常数据报都返回真实长度而非静默截断。
            let rc = unsafe {
                libc::recv(
                    fd,
                    dst.as_mut_ptr().cast::<libc::c_void>(),
                    dst.len(),
                    libc::MSG_DONTWAIT | libc::MSG_TRUNC,
                )
            };
            if rc >= 0 {
                let real_len = rc as usize;
                if real_len > dst.len() {
                    return Err(MidgeError::BufOverflow {
                        max_cap: dst.len(),
                        attempted: real_len,
                    });
                }
                if real_len > self.conn_buf_cap {
                    return Err(MidgeError::BufOverflow {
                        max_cap: self.conn_buf_cap,
                        attempted: real_len,
                    });
                }
                out.advance_written(real_len);
                let prev_rx_progress_ns = self.cold[idx].last_rx_progress_ns;
                let rx_now_ns = clock.now_ns();
                if real_len > 0 {
                    self.cold[idx].last_rx_progress_ns = rx_now_ns;
                }
                if self.hot[idx].last_wire_recv_ns == 0
                    || self.hot[idx].last_wire_recv_ns < self.cold[idx].last_wire_send_ns
                    || prev_rx_progress_ns >= self.hot[idx].last_wire_recv_ns
                {
                    self.hot[idx].last_wire_recv_ns = rx_now_ns;
                }
                metrics
                    .rx_bytes_total
                    .set(metrics.rx_bytes_total.get().wrapping_add(real_len as u64));
                return Ok(true);
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::WouldBlock {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Ok(false);
                } else if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                } else {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Err(MidgeError::Io(err));
                }
            }
        }
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    fn recv_single_udp_datagram(
        &mut self,
        idx: usize,
        out: &mut ReusableBuf,
        recv_cap: usize,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> Result<bool> {
        use std::os::fd::AsRawFd;

        let fd = match self.cold[idx].socket {
            Some(SocketKind::Udp(ref sock)) => sock.as_raw_fd(),
            _ => return Err(MidgeError::InvalidHandle),
        };
        let dst = out.spare_slice_mut(recv_cap);
        let mut iov = libc::iovec {
            iov_base: dst.as_mut_ptr().cast::<libc::c_void>(),
            iov_len: dst.len(),
        };
        loop {
            // SAFETY: `msghdr` 为纯 C POD 结构，全零初始化后设置有效 `iov`，
            // 通过 `recvmsg` 读取内核返回的 `msg_flags & MSG_TRUNC` 在 macOS/BSD 同样杜绝静默截断，
            // 同时允许合法 0 字节 UDP 数据报正常交付。
            let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
            msg.msg_iov = &mut iov;
            msg.msg_iovlen = 1;
            let rc = unsafe { libc::recvmsg(fd, &mut msg, libc::MSG_DONTWAIT) };
            if rc >= 0 {
                let n = rc as usize;
                if (msg.msg_flags & libc::MSG_TRUNC) != 0 {
                    return Err(MidgeError::BufOverflow {
                        max_cap: recv_cap.min(self.conn_buf_cap),
                        attempted: recv_cap.saturating_add(1),
                    });
                }
                if n > self.conn_buf_cap {
                    return Err(MidgeError::BufOverflow {
                        max_cap: self.conn_buf_cap,
                        attempted: n,
                    });
                }
                out.advance_written(n);
                let prev_rx_progress_ns = self.cold[idx].last_rx_progress_ns;
                let rx_now_ns = clock.now_ns();
                if n > 0 {
                    self.cold[idx].last_rx_progress_ns = rx_now_ns;
                }
                if self.hot[idx].last_wire_recv_ns == 0
                    || self.hot[idx].last_wire_recv_ns < self.cold[idx].last_wire_send_ns
                    || prev_rx_progress_ns >= self.hot[idx].last_wire_recv_ns
                {
                    self.hot[idx].last_wire_recv_ns = rx_now_ns;
                }
                metrics
                    .rx_bytes_total
                    .set(metrics.rx_bytes_total.get().wrapping_add(n as u64));
                return Ok(true);
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::WouldBlock {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Ok(false);
                } else if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                } else {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Err(MidgeError::Io(err));
                }
            }
        }
    }

    #[cfg(not(unix))]
    fn recv_single_udp_datagram(
        &mut self,
        idx: usize,
        out: &mut ReusableBuf,
        recv_cap: usize,
        clock: &Clock,
        metrics: &LocalMetrics,
    ) -> Result<bool> {
        let dst = out.spare_slice_mut(recv_cap);
        loop {
            let recv_res = match self.cold[idx].socket {
                Some(SocketKind::Udp(ref mut sock)) => sock.recv(dst),
                _ => return Err(MidgeError::InvalidHandle),
            };
            match recv_res {
                Ok(n) => {
                    if n > self.conn_buf_cap {
                        return Err(MidgeError::BufOverflow {
                            max_cap: self.conn_buf_cap,
                            attempted: n,
                        });
                    }
                    out.advance_written(n);
                    let prev_rx_progress_ns = self.cold[idx].last_rx_progress_ns;
                    let rx_now_ns = clock.now_ns();
                    if n > 0 {
                        self.cold[idx].last_rx_progress_ns = rx_now_ns;
                    }
                    if self.hot[idx].last_wire_recv_ns == 0
                        || self.hot[idx].last_wire_recv_ns < self.cold[idx].last_wire_send_ns
                        || prev_rx_progress_ns >= self.hot[idx].last_wire_recv_ns
                    {
                        self.hot[idx].last_wire_recv_ns = rx_now_ns;
                    }
                    metrics
                        .rx_bytes_total
                        .set(metrics.rx_bytes_total.get().wrapping_add(n as u64));
                    return Ok(true);
                }
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Ok(false);
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.hot[idx].set_flag(FLAG_READABLE, false);
                    return Err(MidgeError::Io(err));
                }
            }
        }
    }

    /// 归还 UDP 接收用的共享热缓冲或重入降级借出的池块。
    #[inline]
    pub(crate) fn restore_shared_read_buf(
        &mut self,
        mut buf: ReusableBuf,
        from_shared: bool,
        metrics: &LocalMetrics,
    ) {
        buf.clear();
        if from_shared {
            self.shared_read_buf = buf;
            self.shared_read_in_use = false;
        } else {
            self.buf_pool.checkin(buf);
            self.sync_pool_metrics(metrics);
        }
    }

    /// 单次借用合并“检查读事件就绪 / 未就绪且未超时则登记读等待者”，消除热路径二次 `RefCell` 借用。
    /// 返回 `Ok(None)` 表示已就绪；`Ok(Some(0))` 表示未就绪且未登记；`Ok(Some(token))` 表示已登记并返回唯一代号。
    #[inline]
    pub(crate) fn poll_read_ready_or_register(
        &mut self,
        id: RawConnId,
        waker: &Waker,
        register_if_pending: bool,
    ) -> Result<Option<u32>> {
        let idx = id.index as usize;
        let Some(h) = self.hot.get_mut(idx) else {
            return Ok(None);
        };
        if h.generation != id.generation || h.state != ConnState::Open {
            return Ok(None);
        }
        if h.flag(FLAG_READABLE) || h.flag(FLAG_PEER_CLOSED) || h.flag(FLAG_HAS_ERR) {
            return Ok(None);
        }
        if !register_if_pending {
            return Ok(Some(0));
        }
        let next_tok = self.cold[idx].read_waiter_seq.wrapping_add(1).max(1);
        self.cold[idx].read_waiter_seq = next_tok;
        self.cold[idx].read_waiter_token = next_tok;
        if let Some(task_id) = extract_native_task_id(waker) {
            h.read_waker_task = task_id;
            if h.flag(FLAG_READ_EXT_WAKER) {
                h.set_flag(FLAG_READ_EXT_WAKER, false);
                self.cold[idx].read_ext_waker = None;
            }
        } else {
            h.read_waker_task = NO_TASK;
            h.set_flag(FLAG_READ_EXT_WAKER, true);
            self.cold[idx].read_ext_waker = Some(waker.clone());
        }
        Ok(Some(next_tok))
    }

    #[inline]
    fn register_write_waker_idx(&mut self, idx: usize, waker: &Waker) -> u32 {
        let next_tok = self.cold[idx].write_waiter_seq.wrapping_add(1).max(1);
        self.cold[idx].write_waiter_seq = next_tok;
        self.cold[idx].write_waiter_token = next_tok;
        let h = &mut self.hot[idx];
        if let Some(task_id) = extract_native_task_id(waker) {
            h.write_waker_task = task_id;
            if h.flag(FLAG_WRITE_EXT_WAKER) {
                h.set_flag(FLAG_WRITE_EXT_WAKER, false);
                self.cold[idx].write_ext_waker = None;
            }
        } else {
            h.write_waker_task = NO_TASK;
            h.set_flag(FLAG_WRITE_EXT_WAKER, true);
            self.cold[idx].write_ext_waker = Some(waker.clone());
        }
        next_tok
    }

    /// 获取最近一次实际写入内核的 wire 级时间戳（纳秒）。
    #[inline]
    pub(crate) fn last_wire_send_ns(&self, id: RawConnId) -> u64 {
        let idx = id.index as usize;
        if self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation)
        {
            self.cold[idx].last_wire_send_ns
        } else {
            0
        }
    }

    /// 获取最近一次内核报告数据到达的 wire 级时间戳（纳秒）。
    #[inline]
    pub(crate) fn last_wire_recv_ns(&self, id: RawConnId) -> u64 {
        let idx = id.index as usize;
        self.hot
            .get(idx)
            .filter(|h| h.generation == id.generation)
            .map_or(0, |h| h.last_wire_recv_ns)
    }

    /// 检查该连接是否仍有待刷入内核的写缓冲字节。
    #[inline]
    pub(crate) fn has_pending_write(&self, id: RawConnId) -> bool {
        let idx = id.index as usize;
        if self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation)
        {
            self.cold[idx]
                .write_buf
                .as_ref()
                .is_some_and(|b| !b.is_empty())
        } else {
            false
        }
    }

    /// 返回该连接当前剩余可写入的写缓冲字节数（无溢出缓冲时等于 `conn_buf_cap`）。
    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn write_buf_free_bytes(&self, id: RawConnId) -> usize {
        let idx = id.index as usize;
        if self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation)
        {
            match &self.cold[idx].write_buf {
                Some(b) => b.remaining(),
                None => self.conn_buf_cap,
            }
        } else {
            0
        }
    }

    /// 获取最近一次从内核实际读出正数字节（`Ok(n > 0)`）的时刻（纳秒），供 duplex 读活跃判定。
    #[inline]
    pub(crate) fn last_rx_progress_ns(&self, id: RawConnId) -> u64 {
        let idx = id.index as usize;
        if self
            .hot
            .get(idx)
            .is_some_and(|h| h.generation == id.generation)
        {
            self.cold[idx].last_rx_progress_ns
        } else {
            0
        }
    }

    /// 单次借用直接计算最近一次有效 wire 级往返耗时（仅当 `recv >= send > 0` 时返回 `Some`）。
    #[inline]
    pub(crate) fn last_wire_rtt_ns(&self, id: RawConnId) -> Option<u64> {
        let idx = id.index as usize;
        let h = self.hot.get(idx)?;
        if h.generation != id.generation {
            return None;
        }
        let send_ns = self.cold[idx].last_wire_send_ns;
        let recv_ns = h.last_wire_recv_ns;
        if send_ns > 0 && recv_ns >= send_ns {
            Some(recv_ns - send_ns)
        } else {
            None
        }
    }

    /// 将本轮所有标脏（背压或批处理排队）连接统一冲刷到内核，刷空立即归还 `BufPool`；
    /// 外部自定义 `Waker` 写入 `ext_wakers` 由调用方在释放 `RefCell` 借用后再唤醒。
    pub(crate) fn flush_dirty(
        &mut self,
        clock: &Clock,
        metrics: &LocalMetrics,
        ext_wakers: &mut Vec<Waker>,
    ) {
        if self.dirty_conns.is_empty() {
            return;
        }
        let now_ns = clock.now_ns();
        let mut idx_pos = 0usize;
        while idx_pos < self.dirty_conns.len() {
            let raw_idx = self.dirty_conns[idx_pos];
            idx_pos += 1;
            let idx = raw_idx as usize;
            if idx >= self.hot.len() {
                continue;
            }
            self.hot[idx].set_flag(FLAG_DIRTY, false);
            if self.hot[idx].state != ConnState::Open || !self.hot[idx].flag(FLAG_HAS_WRITE_BUF) {
                continue;
            }
            if let Some(w) = self.flush_slot(idx, now_ns, metrics) {
                ext_wakers.push(w);
            }
        }
        self.dirty_conns.clear();
    }

    /// 执行一次底层 `epoll` / `kqueue` 多路复用等待（单遍事件直派：事件主循环读写 32B `ConnHot`，
    /// 并在就绪唤醒时按需清零 `ConnCold` 等待令牌并取走外部 `Waker`）。
    ///
    /// 返回 `(就绪事件数, 内核睡眠等待纳秒数, poll 返回或事件分发结束时刻纳秒)`：
    /// 无事件时第三项为 `poll` 返回时刻，有事件时为事件分发结束时刻；任何外部自定义 `Waker`
    /// 写入 `ext_wakers`，由调用方在退出 `reactor.borrow_mut()` 作用域后安全唤醒。
    pub(crate) fn poll_io(
        &mut self,
        timeout: Option<Duration>,
        clock: &Clock,
        ext_wakers: &mut Vec<Waker>,
    ) -> Result<(usize, u64, u64)> {
        let before_poll_ns = clock.now_ns();
        let interrupted = match self.poll.poll(&mut self.events, timeout) {
            Ok(()) => false,
            Err(ref err) if err.kind() == io::ErrorKind::Interrupted => true,
            Err(err) => return Err(MidgeError::Io(err)),
        };
        let recv_ts_ns = clock.now_ns();
        let wait_ns = recv_ts_ns.saturating_sub(before_poll_ns);
        if interrupted || self.events.is_empty() {
            return Ok((0, wait_ns, recv_ts_ns));
        }

        let events = &self.events;
        let hot = &mut self.hot;
        let cold = &mut self.cold;
        let dirty_conns = &mut self.dirty_conns;
        #[cfg(unix)]
        let signal_rx = &mut self.signal_rx;

        // 整批就绪事件共用 1 次 TLS + READY_INBOX 借用，消除逐 socket 唤醒的重复 TLS 查找。
        let ready_events = with_local_wake_batch(|exec_slot, exec_epoch, ready_q| {
            let mut count = 0usize;
            for ev in events.iter() {
                let tok = ev.token();
                if tok == WAKE_TOKEN {
                    continue;
                }
                #[cfg(unix)]
                if tok == SIGNAL_TOKEN {
                    if let Some(rx) = signal_rx.as_mut() {
                        let mut drain_buf = [0u8; 64];
                        while rx.read(&mut drain_buf).is_ok_and(|n| n > 0) {}
                    }
                    continue;
                }

                let raw_idx = tok.0 as u32;
                let idx = raw_idx as usize;
                if idx >= hot.len() || hot[idx].state == ConnState::Free {
                    continue;
                }
                count += 1;

                // 修复 EV_ERROR 丢可读尾包：先标错并唤醒，绝不提前 continue，允许下方可读标记照常生效。
                if ev.is_error() {
                    hot[idx].set_flag(FLAG_HAS_ERR, true);
                    wake_reader_batched(hot, cold, idx, exec_slot, exec_epoch, ready_q, ext_wakers);
                    wake_writer_batched(hot, cold, idx, exec_slot, exec_epoch, ready_q, ext_wakers);
                }

                if ev.is_writable() {
                    hot[idx].set_flag(FLAG_WRITABLE, true);
                    if hot[idx].state == ConnState::Open && hot[idx].flag(FLAG_HAS_WRITE_BUF) {
                        mark_dirty_split(hot, dirty_conns, raw_idx);
                    }
                    // Connecting 与 Open（TLS/背压异步写）态均及时唤醒写等待者。
                    wake_writer_batched(hot, cold, idx, exec_slot, exec_epoch, ready_q, ext_wakers);
                }

                if ev.is_readable() || ev.is_read_closed() {
                    hot[idx].set_flag(FLAG_READABLE, true);
                    hot[idx].last_wire_recv_ns = recv_ts_ns;
                    if hot[idx].state == ConnState::Open {
                        wake_reader_batched(
                            hot, cold, idx, exec_slot, exec_epoch, ready_q, ext_wakers,
                        );
                    }
                }
            }
            count
        });

        // 事件分发完成后取精确结束时刻，确保事件分发耗时计入忙碌时间且不推迟下一次定时唤醒。
        let dispatch_end_ns = clock.now_ns();
        Ok((ready_events, wait_ns, dispatch_end_ns))
    }

    #[inline]
    fn wake_writer_idx(&mut self, idx: usize) -> Option<Waker> {
        wake_writer_take_ext(&mut self.hot, &mut self.cold, idx)
    }

    fn take_socket_or_saved_error(&mut self, idx: usize) -> Option<io::Error> {
        if let Some(err) = self.cold[idx].last_error.take() {
            return Some(err);
        }
        match self.cold[idx].socket {
            Some(SocketKind::Tcp(ref stream)) => stream.take_error().ok().flatten(),
            Some(SocketKind::Udp(ref sock)) => sock.take_error().ok().flatten(),
            None => None,
        }
    }

    fn alloc_slot(&mut self, proto: ConnProto, state: ConnState) -> RawConnId {
        if let Some(idx) = self.free_list.pop() {
            let h = &mut self.hot[idx as usize];
            h.generation = h.generation.wrapping_add(1).max(1);
            h.state = state;
            h.proto = proto;
            h.flags = 0;
            h.read_waker_task = NO_TASK;
            h.write_waker_task = NO_TASK;
            h.last_wire_recv_ns = 0;

            let c = &mut self.cold[idx as usize];
            c.skip_remaining = 0;
            c.last_wire_send_ns = 0;
            c.last_rx_progress_ns = 0;
            c.last_error = None;
            c.read_ext_waker = None;
            c.write_ext_waker = None;
            c.read_locked = false;
            c.read_waiter_seq = 0;
            c.write_waiter_seq = 0;
            c.read_waiter_token = 0;
            c.write_waiter_token = 0;
            RawConnId {
                index: idx,
                generation: h.generation,
            }
        } else {
            let idx = self.hot.len() as u32;
            self.hot.push(ConnHot {
                read_waker_task: NO_TASK,
                write_waker_task: NO_TASK,
                last_wire_recv_ns: 0,
                generation: 1,
                state,
                proto,
                flags: 0,
                _pad: 0,
            });
            // 空闲连接默认 0 字节缓冲（read_buf = None, write_buf = None）。
            self.cold.push(ConnCold {
                socket: None,
                read_buf: None,
                write_buf: None,
                skip_remaining: 0,
                last_wire_send_ns: 0,
                last_rx_progress_ns: 0,
                last_error: None,
                read_ext_waker: None,
                write_ext_waker: None,
                read_locked: false,
                read_waiter_seq: 0,
                write_waiter_seq: 0,
                read_waiter_token: 0,
                write_waiter_token: 0,
            });
            RawConnId {
                index: idx,
                generation: 1,
            }
        }
    }

    fn release_slot_only(&mut self, id: RawConnId) {
        let idx = id.index as usize;
        if idx < self.hot.len() && self.hot[idx].generation == id.generation {
            self.hot[idx].state = ConnState::Free;
            self.hot[idx].generation = self.hot[idx].generation.wrapping_add(1).max(1);
            self.cold[idx].socket = None;
            self.free_list.push(id.index);
        }
    }

    fn validate_open_slot(&self, id: RawConnId, expected: ConnProto) -> Result<usize> {
        let idx = id.index as usize;
        let Some(h) = self.hot.get(idx) else {
            return Err(MidgeError::InvalidHandle);
        };
        if h.generation != id.generation || h.state != ConnState::Open || h.proto != expected {
            return Err(MidgeError::InvalidHandle);
        }
        if h.flag(FLAG_HAS_ERR) {
            return Err(MidgeError::Closed);
        }
        Ok(idx)
    }

    #[inline]
    fn mark_dirty(&mut self, idx: u32) {
        let h = &mut self.hot[idx as usize];
        if !h.flag(FLAG_DIRTY) {
            h.set_flag(FLAG_DIRTY, true);
            self.dirty_conns.push(idx);
        }
    }

    fn flush_slot(&mut self, idx: usize, now_ns: u64, metrics: &LocalMetrics) -> Option<Waker> {
        self.flush_slot_capped(idx, usize::MAX, now_ns, metrics).0
    }

    fn flush_slot_capped(
        &mut self,
        idx: usize,
        max_bytes: usize,
        now_ns: u64,
        metrics: &LocalMetrics,
    ) -> (Option<Waker>, usize) {
        let proto = self.hot[idx].proto;
        match proto {
            ConnProto::Tcp => {
                let Some(mut wb) = self.cold[idx].write_buf.take() else {
                    self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
                    return (None, 0);
                };
                let mut flushed = 0usize;
                while !wb.is_empty() {
                    let budget_rem = max_bytes.saturating_sub(flushed);
                    if budget_rem == 0 {
                        break;
                    }
                    let slice = &wb.as_slice()[..wb.len().min(budget_rem)];
                    let write_res = match self.cold[idx].socket {
                        Some(SocketKind::Tcp(ref mut stream)) => stream.write(slice),
                        _ => break,
                    };
                    match write_res {
                        Ok(0) => {
                            self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                            self.cold[idx].last_error = Some(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "TCP flush 返回 0 字节",
                            ));
                            break;
                        }
                        Ok(n) => {
                            wb.consume(n);
                            flushed = flushed.saturating_add(n);
                            self.cold[idx].last_wire_send_ns = now_ns;
                            metrics
                                .tx_bytes_total
                                .set(metrics.tx_bytes_total.get().wrapping_add(n as u64));
                        }
                        Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                            self.hot[idx].set_flag(FLAG_WRITABLE, false);
                            break;
                        }
                        Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                            self.cold[idx].last_error = Some(err);
                            break;
                        }
                    }
                }
                let ext = if wb.is_empty() {
                    self.buf_pool.checkin(wb);
                    self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
                    self.wake_writer_idx(idx)
                } else {
                    self.cold[idx].write_buf = Some(wb);
                    None
                };
                self.sync_pool_metrics(metrics);
                (ext, flushed)
            }
            ConnProto::Udp => (self.flush_udp_slot(idx, now_ns, metrics), 0),
        }
    }

    #[cfg(target_os = "linux")]
    fn flush_udp_slot(&mut self, idx: usize, now_ns: u64, metrics: &LocalMetrics) -> Option<Waker> {
        use std::os::fd::AsRawFd;

        const MAX_BATCH: usize = 32;
        let Some(mut wb) = self.cold[idx].write_buf.take() else {
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
            return None;
        };
        let fd = match self.cold[idx].socket {
            Some(SocketKind::Udp(ref sock)) => sock.as_raw_fd(),
            _ => {
                self.buf_pool.checkin(wb);
                self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
                self.sync_pool_metrics(metrics);
                return None;
            }
        };

        while wb.len() >= 4 {
            let raw = wb.as_slice();
            let mut iovecs: [libc::iovec; MAX_BATCH] = [libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            }; MAX_BATCH];
            // SAFETY: `mmsghdr` 为纯 C POD 结构，全零初始化合法。
            let mut msgs: [libc::mmsghdr; MAX_BATCH] = unsafe { std::mem::zeroed() };
            let mut frame_ends = [0usize; MAX_BATCH];

            let mut offset = 0usize;
            let mut batch_len = 0usize;
            while batch_len < MAX_BATCH && raw.len().saturating_sub(offset) >= 4 {
                let pkt_len = u32::from_be_bytes([
                    raw[offset],
                    raw[offset + 1],
                    raw[offset + 2],
                    raw[offset + 3],
                ]) as usize;
                let frame_end = offset.saturating_add(4).saturating_add(pkt_len);
                if frame_end > raw.len() {
                    wb.clear();
                    break;
                }
                iovecs[batch_len] = libc::iovec {
                    iov_base: raw[offset + 4..frame_end].as_ptr() as *mut libc::c_void,
                    iov_len: pkt_len,
                };
                frame_ends[batch_len] = frame_end;
                offset = frame_end;
                batch_len += 1;
            }
            if batch_len == 0 {
                break;
            }
            for i in 0..batch_len {
                msgs[i].msg_hdr.msg_iov = &mut iovecs[i];
                msgs[i].msg_hdr.msg_iovlen = 1 as _;
            }

            // SAFETY: `fd` 合法且 `iovecs` 指向 `raw` 有效切片，在调用期间保持有效不可变。
            let sent = unsafe {
                libc::sendmmsg(
                    fd,
                    msgs.as_mut_ptr(),
                    batch_len as libc::c_uint,
                    libc::MSG_DONTWAIT,
                )
            };
            if sent > 0 {
                let sent_n = sent as usize;
                let mut total_bytes = 0u64;
                for m in &msgs[..sent_n] {
                    total_bytes = total_bytes.saturating_add(u64::from(m.msg_len));
                }
                let consumed = frame_ends[sent_n - 1];
                wb.consume(consumed);
                self.cold[idx].last_wire_send_ns = now_ns;
                metrics
                    .tx_bytes_total
                    .set(metrics.tx_bytes_total.get().wrapping_add(total_bytes));
                // 短返回不提前清 FLAG_WRITABLE，继续下一轮直到明确收到 EAGAIN/WouldBlock。
            } else if sent == 0 {
                break;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::WouldBlock {
                    self.hot[idx].set_flag(FLAG_WRITABLE, false);
                    break;
                } else if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                } else {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.cold[idx].last_error = Some(err);
                    break;
                }
            }
        }

        let ext = if wb.is_empty() {
            self.buf_pool.checkin(wb);
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
            self.wake_writer_idx(idx)
        } else {
            self.cold[idx].write_buf = Some(wb);
            None
        };
        self.sync_pool_metrics(metrics);
        ext
    }

    #[cfg(not(target_os = "linux"))]
    fn flush_udp_slot(&mut self, idx: usize, now_ns: u64, metrics: &LocalMetrics) -> Option<Waker> {
        let Some(mut wb) = self.cold[idx].write_buf.take() else {
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
            return None;
        };
        while wb.len() >= 4 {
            let raw = wb.as_slice();
            let pkt_len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
            if raw.len() < 4 + pkt_len {
                wb.clear();
                break;
            }
            let send_res = match self.cold[idx].socket {
                Some(SocketKind::Udp(ref mut sock)) => sock.send(&raw[4..4 + pkt_len]),
                _ => break,
            };
            match send_res {
                Ok(n) => {
                    wb.consume(4 + pkt_len);
                    self.cold[idx].last_wire_send_ns = now_ns;
                    metrics
                        .tx_bytes_total
                        .set(metrics.tx_bytes_total.get().wrapping_add(n as u64));
                }
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.hot[idx].set_flag(FLAG_WRITABLE, false);
                    break;
                }
                Err(ref err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.hot[idx].set_flag(FLAG_HAS_ERR, true);
                    self.cold[idx].last_error = Some(err);
                    break;
                }
            }
        }
        let ext = if wb.is_empty() {
            self.buf_pool.checkin(wb);
            self.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, false);
            self.wake_writer_idx(idx)
        } else {
            self.cold[idx].write_buf = Some(wb);
            None
        };
        self.sync_pool_metrics(metrics);
        ext
    }
}

#[inline]
fn wake_reader_batched(
    hot: &mut [ConnHot],
    cold: &mut [ConnCold],
    idx: usize,
    exec_slot: u8,
    exec_epoch: u16,
    ready_q: &mut LocalReadyQueue,
    ext_wakers: &mut Vec<Waker>,
) {
    let rw = std::mem::replace(&mut hot[idx].read_waker_task, NO_TASK);
    cold[idx].read_waiter_token = 0;
    if rw != NO_TASK {
        ready_q.wake_id(exec_slot, exec_epoch, rw);
    }
    if hot[idx].flag(FLAG_READ_EXT_WAKER) {
        hot[idx].set_flag(FLAG_READ_EXT_WAKER, false);
        if let Some(w) = cold[idx].read_ext_waker.take() {
            ext_wakers.push(w);
        }
    }
}

#[inline]
fn wake_writer_batched(
    hot: &mut [ConnHot],
    cold: &mut [ConnCold],
    idx: usize,
    exec_slot: u8,
    exec_epoch: u16,
    ready_q: &mut LocalReadyQueue,
    ext_wakers: &mut Vec<Waker>,
) {
    let ww = std::mem::replace(&mut hot[idx].write_waker_task, NO_TASK);
    cold[idx].write_waiter_token = 0;
    if ww != NO_TASK {
        ready_q.wake_id(exec_slot, exec_epoch, ww);
    }
    if hot[idx].flag(FLAG_WRITE_EXT_WAKER) {
        hot[idx].set_flag(FLAG_WRITE_EXT_WAKER, false);
        if let Some(w) = cold[idx].write_ext_waker.take() {
            ext_wakers.push(w);
        }
    }
}

#[inline]
fn wake_writer_take_ext(hot: &mut [ConnHot], cold: &mut [ConnCold], idx: usize) -> Option<Waker> {
    let ww = std::mem::replace(&mut hot[idx].write_waker_task, NO_TASK);
    cold[idx].write_waiter_token = 0;
    if ww != NO_TASK {
        wake_task(ww);
    }
    if hot[idx].flag(FLAG_WRITE_EXT_WAKER) {
        hot[idx].set_flag(FLAG_WRITE_EXT_WAKER, false);
        cold[idx].write_ext_waker.take()
    } else {
        None
    }
}

#[inline]
fn mark_dirty_split(hot: &mut [ConnHot], dirty_conns: &mut Vec<u32>, idx: u32) {
    let h = &mut hot[idx as usize];
    if !h.flag(FLAG_DIRTY) {
        h.set_flag(FLAG_DIRTY, true);
        dirty_conns.push(idx);
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Wake, Waker};

    use super::*;
    use crate::metrics::MetricRegistry;

    struct CountWaker(AtomicUsize);
    impl Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn conn_hot_is_exact_half_cache_line() {
        assert_eq!(std::mem::size_of::<ConnHot>(), 32);
        assert_eq!(std::mem::align_of::<ConnHot>(), 32);
    }

    #[test]
    fn expired_write_waiter_never_clobbers_newer_waiter_registration() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let mut reactor = MioReactor::with_capacity(8, 4096).unwrap();
        let clock = Clock::new();
        let metrics = LocalMetrics::new(MetricRegistry::new(&[], &[]));

        listener.set_nonblocking(true).unwrap();
        let id = reactor.connect_tcp(addr, &metrics).unwrap();
        let mut ext_wakers = Vec::new();
        let accept_deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut server_stream = None;
        let mut connected = false;
        while std::time::Instant::now() < accept_deadline && (!connected || server_stream.is_none())
        {
            if server_stream.is_none() {
                match listener.accept() {
                    Ok((s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = s.set_write_timeout(Some(Duration::from_secs(5)));
                        server_stream = Some(s);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("测试监听套接字 accept 失败: {e}"),
                }
            }
            if !connected {
                let _ = reactor.poll_io(Some(Duration::from_millis(5)), &clock, &mut ext_wakers);
                if matches!(
                    reactor.poll_tcp_connect(id, Waker::noop(), &metrics),
                    (TaskPoll::Ready(Ok(())), _)
                ) {
                    connected = true;
                }
            } else if server_stream.is_none() {
                #[allow(clippy::disallowed_methods)]
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        assert!(connected, "测试非阻塞 TCP 建连超时");
        let _server_stream = server_stream.expect("测试监听套接字 accept 超时");

        // 构造背压态：向写缓冲放入未刷出字节并清空 FLAG_WRITABLE，模拟内核发送窗口满。
        let idx = id.index as usize;
        let mut wb = ReusableBuf::with_capacity(4096);
        wb.try_extend_from_slice(&[0x5Au8; 1024]).unwrap();
        reactor.cold[idx].write_buf = Some(wb);
        reactor.hot[idx].set_flag(FLAG_HAS_WRITE_BUF, true);
        reactor.hot[idx].set_flag(FLAG_WRITABLE, false);

        let waker_a_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
        let waker_b_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
        let waker_a = Waker::from(Arc::clone(&waker_a_cnt));
        let waker_b = Waker::from(Arc::clone(&waker_b_cnt));

        // 等待者 A 先登记，随后同一连接新等待者 B 登记（单任务模型下允许共享等待槽）；
        // 旧等待者 A 超时重 poll（register_waker = None）并按旧 token 注销：绝不得覆盖或清空 B！
        let (poll_a1, tok_a, _) =
            reactor.poll_tcp_writable(id, 0, Some(&waker_a), clock.now_ns(), &metrics);
        assert!(matches!(poll_a1, TaskPoll::Pending));
        assert_ne!(tok_a, 0);

        let (poll_b1, tok_b, _) =
            reactor.poll_tcp_writable(id, 0, Some(&waker_b), clock.now_ns(), &metrics);
        assert!(matches!(poll_b1, TaskPoll::Pending));
        assert!(tok_b > tok_a);
        assert_eq!(reactor.cold[idx].write_waiter_token, tok_b);

        let (poll_a2, tok_a2, _) = reactor.poll_tcp_writable(id, 0, None, clock.now_ns(), &metrics);
        assert!(matches!(poll_a2, TaskPoll::Pending));
        assert_eq!(tok_a2, 0);
        reactor.clear_write_waker(id, tok_a);
        assert_eq!(reactor.cold[idx].write_waiter_token, tok_b);

        // 连接恢复可写后，reactor 的 flush_slot 仍准确唤醒等待者 B，而不会错误唤醒已超时的 A。
        reactor.hot[idx].set_flag(FLAG_WRITABLE, true);
        if let Some(w) = reactor.flush_slot(idx, clock.now_ns(), &metrics) {
            w.wake();
        }
        assert_eq!(waker_a_cnt.0.load(Ordering::SeqCst), 0);
        assert_eq!(waker_b_cnt.0.load(Ordering::SeqCst), 1);

        // 读等待者同样按代号隔离：旧等待者 A 注销绝不得误清 B。
        reactor.hot[idx].set_flag(FLAG_READABLE, false);
        let r_a_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
        let r_b_cnt = Arc::new(CountWaker(AtomicUsize::new(0)));
        let r_waker_a = Waker::from(Arc::clone(&r_a_cnt));
        let r_waker_b = Waker::from(Arc::clone(&r_b_cnt));
        let tok_ra = reactor
            .poll_read_ready_or_register(id, &r_waker_a, true)
            .unwrap()
            .expect("A 必须成功登记读等待");
        let tok_rb = reactor
            .poll_read_ready_or_register(id, &r_waker_b, true)
            .unwrap()
            .expect("B 必须成功登记读等待");
        assert!(tok_rb > tok_ra);
        reactor.clear_read_waker(id, tok_ra);
        assert_eq!(reactor.cold[idx].read_waiter_token, tok_rb);
        reactor.clear_read_waker(id, tok_rb);
        assert_eq!(reactor.cold[idx].read_waiter_token, 0);

        let _ = reactor.close(id, &metrics);
    }

    #[test]
    fn tcp_prepare_read_avoids_1byte_syscall_and_drains_skip_before_err() {
        use std::io::Write;
        use std::net::TcpListener;
        use std::sync::atomic::AtomicBool;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let s2_ready = Arc::new(AtomicBool::new(false));
        let s2_ready_srv = Arc::clone(&s2_ready);
        let srv = std::thread::spawn(move || {
            let accept_bounded = |l: &TcpListener| -> Option<std::net::TcpStream> {
                let _ = l.set_nonblocking(true);
                let start = std::time::Instant::now();
                loop {
                    match l.accept() {
                        Ok((stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                            let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                            return Some(stream);
                        }
                        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                            if start.elapsed() >= Duration::from_secs(3) {
                                return None;
                            }
                            std::thread::yield_now();
                        }
                        Err(_) => return None,
                    }
                }
            };
            // 连接 1：写入 64 KiB 完整载荷验证 skip_bytes_budget == 1 时不会退化为逐字节读。
            let Some(mut s1) = accept_bounded(&listener) else {
                return;
            };
            let payload = vec![0x5Au8; 64 * 1024];
            s1.write_all(&payload).unwrap();
            s1.flush().unwrap();
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(50));

            // 连接 2：写入 80 KiB（远小于各平台默认 SO_RCVBUF，确保整段已全部抵达接收队列）+ 尾部业务帧 "TAIL_OK"。
            let Some(mut s2) = accept_bounded(&listener) else {
                return;
            };
            let big = vec![0x33u8; 80 * 1024];
            s2.write_all(&big).unwrap();
            s2.write_all(b"TAIL_OK").unwrap();
            s2.flush().unwrap();
            s2_ready_srv.store(true, Ordering::Release);
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(80));
        });

        let clock = Clock::new();
        let reg = MetricRegistry::new(&[], &[]);
        let metrics = LocalMetrics::new(reg);
        let mut reactor = MioReactor::with_capacity(8, 512 * 1024).unwrap();
        let mut ext_wakers = Vec::new();

        // 场景 1（R15 P1-1）：残余 1 字节 skip_bytes_budget 下续读 64 KiB 半包必须一次成块读入（远大于 1 字节）。
        let id1 = reactor.connect_tcp(addr, &metrics).unwrap();
        for _ in 0..40 {
            let _ = reactor.poll_io(Some(Duration::from_millis(5)), &clock, &mut ext_wakers);
            if matches!(
                reactor.poll_tcp_connect(id1, Waker::noop(), &metrics),
                (TaskPoll::Ready(Ok(())), _)
            ) {
                break;
            }
        }
        let idx1 = id1.index as usize;
        let mut partial = ReusableBuf::with_capacity(512 * 1024);
        partial.try_push(0xAA).unwrap();
        reactor.cold[idx1].read_buf = Some(partial);
        // 等待数据到达内核接收缓冲。
        let mut budget = 1usize;
        let mut got_big_read = false;
        for _ in 0..50 {
            reactor.hot[idx1].set_flag(FLAG_READABLE, true);
            match reactor
                .prepare_tcp_read(id1, true, &mut budget, &clock, &metrics)
                .unwrap()
            {
                TcpReadPrep::Ready { buf, from_shared } => {
                    assert!(!from_shared);
                    let len = buf.len();
                    reactor.finish_tcp_read(id1, buf, from_shared, 0, &metrics);
                    if len > 1024 {
                        got_big_read = true;
                        break;
                    }
                }
                TcpReadPrep::NeedMore => {
                    #[allow(clippy::disallowed_methods)]
                    std::thread::sleep(Duration::from_millis(2));
                }
                TcpReadPrep::Yield => panic!("场景 1 不应返回 Yield"),
            }
        }
        assert!(
            got_big_read,
            "残余 1 字节 skip 预算时，正常半包续读仍须成块拉取而非逐字节系统调用"
        );
        let _ = reactor.close(id1, &metrics);

        // 场景 2（R15 P1-2）：流式跳包遇到同时标记 FLAG_READABLE + FLAG_HAS_ERR 时，
        // 必须先在预算耗尽时返回 Yield，继续排空全部跳过字节与尾部 "TAIL_OK"，最后才透出 Io 错误。
        let id2 = reactor.connect_tcp(addr, &metrics).unwrap();
        for _ in 0..40 {
            let _ = reactor.poll_io(Some(Duration::from_millis(5)), &clock, &mut ext_wakers);
            if matches!(
                reactor.poll_tcp_connect(id2, Waker::noop(), &metrics),
                (TaskPoll::Ready(Ok(())), _)
            ) {
                break;
            }
        }
        let idx2 = id2.index as usize;
        // 等待服务端写完 80 KiB + TAIL_OK 且 loopback netisr 全部投递到本端 SO_RCVBUF。
        for _ in 0..100 {
            let _ = reactor.poll_io(Some(Duration::from_millis(2)), &clock, &mut ext_wakers);
            if s2_ready.load(Ordering::Acquire) && reactor.hot[idx2].flag(FLAG_READABLE) {
                break;
            }
        }
        #[allow(clippy::disallowed_methods)]
        std::thread::sleep(Duration::from_millis(10));
        assert!(
            reactor.hot[idx2].flag(FLAG_READABLE),
            "连接 2 必须已就绪可读"
        );
        reactor.hot[idx2].set_flag(FLAG_HAS_ERR, true);
        reactor.cold[idx2].last_error = Some(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "simultaneous-err",
        ));
        reactor.cold[idx2].skip_remaining = 80 * 1024;

        // 首轮预算 64 KiB：耗尽后仍余 16 KiB 且 FLAG_READABLE + FLAG_HAS_ERR 同时存在，必须返回 Yield 而绝不提前报错。
        let mut b1 = 64 * 1024;
        let p1 = reactor
            .prepare_tcp_read(id2, true, &mut b1, &clock, &metrics)
            .expect("首轮预算排空后仍有可读字节时不得被 FLAG_HAS_ERR 提前打断");
        assert!(
            matches!(p1, TcpReadPrep::Yield),
            "流式跳包耗完本轮预算且仍可读时必须返回 Yield"
        );
        assert_eq!(reactor.cold[idx2].skip_remaining, 16 * 1024);

        // 下一轮排完剩余 16 KiB 并立刻读出尾部业务帧 "TAIL_OK"。
        let mut tail_collected = Vec::new();
        for _ in 0..50 {
            let mut b = MAX_SKIP_BYTES_PER_POLL;
            match reactor
                .prepare_tcp_read(id2, true, &mut b, &clock, &metrics)
                .expect("尾部业务帧可读期间不得被 FLAG_HAS_ERR 提前打断")
            {
                TcpReadPrep::Ready {
                    mut buf,
                    from_shared,
                } => {
                    tail_collected.extend_from_slice(buf.as_slice());
                    buf.clear();
                    reactor.finish_tcp_read(id2, buf, from_shared, 0, &metrics);
                    if tail_collected.len() >= 7 {
                        break;
                    }
                }
                TcpReadPrep::Yield => {}
                TcpReadPrep::NeedMore => {
                    let _ =
                        reactor.poll_io(Some(Duration::from_millis(2)), &clock, &mut ext_wakers);
                }
            }
        }
        assert_eq!(tail_collected.as_slice(), b"TAIL_OK");
        // 尾部全部排空后，置 FLAG_READABLE=false 复核下一次 prepare_tcp_read 才透出保存的 Io 错误。
        reactor.hot[idx2].set_flag(FLAG_READABLE, false);
        let mut b_err = MAX_SKIP_BYTES_PER_POLL;
        let err_res = reactor.prepare_tcp_read(id2, true, &mut b_err, &clock, &metrics);
        assert!(
            matches!(err_res, Err(MidgeError::Io(_))),
            "全部可读字节排空后才应透出 FLAG_HAS_ERR"
        );
        let _ = reactor.close(id2, &metrics);
        srv.join().unwrap();

        // 回归 Round-18 P1-3 / Round-19 P1-7（无死锁确定性单测）：conn_buf_cap=512 KiB 且本轮剩余 skip_bytes_budget=96 KiB 时，
        // 先用 `peek` 确认内核接收缓冲中已确定有超过 96 KiB 的就绪字节，再调用 prepare_tcp_read：
        // 必须精确读取 96 KiB（若移除 fresh_cap 上限立即失败），且消费清空后 0 BufPool 分配。
        let l3 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr3 = l3.local_addr().unwrap();
        let srv3 = std::thread::spawn(move || {
            let _ = l3.set_nonblocking(true);
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut s3 = loop {
                match l3.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            return;
                        }
                        #[allow(clippy::disallowed_methods)]
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let _ = s3.set_nonblocking(false);
            let _ = s3.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = s3.set_write_timeout(Some(Duration::from_secs(2)));
            let payload = vec![b'X'; 180 * 1024];
            let _ = s3.write_all(&payload);
            let _ = s3.flush();
            let mut sink = [0u8; 8];
            let _ = s3.read(&mut sink);
        });
        let mut r3 = MioReactor::with_capacity(4, 512 * 1024).unwrap();
        let id3 = r3.connect_tcp(addr3, &metrics).unwrap();
        let w3 = Waker::from(Arc::new(CountWaker(AtomicUsize::new(0))));
        for _ in 0..200 {
            let _ = r3.poll_io(Some(Duration::from_millis(2)), &clock, &mut ext_wakers);
            if matches!(
                r3.poll_tcp_connect(id3, &w3, &metrics).0,
                TaskPoll::Ready(Ok(()))
            ) {
                break;
            }
        }
        let mut peek_buf = vec![0u8; 128 * 1024];
        let wait_ready = std::time::Instant::now();
        let mut ready_bytes = 0usize;
        while ready_bytes <= 96 * 1024 && wait_ready.elapsed() < Duration::from_secs(2) {
            let _ = r3.poll_io(Some(Duration::from_millis(2)), &clock, &mut ext_wakers);
            if let Some(SocketKind::Tcp(ref stream)) = r3.cold[id3.index as usize].socket
                && let Ok(n) = stream.peek(&mut peek_buf)
            {
                ready_bytes = n;
            }
        }
        assert!(
            ready_bytes > 96 * 1024,
            "调用 prepare_tcp_read 前内核接收缓冲应已就绪超过 96 KiB，实际={ready_bytes}"
        );
        let mut rem_budget = 96 * 1024;
        let prep3 = r3
            .prepare_tcp_read(id3, false, &mut rem_budget, &clock, &metrics)
            .unwrap();
        match prep3 {
            TcpReadPrep::Ready {
                mut buf,
                from_shared,
            } => {
                assert!(from_shared);
                assert_eq!(
                    buf.len(),
                    96 * 1024,
                    "内核就绪 {ready_bytes}B > 96 KiB 且剩余预算 96 KiB 时，新鲜拉取必须精确为 96 KiB"
                );
                buf.clear();
                r3.finish_tcp_read(id3, buf, from_shared, 0, &metrics);
            }
            _ => panic!("期望 Ready"),
        }
        assert_eq!(r3.buf_pool.pooled_count(), 0);
        let _ = r3.close(id3, &metrics);
        srv3.join().unwrap();
    }
}
