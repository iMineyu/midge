//! 可选轻量 RFC 6455 WebSocket 客户端（`ws://` 与配合 `tls` feature 的 `wss://`）。
//!
//! 设计特点：
//! 1. 直接复用自家单核 `TcpHandle` / `TlsHandle` 与共享热缓冲，仅引入轻量 `getrandom` 生成 RFC 6455 强随机掩码；
//! 2. 完整实现 HTTP/1.1 Upgrade 握手（校验 `101`、`Upgrade`/`Connection` token、`Sec-WebSocket-Accept` 与子协议协商，兼容 `1xx` 临时响应）；
//! 3. 接收端与 `run_ws_duplex` 全双工驱动完全取消安全（Cancel-Safe），正常大小写帧（`<= 256 KiB`）原子入队 + 异步冲刷，
//!    在 `select2` 中遇写背压取消绝不毒化连接；仅超 256 KiB 流式大帧中途取消才毒化；
//! 4. 统一遵守执行器级 `coop` 预算（64 ops / 256 KiB），大缓冲排空/交付后自动释放避免常驻内存；
//! 5. 对端 `Close` 帧兼容非标准关闭码与非 UTF-8 原因文本（一律按优雅 `Closed` 处理并以 `1000` 回复）。

use std::cell::RefCell;
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::runtime::coop;
use crate::runtime::ctx::{SleepUntilRefFuture, TcpHandle, yield_once};
use crate::runtime::duplex::select2_fair;
#[cfg(feature = "tls")]
use crate::runtime::tls::TlsHandle;
use crate::runtime::{Either2, ParseDecision, select2};

const WS_MAGIC_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

const OP_CONT: u8 = 0x0;
const OP_TEXT: u8 = 0x1;
const OP_BINARY: u8 = 0x2;
const OP_CLOSE: u8 = 0x8;
const OP_PING: u8 = 0x9;
const OP_PONG: u8 = 0xA;

/// 常规写帧原子入队上限（<= 256 KiB 走 `PendingTxFrame` 取消安全队列；> 256 KiB 走流式直写）。
const MAX_QUEUED_WS_FRAME_BYTES: usize = 256 * 1024;
/// `partial_msg` / `pending_tx` 排空后若容量超过该阈值则释放回 `None`，防止单次大消息常驻万级 Bot。
const WS_BUF_SHRINK_THRESHOLD: usize = 16 * 1024;

/// WebSocket 帧消息类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsOpcode {
    Text,
    Binary,
    Ping,
    Pong,
    Close,
}

enum WsTransport {
    Plain(TcpHandle),
    #[cfg(feature = "tls")]
    Tls(Box<TlsHandle>),
}

#[derive(Debug, Clone, Copy)]
struct WsInFlightFrame {
    fin: bool,
    opcode: u8,
    is_ctrl: bool,
    remaining: usize,
    ctrl_buf: [u8; 125],
    ctrl_len: usize,
}

/// `recv_message_until` 的写协同模式：区分独立调用、`run_ws_duplex` 写空闲与写驱动已激活三种场景。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WsRecvWriteMode {
    Standalone,
    NotifyIfNeeded,
    ExternalDriverActive,
}

/// `recv_message_until` 的内部步进结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WsRecvStep {
    Message(WsOpcode),
    NeedWriteFlush,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WsCloseState {
    Open,
    QueuedOrSending,
    Flushed,
}

#[derive(Debug, Clone, Copy, Default)]
struct WsUtf8Validator {
    tail: [u8; 4],
    tail_len: u8,
}

impl WsUtf8Validator {
    #[inline]
    fn reset(&mut self) {
        self.tail_len = 0;
    }

    fn push(&mut self, mut chunk: &[u8]) -> bool {
        if chunk.is_empty() {
            return true;
        }
        if self.tail_len > 0 {
            let tl = self.tail_len as usize;
            let take = (4 - tl).min(chunk.len());
            let mut tmp = [0u8; 4];
            tmp[..tl].copy_from_slice(&self.tail[..tl]);
            tmp[tl..tl + take].copy_from_slice(&chunk[..take]);
            let combined = &tmp[..tl + take];
            match std::str::from_utf8(combined) {
                Ok(_) => {
                    self.tail_len = 0;
                    chunk = &chunk[take..];
                }
                Err(e) => {
                    let valid = e.valid_up_to();
                    if valid >= tl {
                        self.tail_len = 0;
                        chunk = &chunk[valid - tl..];
                    } else if e.error_len().is_some() {
                        return false;
                    } else {
                        self.tail[..combined.len()].copy_from_slice(combined);
                        self.tail_len = combined.len() as u8;
                        return true;
                    }
                }
            }
        }
        match std::str::from_utf8(chunk) {
            Ok(_) => true,
            Err(e) => {
                if e.error_len().is_some() {
                    return false;
                }
                let rem = &chunk[e.valid_up_to()..];
                debug_assert!(rem.len() <= 3);
                self.tail[..rem.len()].copy_from_slice(rem);
                self.tail_len = rem.len() as u8;
                true
            }
        }
    }

    #[inline]
    fn finish(&mut self) -> bool {
        let ok = self.tail_len == 0;
        self.tail_len = 0;
        ok
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WsWriteDriveStatus {
    Done,
    Backpressured,
    BudgetExhausted,
    /// 同连接存在活跃的超大流式写（`WsStreamWriteGuard`），需挂起等待其释放，绝不可把空 TCP 写缓冲当成可重试。
    StreamingBusy,
}

/// 流式待发客户端帧状态（控制回复、常规发送背压与全双工业务帧共用）。
struct PendingTxFrame {
    header: [u8; 14],
    header_len: u8,
    header_offset: u8,
    mask_key: [u8; 4],
    payload: ReusableBuf,
    payload_offset: usize,
    active: bool,
}

impl PendingTxFrame {
    fn new(cap: usize) -> Self {
        Self {
            header: [0u8; 14],
            header_len: 0,
            header_offset: 0,
            mask_key: [0u8; 4],
            payload: ReusableBuf::with_capacity(cap),
            payload_offset: 0,
            active: false,
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.active
            && (usize::from(self.header_offset) < usize::from(self.header_len)
                || self.payload_offset < self.payload.len())
    }

    #[inline]
    fn encode_header(&mut self, opcode: u8, mask_key: [u8; 4], payload_len: usize) {
        let (hdr, len) = encode_client_header(opcode, mask_key, payload_len);
        self.header = hdr;
        self.header_len = len as u8;
        self.header_offset = 0;
        self.mask_key = mask_key;
        self.payload_offset = 0;
        self.active = true;
    }

    #[inline]
    fn finish_if_drained(&mut self) -> bool {
        if usize::from(self.header_offset) >= usize::from(self.header_len)
            && self.payload_offset >= self.payload.len()
        {
            self.header_len = 0;
            self.header_offset = 0;
            self.payload_offset = 0;
            self.payload.clear();
            self.active = false;
            true
        } else {
            false
        }
    }
}

struct WsState {
    msg_opcode: Option<WsOpcode>,
    utf8: WsUtf8Validator,
    in_frame: Option<WsInFlightFrame>,
    /// 跨段半帧或分片重组缓冲（交付后若容量 > 16 KiB 自动释放回 `None`）。
    partial_msg: Option<ReusableBuf>,
    /// 待发帧流式状态（刷空后若容量 > 16 KiB 自动释放回 `None`）。
    pending_tx: Option<PendingTxFrame>,
    pending_pong: Option<([u8; 125], usize)>,
    pending_close_reply: Option<[u8; 2]>,
    close_state: WsCloseState,
    close_received: bool,
    /// 仅当超过 `MAX_QUEUED_WS_FRAME_BYTES` 的超大帧正在流式分段写出时置 true。
    streaming_write_active: bool,
    /// 单任务统一状态唤醒槽（Close 刷完、毒化、写队列变化统一通知）。
    state_waker: Option<Waker>,
    poisoned: bool,
}

impl WsState {
    fn new() -> Self {
        Self {
            msg_opcode: None,
            utf8: WsUtf8Validator::default(),
            in_frame: None,
            partial_msg: None,
            pending_tx: None,
            pending_pong: None,
            pending_close_reply: None,
            close_state: WsCloseState::Open,
            close_received: false,
            streaming_write_active: false,
            state_waker: None,
            poisoned: false,
        }
    }

    #[inline]
    fn has_pending_control_or_tx(&self) -> bool {
        self.pending_tx
            .as_ref()
            .is_some_and(PendingTxFrame::is_active)
            || self.pending_pong.is_some()
            || self.pending_close_reply.is_some()
    }

    #[inline]
    fn maybe_release_partial_msg(&mut self) {
        if let Some(buf) = self.partial_msg.as_ref()
            && buf.is_empty()
            && buf.max_cap() > WS_BUF_SHRINK_THRESHOLD
        {
            self.partial_msg = None;
        }
    }

    #[inline]
    fn maybe_release_pending_tx(&mut self) {
        if let Some(tx) = self.pending_tx.as_ref()
            && !tx.is_active()
            && tx.payload.max_cap() > WS_BUF_SHRINK_THRESHOLD
        {
            self.pending_tx = None;
        }
    }
}

/// 仅用于超过 `MAX_QUEUED_WS_FRAME_BYTES` 的超大流式发送帧：部分提交后中途被取消时毒化连接。
struct WsStreamWriteGuard<'a> {
    ws: &'a WsHandle,
    committed_any: bool,
    completed: bool,
}

impl<'a> WsStreamWriteGuard<'a> {
    fn acquire(ws: &'a WsHandle) -> Result<Self> {
        let mut st = ws.state.borrow_mut();
        if st.poisoned {
            return Err(MidgeError::protocol_static(
                "WebSocket 连接已因先前协议或超大帧中断错误失效",
            ));
        }
        if st.streaming_write_active {
            return Err(MidgeError::Backpressure);
        }
        st.streaming_write_active = true;
        Ok(Self {
            ws,
            committed_any: false,
            completed: false,
        })
    }
}

impl Drop for WsStreamWriteGuard<'_> {
    fn drop(&mut self) {
        let wake = {
            let mut st = self.ws.state.borrow_mut();
            st.streaming_write_active = false;
            if self.committed_any && !self.completed {
                st.poisoned = true;
            }
            st.state_waker.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}

/// 单核非阻塞 RFC 6455 WebSocket 长连接句柄（`&self` 全双工，支持 `ws://` 与可选 `wss://`）。
pub struct WsHandle {
    transport: WsTransport,
    state: RefCell<WsState>,
}

impl WsHandle {
    pub(crate) async fn connect_plain(
        tcp: TcpHandle,
        host_header: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<Self> {
        let ws = Self {
            transport: WsTransport::Plain(tcp),
            state: RefCell::new(WsState::new()),
        };
        ws.handshake(host_header, path, extra_headers, timeout)
            .await?;
        Ok(ws)
    }

    #[cfg(feature = "tls")]
    pub(crate) async fn connect_tls(
        tls: TlsHandle,
        host_header: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<Self> {
        let ws = Self {
            transport: WsTransport::Tls(Box::new(tls)),
            state: RefCell::new(WsState::new()),
        };
        ws.handshake(host_header, path, extra_headers, timeout)
            .await?;
        Ok(ws)
    }

    #[inline]
    fn cached_now_ns(&self) -> u64 {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.cached_now_ns(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.cached_now_ns(),
        }
    }

    #[inline]
    fn is_stopping_for(&self, allow_during_drain: bool) -> bool {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.is_stopping_for(allow_during_drain),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.is_stopping_for(allow_during_drain),
        }
    }

    #[inline]
    fn sleep_until(&self, deadline_ns: u64, allow_during_drain: bool) -> SleepUntilRefFuture<'_> {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.sleep_until(deadline_ns, allow_during_drain),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.sleep_until(deadline_ns, allow_during_drain),
        }
    }

    #[inline]
    fn check_live(&self, deadline_ns: Option<u64>, allow_during_drain: bool) -> Result<()> {
        if self.state.borrow().poisoned {
            return Err(MidgeError::protocol_static(
                "WebSocket 连接已因先前协议或溢出错误失效",
            ));
        }
        if self.is_stopping_for(allow_during_drain) {
            return Err(MidgeError::Cancelled);
        }
        if let Some(dl) = deadline_ns
            && self.cached_now_ns() >= dl
        {
            return Err(MidgeError::Timeout);
        }
        Ok(())
    }

    #[inline]
    fn wake_state_waiter(&self) {
        let w = self.state.borrow_mut().state_waker.take();
        if let Some(waker) = w {
            waker.wake();
        }
    }

    #[inline]
    fn poison_and_wake(&self) {
        let w = {
            let mut st = self.state.borrow_mut();
            st.poisoned = true;
            st.state_waker.take()
        };
        if let Some(waker) = w {
            waker.wake();
        }
    }

    /// 检查连接是否已收到对端 Close 且本地关闭回复已全部刷入内核。
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        let st = self.state.borrow();
        st.close_received && st.close_state == WsCloseState::Flushed
    }

    /// 检查本地数据写半边是否仍处于开放态。
    #[inline]
    pub(crate) fn is_data_write_open(&self) -> bool {
        self.state.borrow().close_state == WsCloseState::Open
    }

    /// 检查连接内是否仍有待发帧、待发控制回复（Pong/Close）或底层写缓冲未刷空。
    #[inline]
    pub fn has_pending_write(&self) -> bool {
        let st = self.state.borrow();
        if st.has_pending_control_or_tx() || st.close_state == WsCloseState::QueuedOrSending {
            return true;
        }
        drop(st);
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.has_pending_write(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.has_pending_write(),
        }
    }

    #[cfg(test)]
    #[inline]
    fn has_transport_backpressure(&self) -> bool {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.has_pending_write(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.has_pending_write(),
        }
    }

    /// 获取最近一次实际写入内核的 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_send_ns(&self) -> u64 {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.last_wire_send_ns(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.last_wire_send_ns(),
        }
    }

    /// 获取最近一次内核报告数据到达的 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_recv_ns(&self) -> u64 {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.last_wire_recv_ns(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.last_wire_recv_ns(),
        }
    }

    /// 获取最近一次底层实际从内核读出正数字节的时刻（纳秒），供 duplex 读活跃续期判定。
    #[inline]
    pub fn last_rx_progress_ns(&self) -> u64 {
        match &self.transport {
            WsTransport::Plain(tcp) => tcp.last_rx_progress_ns(),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => tls.last_rx_progress_ns(),
        }
    }

    /// 校验 WebSocket 握手请求参数（可在建连前调用，避免非法参数浪费 TCP/TLS 握手）。
    pub(crate) fn validate_handshake_args(
        host_header: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        is_tls: bool,
    ) -> Result<()> {
        if !crate::runtime::http::is_valid_http_host(host_header) {
            return Err(MidgeError::protocol_static("WebSocket Host 请求头非法"));
        }
        let pb = path.as_bytes();
        let is_valid_ws_target = if pb.first() == Some(&b'/') {
            crate::runtime::http::is_valid_request_target(path)
        } else {
            let scheme_ok = if is_tls {
                pb.get(..8)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b"https://"))
            } else {
                pb.get(..7)
                    .is_some_and(|p| p.eq_ignore_ascii_case(b"http://"))
            };
            scheme_ok && crate::runtime::http::is_valid_request_target(path)
        };
        if !is_valid_ws_target {
            return Err(MidgeError::protocol_static(
                "WebSocket 握手目标非法（须为以 / 开头的路径或与传输方案匹配的 http:// / https:// 目标，禁止空格、控制字符与 # 片段）",
            ));
        }
        let mut seen_protocols: Vec<&str> = Vec::new();
        for &(k, v) in extra_headers {
            if !is_valid_ws_header_name(k)
                || v.bytes()
                    .any(|b| !(b == b'\t' || (0x20..=0x7e).contains(&b) || b >= 0x80))
            {
                return Err(MidgeError::protocol_static(
                    "WebSocket 自定义请求头名称或值非法",
                ));
            }
            if k.eq_ignore_ascii_case("host")
                || k.eq_ignore_ascii_case("upgrade")
                || k.eq_ignore_ascii_case("connection")
                || k.eq_ignore_ascii_case("sec-websocket-key")
                || k.eq_ignore_ascii_case("sec-websocket-version")
                || k.eq_ignore_ascii_case("sec-websocket-extensions")
                || k.eq_ignore_ascii_case("content-length")
                || k.eq_ignore_ascii_case("transfer-encoding")
            {
                return Err(MidgeError::protocol_static(
                    "禁止在 WebSocket 自定义请求头中覆盖握手或定界保留头",
                ));
            }
            if k.eq_ignore_ascii_case("sec-websocket-protocol") {
                let mut saw_any = false;
                for proto in v.split(',') {
                    let p = proto.trim_matches(|c| c == ' ' || c == '\t');
                    if !is_valid_ws_header_name(p) {
                        return Err(MidgeError::protocol_static(
                            "WebSocket 请求的 Sec-WebSocket-Protocol 包含非法或空子协议 token",
                        ));
                    }
                    if seen_protocols.contains(&p) {
                        return Err(MidgeError::protocol_static(
                            "WebSocket 请求的 Sec-WebSocket-Protocol 包含重复子协议",
                        ));
                    }
                    seen_protocols.push(p);
                    saw_any = true;
                }
                if !saw_any {
                    return Err(MidgeError::protocol_static(
                        "WebSocket 请求的 Sec-WebSocket-Protocol 不能为空",
                    ));
                }
            }
        }
        Ok(())
    }

    async fn handshake(
        &self,
        host_header: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<()> {
        #[cfg(feature = "tls")]
        let is_tls = matches!(self.transport, WsTransport::Tls(_));
        #[cfg(not(feature = "tls"))]
        let is_tls = false;
        Self::validate_handshake_args(host_header, path, extra_headers, is_tls)?;
        let mut requested_protocols: Vec<&str> = Vec::new();
        for &(k, v) in extra_headers {
            if k.eq_ignore_ascii_case("sec-websocket-protocol") {
                for proto in v.split(',') {
                    let p = proto.trim_matches(|c| c == ' ' || c == '\t');
                    if !p.is_empty() && !requested_protocols.contains(&p) {
                        requested_protocols.push(p);
                    }
                }
            }
        }

        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);

        let mut key_bytes = [0u8; 16];
        fill_random_bytes(&mut key_bytes)?;
        let key_b64 = base64_encode(&key_bytes);
        let expected_accept = compute_ws_accept(&key_b64);

        let encode_upgrade = |wb: &mut ReusableBuf| -> Result<()> {
            wb.try_write_fmt(format_args!(
                "GET {path} HTTP/1.1\r\nHost: {host_header}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key_b64}\r\nSec-WebSocket-Version: 13\r\n"
            ))?;
            for &(k, v) in extra_headers {
                wb.try_write_fmt(format_args!("{k}: {v}\r\n"))?;
            }
            wb.try_extend_from_slice(b"\r\n")?;
            Ok(())
        };

        self.check_live(Some(deadline_ns), false)?;
        match &self.transport {
            WsTransport::Plain(tcp) => {
                tcp.send_with_deadline(deadline_ns, false, encode_upgrade)?;
                tcp.wait_writable_until(0, deadline_ns, false).await?;
            }
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => {
                tls.send_all_with_until(deadline_ns, false, encode_upgrade)
                    .await?;
            }
        }

        // 跳过 1xx 临时响应（如 103 Early Hints），直至校验 101 Switching Protocols。
        loop {
            self.check_live(Some(deadline_ns), false)?;
            let upgraded = self
                .recv_transport_until(deadline_ns, false, true, |slice| {
                    let mut headers = [httparse::EMPTY_HEADER; 64];
                    let mut resp = httparse::Response::new(&mut headers);
                    let header_len = match resp.parse(slice) {
                        Ok(httparse::Status::Complete(n)) => n,
                        Ok(httparse::Status::Partial) => return Ok(ParseDecision::Incomplete),
                        Err(_) => {
                            return Err(MidgeError::protocol_static("WebSocket 握手响应头非法"));
                        }
                    };
                    if let Some(code) = resp.code
                        && (100..200).contains(&code)
                        && code != 101
                    {
                        return Ok(ParseDecision::Emit(header_len, false));
                    }
                    if resp.code != Some(101) {
                        return Err(MidgeError::protocol(format!(
                            "WebSocket 握手失败，期望 101，收到 {:?}",
                            resp.code
                        )));
                    }
                    let mut accept_count = 0u32;
                    let mut accept_ok = false;
                    let mut upgrade_ok = false;
                    let mut conn_ok = false;
                    let mut resp_proto_count = 0u32;
                    for hdr in resp.headers.iter() {
                        if hdr.name.eq_ignore_ascii_case("sec-websocket-accept") {
                            accept_count += 1;
                            if let Ok(val) = std::str::from_utf8(hdr.value)
                                && val.trim() == expected_accept
                            {
                                accept_ok = true;
                            }
                        } else if hdr.name.eq_ignore_ascii_case("upgrade") {
                            if has_ws_token(hdr.value, b"websocket") {
                                upgrade_ok = true;
                            }
                        } else if hdr.name.eq_ignore_ascii_case("connection") {
                            if has_ws_token(hdr.value, b"upgrade") {
                                conn_ok = true;
                            }
                        } else if hdr.name.eq_ignore_ascii_case("sec-websocket-extensions") {
                            return Err(MidgeError::protocol_static(
                                "WebSocket 服务端返回了未协商的 Sec-WebSocket-Extensions 扩展头",
                            ));
                        } else if hdr.name.eq_ignore_ascii_case("sec-websocket-protocol") {
                            let chosen = std::str::from_utf8(hdr.value)
                                .map_err(|_| {
                                    MidgeError::protocol_static("WebSocket 子协议头非 UTF-8")
                                })?
                                .trim_matches(|c| c == ' ' || c == '\t');
                            resp_proto_count += 1;
                            if resp_proto_count > 1
                                || !is_valid_ws_header_name(chosen)
                                || !requested_protocols.contains(&chosen)
                            {
                                return Err(MidgeError::protocol_static(
                                    "WebSocket 服务端返回了空、非法、未请求或重复的 Sec-WebSocket-Protocol 子协议",
                                ));
                            }
                        }
                    }
                    if !upgrade_ok || !conn_ok {
                        return Err(MidgeError::protocol_static(
                            "WebSocket 握手缺少合法的 Upgrade: websocket 或 Connection: Upgrade 头",
                        ));
                    }
                    if accept_count != 1 || !accept_ok {
                        return Err(MidgeError::protocol_static(
                            "WebSocket 握手 Sec-WebSocket-Accept 缺失、重复或不匹配",
                        ));
                    }
                    Ok(ParseDecision::Emit(header_len, true))
                })
                .await?;
            if upgraded {
                return Ok(());
            }
            if coop::is_exhausted() {
                yield_once().await;
            }
        }
    }

    /// 发送一条 Binary 帧（常规 `<= 256 KiB` 帧原子入队 + 异步冲刷，`select2` 取消绝不毒化连接）。
    pub async fn send_binary(&self, payload: &[u8], timeout: Duration) -> Result<usize> {
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.send_frame_until(OP_BINARY, payload, deadline_ns, false)
            .await
    }

    /// 发送一条 Text 帧（语义同 [`Self::send_binary`]）。
    pub async fn send_text(&self, payload: &str, timeout: Duration) -> Result<usize> {
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.send_frame_until(OP_TEXT, payload.as_bytes(), deadline_ns, false)
            .await
    }

    /// 发送一条 Ping 控制帧（载荷不得超过 125 字节）。
    pub async fn send_ping(&self, payload: &[u8], timeout: Duration) -> Result<usize> {
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.send_frame_until(OP_PING, payload, deadline_ns, false)
            .await
    }

    /// 发送一条默认 `1000` 状态码的 Close 控制帧（允许在 `Draining` 优雅收尾窗口内完成发送）。
    pub async fn send_close(&self, timeout: Duration) -> Result<()> {
        self.send_close_with(1000, &[], timeout).await
    }

    /// 发送带自定义 RFC 6455 状态码与关闭原因（`reason.len() <= 123`）的 Close 控制帧
    /// （零堆分配，允许在 `Draining` 优雅收尾窗口内完成发送）。
    pub async fn send_close_with(&self, code: u16, reason: &[u8], timeout: Duration) -> Result<()> {
        if self.state.borrow().close_state == WsCloseState::Flushed {
            return Ok(());
        }
        if reason.len() > 123 {
            return Err(MidgeError::protocol_static(
                "WebSocket close reason exceeds 123-byte RFC 6455 control frame limit",
            ));
        }
        let mut payload = [0u8; 125];
        payload[0..2].copy_from_slice(&code.to_be_bytes());
        payload[2..2 + reason.len()].copy_from_slice(reason);
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        let _ = self
            .send_frame_until(OP_CLOSE, &payload[..2 + reason.len()], deadline_ns, true)
            .await?;
        Ok(())
    }

    /// 非阻塞入队一条 Binary 帧（供 `run_ws_duplex` 零拷贝移交 `tx_buf` 使用，遵循执行器 `coop` 预算）。
    pub(crate) fn enqueue_binary_buf(&self, tx_buf: &mut ReusableBuf) -> Result<usize> {
        let payload_len = tx_buf.len();
        self.validate_enqueue(OP_BINARY, payload_len)?;
        let mut mask_key = [0u8; 4];
        fill_random_bytes(&mut mask_key)?;

        if self.try_fast_send_frame(OP_BINARY, mask_key, tx_buf.as_slice())? {
            tx_buf.clear();
            return Ok(payload_len);
        }

        let mut st = self.state.borrow_mut();
        let target_cap = tx_buf.max_cap();
        let pending = st.pending_tx.get_or_insert_with(|| PendingTxFrame::new(0));
        if pending.payload.max_cap() == target_cap {
            pending.payload.clear();
            std::mem::swap(&mut pending.payload, tx_buf);
        } else {
            pending.payload = std::mem::replace(tx_buf, ReusableBuf::with_capacity(target_cap));
        }
        pending.encode_header(OP_BINARY, mask_key, payload_len);
        Ok(payload_len)
    }

    /// 非阻塞入队一条 Ping 帧（供 `run_ws_duplex` 心跳使用）。
    pub(crate) fn enqueue_ping(&self, payload: &[u8]) -> Result<usize> {
        self.enqueue_frame_slice(OP_PING, payload)?;
        let _ = self.try_drive_pending_write()?;
        Ok(payload.len())
    }

    fn validate_enqueue(&self, opcode: u8, payload_len: usize) -> Result<()> {
        if (opcode & 0x08) != 0 && payload_len > 125 {
            return Err(MidgeError::protocol_static(
                "WebSocket 控制帧（Ping/Pong/Close）载荷不得超过 125 字节",
            ));
        }
        let st = self.state.borrow();
        if st.poisoned {
            return Err(MidgeError::protocol_static(
                "WebSocket 连接已因先前协议或超大帧中断错误失效",
            ));
        }
        let is_data = (opcode & 0x08) == 0;
        if opcode == OP_CLOSE && st.close_state == WsCloseState::Flushed {
            return Ok(());
        }
        if (is_data && st.close_state != WsCloseState::Open)
            || (opcode != OP_CLOSE && st.close_received && st.close_state == WsCloseState::Flushed)
        {
            return Err(MidgeError::Closed);
        }
        if st.streaming_write_active
            || st
                .pending_tx
                .as_ref()
                .is_some_and(PendingTxFrame::is_active)
        {
            return Err(MidgeError::Backpressure);
        }
        Ok(())
    }

    fn try_fast_send_frame(&self, opcode: u8, mask_key: [u8; 4], payload: &[u8]) -> Result<bool> {
        let header_len = if payload.len() <= 125 {
            6usize
        } else if payload.len() <= 65535 {
            8usize
        } else {
            14usize
        };
        let frame_len = payload.len().saturating_add(header_len);
        if frame_len > coop::bytes_remaining() {
            return Ok(false);
        }
        match &self.transport {
            WsTransport::Plain(tcp)
                if !tcp.has_pending_write() && frame_len <= tcp.conn_buf_cap() =>
            {
                match tcp.send_with(|wb| encode_client_frame(wb, opcode, mask_key, payload)) {
                    Ok(n) => {
                        coop::consume_bytes(n);
                        Ok(true)
                    }
                    Err(MidgeError::BufOverflow { .. }) => Ok(false),
                    Err(err) => Err(err),
                }
            }
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) if !tls.has_pending_write() && frame_len <= tls.plain_cap() => {
                match tls.send_with(|wb| encode_client_frame(wb, opcode, mask_key, payload)) {
                    Ok(_) => Ok(true),
                    Err(MidgeError::BufOverflow { .. } | MidgeError::Backpressure) => Ok(false),
                    Err(err) => Err(err),
                }
            }
            _ => Ok(false),
        }
    }

    fn enqueue_frame_slice(&self, opcode: u8, payload: &[u8]) -> Result<bool> {
        self.validate_enqueue(opcode, payload.len())?;
        if opcode == OP_CLOSE && self.state.borrow().close_state == WsCloseState::Flushed {
            return Ok(true);
        }
        let mut mask_key = [0u8; 4];
        fill_random_bytes(&mut mask_key)?;

        if !self.has_pending_write() && self.try_fast_send_frame(opcode, mask_key, payload)? {
            if opcode == OP_CLOSE {
                let mut st = self.state.borrow_mut();
                st.pending_close_reply = None;
                st.close_state = if match &self.transport {
                    WsTransport::Plain(tcp) => tcp.has_pending_write(),
                    #[cfg(feature = "tls")]
                    WsTransport::Tls(tls) => tls.has_pending_write(),
                } {
                    WsCloseState::QueuedOrSending
                } else {
                    WsCloseState::Flushed
                };
            }
            self.wake_state_waiter();
            return Ok(!self.has_pending_write());
        }

        {
            let mut st = self.state.borrow_mut();
            let need_realloc = st
                .pending_tx
                .as_ref()
                .is_none_or(|p| p.payload.max_cap() < payload.len());
            if need_realloc {
                st.pending_tx = Some(PendingTxFrame::new(payload.len().max(256)));
            }
            let pending = st.pending_tx.as_mut().expect("pending_tx allocated");
            pending.payload.clear();
            pending.payload.try_extend_from_slice(payload)?;
            pending.encode_header(opcode, mask_key, payload.len());
            if opcode == OP_CLOSE {
                st.pending_close_reply = None;
                st.close_state = WsCloseState::QueuedOrSending;
            }
        }
        self.wake_state_waiter();
        Ok(false)
    }

    /// 非阻塞推进 `pending_tx`、`pending_pong`、`pending_close_reply` 与底层 TCP/TLS 写缓冲（共享执行器 `coop` 配额）。
    fn try_drive_pending_write(&self) -> Result<WsWriteDriveStatus> {
        if self.state.borrow().streaming_write_active {
            return Ok(WsWriteDriveStatus::StreamingBusy);
        }
        loop {
            let transport_drained = match &self.transport {
                WsTransport::Plain(tcp) => {
                    if tcp.has_pending_write() {
                        let rem = coop::bytes_remaining();
                        if rem == 0 {
                            return Ok(WsWriteDriveStatus::BudgetExhausted);
                        }
                        let (done, written) = tcp.flush_now_capped(rem)?;
                        coop::consume_bytes(written);
                        if !done && coop::bytes_remaining() == 0 {
                            return Ok(WsWriteDriveStatus::BudgetExhausted);
                        }
                        done
                    } else {
                        true
                    }
                }
                #[cfg(feature = "tls")]
                WsTransport::Tls(tls) => match tls.try_drive_pending_write()? {
                    crate::runtime::tls::TlsWriteDriveStatus::Done => true,
                    crate::runtime::tls::TlsWriteDriveStatus::BudgetExhausted => {
                        return Ok(WsWriteDriveStatus::BudgetExhausted);
                    }
                    crate::runtime::tls::TlsWriteDriveStatus::Backpressured => false,
                },
            };

            // 若 pending_tx 空闲且存在排队中的 pending_pong / pending_close_reply，装填入 pending_tx。
            let peeked_ctrl: Option<(u8, [u8; 125], usize, bool)> = {
                let mut st = self.state.borrow_mut();
                let tx_empty = st.pending_tx.as_ref().is_none_or(|p| !p.is_active());
                if tx_empty {
                    if let Some((pong_buf, pong_len)) = st.pending_pong {
                        Some((OP_PONG, pong_buf, pong_len, true))
                    } else if let Some(code_bytes) = st.pending_close_reply {
                        if st.close_state == WsCloseState::Flushed {
                            st.pending_close_reply = None;
                            None
                        } else {
                            let mut buf = [0u8; 125];
                            buf[..2].copy_from_slice(&code_bytes);
                            Some((OP_CLOSE, buf, 2, false))
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some((ctrl_op, ctrl_buf, ctrl_len, is_pong)) = peeked_ctrl {
                let mut mask_key = [0u8; 4];
                fill_random_bytes(&mut mask_key)?;
                let mut st = self.state.borrow_mut();
                let need_alloc = st
                    .pending_tx
                    .as_ref()
                    .is_none_or(|p| p.payload.max_cap() < ctrl_len);
                if need_alloc {
                    st.pending_tx = Some(PendingTxFrame::new(ctrl_len.max(256)));
                }
                let pending = st.pending_tx.as_mut().expect("pending_tx allocated");
                pending.payload.clear();
                pending
                    .payload
                    .try_extend_from_slice(&ctrl_buf[..ctrl_len])?;
                pending.encode_header(ctrl_op, mask_key, ctrl_len);
                if is_pong {
                    st.pending_pong = None;
                } else {
                    st.pending_close_reply = None;
                    st.close_state = WsCloseState::QueuedOrSending;
                }
            }

            let has_tx = self
                .state
                .borrow()
                .pending_tx
                .as_ref()
                .is_some_and(PendingTxFrame::is_active);
            if !has_tx {
                let (all_done, wake) = {
                    let mut st = self.state.borrow_mut();
                    st.maybe_release_pending_tx();
                    let more_ctrl = st.pending_pong.is_some() || st.pending_close_reply.is_some();
                    let done = transport_drained && !more_ctrl;
                    let w = if done && st.close_state == WsCloseState::QueuedOrSending {
                        st.close_state = WsCloseState::Flushed;
                        st.state_waker.take()
                    } else {
                        None
                    };
                    (done, w)
                };
                if let Some(waker) = wake {
                    waker.wake();
                }
                return Ok(if all_done {
                    WsWriteDriveStatus::Done
                } else {
                    WsWriteDriveStatus::Backpressured
                });
            }

            let budget_rem = coop::bytes_remaining();
            if budget_rem == 0 {
                return Ok(WsWriteDriveStatus::BudgetExhausted);
            }

            let pushed = match &self.transport {
                WsTransport::Plain(tcp) => {
                    let free = tcp.write_buf_free_bytes();
                    if free == 0 {
                        0
                    } else {
                        let allow = free.min(budget_rem);
                        let mut st = self.state.borrow_mut();
                        let pending = st.pending_tx.as_mut().expect("pending_tx present");
                        let h_off = usize::from(pending.header_offset);
                        let h_len = usize::from(pending.header_len);
                        let h_take = h_len.saturating_sub(h_off).min(allow);
                        let p_off = pending.payload_offset;
                        let p_take = pending
                            .payload
                            .len()
                            .saturating_sub(p_off)
                            .min(allow.saturating_sub(h_take));
                        let total_take = h_take + p_take;
                        if total_take == 0 {
                            pending.finish_if_drained();
                            st.maybe_release_pending_tx();
                            0
                        } else {
                            let mask = rotate_mask(pending.mask_key, p_off);
                            tcp.send_with(|wb| {
                                if h_take > 0 {
                                    wb.try_extend_from_slice(
                                        &pending.header[h_off..h_off + h_take],
                                    )?;
                                }
                                if p_take > 0 {
                                    let start = wb.len();
                                    wb.try_extend_from_slice(
                                        &pending.payload.as_slice()[p_off..p_off + p_take],
                                    )?;
                                    apply_mask_fast(&mut wb.as_mut_slice()[start..], mask);
                                }
                                Ok(())
                            })?;
                            pending.header_offset = (h_off + h_take) as u8;
                            pending.payload_offset = p_off + p_take;
                            pending.finish_if_drained();
                            st.maybe_release_pending_tx();
                            coop::consume_bytes(total_take);
                            total_take
                        }
                    }
                }
                #[cfg(feature = "tls")]
                WsTransport::Tls(tls) => {
                    if !transport_drained {
                        0
                    } else {
                        let chunk = (tls.plain_cap() / 2).clamp(4096, 16 * 1024).min(budget_rem);
                        let mut st = self.state.borrow_mut();
                        let pending = st.pending_tx.as_mut().expect("pending_tx present");
                        let h_off = usize::from(pending.header_offset);
                        let h_len = usize::from(pending.header_len);
                        let h_take = h_len.saturating_sub(h_off).min(chunk);
                        let p_off = pending.payload_offset;
                        let p_take = pending
                            .payload
                            .len()
                            .saturating_sub(p_off)
                            .min(chunk.saturating_sub(h_take));
                        let total_take = h_take + p_take;
                        if total_take == 0 {
                            pending.finish_if_drained();
                            st.maybe_release_pending_tx();
                            0
                        } else {
                            let mask = rotate_mask(pending.mask_key, p_off);
                            match tls.send_with(|wb| {
                                if h_take > 0 {
                                    wb.try_extend_from_slice(
                                        &pending.header[h_off..h_off + h_take],
                                    )?;
                                }
                                if p_take > 0 {
                                    let start = wb.len();
                                    wb.try_extend_from_slice(
                                        &pending.payload.as_slice()[p_off..p_off + p_take],
                                    )?;
                                    apply_mask_fast(&mut wb.as_mut_slice()[start..], mask);
                                }
                                Ok(())
                            }) {
                                Ok(_) => {
                                    pending.header_offset = (h_off + h_take) as u8;
                                    pending.payload_offset = p_off + p_take;
                                    pending.finish_if_drained();
                                    st.maybe_release_pending_tx();
                                    total_take
                                }
                                Err(MidgeError::Backpressure) => 0,
                                Err(err) => return Err(err),
                            }
                        }
                    }
                }
            };
            if pushed == 0 {
                return Ok(WsWriteDriveStatus::Backpressured);
            }
        }
    }

    /// 挂起等待同连接活跃的超大流式写（`WsStreamWriteGuard`）释放，杜绝 `select2` 并发写忙循环卡死单核。
    async fn wait_stream_write_free(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<()> {
        while self.state.borrow().streaming_write_active {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            let wait_clear = std::future::poll_fn(|cx| {
                let mut st = self.state.borrow_mut();
                if !st.streaming_write_active || st.poisoned {
                    return Poll::Ready(());
                }
                st.state_waker = Some(cx.waker().clone());
                Poll::Pending
            });
            let timeout_fut = self.sleep_until(deadline_ns, allow_during_drain);
            match select2(wait_clear, timeout_fut).await {
                Either2::First(()) => {}
                Either2::Second(Ok(())) => return Err(MidgeError::Timeout),
                Either2::Second(Err(err)) => return Err(err),
            }
        }
        self.check_live(Some(deadline_ns), allow_during_drain)
    }

    /// 异步背压安全冲刷（取消安全，遵循执行器 `coop` 配额；刷完即返回 `Ok(())` 无完成后误超时复核）。
    pub(crate) async fn drive_pending_write(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<()> {
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            match self.try_drive_pending_write()? {
                WsWriteDriveStatus::Done => return Ok(()),
                WsWriteDriveStatus::BudgetExhausted => {
                    yield_once().await;
                }
                WsWriteDriveStatus::StreamingBusy => {
                    self.wait_stream_write_free(deadline_ns, allow_during_drain)
                        .await?;
                }
                WsWriteDriveStatus::Backpressured => {
                    let has_more_tx = self
                        .state
                        .borrow()
                        .pending_tx
                        .as_ref()
                        .is_some_and(PendingTxFrame::is_active);
                    match &self.transport {
                        WsTransport::Plain(tcp) => {
                            let min_free = if has_more_tx { 1 } else { 0 };
                            tcp.wait_writable_until(min_free, deadline_ns, allow_during_drain)
                                .await?;
                        }
                        #[cfg(feature = "tls")]
                        WsTransport::Tls(tls) => {
                            tls.flush_pending_until(deadline_ns, allow_during_drain)
                                .await?;
                        }
                    }
                }
            }
        }
    }

    /// 统一发送路径（修复 R1 / R2 / R3）：
    /// - 常规帧（`<= 256 KiB`）：原子整帧入队 + 异步冲刷，已入队后在 `Draining` 窗口内可刷完，被 `select2` 取消绝不毒化连接；
    /// - 超大流式帧（`> 256 KiB`）：分段流式掩码直写，首块提交后遇 `Draining` 允许完成本帧，刷完立刻返回不复核。
    pub(crate) async fn send_frame_until(
        &self,
        opcode: u8,
        payload: &[u8],
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<usize> {
        if (opcode & 0x08) != 0 && payload.len() > 125 {
            return Err(MidgeError::protocol_static(
                "WebSocket 控制帧（Ping/Pong/Close）载荷不得超过 125 字节",
            ));
        }
        self.check_live(Some(deadline_ns), allow_during_drain)?;

        // 路径 A：常规大小（<= 256 KiB）走原子入队 + 取消安全异步冲刷。
        if payload.len() <= MAX_QUEUED_WS_FRAME_BYTES {
            loop {
                self.check_live(Some(deadline_ns), allow_during_drain)?;
                if self.state.borrow().streaming_write_active {
                    self.wait_stream_write_free(deadline_ns, allow_during_drain)
                        .await?;
                    continue;
                }
                match self.enqueue_frame_slice(opcode, payload) {
                    Ok(true) => return Ok(payload.len()),
                    Ok(false) => break,
                    Err(MidgeError::Backpressure) => {
                        let drain_ok = allow_during_drain
                            || self.state.borrow().close_state == WsCloseState::QueuedOrSending;
                        self.drive_pending_write(deadline_ns, drain_ok).await?;
                    }
                    Err(err) => return Err(err),
                }
            }
            // R1 & R2：整帧已入队，Draining 期间允许刷完（仅 ForceStopping 或超时中止）；刷完立刻返回 Ok。
            self.drive_pending_write(deadline_ns, true).await?;
            return Ok(payload.len());
        }

        // 路径 B：超大流式帧（> 256 KiB），先等待同连接并发流式写并排空旧待发帧，再分段流式掩码写出。
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            if self.state.borrow().streaming_write_active {
                self.wait_stream_write_free(deadline_ns, allow_during_drain)
                    .await?;
                continue;
            }
            if self.has_pending_write() {
                let drain_ok = allow_during_drain
                    || self.state.borrow().close_state == WsCloseState::QueuedOrSending;
                self.drive_pending_write(deadline_ns, drain_ok).await?;
                continue;
            }
            break;
        }
        self.validate_enqueue(opcode, payload.len())?;
        let mut guard = WsStreamWriteGuard::acquire(self)?;
        let mut mask_key = [0u8; 4];
        fill_random_bytes(&mut mask_key)?;
        let (header, header_len) = encode_client_header(opcode, mask_key, payload.len());
        let chunk_cap = match &self.transport {
            WsTransport::Plain(tcp) => tcp.conn_buf_cap().clamp(1, 16 * 1024),
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => (tls.plain_cap() / 2).clamp(4096, 16 * 1024),
        };
        let mut header_off = 0usize;
        let mut payload_off = 0usize;

        while header_off < header_len || payload_off < payload.len() {
            let drain_ok = allow_during_drain || guard.committed_any;
            self.check_live(Some(deadline_ns), drain_ok)?;
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            let step_cap = chunk_cap.min(coop::bytes_remaining().max(1));
            let h_take = (header_len - header_off).min(step_cap);
            let p_take = (payload.len() - payload_off).min(step_cap.saturating_sub(h_take));
            let mask = rotate_mask(mask_key, payload_off);

            match &self.transport {
                WsTransport::Plain(tcp) => {
                    tcp.send_with_deadline(deadline_ns, drain_ok, |wb| {
                        if h_take > 0 {
                            wb.try_extend_from_slice(&header[header_off..header_off + h_take])?;
                        }
                        if p_take > 0 {
                            let start = wb.len();
                            wb.try_extend_from_slice(&payload[payload_off..payload_off + p_take])?;
                            apply_mask_fast(&mut wb.as_mut_slice()[start..], mask);
                        }
                        Ok(())
                    })?;
                    guard.committed_any = true;
                    coop::consume_bytes(h_take + p_take);
                    if tcp.has_pending_write() {
                        tcp.wait_writable_until(0, deadline_ns, true).await?;
                    }
                }
                #[cfg(feature = "tls")]
                WsTransport::Tls(tls) => {
                    guard.committed_any = true;
                    tls.send_all_with_until(deadline_ns, true, |wb| {
                        if h_take > 0 {
                            wb.try_extend_from_slice(&header[header_off..header_off + h_take])?;
                        }
                        if p_take > 0 {
                            let start = wb.len();
                            wb.try_extend_from_slice(&payload[payload_off..payload_off + p_take])?;
                            apply_mask_fast(&mut wb.as_mut_slice()[start..], mask);
                        }
                        Ok(())
                    })
                    .await?;
                }
            }
            header_off += h_take;
            payload_off += p_take;
        }
        // R1：最后一块已完全冲刷进内核，立即置位 completed 返回成功。
        guard.completed = true;
        drop(guard);
        if self.has_pending_write() {
            let _ = self.try_drive_pending_write();
        }
        Ok(payload.len())
    }

    /// **完全取消安全**地接收一条完整 WebSocket 消息（自动拼合分片、自动回复 `Ping`、优雅处理对端 `Close`）。
    pub async fn recv_message(
        &self,
        timeout: Duration,
        payload_out: &mut ReusableBuf,
    ) -> Result<WsOpcode> {
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        match self
            .recv_message_until(deadline_ns, false, WsRecvWriteMode::Standalone, payload_out)
            .await?
        {
            WsRecvStep::Message(op) => Ok(op),
            WsRecvStep::NeedWriteFlush => {
                unreachable!("standalone recv never returns NeedWriteFlush")
            }
        }
    }

    /// 优雅收尾期专用 WebSocket 接收。
    pub async fn recv_message_draining(
        &self,
        timeout: Duration,
        payload_out: &mut ReusableBuf,
    ) -> Result<WsOpcode> {
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        match self
            .recv_message_until(deadline_ns, true, WsRecvWriteMode::Standalone, payload_out)
            .await?
        {
            WsRecvStep::Message(op) => Ok(op),
            WsRecvStep::NeedWriteFlush => {
                unreachable!("standalone recv never returns NeedWriteFlush")
            }
        }
    }

    /// 接收核心驱动：拆分为帧头解析、控制帧处理、数据帧拼装三段，全程遵守执行器 `coop` 预算。
    pub(crate) async fn recv_message_until(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        write_mode: WsRecvWriteMode,
        payload_out: &mut ReusableBuf,
    ) -> Result<WsRecvStep> {
        let mut turn = 0usize;
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            if write_mode == WsRecvWriteMode::NotifyIfNeeded
                && self.has_pending_write()
                && self.try_drive_pending_write()? != WsWriteDriveStatus::Done
            {
                return Ok(WsRecvStep::NeedWriteFlush);
            }
            if self.state.borrow().close_received {
                return self.finish_close_reply(deadline_ns, write_mode).await;
            }

            let need_header = self.state.borrow().in_frame.is_none();
            if need_header
                && !self
                    .recv_frame_header(
                        deadline_ns,
                        allow_during_drain,
                        write_mode,
                        &mut turn,
                        payload_out.max_cap(),
                    )
                    .await?
            {
                continue;
            }

            let is_ctrl = self
                .state
                .borrow()
                .in_frame
                .expect("in_frame present")
                .is_ctrl;
            if is_ctrl {
                if let Some(step) = self
                    .handle_control_frame(deadline_ns, allow_during_drain, write_mode, &mut turn)
                    .await?
                {
                    return Ok(step);
                }
            } else if let Some(op) = self
                .recv_data_frame(
                    deadline_ns,
                    allow_during_drain,
                    write_mode,
                    &mut turn,
                    payload_out,
                )
                .await?
            {
                return Ok(WsRecvStep::Message(op));
            }
        }
    }

    /// 阶段 1：读取并校验下一 WebSocket 帧头，返回 `Ok(true)` 表示已建立 `in_frame`，`Ok(false)` 表示写分支先行完成需重查状态。
    async fn recv_frame_header(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        write_mode: WsRecvWriteMode,
        turn: &mut usize,
        out_cap: usize,
    ) -> Result<bool> {
        let cur_turn = *turn;
        *turn = turn.wrapping_add(1);
        let hdr_opt = self
            .recv_or_drive_write(
                deadline_ns,
                allow_during_drain,
                write_mode,
                cur_turn,
                |slice| match parse_server_frame_header(slice) {
                    Ok(Some((consumed, h))) => Ok(ParseDecision::Emit(consumed, h)),
                    Ok(None) => Ok(ParseDecision::Incomplete),
                    Err(err) => {
                        self.state.borrow_mut().poisoned = true;
                        Err(err)
                    }
                },
            )
            .await
            .inspect_err(|_| {
                if self.state.borrow().poisoned {
                    self.poison_and_wake();
                }
            })?;
        let Some(hdr) = hdr_opt else {
            return Ok(false);
        };

        let is_ctrl = (hdr.opcode & 0x08) != 0;
        let hdr_err: Option<MidgeError> = {
            let mut st = self.state.borrow_mut();
            let mut err_out = None;
            if !is_ctrl {
                match hdr.opcode {
                    OP_TEXT => {
                        if st.msg_opcode.is_some() {
                            err_out =
                                Some(MidgeError::protocol_static("分片未结束收到新的 Text 帧"));
                        } else {
                            st.msg_opcode = Some(WsOpcode::Text);
                            st.utf8.reset();
                        }
                    }
                    OP_BINARY => {
                        if st.msg_opcode.is_some() {
                            err_out =
                                Some(MidgeError::protocol_static("分片未结束收到新的 Binary 帧"));
                        } else {
                            st.msg_opcode = Some(WsOpcode::Binary);
                            st.utf8.reset();
                        }
                    }
                    OP_CONT => {
                        if st.msg_opcode.is_none() {
                            err_out =
                                Some(MidgeError::protocol_static("收到孤立的 Continuation 帧"));
                        }
                    }
                    _ => {
                        err_out = Some(MidgeError::protocol_static("未知 WebSocket 数据帧 opcode"))
                    }
                }
                if err_out.is_none() {
                    let current_len = st.partial_msg.as_ref().map_or(0, ReusableBuf::len);
                    match current_len.checked_add(hdr.payload_len) {
                        Some(total) if total <= out_cap => {}
                        other => {
                            err_out = Some(MidgeError::BufOverflow {
                                max_cap: out_cap,
                                attempted: other.unwrap_or(usize::MAX),
                            });
                        }
                    }
                }
            }
            if err_out.is_none() {
                st.in_frame = Some(WsInFlightFrame {
                    fin: hdr.fin,
                    opcode: hdr.opcode,
                    is_ctrl,
                    remaining: hdr.payload_len,
                    ctrl_buf: [0u8; 125],
                    ctrl_len: 0,
                });
            }
            err_out
        };
        if let Some(err) = hdr_err {
            self.poison_and_wake();
            return Err(err);
        }
        Ok(true)
    }

    /// 阶段 2：读取控制帧载荷并处理 `Ping` / `Pong` / `Close`（R4：对端任意 Close 均优雅处理返回 `Closed`）。
    async fn handle_control_frame(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        write_mode: WsRecvWriteMode,
        turn: &mut usize,
    ) -> Result<Option<WsRecvStep>> {
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            let rem = self
                .state
                .borrow()
                .in_frame
                .expect("in_frame present")
                .remaining;
            if rem == 0 {
                break;
            }
            let cur_turn = *turn;
            *turn = turn.wrapping_add(1);
            let got = self
                .recv_or_drive_write(
                    deadline_ns,
                    allow_during_drain,
                    write_mode,
                    cur_turn,
                    |slice| {
                        if slice.is_empty() {
                            return Ok(ParseDecision::Incomplete);
                        }
                        let mut st = self.state.borrow_mut();
                        let f = st.in_frame.as_mut().expect("in_frame present");
                        let n = slice.len().min(f.remaining);
                        f.ctrl_buf[f.ctrl_len..f.ctrl_len + n].copy_from_slice(&slice[..n]);
                        f.ctrl_len += n;
                        f.remaining -= n;
                        Ok(ParseDecision::Emit(n, n))
                    },
                )
                .await?;
            let Some(n) = got else {
                return Ok(None);
            };
            coop::consume_bytes(n);
        }

        let ctrl = self
            .state
            .borrow_mut()
            .in_frame
            .take()
            .expect("in_frame present");
        coop::consume_ops(1);
        match ctrl.opcode {
            OP_PING => {
                self.state.borrow_mut().pending_pong = Some((ctrl.ctrl_buf, ctrl.ctrl_len));
                match write_mode {
                    WsRecvWriteMode::ExternalDriverActive => {}
                    WsRecvWriteMode::NotifyIfNeeded => {
                        if self.try_drive_pending_write()? != WsWriteDriveStatus::Done {
                            return Ok(Some(WsRecvStep::NeedWriteFlush));
                        }
                    }
                    WsRecvWriteMode::Standalone => {
                        if !coop::is_exhausted() {
                            let _ = self.try_drive_pending_write()?;
                        }
                    }
                }
                Ok(None)
            }
            OP_PONG => Ok(None),
            OP_CLOSE => {
                // R4：对端 Close（含非标准关闭码或非 UTF-8 原因文本）一律按正常关闭处理，
                // 合法关闭码原样回显，否则回 1000（Normal Closure），绝不毒化连接误报协议错误。
                let reply_code = if ctrl.ctrl_len >= 2 {
                    let code = u16::from_be_bytes([ctrl.ctrl_buf[0], ctrl.ctrl_buf[1]]);
                    if is_valid_ws_close_code(code) {
                        [ctrl.ctrl_buf[0], ctrl.ctrl_buf[1]]
                    } else {
                        1000u16.to_be_bytes()
                    }
                } else {
                    1000u16.to_be_bytes()
                };
                {
                    let mut st = self.state.borrow_mut();
                    st.close_received = true;
                    if st.close_state == WsCloseState::Open {
                        st.pending_close_reply = Some(reply_code);
                        st.close_state = WsCloseState::QueuedOrSending;
                    }
                }
                self.finish_close_reply(deadline_ns, write_mode)
                    .await
                    .map(Some)
            }
            _ => {
                self.poison_and_wake();
                Err(MidgeError::protocol_static("未知 WebSocket 控制帧 opcode"))
            }
        }
    }

    /// 阶段 3：消费数据帧载荷（单段整帧零分配快路径；跨段/分片增量拼装并在交付后自动释放 >16 KiB 大缓冲）。
    async fn recv_data_frame(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        write_mode: WsRecvWriteMode,
        turn: &mut usize,
        payload_out: &mut ReusableBuf,
    ) -> Result<Option<WsOpcode>> {
        // 先核验总长度不超过调用方 payload_out 上限。
        {
            let mut st = self.state.borrow_mut();
            let cur_len = st.partial_msg.as_ref().map_or(0, ReusableBuf::len);
            let rem = st.in_frame.expect("in_frame present").remaining;
            if cur_len
                .checked_add(rem)
                .is_none_or(|t| t > payload_out.max_cap())
            {
                let attempted = cur_len.saturating_add(rem);
                if let Some(buf) = st.partial_msg.as_mut() {
                    buf.clear();
                }
                st.maybe_release_partial_msg();
                st.in_frame = None;
                st.msg_opcode = None;
                drop(st);
                self.poison_and_wake();
                return Err(MidgeError::BufOverflow {
                    max_cap: payload_out.max_cap(),
                    attempted,
                });
            }
            // 若上次遗留的 partial_msg 容量小于新 payload_out，原地扩容迁移。
            if let Some(ref p) = st.partial_msg
                && p.max_cap() < payload_out.max_cap()
            {
                if p.is_empty() {
                    st.partial_msg = None;
                } else {
                    let mut grown = ReusableBuf::with_capacity(payload_out.max_cap());
                    grown.try_extend_from_slice(p.as_slice())?;
                    st.partial_msg = Some(grown);
                }
            }
        }

        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            let rem = self
                .state
                .borrow()
                .in_frame
                .expect("in_frame present")
                .remaining;
            if rem == 0 {
                break;
            }
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            let budget_rem = coop::bytes_remaining().max(1);
            let cur_turn = *turn;
            *turn = turn.wrapping_add(1);
            let step_opt = self
                .recv_or_drive_write(
                    deadline_ns,
                    allow_during_drain,
                    write_mode,
                    cur_turn,
                    |slice| {
                        let mut st = self.state.borrow_mut();
                        if st.poisoned {
                            return Err(MidgeError::protocol_static(
                                "WebSocket 连接已因先前协议或溢出错误失效",
                            ));
                        }
                        if slice.is_empty() {
                            return Ok(ParseDecision::Incomplete);
                        }
                        let f = st.in_frame.expect("in_frame present");
                        let n = slice.len().min(f.remaining).min(budget_rem);
                        let partial_empty =
                            st.partial_msg.as_ref().is_none_or(ReusableBuf::is_empty);
                        let opcode = st.msg_opcode.unwrap_or(WsOpcode::Binary);
                        let mut next_utf8 = st.utf8;
                        if opcode == WsOpcode::Text && !next_utf8.push(&slice[..n]) {
                            st.poisoned = true;
                            return Err(MidgeError::protocol_static(
                                "WebSocket Text 帧包含非法 UTF-8",
                            ));
                        }
                        if f.fin && partial_empty && n == f.remaining {
                            if opcode == WsOpcode::Text && !next_utf8.finish() {
                                st.poisoned = true;
                                return Err(MidgeError::protocol_static(
                                    "WebSocket Text 帧尾部包含截断 UTF-8 序列",
                                ));
                            }
                            st.utf8 = next_utf8;
                            payload_out.clear();
                            payload_out.try_extend_from_slice(&slice[..n])?;
                            st.in_frame = None;
                            st.msg_opcode = None;
                            return Ok(ParseDecision::Emit(n, (n, Some(opcode))));
                        }
                        st.utf8 = next_utf8;
                        let cap = payload_out.max_cap();
                        let partial = st
                            .partial_msg
                            .get_or_insert_with(|| ReusableBuf::with_capacity(cap));
                        if partial.try_extend_from_slice(&slice[..n]).is_err() {
                            let attempted = partial.len().saturating_add(n);
                            st.poisoned = true;
                            return Err(MidgeError::BufOverflow {
                                max_cap: cap,
                                attempted,
                            });
                        }
                        if let Some(in_f) = st.in_frame.as_mut() {
                            in_f.remaining -= n;
                        }
                        Ok(ParseDecision::Emit(n, (n, None)))
                    },
                )
                .await
                .inspect_err(|_| {
                    if self.state.borrow().poisoned {
                        self.poison_and_wake();
                    }
                })?;
            let Some((consumed_bytes, maybe_op)) = step_opt else {
                return Ok(None);
            };
            coop::consume_bytes(consumed_bytes);
            if let Some(op) = maybe_op {
                return Ok(Some(op));
            }
        }

        let fin = self.state.borrow().in_frame.expect("in_frame present").fin;
        if !fin {
            self.state.borrow_mut().in_frame = None;
            coop::consume_ops(1);
            return Ok(None);
        }

        let deliver_res: Result<WsOpcode> = {
            let mut st = self.state.borrow_mut();
            let opcode = st.msg_opcode.unwrap_or(WsOpcode::Binary);
            if opcode == WsOpcode::Text && !st.utf8.finish() {
                if let Some(buf) = st.partial_msg.as_mut() {
                    buf.clear();
                }
                st.maybe_release_partial_msg();
                st.in_frame = None;
                st.msg_opcode = None;
                Err(MidgeError::protocol_static(
                    "WebSocket Text 帧尾部包含截断 UTF-8 序列",
                ))
            } else {
                payload_out.clear();
                if let Some(buf) = st.partial_msg.as_mut()
                    && !buf.is_empty()
                {
                    if buf.max_cap() == payload_out.max_cap() {
                        std::mem::swap(buf, payload_out);
                        buf.clear();
                    } else {
                        payload_out.try_extend_from_slice(buf.as_slice())?;
                        buf.clear();
                    }
                }
                // R8b：交付后若保留的空 partial_msg 容量 > 16 KiB，立即释放回 None 防常驻内存。
                st.maybe_release_partial_msg();
                st.in_frame = None;
                st.msg_opcode = None;
                Ok(opcode)
            }
        };
        match deliver_res {
            Ok(op) => Ok(Some(op)),
            Err(err) => {
                self.poison_and_wake();
                Err(err)
            }
        }
    }

    async fn finish_close_reply(
        &self,
        deadline_ns: u64,
        write_mode: WsRecvWriteMode,
    ) -> Result<WsRecvStep> {
        loop {
            self.check_live(Some(deadline_ns), true)?;
            if self.state.borrow().close_state == WsCloseState::Flushed {
                return Err(MidgeError::Closed);
            }
            match write_mode {
                WsRecvWriteMode::ExternalDriverActive => {
                    let wait_close = std::future::poll_fn(|cx| {
                        let mut st = self.state.borrow_mut();
                        if st.poisoned {
                            return Poll::Ready(Err(MidgeError::protocol_static(
                                "WebSocket 连接已因先前协议或溢出错误失效",
                            )));
                        }
                        if st.close_state == WsCloseState::Flushed {
                            return Poll::Ready(Err(MidgeError::Closed));
                        }
                        st.state_waker = Some(cx.waker().clone());
                        Poll::Pending
                    });
                    match select2(wait_close, self.sleep_until(deadline_ns, true)).await {
                        Either2::First(res) => return res,
                        Either2::Second(Ok(())) => return Err(MidgeError::Timeout),
                        Either2::Second(Err(err)) => return Err(err),
                    }
                }
                WsRecvWriteMode::NotifyIfNeeded => {
                    if self.try_drive_pending_write()? == WsWriteDriveStatus::Done {
                        continue;
                    }
                    return Ok(WsRecvStep::NeedWriteFlush);
                }
                WsRecvWriteMode::Standalone => {
                    self.drive_pending_write(deadline_ns, true).await?;
                }
            }
        }
    }

    async fn recv_or_drive_write<T, F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        write_mode: WsRecvWriteMode,
        turn: usize,
        parser: F,
    ) -> Result<Option<T>>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        if write_mode == WsRecvWriteMode::Standalone {
            let can_drive_now =
                !self.state.borrow().streaming_write_active && self.has_pending_write();
            if can_drive_now {
                let drain_ok = allow_during_drain
                    || self.state.borrow().close_received
                    || self.state.borrow().close_state == WsCloseState::QueuedOrSending;
                let read_fut =
                    self.recv_transport_until(deadline_ns, allow_during_drain, false, parser);
                let flush_fut = self.drive_pending_write(deadline_ns, drain_ok);
                return match select2_fair((turn & 1) as u8, read_fut, flush_fut).await {
                    Either2::First(res) => res.map(Some),
                    Either2::Second(Ok(())) => Ok(None),
                    Either2::Second(Err(err)) => Err(err),
                };
            }
            let drive_tls_writes = !self.state.borrow().streaming_write_active;
            let read_fut = self.recv_transport_until(
                deadline_ns,
                allow_during_drain,
                drive_tls_writes,
                parser,
            );
            let wake_tx = std::future::poll_fn(|cx| {
                if !self.state.borrow().streaming_write_active && self.has_pending_write() {
                    return Poll::Ready(());
                }
                self.state.borrow_mut().state_waker = Some(cx.waker().clone());
                Poll::Pending
            });
            return match select2(read_fut, wake_tx).await {
                Either2::First(res) => res.map(Some),
                Either2::Second(()) => Ok(None),
            };
        }

        let drive_tls_writes = write_mode != WsRecvWriteMode::ExternalDriverActive
            && !self.state.borrow().streaming_write_active;
        self.recv_transport_until(deadline_ns, allow_during_drain, drive_tls_writes, parser)
            .await
            .map(Some)
    }

    async fn recv_transport_until<T, F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        #[allow(unused_variables)] drive_tls_writes: bool,
        parser: F,
    ) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        match &self.transport {
            WsTransport::Plain(tcp) => {
                tcp.recv_decide_until(deadline_ns, allow_during_drain, parser)
                    .await
            }
            #[cfg(feature = "tls")]
            WsTransport::Tls(tls) => {
                tls.recv_decide_until_mode(
                    deadline_ns,
                    allow_during_drain,
                    drive_tls_writes,
                    parser,
                )
                .await
            }
        }
    }
}

fn is_valid_ws_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            matches!(
                b,
                b'0'..=b'9'
                    | b'A'..=b'Z'
                    | b'a'..=b'z'
                    | b'!'
                    | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'-'
                    | b'.'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'|'
                    | b'~'
            )
        })
}

fn is_valid_ws_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

#[derive(Debug, Clone, Copy)]
struct WsFrameHeader {
    fin: bool,
    opcode: u8,
    payload_len: usize,
}

fn parse_server_frame_header(slice: &[u8]) -> Result<Option<(usize, WsFrameHeader)>> {
    if slice.len() < 2 {
        return Ok(None);
    }
    if (slice[0] & 0x70) != 0 {
        return Err(MidgeError::protocol_static(
            "WebSocket 帧包含未协商的非零 RSV 保留位",
        ));
    }
    let fin = (slice[0] & 0x80) != 0;
    let opcode = slice[0] & 0x0F;
    if (slice[1] & 0x80) != 0 {
        return Err(MidgeError::protocol_static(
            "RFC 6455 禁止服务端向客户端发送带掩码的帧",
        ));
    }
    let len7 = (slice[1] & 0x7F) as usize;
    let is_ctrl = (opcode & 0x08) != 0;
    if is_ctrl {
        if !matches!(opcode, OP_CLOSE | OP_PING | OP_PONG) {
            return Err(MidgeError::protocol_static(
                "非法或保留的 WebSocket 控制帧 opcode",
            ));
        }
        if !fin {
            return Err(MidgeError::protocol_static("RFC 6455 禁止控制帧分片"));
        }
        if len7 >= 126 {
            return Err(MidgeError::protocol_static(
                "WebSocket 控制帧载荷长度不得超过 125 字节",
            ));
        }
    } else if !matches!(opcode, OP_CONT | OP_TEXT | OP_BINARY) {
        return Err(MidgeError::protocol_static(
            "非法或保留的 WebSocket 数据帧 opcode",
        ));
    }

    let mut pos = 2usize;
    let payload_len = if len7 < 126 {
        len7
    } else if len7 == 126 {
        if slice.len() < pos + 2 {
            return Ok(None);
        }
        let v = u16::from_be_bytes([slice[pos], slice[pos + 1]]) as usize;
        if v < 126 {
            return Err(MidgeError::protocol_static(
                "WebSocket 16 位帧长未使用最短编码",
            ));
        }
        pos += 2;
        v
    } else {
        if slice.len() < pos + 8 {
            return Ok(None);
        }
        if (slice[pos] & 0x80) != 0 {
            return Err(MidgeError::protocol_static(
                "WebSocket 64 位帧长最高位 MSB 必须为 0",
            ));
        }
        let raw_u64 = u64::from_be_bytes(slice[pos..pos + 8].try_into().expect("8 bytes"));
        if raw_u64 <= u64::from(u16::MAX) {
            return Err(MidgeError::protocol_static(
                "WebSocket 64 位帧长未使用最短编码",
            ));
        }
        pos += 8;
        usize::try_from(raw_u64).map_err(|_| MidgeError::protocol_static("WebSocket 帧长溢出"))?
    };

    Ok(Some((
        pos,
        WsFrameHeader {
            fin,
            opcode,
            payload_len,
        },
    )))
}

#[inline]
fn fill_random_bytes(dst: &mut [u8]) -> Result<()> {
    getrandom::getrandom(dst).map_err(|_| MidgeError::protocol_static("系统强随机数生成器不可用"))
}

#[inline]
fn has_ws_token(header_val: &[u8], target: &[u8]) -> bool {
    header_val.split(|&b| b == b',').any(|part| {
        let mut s = part;
        while let Some(&first) = s.first() {
            if first == b' ' || first == b'\t' {
                s = &s[1..];
            } else {
                break;
            }
        }
        while let Some(&last) = s.last() {
            if last == b' ' || last == b'\t' {
                s = &s[..s.len() - 1];
            } else {
                break;
            }
        }
        s.eq_ignore_ascii_case(target)
    })
}

#[inline]
fn encode_client_header(opcode: u8, mask_key: [u8; 4], payload_len: usize) -> ([u8; 14], usize) {
    let mut header = [0u8; 14];
    header[0] = 0x80 | (opcode & 0x0F);
    let mut pos = 1usize;
    if payload_len < 126 {
        header[pos] = 0x80 | (payload_len as u8);
        pos += 1;
    } else if payload_len <= u16::MAX as usize {
        header[pos] = 0x80 | 126;
        pos += 1;
        header[pos..pos + 2].copy_from_slice(&(payload_len as u16).to_be_bytes());
        pos += 2;
    } else {
        header[pos] = 0x80 | 127;
        pos += 1;
        header[pos..pos + 8].copy_from_slice(&(payload_len as u64).to_be_bytes());
        pos += 8;
    }
    header[pos..pos + 4].copy_from_slice(&mask_key);
    pos += 4;
    (header, pos)
}

fn encode_client_frame(
    wb: &mut ReusableBuf,
    opcode: u8,
    mask_key: [u8; 4],
    payload: &[u8],
) -> Result<()> {
    wb.try_push(0x80 | (opcode & 0x0F))?;
    let len = payload.len();
    if len < 126 {
        wb.try_push(0x80 | (len as u8))?;
    } else if len <= u16::MAX as usize {
        wb.try_push(0x80 | 126)?;
        wb.try_put_u16_be(len as u16)?;
    } else {
        wb.try_push(0x80 | 127)?;
        wb.try_put_u64_be(len as u64)?;
    }
    wb.try_extend_from_slice(&mask_key)?;
    let start = wb.len();
    wb.try_extend_from_slice(payload)?;
    apply_mask_fast(&mut wb.as_mut_slice()[start..], mask_key);
    Ok(())
}

#[inline]
fn rotate_mask(mask: [u8; 4], offset: usize) -> [u8; 4] {
    let s = offset & 3;
    [
        mask[s],
        mask[(s + 1) & 3],
        mask[(s + 2) & 3],
        mask[(s + 3) & 3],
    ]
}

#[inline]
fn apply_mask_fast(data: &mut [u8], mask: [u8; 4]) {
    let mask8 = [
        mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3],
    ];
    let mask_u64 = u64::from_ne_bytes(mask8);
    let (chunks, remainder) = data.as_chunks_mut::<8>();
    for chunk in chunks {
        let v = u64::from_ne_bytes(*chunk);
        *chunk = (v ^ mask_u64).to_ne_bytes();
    }
    for (i, b) in remainder.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
}

fn compute_ws_accept(client_key_b64: &str) -> String {
    let mut input = Vec::with_capacity(client_key_b64.len() + WS_MAGIC_GUID.len());
    input.extend_from_slice(client_key_b64.as_bytes());
    input.extend_from_slice(WS_MAGIC_GUID.as_bytes());
    let digest = sha1_digest(&input);
    base64_encode(&digest)
}

fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).next_multiple_of(64));
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 80];
    for block in padded.as_chunks::<64>().0 {
        for (i, slot) in w[..16].iter_mut().enumerate() {
            let off = i * 4;
            *slot =
                u32::from_be_bytes([block[off], block[off + 1], block[off + 2], block[off + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let triple = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
#[path = "ws_tests.rs"]
mod tests;
