//! 可选非阻塞单核 TLS 传输层（基于 `rustls` + `ring`，默认不启用）。
//!
//! 设计特点：
//! 1. 直接复用自家 `TcpHandle`（`mio` Reactor、`gnet` 共享热缓冲、精准 wire 时间戳与 Drop 自动回收），
//!    不增加 `ConnHot` 体积（仍严格保持 32B 半缓存行）；
//! 2. 单任务单 Waker 模型：正常大小写帧原子入队 + 异步冲刷，在 `select2` 中被取消不毒化连接；
//!    仅超过 `pending_plain_cap` 的超大流式写入在中途被取消时才毒化写端；
//! 3. 统一使用执行器级 `coop` 预算（64 ops / 256 KiB）防止单连接独占单核；
//! 4. 背压期大缓冲排空后自动释放回 `None`，避免单次大包在万级 Bot 上永久常驻内存。

use std::cell::RefCell;
use std::io::{self, Write};
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore, SignatureScheme,
};

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::runtime::ParseDecision;
use crate::runtime::coop;
use crate::runtime::ctx::{TcpHandle, yield_once};

/// `pending_plain` 排空后若容量超过该阈值则释放回 `None`，防止单次大包在万级 Bot 上常驻内存。
const PENDING_PLAIN_SHRINK_THRESHOLD: usize = 16 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TlsWriteDriveStatus {
    Done,
    Backpressured,
    BudgetExhausted,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CipherFlushStatus {
    Drained,
    Backpressured,
    BudgetExhausted,
}

/// TLS 客户端配置句柄（可在同进程全部 Bot 间共享一份 `Arc`，零重复初始化开销）。
#[derive(Clone)]
pub struct TlsConfig {
    inner: Arc<ClientConfig>,
}

/// 统一封装 `ring` 加密后端（无需 cmake/perl 即可在 macOS/Linux 零依赖编译）。
#[allow(deprecated)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

impl TlsConfig {
    /// 使用内置 `webpki-roots` 标准根证书构造安全 TLS 配置（适合公网 HTTPS / TLS 服务）。
    pub fn with_webpki_roots() -> Self {
        let provider = Arc::new(ring_provider());
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("ring 支持默认 TLS 协议版本")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self {
            inner: Arc::new(cfg),
        }
    }

    /// 构造跳过服务端证书校验的 TLS 配置（仅限内网自签证书压测环境，切勿用于公网敏感场景）。
    pub fn insecure_skip_verify() -> Self {
        let provider = Arc::new(ring_provider());
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("ring 支持默认 TLS 协议版本")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
            .with_no_client_auth();
        Self {
            inner: Arc::new(cfg),
        }
    }

    /// 包装业务自定义的 `rustls::ClientConfig`（如私有 CA 或双向 mTLS 证书）。
    pub fn from_rustls(config: Arc<ClientConfig>) -> Self {
        Self { inner: config }
    }

    /// 获取底层 `Arc<ClientConfig>`。
    pub fn inner(&self) -> &Arc<ClientConfig> {
        &self.inner
    }
}

#[derive(Debug)]
struct NoCertificateVerification;

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        ring_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// 将定长栈切片适配为 `std::io::Write` 供 `rustls::write_tls` 分块产出密文（绝不因单块满报错）。
struct SliceChunkWriter<'a> {
    buf: &'a mut [u8],
    written: usize,
}

impl Write for SliceChunkWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let avail = self.buf.len().saturating_sub(self.written);
        if avail == 0 {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "chunk full"));
        }
        let n = data.len().min(avail);
        self.buf[self.written..self.written + n].copy_from_slice(&data[..n]);
        self.written += n;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct TlsInner {
    tls: ClientConnection,
    plain_read_buf: ReusableBuf,
    encode_scratch: ReusableBuf,
    pending_cipher: ReusableBuf,
    /// 写背压期间跨轮暂存的待加密明文（按需分配，排空后超 16 KiB 自动释放回 `None`）。
    pending_plain: Option<ReusableBuf>,
    plain_in_use: bool,
    encode_in_use: bool,
    /// 仅当超过 `pending_plain_cap` 的超大流式写入正在分段推进时置 true。
    streaming_write_active: bool,
    write_shutdown: bool,
    write_poisoned: bool,
    /// 单任务统一状态唤醒槽（写队列入队、流式写释放等状态变化统一唤醒）。
    state_waker: Option<Waker>,
    skip_remaining: usize,
    clean_eof: bool,
    truncated_eof: bool,
    /// TLS 记录 5 字节包头与正文剩余字节跟踪器（用于识别是否仅摄入了半条 TLS 记录）。
    record_hdr: [u8; 5],
    record_hdr_seen: u8,
    record_body_remaining: usize,
}

impl TlsInner {
    #[inline]
    fn track_tls_cipher_bytes(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            if self.record_body_remaining > 0 {
                let take = bytes.len().min(self.record_body_remaining);
                self.record_body_remaining -= take;
                bytes = &bytes[take..];
            } else {
                let need = 5usize - usize::from(self.record_hdr_seen);
                let take = bytes.len().min(need);
                let start = usize::from(self.record_hdr_seen);
                self.record_hdr[start..start + take].copy_from_slice(&bytes[..take]);
                self.record_hdr_seen += take as u8;
                bytes = &bytes[take..];
                if self.record_hdr_seen == 5 {
                    self.record_body_remaining =
                        usize::from(u16::from_be_bytes([self.record_hdr[3], self.record_hdr[4]]));
                    self.record_hdr_seen = 0;
                }
            }
        }
    }

    #[inline]
    fn has_incomplete_tls_record(&self) -> bool {
        self.record_hdr_seen > 0 || self.record_body_remaining > 0
    }

    #[inline]
    fn maybe_release_pending_plain(&mut self) {
        if let Some(buf) = self.pending_plain.as_ref()
            && buf.is_empty()
            && buf.max_cap() > PENDING_PLAIN_SHRINK_THRESHOLD
        {
            self.pending_plain = None;
        }
    }
}

/// 仅用于超过 `pending_plain_cap` 的超大流式写入：部分字节已提交且未完成即被取消时毒化写端。
struct TlsStreamWriteGuard<'a> {
    inner: &'a RefCell<TlsInner>,
    committed_any: bool,
    completed: bool,
}

impl<'a> TlsStreamWriteGuard<'a> {
    fn acquire(inner: &'a RefCell<TlsInner>) -> Result<Self> {
        let mut st = inner.borrow_mut();
        if st.write_poisoned {
            return Err(MidgeError::protocol_static(
                "TLS 连接因先前超大流式写入被中断已失效",
            ));
        }
        if st.write_shutdown {
            return Err(MidgeError::Closed);
        }
        if st.streaming_write_active {
            return Err(MidgeError::Backpressure);
        }
        st.streaming_write_active = true;
        Ok(Self {
            inner,
            committed_any: false,
            completed: false,
        })
    }
}

impl Drop for TlsStreamWriteGuard<'_> {
    fn drop(&mut self) {
        let wake = {
            let mut st = self.inner.borrow_mut();
            st.streaming_write_active = false;
            if self.committed_any && !self.completed {
                st.write_poisoned = true;
            }
            st.state_waker.take()
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}

/// RAII 归还守卫：防止编码闭包 panic 或同步重入导致 `encode_scratch` 容量丢失。
struct TlsEncodeGuard<'a> {
    inner: &'a RefCell<TlsInner>,
    buf: Option<ReusableBuf>,
    owned_by_inner: bool,
}

impl<'a> TlsEncodeGuard<'a> {
    fn take(inner: &'a RefCell<TlsInner>, cap: usize) -> Self {
        let mut guard = inner.borrow_mut();
        if !guard.encode_in_use {
            guard.encode_in_use = true;
            let mut s = std::mem::take(&mut guard.encode_scratch);
            s.clear();
            Self {
                inner,
                buf: Some(s),
                owned_by_inner: true,
            }
        } else {
            Self {
                inner,
                buf: Some(ReusableBuf::with_capacity(cap)),
                owned_by_inner: false,
            }
        }
    }

    #[inline]
    fn as_mut(&mut self) -> &mut ReusableBuf {
        self.buf.as_mut().expect("tls encode buf present")
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        self.buf
            .as_ref()
            .expect("tls encode buf present")
            .as_slice()
    }
}

impl Drop for TlsEncodeGuard<'_> {
    fn drop(&mut self) {
        if let Some(mut buf) = self.buf.take() {
            buf.clear();
            if self.owned_by_inner {
                let mut inner = self.inner.borrow_mut();
                inner.encode_scratch = buf;
                inner.encode_in_use = false;
            }
        }
    }
}

/// RAII 归还守卫：防止拆包闭包 panic 或同步重入导致 `plain_read_buf` 丢失。
struct TlsPlainGuard<'a> {
    inner: &'a RefCell<TlsInner>,
    buf: Option<ReusableBuf>,
    extra_skip: usize,
}

impl<'a> TlsPlainGuard<'a> {
    fn take(inner: &'a RefCell<TlsInner>) -> Option<Self> {
        let mut guard = inner.borrow_mut();
        if guard.plain_in_use {
            return None;
        }
        guard.plain_in_use = true;
        let buf = std::mem::take(&mut guard.plain_read_buf);
        Some(Self {
            inner,
            buf: Some(buf),
            extra_skip: 0,
        })
    }

    #[inline]
    fn buf_mut(&mut self) -> &mut ReusableBuf {
        self.buf.as_mut().expect("tls plain buf present")
    }
}

impl Drop for TlsPlainGuard<'_> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            let mut inner = self.inner.borrow_mut();
            inner.skip_remaining = inner.skip_remaining.saturating_add(self.extra_skip);
            inner.plain_read_buf = buf;
            inner.plain_in_use = false;
        }
    }
}

/// 非阻塞单核 TLS 连接资源（`&self` 并发友好，支持全双工与背压安全的任意大包写）。
pub struct TlsHandle {
    tcp: TcpHandle,
    inner: RefCell<TlsInner>,
    plain_cap: usize,
}

impl TlsHandle {
    /// 在已建立的 `TcpHandle` 上执行非阻塞 TLS 握手（全流程共用单一绝对 `deadline_ns`）。
    pub(crate) async fn handshake_until(
        tcp: TcpHandle,
        server_name: &str,
        config: &TlsConfig,
        plain_buf_cap: usize,
        deadline_ns: u64,
    ) -> Result<Self> {
        let sni = ServerName::try_from(server_name.to_string())
            .map_err(|_| MidgeError::protocol_static("无效的 TLS SNI 域名或 IP 地址"))?;
        let mut tls = ClientConnection::new(Arc::clone(config.inner()), sni)
            .map_err(|e| MidgeError::protocol(format!("初始化 TLS 状态机失败: {e}")))?;

        let cap = plain_buf_cap.max(4096);
        tls.set_buffer_limit(Some(cap.max(64 * 1024)));

        let handle = Self {
            tcp,
            inner: RefCell::new(TlsInner {
                tls,
                plain_read_buf: ReusableBuf::with_capacity(cap),
                encode_scratch: ReusableBuf::with_capacity(cap),
                pending_cipher: ReusableBuf::with_capacity(cap.max(16 * 1024)),
                pending_plain: None,
                plain_in_use: false,
                encode_in_use: false,
                streaming_write_active: false,
                write_shutdown: false,
                write_poisoned: false,
                state_waker: None,
                skip_remaining: 0,
                clean_eof: false,
                truncated_eof: false,
                record_hdr: [0u8; 5],
                record_hdr_seen: 0,
                record_body_remaining: 0,
            }),
            plain_cap: cap,
        };

        handle.drive_handshake_until(deadline_ns).await?;
        Ok(handle)
    }

    async fn drive_handshake_until(&self, deadline_ns: u64) -> Result<()> {
        loop {
            self.flush_pending_until(deadline_ns, false).await?;
            let (handshaking, eof) = {
                let inner = self.inner.borrow();
                (
                    inner.tls.is_handshaking(),
                    inner.clean_eof || inner.truncated_eof,
                )
            };
            if !handshaking {
                break;
            }
            if eof {
                return Err(MidgeError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "TLS 握手尚未完成对端即关闭连接",
                )));
            }
            let _ = self
                .read_and_process_tls_until(deadline_ns, false, false)
                .await?;
        }
        self.flush_pending_until(deadline_ns, false).await
    }

    #[inline]
    fn check_live(&self, deadline_ns: Option<u64>, allow_during_drain: bool) -> Result<()> {
        if self.tcp.is_stopping_for(allow_during_drain) {
            return Err(MidgeError::Cancelled);
        }
        if let Some(dl) = deadline_ns
            && self.tcp.cached_now_ns() >= dl
        {
            return Err(MidgeError::Timeout);
        }
        Ok(())
    }

    #[inline]
    fn wake_state_waiter(&self) {
        let wake = self.inner.borrow_mut().state_waker.take();
        if let Some(w) = wake {
            w.wake();
        }
    }

    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn plain_cap(&self) -> usize {
        self.plain_cap
    }

    #[inline]
    pub(crate) fn pending_plain_cap(&self) -> usize {
        self.plain_cap.max(64 * 1024).saturating_add(64)
    }

    #[inline]
    pub(crate) fn cached_now_ns(&self) -> u64 {
        self.tcp.cached_now_ns()
    }

    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn is_stopping_for(&self, allow_during_drain: bool) -> bool {
        self.tcp.is_stopping_for(allow_during_drain)
    }

    #[cfg(feature = "ws")]
    #[inline]
    pub(crate) fn sleep_until(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> crate::runtime::ctx::SleepUntilRefFuture<'_> {
        self.tcp.sleep_until(deadline_ns, allow_during_drain)
    }

    /// 同步加密发送明文（常规小包快路径；遇写背压或达本轮 `coop` 写配额时原子暂存于 `pending_plain`，
    /// 对端持续慢导致暂存队列已满时返回 [`MidgeError::Backpressure`]）。
    pub fn send_with<F>(&self, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        let mut scratch = TlsEncodeGuard::take(&self.inner, self.plain_cap);
        writer(scratch.as_mut())?;
        let len = scratch.as_slice().len();
        if len == 0 {
            return Ok(0);
        }
        self.send_bytes(scratch.as_slice())
    }

    /// 直接同步加密发送明文字节切片（FIFO 保序；单帧超上限返 `BufOverflow`，队列背压满返 `Backpressure`）。
    pub fn send_bytes(&self, data: &[u8]) -> Result<usize> {
        self.enqueue_plain_bytes(data)?;
        Ok(data.len())
    }

    /// 原子入队完整明文切片并尽量在当前 `coop` 预算内加密冲刷：
    /// 任何未能即时写出的尾部安全留存 `pending_plain`，绝不半截提交或毒化连接。
    fn enqueue_plain_bytes(&self, data: &[u8]) -> Result<()> {
        {
            let st = self.inner.borrow();
            if st.write_poisoned {
                return Err(MidgeError::protocol_static(
                    "TLS 连接因先前超大流式写入被中断已失效",
                ));
            }
            if st.write_shutdown {
                return Err(MidgeError::Closed);
            }
            if st.streaming_write_active {
                return Err(MidgeError::Backpressure);
            }
        }
        if data.is_empty() {
            return Ok(());
        }
        let max_pending = self.pending_plain_cap();
        if data.len() > max_pending {
            return Err(MidgeError::BufOverflow {
                max_cap: max_pending,
                attempted: data.len(),
            });
        }

        // 若已有遗留队列，先尝试按本轮剩余 coop 预算非阻塞排空。
        if self.has_pending_write() {
            let _ = self.try_drive_pending_write()?;
        }

        // 若旧明文队列仍非空，按 FIFO 整包追加（空间不足返回 Backpressure 而非 BufOverflow）。
        let appended_existing = {
            let mut st = self.inner.borrow_mut();
            if let Some(buf) = st.pending_plain.as_mut()
                && !buf.is_empty()
            {
                if buf.len().saturating_add(data.len()) > max_pending {
                    return Err(MidgeError::Backpressure);
                }
                buf.try_extend_from_slice(data)?;
                true
            } else {
                false
            }
        };
        if appended_existing {
            self.wake_state_waiter();
            return Ok(());
        }

        // 快路径：在 coop 字节预算内逐块加密并立即尝试冲刷；遇背压或预算耗尽则把剩余尾部存入 pending_plain。
        let chunk_size = (self.plain_cap / 2).clamp(4096, 16 * 1024);
        let mut offset = 0usize;
        while offset < data.len() {
            if self.has_pending_write() {
                let status = self.try_drive_pending_write()?;
                if status != TlsWriteDriveStatus::Done {
                    break;
                }
            }
            let rem = coop::bytes_remaining();
            if rem == 0 {
                break;
            }
            let take = (data.len() - offset).min(chunk_size).min(rem);
            let end = offset + take;
            self.inner
                .borrow_mut()
                .tls
                .writer()
                .write_all(&data[offset..end])
                .map_err(MidgeError::Io)?;
            offset = end;
            let flush_st = self.try_flush_ciphertext_nonblocking()?;
            if flush_st != CipherFlushStatus::Drained {
                break;
            }
        }
        if offset < data.len() {
            let mut st = self.inner.borrow_mut();
            let buf = st
                .pending_plain
                .get_or_insert_with(|| ReusableBuf::with_capacity(max_pending));
            buf.try_extend_from_slice(&data[offset..])?;
        }
        if self.has_pending_write() {
            self.wake_state_waiter();
        }
        Ok(())
    }

    /// 检查连接内是否仍有待加密明文、`rustls`/`pending_cipher` 待发密文或底层 TCP 写缓冲未刷空。
    #[inline]
    pub fn has_pending_write(&self) -> bool {
        let inner = self.inner.borrow();
        inner.pending_plain.as_ref().is_some_and(|b| !b.is_empty())
            || !inner.pending_cipher.is_empty()
            || inner.tls.wants_write()
            || self.tcp.has_pending_write()
    }

    /// 检查 `pending_plain` 是否非空。
    #[inline]
    pub(crate) fn has_pending_plain(&self) -> bool {
        self.inner
            .borrow()
            .pending_plain
            .as_ref()
            .is_some_and(|b| !b.is_empty())
    }

    /// 背压安全的异步发送：
    /// - 常规大小（`<= pending_plain_cap`）采用原子入队 + 异步冲刷，即使在 `select2` 中被取消也绝不毒化连接；
    /// - 超大流式帧（`> pending_plain_cap`）自动分段加密冲刷，已提交首块后遇 `Draining` 仍允许刷完本帧。
    pub async fn send_all_bytes(&self, data: &[u8], timeout: Duration) -> Result<usize> {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.send_all_bytes_until(data, deadline, false).await
    }

    /// 背压安全的闭包异步发送。
    pub async fn send_all_with<F>(&self, timeout: Duration, writer: F) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.send_all_with_until(deadline, false, writer).await
    }

    pub(crate) async fn send_all_with_until<F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        writer: F,
    ) -> Result<usize>
    where
        F: FnOnce(&mut ReusableBuf) -> Result<()>,
    {
        self.check_live(Some(deadline_ns), allow_during_drain)?;
        let mut scratch = TlsEncodeGuard::take(&self.inner, self.plain_cap);
        writer(scratch.as_mut())?;
        let len = scratch.as_slice().len();
        if len == 0 {
            return Ok(0);
        }
        self.send_all_bytes_until(scratch.as_slice(), deadline_ns, allow_during_drain)
            .await
    }

    pub(crate) async fn send_all_bytes_until(
        &self,
        data: &[u8],
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<usize> {
        self.check_live(Some(deadline_ns), allow_during_drain)?;
        {
            let st = self.inner.borrow();
            if st.write_poisoned {
                return Err(MidgeError::protocol_static(
                    "TLS 连接因先前超大流式写入被中断已失效",
                ));
            }
            if st.write_shutdown {
                return Err(MidgeError::Closed);
            }
        }
        if data.is_empty() {
            return Ok(0);
        }

        // 路径 A（绝大多数常规帧，<= pending_plain_cap）：
        // 先等待同连接并发流式写释放 -> 原子整帧入队 -> 冲刷完毕；提交后即使进入 Draining 仍完成本帧且取消绝不毒化！
        let max_pending = self.pending_plain_cap();
        if data.len() <= max_pending {
            loop {
                self.check_live(Some(deadline_ns), allow_during_drain)?;
                if self.inner.borrow().streaming_write_active {
                    self.wait_stream_write_free(deadline_ns, allow_during_drain)
                        .await?;
                    continue;
                }
                match self.enqueue_plain_bytes(data) {
                    Ok(()) => break,
                    Err(MidgeError::Backpressure) => {
                        self.flush_pending_until(deadline_ns, allow_during_drain)
                            .await?;
                    }
                    Err(err) => return Err(err),
                }
            }
            // R1 & R2：整帧已提交入队，Draining 期间允许继续刷完（仅 ForceStopping 或超时中止）；刷完立刻返回 Ok。
            self.flush_pending_until(deadline_ns, true).await?;
            return Ok(data.len());
        }

        // 路径 B（超大流式帧，> pending_plain_cap）：先等待并发流式写并排空旧队列，再分段直写，仅中途中断时毒化。
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            if self.inner.borrow().streaming_write_active {
                self.wait_stream_write_free(deadline_ns, allow_during_drain)
                    .await?;
                continue;
            }
            if self.has_pending_write() {
                self.flush_pending_until(deadline_ns, allow_during_drain)
                    .await?;
                continue;
            }
            break;
        }
        let mut guard = TlsStreamWriteGuard::acquire(&self.inner)?;
        let chunk_size = (self.plain_cap / 2).clamp(4096, 16 * 1024);
        let mut offset = 0usize;
        while offset < data.len() {
            // R2：提交首块后允许在 Draining 窗口内把剩余分块写完，仅 ForceStopping 中止。
            let drain_ok = allow_during_drain || guard.committed_any;
            self.check_live(Some(deadline_ns), drain_ok)?;
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            let take = (data.len() - offset)
                .min(chunk_size)
                .min(coop::bytes_remaining().max(1));
            let end = offset + take;
            self.inner
                .borrow_mut()
                .tls
                .writer()
                .write_all(&data[offset..end])
                .map_err(MidgeError::Io)?;
            guard.committed_any = true;
            self.flush_pending_until_inner(deadline_ns, true, true)
                .await?;
            offset = end;
        }
        // R1：最后一块密文已全部冲刷进内核，立刻置位 completed 返回成功，不再做完成后的过期复核。
        guard.completed = true;
        Ok(data.len())
    }

    /// 显式立即冲刷待发密文与待加密明文到内核（遵守执行器级 `coop` 字节配额）；
    /// 返回 `Ok(true)` 表示已全部发出，`Ok(false)` 表示遇背压或达本轮配额仍有残余。
    pub fn flush_now(&self) -> Result<bool> {
        Ok(self.try_drive_pending_write()? == TlsWriteDriveStatus::Done)
    }

    /// 异步等待全部 TLS 密文与底层 TCP 写缓冲完全刷入内核（取消安全）。
    pub async fn flush_all(&self, timeout: Duration) -> Result<()> {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.flush_pending_until(deadline, false).await
    }

    /// 优雅收尾期专用：在 `Draining` 窗口内将待发密文完全刷入内核。
    pub async fn flush_all_draining(&self, timeout: Duration) -> Result<()> {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.flush_pending_until(deadline, true).await
    }

    /// 发送标准 TLS `close_notify` 告警并在收尾窗口内冲刷出密文，完成写端半关闭（RFC 8446 §6.1）。
    pub async fn shutdown(&self, timeout: Duration) -> Result<()> {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.check_live(Some(deadline), true)?;
        if self.inner.borrow().write_poisoned {
            return Err(MidgeError::protocol_static(
                "TLS 连接因先前超大流式写入被中断已失效",
            ));
        }
        if !self.inner.borrow().write_shutdown {
            if self.has_pending_plain() {
                self.flush_pending_until(deadline, true).await?;
            }
            self.check_live(Some(deadline), true)?;
            let mut inner = self.inner.borrow_mut();
            inner.write_shutdown = true;
            inner.tls.send_close_notify();
        }
        self.flush_pending_until(deadline, true).await
    }

    /// 供空闲态 `run_tls_duplex` 或独立 `recv_decide_with` 监听新入队的待发数据（单 Waker 零分配）。
    pub(crate) async fn wait_pending_write_queued(&self) {
        struct ClearGuard<'a>(&'a RefCell<TlsInner>);
        impl Drop for ClearGuard<'_> {
            fn drop(&mut self) {
                self.0.borrow_mut().state_waker = None;
            }
        }
        let _clear = ClearGuard(&self.inner);
        std::future::poll_fn(|cx| {
            let st = self.inner.borrow();
            if st.write_poisoned || st.streaming_write_active {
                drop(st);
                self.inner.borrow_mut().state_waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            drop(st);
            if self.has_pending_write() {
                return Poll::Ready(());
            }
            self.inner.borrow_mut().state_waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    /// 获取最近一次密文写入内核的 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_send_ns(&self) -> u64 {
        self.tcp.last_wire_send_ns()
    }

    /// 获取最近一次密文从内核到达的 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_recv_ns(&self) -> u64 {
        self.tcp.last_wire_recv_ns()
    }

    /// 获取最近一次底层实际从内核读出正数字节的时刻（纳秒），供 duplex 读活跃续期判定。
    #[inline]
    pub fn last_rx_progress_ns(&self) -> u64 {
        self.tcp.last_rx_progress_ns()
    }

    /// 零 syscall 本地状态复核：检查是否存在残余明文/密文缓冲、对端 EOF 或连接已失效（供 HTTP 响应末尾复用判断）。
    #[inline]
    pub(crate) fn has_buffered_or_closed(&self) -> bool {
        let st = self.inner.borrow();
        !st.plain_read_buf.is_empty()
            || st.clean_eof
            || st.truncated_eof
            || st.write_poisoned
            || st.has_incomplete_tls_record()
            || self.tcp.has_buffered_or_closed()
    }

    /// 非阻塞探测连接是否存在多余应用字节、对端关闭/报错或未分类的半条 TLS 记录（供 HTTP 复用前检查）：
    /// - 仅在 `tcp.has_readable()` 为真时才探测内核套接字，空闲 Keep-Alive 复用零 syscall；
    /// - 对完整无害的 TLS 1.3 控制消息（如 `NewSessionTicket` / `KeyUpdate`）原地消费保持 Keep-Alive。
    pub(crate) fn has_unexpected_application_bytes(&self, deadline_ns: u64) -> Result<bool> {
        if self.tcp.cached_now_ns() >= deadline_ns {
            return Err(MidgeError::Timeout);
        }
        {
            let inner = self.inner.borrow();
            if !inner.plain_read_buf.is_empty()
                || inner.clean_eof
                || inner.truncated_eof
                || inner.write_poisoned
            {
                return Ok(true);
            }
        }
        let _ = self.drain_decrypted_plaintext(0)?;
        {
            let inner = self.inner.borrow();
            if !inner.plain_read_buf.is_empty() || inner.clean_eof || inner.truncated_eof {
                return Ok(true);
            }
        }
        while self.tcp.has_buffered_read_bytes() {
            if self.tcp.cached_now_ns() >= deadline_ns {
                return Err(MidgeError::Timeout);
            }
            let mut consumed_total = 0usize;
            let mut tls_failed = false;
            self.tcp.consume_buffered_read_bytes(|cipher_slice| {
                let mut inner = self.inner.borrow_mut();
                let mut cursor = cipher_slice;
                let before = cursor.len();
                match inner.tls.read_tls(&mut cursor) {
                    Ok(0) => Ok(0),
                    Ok(_) => {
                        let consumed = before - cursor.len();
                        consumed_total = consumed;
                        inner.track_tls_cipher_bytes(&cipher_slice[..consumed]);
                        if inner.tls.process_new_packets().is_err() {
                            tls_failed = true;
                        }
                        Ok(consumed)
                    }
                    Err(_) => {
                        tls_failed = true;
                        Ok(0)
                    }
                }
            })?;
            if tls_failed {
                return Ok(true);
            }
            let _ = self.drain_decrypted_plaintext(0)?;
            {
                let inner = self.inner.borrow();
                if !inner.plain_read_buf.is_empty() || inner.clean_eof || inner.truncated_eof {
                    return Ok(true);
                }
            }
            if consumed_total == 0 {
                return Ok(true);
            }
        }
        // R7：仅当底层 TCP 曾报告可读事件时才探测内核套接字，空闲 Keep-Alive 复用零 syscall。
        if self.tcp.has_readable() {
            let mut probe_buf = [0u8; 4096];
            let mut saw_would_block = false;
            for _ in 0..8 {
                if self.tcp.cached_now_ns() >= deadline_ns {
                    return Err(MidgeError::Timeout);
                }
                let n = match self.tcp.try_read_nonblocking(&mut probe_buf) {
                    Ok(0) => {
                        saw_would_block = true;
                        break;
                    }
                    Ok(n) => n,
                    Err(_) => return Ok(true),
                };
                let mut cursor = &probe_buf[..n];
                let failed = {
                    let mut inner = self.inner.borrow_mut();
                    let before = cursor.len();
                    match inner.tls.read_tls(&mut cursor) {
                        Ok(_) => {
                            let consumed = before - cursor.len();
                            inner.track_tls_cipher_bytes(&probe_buf[..consumed]);
                            consumed != n || inner.tls.process_new_packets().is_err()
                        }
                        Err(_) => true,
                    }
                };
                if failed {
                    return Ok(true);
                }
                let _ = self.drain_decrypted_plaintext(0)?;
                {
                    let inner = self.inner.borrow();
                    if !inner.plain_read_buf.is_empty() || inner.clean_eof || inner.truncated_eof {
                        return Ok(true);
                    }
                }
            }
            if !saw_would_block {
                return Ok(true);
            }
        }
        if self.inner.borrow().has_incomplete_tls_record() {
            return Ok(true);
        }
        let wants_flush = {
            let st = self.inner.borrow();
            st.tls.wants_write() && !st.streaming_write_active
        };
        Ok(wants_flush && self.try_flush_ciphertext_nonblocking().is_err())
    }

    /// 零拷贝流式解密并按 `ParseDecision` 拆包（支持 `Skip` / `SkipStreaming` 与单一总超时截止时间）。
    pub async fn recv_decide_with<T, F>(&self, timeout: Duration, parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.recv_decide_until(deadline, false, parser).await
    }

    /// 优雅收尾期专用 TLS 拆包接收。
    pub async fn recv_decide_draining<T, F>(&self, timeout: Duration, parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let deadline = self
            .tcp
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        self.recv_decide_until(deadline, true, parser).await
    }

    /// 兼容简化版流式解密拆包。
    pub async fn recv_parse_with<T, F>(&self, timeout: Duration, mut parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<Option<(usize, T)>>,
    {
        self.recv_decide_with(timeout, |slice| match parser(slice)? {
            Some((consumed, val)) => Ok(ParseDecision::Emit(consumed, val)),
            None => Ok(ParseDecision::Incomplete),
        })
        .await
    }

    pub(crate) async fn recv_decide_until<T, F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        parser: F,
    ) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        self.recv_decide_until_mode(deadline_ns, allow_during_drain, true, parser)
            .await
    }

    /// 流式解密拆包核心：
    /// - `drive_writes = true`（独立 `recv_decide_with`）：若队列中仍有背压待发数据则通过 `select2_fair` 与读端并发推进，防双向窗口死锁；
    /// - `drive_writes = false`（`run_tls_duplex` / `WsHandle` 已独立驱动写分支）：仅推进读端并统一遵守执行器级 `coop` 预算。
    pub(crate) async fn recv_decide_until_mode<T, F>(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        drive_writes: bool,
        mut parser: F,
    ) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        let mut opp_turn = 0u8;
        loop {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }
            if drive_writes
                && !self.inner.borrow().streaming_write_active
                && !self.inner.borrow().write_poisoned
                && self.has_pending_write()
            {
                let _ = self.try_drive_pending_write()?;
                if coop::is_exhausted() {
                    yield_once().await;
                    continue;
                }
            }

            let rem_skip = coop::bytes_remaining();
            let (_, skipped_now) = self.drain_decrypted_plaintext(rem_skip)?;
            if skipped_now > 0 {
                coop::consume_bytes(skipped_now);
            }
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let Some(mut plain_guard) = TlsPlainGuard::take(&self.inner) else {
                return Err(MidgeError::protocol_static(
                    "检测到同一 TlsHandle 并发同步重入拆包回调",
                ));
            };

            let mut need_more = true;
            let mut made_space = false;
            let mut yield_for_budget = false;
            let parse_outcome: Result<Option<T>> = (|| {
                loop {
                    let avail = plain_guard.buf_mut().len();
                    if avail == 0 {
                        break;
                    }
                    match parser(plain_guard.buf_mut().as_slice())? {
                        ParseDecision::Emit(consumed, val) => {
                            if consumed == 0 || consumed > avail {
                                return Err(MidgeError::protocol_static(
                                    "ParseDecision::Emit 消费字节数必须满足 0 < n <= slice.len()",
                                ));
                            }
                            plain_guard.buf_mut().consume(consumed);
                            coop::consume_ops(1);
                            need_more = false;
                            return Ok(Some(val));
                        }
                        ParseDecision::Skip(consumed) => {
                            if consumed == 0 {
                                return Err(MidgeError::protocol_static(
                                    "ParseDecision::Skip 跳过字节数不能为 0",
                                ));
                            }
                            if consumed > avail {
                                return Err(MidgeError::protocol_static(
                                    "ParseDecision::Skip 超过当前可读字节，半包请返回 Incomplete 或改用 SkipStreaming",
                                ));
                            }
                            let rem = coop::bytes_remaining();
                            let take_now = consumed.min(rem);
                            plain_guard.buf_mut().consume(take_now);
                            if take_now > 0 {
                                made_space = true;
                            }
                            coop::consume(1, take_now);
                            let left = consumed - take_now;
                            if left == 0 {
                                self.tcp.record_rx_skipped();
                                if coop::is_exhausted() {
                                    yield_for_budget = true;
                                    break;
                                }
                                continue;
                            }
                            plain_guard.extra_skip = left;
                            yield_for_budget = true;
                            break;
                        }
                        ParseDecision::SkipStreaming {
                            header_bytes,
                            remaining_body_bytes,
                        } => {
                            if header_bytes > avail {
                                return Err(MidgeError::protocol_static(
                                    "ParseDecision::SkipStreaming 的 header_bytes 超过当前可读字节",
                                ));
                            }
                            if header_bytes == 0 && remaining_body_bytes == 0 {
                                return Err(MidgeError::protocol_static(
                                    "ParseDecision::SkipStreaming 总跳过字节数不能为 0",
                                ));
                            }
                            let rem = coop::bytes_remaining();
                            let take_hdr = header_bytes.min(rem);
                            plain_guard.buf_mut().consume(take_hdr);
                            let rem_hdr = header_bytes - take_hdr;
                            let rem_after_hdr = rem - take_hdr;
                            let take_body = if rem_hdr == 0 {
                                plain_guard
                                    .buf_mut()
                                    .len()
                                    .min(remaining_body_bytes)
                                    .min(rem_after_hdr)
                            } else {
                                0
                            };
                            plain_guard.buf_mut().consume(take_body);
                            let skipped_here = take_hdr.saturating_add(take_body);
                            if skipped_here > 0 {
                                made_space = true;
                            }
                            coop::consume(1, skipped_here);
                            let left = rem_hdr.saturating_add(remaining_body_bytes - take_body);
                            if left == 0 {
                                self.tcp.record_rx_skipped();
                                if coop::is_exhausted() {
                                    yield_for_budget = true;
                                    break;
                                }
                                continue;
                            }
                            plain_guard.extra_skip = left;
                            if coop::is_exhausted() {
                                yield_for_budget = true;
                            }
                            break;
                        }
                        ParseDecision::Incomplete => break,
                    }
                }
                Ok(None)
            })();

            let has_extra_skip = plain_guard.extra_skip > 0;
            drop(plain_guard);

            match parse_outcome {
                Ok(Some(val)) => return Ok(val),
                Err(err) => return Err(err),
                Ok(None) => {
                    if yield_for_budget {
                        yield_once().await;
                        continue;
                    }
                    if !need_more {
                        continue;
                    }
                }
            }

            // 修复 16 KiB TLS Record > 8 KiB plain_cap 死锁：先排空 rustls::Reader 残余明文再等新密文。
            if made_space || has_extra_skip {
                let (progressed, skipped_now) =
                    self.drain_decrypted_plaintext(coop::bytes_remaining())?;
                if skipped_now > 0 {
                    coop::consume_bytes(skipped_now);
                }
                if coop::is_exhausted() {
                    yield_once().await;
                    continue;
                }
                if progressed {
                    continue;
                }
            }

            let (clean_eof, truncated_eof, is_full) = {
                let inner = self.inner.borrow();
                (
                    inner.clean_eof,
                    inner.truncated_eof,
                    inner.plain_read_buf.remaining() == 0,
                )
            };
            if clean_eof {
                return Err(MidgeError::Closed);
            }
            if truncated_eof {
                return Err(MidgeError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "对端未发送 TLS close_notify 即关闭连接",
                )));
            }
            if is_full {
                return Err(MidgeError::BufOverflow {
                    max_cap: self.plain_cap,
                    attempted: self.plain_cap + 1,
                });
            }
            if coop::is_exhausted() {
                yield_once().await;
                continue;
            }

            let can_drive_write = drive_writes
                && !self.inner.borrow().streaming_write_active
                && !self.inner.borrow().write_poisoned
                && self.has_pending_write();
            let cipher_consumed = if can_drive_write {
                let cur_turn = opp_turn;
                opp_turn ^= 1;
                let read_fut =
                    self.read_and_process_tls_until(deadline_ns, allow_during_drain, false);
                let flush_fut = self.flush_pending_until(deadline_ns, allow_during_drain);
                match crate::runtime::duplex::select2_fair(cur_turn, read_fut, flush_fut).await {
                    crate::runtime::duplex::Either2::First(res) => res?,
                    crate::runtime::duplex::Either2::Second(res) => {
                        res?;
                        continue;
                    }
                }
            } else if drive_writes {
                let read_fut =
                    self.read_and_process_tls_until(deadline_ns, allow_during_drain, true);
                let wake_tx = self.wait_pending_write_queued();
                match crate::runtime::duplex::select2(read_fut, wake_tx).await {
                    crate::runtime::duplex::Either2::First(res) => res?,
                    crate::runtime::duplex::Either2::Second(()) => continue,
                }
            } else {
                self.read_and_process_tls_until(deadline_ns, allow_during_drain, false)
                    .await?
            };
            coop::consume(1, cipher_consumed);
        }
    }

    /// 非阻塞把 `pending_cipher` 与 `rustls` 待发密文刷进 `TcpHandle`（遵守执行器级 `coop` 字节配额）。
    fn try_flush_ciphertext_nonblocking(&self) -> Result<CipherFlushStatus> {
        let mut chunk = [0u8; 4096];
        loop {
            let pending_step = {
                let mut inner = self.inner.borrow_mut();
                if inner.pending_cipher.is_empty() {
                    Ok(CipherFlushStatus::Drained)
                } else {
                    let rem = coop::bytes_remaining();
                    if rem == 0 {
                        return Ok(CipherFlushStatus::BudgetExhausted);
                    }
                    let take = inner.pending_cipher.len().min(rem);
                    match self
                        .tcp
                        .send_bytes(&inner.pending_cipher.as_slice()[..take])
                    {
                        Ok(_) => {
                            inner.pending_cipher.consume(take);
                            coop::consume_bytes(take);
                            if inner.pending_cipher.is_empty() {
                                Ok(CipherFlushStatus::Drained)
                            } else {
                                Ok(CipherFlushStatus::BudgetExhausted)
                            }
                        }
                        Err(MidgeError::BufOverflow { .. }) => Ok(CipherFlushStatus::Backpressured),
                        Err(err) => Err(err),
                    }
                }
            }?;
            if pending_step != CipherFlushStatus::Drained {
                return Ok(pending_step);
            }

            let rem = coop::bytes_remaining();
            if rem == 0 {
                if self.inner.borrow().tls.wants_write() {
                    return Ok(CipherFlushStatus::BudgetExhausted);
                }
                return Ok(CipherFlushStatus::Drained);
            }
            let pull_cap = chunk.len().min(rem);
            let n = {
                let mut inner = self.inner.borrow_mut();
                if !inner.tls.wants_write() {
                    return Ok(CipherFlushStatus::Drained);
                }
                let mut adapter = SliceChunkWriter {
                    buf: &mut chunk[..pull_cap],
                    written: 0,
                };
                match inner.tls.write_tls(&mut adapter) {
                    Ok(_) => adapter.written,
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => adapter.written,
                    Err(err) => return Err(MidgeError::Io(err)),
                }
            };
            if n == 0 {
                return Ok(CipherFlushStatus::Drained);
            }

            match self.tcp.send_bytes(&chunk[..n]) {
                Ok(_) => coop::consume_bytes(n),
                Err(MidgeError::BufOverflow { .. }) => {
                    let mut inner = self.inner.borrow_mut();
                    inner.pending_cipher.try_extend_from_slice(&chunk[..n])?;
                    return Ok(CipherFlushStatus::Backpressured);
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// 非阻塞推进 `pending_plain` -> `rustls` -> `pending_cipher` -> `TcpHandle` 全链路（共享执行器 `coop` 配额）。
    pub(crate) fn try_drive_pending_write(&self) -> Result<TlsWriteDriveStatus> {
        let chunk_size = (self.plain_cap / 2).clamp(4096, 16 * 1024);
        loop {
            if self.tcp.has_pending_write() {
                let rem = coop::bytes_remaining();
                if rem == 0 {
                    return Ok(TlsWriteDriveStatus::BudgetExhausted);
                }
                let (drained_tcp, flushed_tcp) = self.tcp.flush_now_capped(rem)?;
                coop::consume_bytes(flushed_tcp);
                if !drained_tcp {
                    if coop::bytes_remaining() == 0 {
                        return Ok(TlsWriteDriveStatus::BudgetExhausted);
                    }
                    return Ok(TlsWriteDriveStatus::Backpressured);
                }
            }

            match self.try_flush_ciphertext_nonblocking()? {
                CipherFlushStatus::BudgetExhausted => {
                    return Ok(TlsWriteDriveStatus::BudgetExhausted);
                }
                CipherFlushStatus::Backpressured => {
                    return Ok(TlsWriteDriveStatus::Backpressured);
                }
                CipherFlushStatus::Drained => {}
            }
            if self.tcp.has_pending_write() {
                let rem = coop::bytes_remaining();
                if rem == 0 {
                    return Ok(TlsWriteDriveStatus::BudgetExhausted);
                }
                let (drained_tcp2, flushed_tcp2) = self.tcp.flush_now_capped(rem)?;
                coop::consume_bytes(flushed_tcp2);
                if !drained_tcp2 {
                    if coop::bytes_remaining() == 0 {
                        return Ok(TlsWriteDriveStatus::BudgetExhausted);
                    }
                    return Ok(TlsWriteDriveStatus::Backpressured);
                }
            }

            let (fed, has_more_plain) = {
                let mut inner = self.inner.borrow_mut();
                let TlsInner {
                    tls, pending_plain, ..
                } = &mut *inner;
                let res = if let Some(buf) = pending_plain.as_mut()
                    && !buf.is_empty()
                {
                    let rem = coop::bytes_remaining();
                    if rem == 0 {
                        (0usize, true)
                    } else {
                        let n = buf.len().min(chunk_size).min(rem);
                        tls.writer()
                            .write_all(&buf.as_slice()[..n])
                            .map_err(MidgeError::Io)?;
                        buf.consume(n);
                        (n, !buf.is_empty())
                    }
                } else {
                    (0usize, false)
                };
                // R8b：大缓冲排空后立即释放回 None，避免单次大包常驻万级 Bot。
                inner.maybe_release_pending_plain();
                res
            };
            if fed == 0 {
                if has_more_plain {
                    return Ok(TlsWriteDriveStatus::BudgetExhausted);
                }
                return Ok(TlsWriteDriveStatus::Done);
            }
        }
    }

    /// 挂起等待同连接正在进行的超大流式写入释放（彻底避免 `select2` 并发写时忙循环卡死单核）。
    async fn wait_stream_write_free(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<()> {
        while self.inner.borrow().streaming_write_active {
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            let wait_clear = std::future::poll_fn(|cx| {
                let mut st = self.inner.borrow_mut();
                if !st.streaming_write_active || st.write_poisoned || st.write_shutdown {
                    return Poll::Ready(());
                }
                st.state_waker = Some(cx.waker().clone());
                Poll::Pending
            });
            let timeout_fut = self.tcp.sleep_until(deadline_ns, allow_during_drain);
            match crate::runtime::duplex::select2(wait_clear, timeout_fut).await {
                crate::runtime::duplex::Either2::First(()) => {}
                crate::runtime::duplex::Either2::Second(Ok(())) => return Err(MidgeError::Timeout),
                crate::runtime::duplex::Either2::Second(Err(err)) => return Err(err),
            }
        }
        self.check_live(Some(deadline_ns), allow_during_drain)
    }

    /// 异步背压安全冲刷（取消安全，遵循执行器 `coop` 配额；刷完即返回 `Ok(())` 无多余完成后再校验）。
    pub(crate) async fn flush_pending_until(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
    ) -> Result<()> {
        self.flush_pending_until_inner(deadline_ns, allow_during_drain, false)
            .await
    }

    async fn flush_pending_until_inner(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        is_stream_owner: bool,
    ) -> Result<()> {
        loop {
            if self.inner.borrow().write_poisoned {
                return Err(MidgeError::protocol_static(
                    "TLS 连接因先前超大流式写入被中断已失效",
                ));
            }
            self.check_live(Some(deadline_ns), allow_during_drain)?;
            if !is_stream_owner && self.inner.borrow().streaming_write_active {
                self.wait_stream_write_free(deadline_ns, allow_during_drain)
                    .await?;
                continue;
            }
            match self.try_drive_pending_write()? {
                TlsWriteDriveStatus::Done => return Ok(()),
                TlsWriteDriveStatus::BudgetExhausted => {
                    yield_once().await;
                }
                TlsWriteDriveStatus::Backpressured => {
                    self.tcp
                        .wait_writable_until(0, deadline_ns, allow_during_drain)
                        .await?;
                }
            }
        }
    }

    /// 从底层 `TcpHandle` 读取至多当前 `coop` 剩余字节的密文喂给 `rustls` 解密，返回摄入密文字节数。
    async fn read_and_process_tls_until(
        &self,
        deadline_ns: u64,
        allow_during_drain: bool,
        flush_ctrl_writes: bool,
    ) -> Result<usize> {
        let max_cipher_bytes = coop::bytes_remaining().max(1);
        let mut tls_err: Option<MidgeError> = None;
        let tcp_res = self
            .tcp
            .recv_decide_until(deadline_ns, allow_during_drain, |cipher_slice| {
                if cipher_slice.is_empty() {
                    return Ok(ParseDecision::Incomplete);
                }
                let capped = &cipher_slice[..cipher_slice.len().min(max_cipher_bytes)];
                let mut inner = self.inner.borrow_mut();
                let mut cursor = capped;
                let before = cursor.len();
                match inner.tls.read_tls(&mut cursor) {
                    Ok(0) => Ok(ParseDecision::Incomplete),
                    Ok(_) => {
                        let consumed = before - cursor.len();
                        inner.track_tls_cipher_bytes(&capped[..consumed]);
                        if let Err(err) = inner.tls.process_new_packets() {
                            tls_err = Some(MidgeError::protocol(format!("TLS 解密失败: {err}")));
                        }
                        Ok(ParseDecision::Emit(consumed, consumed))
                    }
                    Err(err) => Err(MidgeError::Io(err)),
                }
            })
            .await;

        let consumed = match tcp_res {
            Ok(n) => n,
            Err(MidgeError::Closed) => {
                let _ = self.drain_decrypted_plaintext(usize::MAX)?;
                let mut inner = self.inner.borrow_mut();
                if !inner.clean_eof {
                    inner.truncated_eof = true;
                }
                return Ok(0);
            }
            Err(err) => return Err(err),
        };

        if let Some(err) = tls_err {
            return Err(err);
        }
        if self.inner.borrow().tls.wants_write() {
            if flush_ctrl_writes && !self.inner.borrow().streaming_write_active {
                let _ = self.try_flush_ciphertext_nonblocking()?;
            } else {
                self.wake_state_waiter();
            }
        }
        Ok(consumed)
    }

    /// 从 `rustls::Reader` 排空已解密明文至 `plain_read_buf` 或按 `skip_budget` 推进 `skip_remaining`。
    fn drain_decrypted_plaintext(&self, skip_budget: usize) -> Result<(bool, usize)> {
        let mut inner = self.inner.borrow_mut();
        let inner_ref = &mut *inner;
        let mut reader = inner_ref.tls.reader();
        let mut discard_buf = [0u8; 2048];
        let mut progressed = false;
        let mut skipped_bytes = 0usize;
        let mut completed_stream_skip = false;

        loop {
            if inner_ref.skip_remaining > 0 {
                let left_budget = skip_budget.saturating_sub(skipped_bytes);
                if left_budget == 0 {
                    break;
                }
                if !inner_ref.plain_read_buf.is_empty() {
                    let from_plain = inner_ref
                        .plain_read_buf
                        .len()
                        .min(inner_ref.skip_remaining)
                        .min(left_budget);
                    inner_ref.plain_read_buf.consume(from_plain);
                    inner_ref.skip_remaining -= from_plain;
                    skipped_bytes += from_plain;
                    progressed = true;
                    if inner_ref.skip_remaining == 0 {
                        completed_stream_skip = true;
                    }
                    continue;
                }
                let want = inner_ref
                    .skip_remaining
                    .min(discard_buf.len())
                    .min(left_budget);
                match std::io::Read::read(&mut reader, &mut discard_buf[..want]) {
                    Ok(0) => {
                        inner_ref.clean_eof = true;
                        progressed = true;
                        break;
                    }
                    Ok(n) => {
                        inner_ref.skip_remaining -= n;
                        skipped_bytes += n;
                        progressed = true;
                        if inner_ref.skip_remaining == 0 {
                            completed_stream_skip = true;
                        }
                        continue;
                    }
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(ref err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                        inner_ref.truncated_eof = true;
                        progressed = true;
                        break;
                    }
                    Err(err) => return Err(MidgeError::Io(err)),
                }
            }

            if inner_ref.plain_read_buf.remaining() == 0 {
                break;
            }
            match inner_ref.plain_read_buf.read_from(&mut reader) {
                Ok(0) => {
                    inner_ref.clean_eof = true;
                    progressed = true;
                    break;
                }
                Ok(_) => {
                    progressed = true;
                }
                Err(MidgeError::Io(ref err)) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(MidgeError::Io(ref err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    inner_ref.truncated_eof = true;
                    progressed = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        drop(inner);
        if completed_stream_skip {
            self.tcp.record_rx_skipped();
        }
        Ok((progressed, skipped_bytes))
    }
}

#[cfg(all(test, feature = "ws"))]
pub(crate) fn test_server_cfg() -> Arc<rustls::ServerConfig> {
    tests::make_test_server_cfg()
}

#[cfg(test)]
#[path = "tls_tests.rs"]
mod tests;
