//! 轻量零分配增量 HTTP/1.1 Keep-Alive 客户端（直接复用自家 `TcpHandle` / 可选 `TlsHandle` 与 `httparse`）。
//!
//! 关键特性：
//! - 两阶段流式增量解析（先解头再流式消费 Body），`Transfer-Encoding: chunked` 严格 $O(N)$ 线性时间，
//!   完整防御十六进制长度整数回绕与超大响应溢出；
//! - 支持自定义请求头、`HEAD`/`1xx`/`204`/`304` 无体响应、`Connection: close` 与 EOF 定界响应；
//! - 请求中途取消/超时或发生解析异常自动毒化连接，杜绝下一次请求读到上一次迟到的错位响应；
//! - 开启 `tls` feature 时原生支持背压安全的 HTTPS/1.1。

use std::time::Duration;

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};
use crate::runtime::ParseDecision;
use crate::runtime::ctx::TcpHandle;
#[cfg(feature = "tls")]
use crate::runtime::tls::TlsHandle;

/// HTTP/1.1 响应元信息（正文内容直接写入调用方提供的 `ReusableBuf`）。
#[derive(Debug, Clone, Copy)]
pub struct HttpResponseMeta {
    pub status: u16,
    pub content_length: usize,
    pub keep_alive: bool,
    pub chunked: bool,
}

enum HttpTransport {
    Plain(TcpHandle),
    #[cfg(feature = "tls")]
    Tls(Box<TlsHandle>),
}

/// 基于自家单核连接资源的轻量 HTTP/1.1（及可选 HTTPS/1.1）长连接客户端句柄。
pub struct HttpHandle {
    transport: HttpTransport,
    host_header: String,
    /// 连接是否已被 `Connection: close`、中途取消、超时或解析错误关闭/毒化。
    closed_or_poisoned: bool,
    /// 连接是否已完成过至少一次 Keep-Alive 请求（复用发下一请求前须再次非阻塞探查未请求入站字节）。
    reused_after_request: bool,
}

impl HttpHandle {
    pub(crate) fn new(tcp: TcpHandle, host_header: String) -> Self {
        Self {
            transport: HttpTransport::Plain(tcp),
            host_header,
            closed_or_poisoned: false,
            reused_after_request: false,
        }
    }

    #[cfg(feature = "tls")]
    pub(crate) fn from_tls(tls: TlsHandle, host_header: String) -> Self {
        Self {
            transport: HttpTransport::Tls(Box::new(tls)),
            host_header,
            closed_or_poisoned: false,
            reused_after_request: false,
        }
    }

    /// 该连接是否仍可继续复用发起下一次 Keep-Alive 请求。
    #[inline]
    pub fn is_reusable(&self) -> bool {
        !self.closed_or_poisoned
    }

    /// 获取最近一次请求发包 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_send_ns(&self) -> u64 {
        match &self.transport {
            HttpTransport::Plain(tcp) => tcp.last_wire_send_ns(),
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.last_wire_send_ns(),
        }
    }

    /// 获取最近一次响应到达 wire 时间戳（纳秒）。
    #[inline]
    pub fn last_wire_recv_ns(&self) -> u64 {
        match &self.transport {
            HttpTransport::Plain(tcp) => tcp.last_wire_recv_ns(),
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.last_wire_recv_ns(),
        }
    }

    /// 发送一次 HTTP/1.1 请求（如 `GET` / `POST`），并将响应体写入复用的 `body_out`。
    pub async fn request(
        &mut self,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        body: &[u8],
        timeout: Duration,
        body_out: &mut ReusableBuf,
    ) -> Result<HttpResponseMeta> {
        if let Some(ct) = content_type {
            let hdrs = [("Content-Type", ct)];
            self.request_with_headers(method, path, &hdrs, body, timeout, body_out)
                .await
        } else {
            self.request_with_headers(method, path, &[], body, timeout, body_out)
                .await
        }
    }

    /// 发送带自定义请求头的 HTTP/1.1 请求（如 `Authorization`、`X-Trace-Id` 等）。
    pub async fn request_with_headers(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
        timeout: Duration,
        body_out: &mut ReusableBuf,
    ) -> Result<HttpResponseMeta> {
        if self.closed_or_poisoned {
            return Err(MidgeError::Closed);
        }
        let deadline_ns = self
            .cached_now_ns()
            .saturating_add(timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
        if self.reused_after_request {
            if self.cached_now_ns() >= deadline_ns {
                return Err(MidgeError::Timeout);
            }
            match self.has_unexpected_inbound_bytes(deadline_ns) {
                Ok(true) => {
                    // 空闲复用期间对端发送了未请求数据、重复响应或已关闭，禁止复用连接。
                    self.closed_or_poisoned = true;
                    return Err(MidgeError::Closed);
                }
                Ok(false) => {}
                Err(err) => {
                    self.closed_or_poisoned = true;
                    return Err(err);
                }
            }
        }
        if !is_valid_http_token(method) {
            return Err(MidgeError::HttpParse(
                "HTTP 请求方法不是合法 RFC 9110 token".into(),
            ));
        }
        if method == "CONNECT" {
            return Err(MidgeError::HttpParse(
                "轻量 HTTP/1.1 客户端不支持 CONNECT 隧道方法".into(),
            ));
        }
        if (path == "*" && method != "OPTIONS") || !is_valid_request_target(path) {
            return Err(MidgeError::HttpParse(
                "HTTP 请求目标非法（禁止空串、空格、控制字符、换行与 # 片段）".into(),
            ));
        }

        let abs_target_host = extract_absolute_uri_host_port(path);
        let mut host_count = 0usize;
        let mut has_conn = false;
        let mut req_conn_close = false;
        for &(k, v) in headers {
            if !is_valid_http_token(k) {
                return Err(MidgeError::HttpParse(
                    "自定义 HTTP 请求头名称不是合法 RFC 9110 token".into(),
                ));
            }
            if !is_valid_header_value(v) {
                return Err(MidgeError::HttpParse(
                    "自定义 HTTP 请求头值包含非法控制字符或换行符".into(),
                ));
            }
            if k.eq_ignore_ascii_case("content-length")
                || k.eq_ignore_ascii_case("transfer-encoding")
            {
                return Err(MidgeError::HttpParse(
                    "禁止自定义 Content-Length 或 Transfer-Encoding，请由框架按请求体长度统一生成"
                        .into(),
                ));
            }
            if k.eq_ignore_ascii_case("host") {
                host_count += 1;
                if host_count > 1 {
                    return Err(MidgeError::HttpParse(
                        "HTTP/1.1 请求不允许包含多个 Host 头".into(),
                    ));
                }
                if !v.is_empty() && !is_valid_http_host(v) {
                    return Err(MidgeError::HttpParse("自定义 Host 请求头格式非法".into()));
                }
            } else if k.eq_ignore_ascii_case("connection") {
                has_conn = true;
                if has_http_token(v.as_bytes(), b"close") {
                    req_conn_close = true;
                }
            }
        }
        let has_host = host_count > 0;
        let default_host = abs_target_host.unwrap_or(self.host_header.as_str());
        if !has_host && abs_target_host.is_none() && !is_valid_http_host(default_host) {
            return Err(MidgeError::HttpParse("默认 Host 请求头格式非法".into()));
        }

        // 在发包前先置为毒化状态：若中途被取消、超时、报错或服务端返回 `Connection: close`，
        // 后续请求一律拒绝复用，彻底杜绝响应错位。
        self.closed_or_poisoned = true;
        body_out.clear();

        let emit_cl = !body.is_empty() || matches!(method, "POST" | "PUT" | "PATCH");
        let encode_req = |wb: &mut ReusableBuf| -> Result<()> {
            wb.try_write_fmt(format_args!("{method} {path} HTTP/1.1\r\n"))?;
            if !has_host {
                wb.try_write_fmt(format_args!("Host: {default_host}\r\n"))?;
            }
            if !has_conn {
                wb.try_extend_from_slice(b"Connection: keep-alive\r\n")?;
            }
            for &(k, v) in headers {
                wb.try_write_fmt(format_args!("{k}: {v}\r\n"))?;
            }
            if emit_cl {
                wb.try_write_fmt(format_args!("Content-Length: {}\r\n", body.len()))?;
            }
            wb.try_extend_from_slice(b"\r\n")?;
            if !body.is_empty() {
                wb.try_extend_from_slice(body)?;
            }
            Ok(())
        };

        // RFC 9110 §9.1：HTTP 方法名区分大小写，仅精确大写的 `HEAD` 响应必然无正文。
        let is_head = method == "HEAD";

        // 1. 发送请求（明文 TCP 在编码后提交前复核截止时间防 0 超时误发，TLS 支持大包异步写背压）。
        match &self.transport {
            HttpTransport::Plain(tcp) => {
                tcp.send_with_deadline(deadline_ns, false, encode_req)?;
                tcp.wait_writable_until(0, deadline_ns, false).await?;
            }
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => {
                tls.send_all_with_until(deadline_ns, false, encode_req)
                    .await?;
            }
        }

        // 2. 阶段一：严格 O(N) 流式解析 HTTP/1.1 响应头（跳过 1xx 并保留 Connection: close，拒绝 101）。
        let mut interim_saw_close = false;
        let head = loop {
            let mut head_scan_pos = 0usize;
            let parsed = self
                .recv_decide_until(deadline_ns, |slice| {
                    if !has_header_terminator(slice, &mut head_scan_pos) {
                        return Ok(ParseDecision::Incomplete);
                    }
                    match parse_http_head(slice)? {
                        Some((consumed, h)) => Ok(ParseDecision::Emit(consumed, h)),
                        None => Ok(ParseDecision::Incomplete),
                    }
                })
                .await?;
            if parsed.status == 101 {
                return Err(MidgeError::HttpParse(
                    "HTTP/1.1 客户端收到 101 Switching Protocols，不支持协议升级".into(),
                ));
            }
            if (100..200).contains(&parsed.status) {
                interim_saw_close |= parsed.saw_close;
                if crate::runtime::coop::is_exhausted() {
                    crate::runtime::ctx::yield_once().await;
                }
                continue;
            }
            break parsed;
        };

        // 3. 阶段二：按 RFC 9112 §6.3 优先级消费响应体（无体 -> chunked -> 定长 -> EOF 且禁止复用）。
        let no_body = is_head || head.status == 204 || head.status == 304;
        let mut final_keep_alive = head.keep_alive && !req_conn_close && !interim_saw_close;
        if !no_body {
            match head.body_framing {
                BodyFraming::Chunked => {
                    self.read_chunked_body_incremental(deadline_ns, body_out)
                        .await?;
                }
                BodyFraming::ContentLength(cl) => {
                    if cl > body_out.max_cap() {
                        return Err(MidgeError::BufOverflow {
                            max_cap: body_out.max_cap(),
                            attempted: cl,
                        });
                    }
                    let mut remaining = cl;
                    while remaining > 0 {
                        if crate::runtime::coop::is_exhausted() {
                            crate::runtime::ctx::yield_once().await;
                        }
                        let budget_rem = crate::runtime::coop::bytes_remaining().max(1);
                        let consumed = self
                            .recv_decide_until(deadline_ns, |slice| {
                                if slice.is_empty() {
                                    return Ok(ParseDecision::Incomplete);
                                }
                                let take = slice.len().min(remaining).min(budget_rem);
                                body_out.try_extend_from_slice(&slice[..take])?;
                                Ok(ParseDecision::Emit(take, take))
                            })
                            .await?;
                        remaining -= consumed;
                        crate::runtime::coop::consume_bytes(consumed);
                    }
                }
                BodyFraming::UntilEof => {
                    final_keep_alive = false;
                    loop {
                        if crate::runtime::coop::is_exhausted() {
                            crate::runtime::ctx::yield_once().await;
                        }
                        let budget_rem = crate::runtime::coop::bytes_remaining().max(1);
                        match self
                            .recv_decide_until(deadline_ns, |slice| {
                                if slice.is_empty() {
                                    return Ok(ParseDecision::Incomplete);
                                }
                                let take = slice.len().min(budget_rem);
                                body_out.try_extend_from_slice(&slice[..take])?;
                                Ok(ParseDecision::Emit(take, take))
                            })
                            .await
                        {
                            Ok(n) => crate::runtime::coop::consume_bytes(n),
                            Err(MidgeError::Closed) => break,
                            Err(err) => return Err(err),
                        }
                    }
                }
            }
        }
        // 响应结束时仅做零 syscall 本地状态复核（余留缓冲字节或对端已关闭则禁用复用）；
        // 空闲期间后续到达的多余字节由下次复用前的 has_unexpected_inbound_bytes 统一拦截。
        if final_keep_alive && self.has_buffered_or_closed() {
            final_keep_alive = false;
        }

        let meta = HttpResponseMeta {
            status: head.status,
            content_length: body_out.len(),
            keep_alive: final_keep_alive,
            chunked: head.body_framing == BodyFraming::Chunked,
        };
        if meta.keep_alive {
            self.closed_or_poisoned = false;
            self.reused_after_request = true;
        }
        Ok(meta)
    }

    #[inline]
    fn has_buffered_or_closed(&self) -> bool {
        match &self.transport {
            HttpTransport::Plain(tcp) => tcp.has_buffered_or_closed(),
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.has_buffered_or_closed(),
        }
    }

    fn has_unexpected_inbound_bytes(&self, deadline_ns: u64) -> Result<bool> {
        if self.cached_now_ns() >= deadline_ns {
            return Err(MidgeError::Timeout);
        }
        match &self.transport {
            HttpTransport::Plain(tcp) => Ok(tcp.has_unexpected_inbound()),
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.has_unexpected_application_bytes(deadline_ns),
        }
    }

    #[inline]
    fn cached_now_ns(&self) -> u64 {
        match &self.transport {
            HttpTransport::Plain(tcp) => tcp.cached_now_ns(),
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.cached_now_ns(),
        }
    }

    async fn read_chunked_body_incremental(
        &self,
        deadline_ns: u64,
        body_out: &mut ReusableBuf,
    ) -> Result<()> {
        let mut state = ChunkedDecoderState::Size { scan_pos: 0 };
        loop {
            if crate::runtime::coop::is_exhausted() {
                crate::runtime::ctx::yield_once().await;
            }
            let step = self
                .recv_decide_until(deadline_ns, |slice| {
                    step_chunked_decoder(&mut state, slice, body_out)
                })
                .await?;
            match step {
                ChunkStep::Complete => return Ok(()),
                ChunkStep::NeedYield => crate::runtime::ctx::yield_once().await,
                ChunkStep::Continue => {}
            }
        }
    }

    async fn recv_decide_until<T, F>(&self, deadline_ns: u64, parser: F) -> Result<T>
    where
        F: FnMut(&[u8]) -> Result<ParseDecision<T>>,
    {
        match &self.transport {
            HttpTransport::Plain(tcp) => tcp.recv_decide_until(deadline_ns, false, parser).await,
            #[cfg(feature = "tls")]
            HttpTransport::Tls(tls) => tls.recv_decide_until(deadline_ns, false, parser).await,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyFraming {
    Chunked,
    ContentLength(usize),
    UntilEof,
}

#[derive(Debug, Clone, Copy)]
struct ParsedHead {
    status: u16,
    body_framing: BodyFraming,
    keep_alive: bool,
    saw_close: bool,
}

#[inline]
fn is_http_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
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
}

#[inline]
fn is_valid_http_token(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_http_tchar)
}

/// 提取 `absolute-form` URI 的 `host[:port]`（剥离 `userinfo@`；无 authority 时返回 `Some("")`；
/// 非 `absolute-form` 如 `/` 或 `*` 返回 `None`）。
pub(crate) fn extract_absolute_uri_host_port(s: &str) -> Option<&str> {
    if s == "*" || s.starts_with('/') {
        return None;
    }
    let (_, rest) = s.split_once(':')?;
    let hier = rest.split_once('?').map_or(rest, |(h, _)| h);
    if let Some(after_slashes) = hier.strip_prefix("//") {
        let authority = match after_slashes.find('/') {
            Some(idx) => &after_slashes[..idx],
            None => after_slashes,
        };
        let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
        Some(host_port)
    } else {
        Some("")
    }
}

/// 实用 HTTP/WS 请求目标校验（防请求行注入与帧边界破坏）：
/// - 拒绝空串、空白（含 SP/CR/LF）、ASCII 控制字符（`<= 0x20` 或 `0x7F`）与 `#fragment`；
/// - 允许真实业务常见的 `[]{}|"\^` 与 UTF-8 查询参数（如 PHP `?a[]=1`、JSON 参数、中文参数）；
/// - 要求形式为 `*`、origin-form（`/` 开头）或合法 `scheme:` 起始的 absolute-form。
#[inline]
pub(crate) fn is_valid_request_target(s: &str) -> bool {
    if s.is_empty() || s.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'#') {
        return false;
    }
    if s == "*" || s.starts_with('/') {
        return true;
    }
    let Some((scheme, rest)) = s.split_once(':') else {
        return false;
    };
    let sb = scheme.as_bytes();
    if sb.is_empty()
        || !sb[0].is_ascii_alphabetic()
        || !sb[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return false;
    }
    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        let Some(after) = rest.strip_prefix("//") else {
            return false;
        };
        let authority = after.split(['/', '?']).next().unwrap_or("");
        return !authority.is_empty();
    }
    true
}

/// 实用 HTTP/WS `Host` 头校验（`host[:port]`，防 CR/LF 注入、非法路径/用户信息与非法端口）。
pub(crate) fn is_valid_http_host(s: &str) -> bool {
    if s.is_empty()
        || s.bytes()
            .any(|b| b <= 0x20 || b == 0x7f || matches!(b, b'/' | b'\\' | b'@' | b'?' | b'#'))
    {
        return false;
    }
    let port_part = if let Some(rest) = s.strip_prefix('[') {
        let Some(end_bracket) = rest.find(']') else {
            return false;
        };
        let ip_lit = &rest[..end_bracket];
        if ip_lit.is_empty() {
            return false;
        }
        let after = &rest[end_bracket + 1..];
        if after.is_empty() {
            None
        } else if let Some(port) = after.strip_prefix(':') {
            Some(port)
        } else {
            return false;
        }
    } else {
        if s.contains('[') || s.contains(']') {
            return false;
        }
        if let Some((host, port)) = s.rsplit_once(':') {
            if host.is_empty() || host.contains(':') {
                return false;
            }
            Some(port)
        } else {
            None
        }
    };
    if let Some(port) = port_part
        && !port.is_empty()
        && (!port.bytes().all(|b| b.is_ascii_digit()) || port.parse::<u16>().is_err())
    {
        return false;
    }
    true
}

#[inline]
fn is_valid_header_value(s: &str) -> bool {
    s.bytes()
        .all(|b| b == b'\t' || (0x20..=0x7e).contains(&b) || b >= 0x80)
}

/// 增量检测 HTTP 头部结束标记 `\r\n\r\n`，维护游标避免逐字节输入时重复从 0 扫描。
#[inline]
fn has_header_terminator(slice: &[u8], scan_pos: &mut usize) -> bool {
    if slice.len() < 4 {
        return false;
    }
    let start = (*scan_pos).saturating_sub(3);
    if slice[start..].windows(4).any(|w| w == b"\r\n\r\n") {
        return true;
    }
    *scan_pos = slice.len();
    false
}

/// 解析单个 `Transfer-Encoding` 头值（识别帧边界关键语义：非空编码列表、终态是否为 `chunked`、拒绝重复 `chunked`）。
fn parse_transfer_encoding_header(
    value: &[u8],
    has_te: &mut bool,
    saw_chunked: &mut bool,
    final_is_chunked: &mut bool,
) -> Result<()> {
    let mut in_quotes = false;
    let mut escaped = false;
    let mut elem_start = 0usize;

    let mut process_elem = |raw: &[u8]| -> Result<()> {
        let elem = trim_ascii_ows(raw);
        if elem.is_empty() {
            return Ok(());
        }
        let coding_end = elem.iter().position(|&b| b == b';').unwrap_or(elem.len());
        let coding_name = trim_ascii_ows(&elem[..coding_end]);
        let coding_str = std::str::from_utf8(coding_name)
            .map_err(|_| MidgeError::HttpParse("Transfer-Encoding 编码名非 UTF-8".into()))?;
        if !is_valid_http_token(coding_str) {
            return Err(MidgeError::HttpParse(
                "Transfer-Encoding 包含非法编码 token".into(),
            ));
        }
        *has_te = true;
        if coding_name.eq_ignore_ascii_case(b"chunked") {
            if *saw_chunked {
                return Err(MidgeError::HttpParse(
                    "Transfer-Encoding 中 chunked 重复出现".into(),
                ));
            }
            *saw_chunked = true;
            *final_is_chunked = true;
        } else {
            *final_is_chunked = false;
        }
        Ok(())
    };

    for (i, &b) in value.iter().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b',' {
            process_elem(&value[elem_start..i])?;
            elem_start = i + 1;
        }
    }
    process_elem(&value[elem_start..])
}

fn parse_http_head(slice: &[u8]) -> Result<Option<(usize, ParsedHead)>> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut resp = httparse::Response::new(&mut headers);
    let header_len = match resp.parse(slice) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(_) => return Err(MidgeError::HttpParse("无效 HTTP/1.1 响应头".into())),
    };

    let status = resp
        .code
        .ok_or_else(|| MidgeError::HttpParse("缺少 HTTP 状态码".into()))?;
    let mut content_length: Option<usize> = None;
    let mut saw_te_header = false;
    let mut has_te = false;
    let mut saw_chunked = false;
    let mut final_is_chunked = false;
    let mut saw_close = false;
    let mut saw_keep_alive = false;

    for hdr in resp.headers.iter() {
        if hdr.name.eq_ignore_ascii_case("content-length") {
            // 按 RFC 9110 §8.6 / RFC 9112 §6.3：仅允许 HTTP OWS 与纯 ASCII 数字（拒绝 `+5` / `-1`），重复冲突一律拒绝。
            for part in hdr.value.split(|&b| b == b',') {
                let trimmed = trim_ascii_ows(part);
                if trimmed.is_empty() || !trimmed.iter().all(u8::is_ascii_digit) {
                    return Err(MidgeError::HttpParse(
                        "Content-Length 必须是纯 ASCII 非负十进制整数".into(),
                    ));
                }
                let val = std::str::from_utf8(trimmed)
                    .map_err(|_| MidgeError::HttpParse("Content-Length 非法 UTF-8".into()))?;
                let parsed = val
                    .parse::<usize>()
                    .map_err(|_| MidgeError::HttpParse("Content-Length 超出范围".into()))?;
                if let Some(prev) = content_length {
                    if prev != parsed {
                        return Err(MidgeError::HttpParse(
                            "响应包含相互冲突的重复 Content-Length 头".into(),
                        ));
                    }
                } else {
                    content_length = Some(parsed);
                }
            }
        } else if hdr.name.eq_ignore_ascii_case("transfer-encoding") {
            saw_te_header = true;
            parse_transfer_encoding_header(
                hdr.value,
                &mut has_te,
                &mut saw_chunked,
                &mut final_is_chunked,
            )?;
        } else if hdr.name.eq_ignore_ascii_case("connection") {
            if has_http_token(hdr.value, b"close") {
                saw_close = true;
            }
            if has_http_token(hdr.value, b"keep-alive") {
                saw_keep_alive = true;
            }
        }
    }
    // 按 RFC 9110 §5.6.1.2 合并全部同名 Transfer-Encoding 字段后再校验是否至少包含一个有效编码。
    if saw_te_header && !has_te {
        return Err(MidgeError::HttpParse(
            "空的 Transfer-Encoding 响应头".into(),
        ));
    }

    // RFC 9112 §9.3/§9.6：`Connection: close` 具有粘性，不能被后续 `keep-alive` 覆盖。
    let is_http10 = resp.version == Some(0);
    let mut keep_alive = if saw_close {
        false
    } else if is_http10 {
        saw_keep_alive
    } else {
        true
    };

    // RFC 9112 §6.1/§6.3：
    // - HTTP/1.0 响应（含 1xx 临时响应）禁止携带 Transfer-Encoding，直接解析报错；
    // - 同时存在 Transfer-Encoding 与 Content-Length 必须禁止连接复用；
    // - 终态非 chunked 标记为 UntilEof，但仅在实际读取 EOF 定界响应体时（非 HEAD/204/304）才强制关闭连接。
    let body_framing = if has_te {
        if is_http10 {
            return Err(MidgeError::HttpParse(
                "HTTP/1.0 响应禁止携带 Transfer-Encoding".into(),
            ));
        }
        if content_length.is_some() {
            keep_alive = false;
        }
        if final_is_chunked {
            BodyFraming::Chunked
        } else {
            BodyFraming::UntilEof
        }
    } else if let Some(cl) = content_length {
        BodyFraming::ContentLength(cl)
    } else {
        BodyFraming::UntilEof
    };

    Ok(Some((
        header_len,
        ParsedHead {
            status,
            body_framing,
            keep_alive,
            saw_close,
        },
    )))
}

const MAX_CHUNK_LINE_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkedDecoderState {
    Size { scan_pos: usize },
    Data { remaining: usize },
    DataCrlf,
    Trailers { scan_pos: usize },
}

/// 解析 `chunk-size [ ; chunk-ext ]`（严格校验十六进制长度与防溢出，忽略分号后的可选扩展）。
fn parse_chunk_size_line(line: &[u8], body_max_cap: usize) -> Result<usize> {
    let size_bytes = match line.iter().position(|&b| b == b';') {
        Some(semi) => trim_ascii_ows(&line[..semi]),
        None => line,
    };
    if size_bytes.is_empty() {
        return Err(MidgeError::HttpParse("chunk 大小为空".into()));
    }
    let mut chunk_size = 0usize;
    for &b in size_bytes {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as usize,
            b'a'..=b'f' => (b - b'a' + 10) as usize,
            b'A'..=b'F' => (b - b'A' + 10) as usize,
            _ => {
                return Err(MidgeError::HttpParse(
                    "chunk 大小不是合法 ASCII 十六进制数".into(),
                ));
            }
        };
        chunk_size = chunk_size
            .checked_mul(16)
            .and_then(|v| v.checked_add(digit))
            .ok_or(MidgeError::BufOverflow {
                max_cap: body_max_cap,
                attempted: usize::MAX,
            })?;
    }
    Ok(chunk_size)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkStep {
    Continue,
    NeedYield,
    Complete,
}

/// 严格 O(N) 增量 `Transfer-Encoding: chunked` 解码步进器（保存行扫描游标、零重复拷贝、防整数回绕，
/// 统一遵守执行器级 `coop` 操作点数与 256 KiB 字节预算）。
fn step_chunked_decoder(
    state: &mut ChunkedDecoderState,
    raw: &[u8],
    body_out: &mut ReusableBuf,
) -> Result<ParseDecision<ChunkStep>> {
    let mut pos = 0usize;

    loop {
        if pos > 0 && crate::runtime::coop::is_exhausted() {
            return Ok(ParseDecision::Emit(pos, ChunkStep::NeedYield));
        }
        match *state {
            ChunkedDecoderState::Size { mut scan_pos } => {
                let tail = &raw[pos..];
                let Some(rel_crlf) = find_crlf_from(tail, &mut scan_pos) else {
                    if tail.len() > MAX_CHUNK_LINE_BYTES {
                        return Err(MidgeError::HttpParse("chunk 大小行超出长度上限".into()));
                    }
                    *state = ChunkedDecoderState::Size {
                        scan_pos: if pos > 0 { 0 } else { scan_pos },
                    };
                    if pos > 0 {
                        return Ok(ParseDecision::Emit(pos, ChunkStep::Continue));
                    }
                    return Ok(ParseDecision::Incomplete);
                };
                if rel_crlf > MAX_CHUNK_LINE_BYTES {
                    return Err(MidgeError::HttpParse("chunk 大小行超出长度上限".into()));
                }
                let step = rel_crlf + 2;
                if pos > 0 && step > crate::runtime::coop::bytes_remaining() {
                    *state = ChunkedDecoderState::Size { scan_pos: 0 };
                    return Ok(ParseDecision::Emit(pos, ChunkStep::NeedYield));
                }
                let chunk_size =
                    parse_chunk_size_line(&raw[pos..pos + rel_crlf], body_out.max_cap())?;
                pos = pos
                    .checked_add(step)
                    .ok_or_else(|| MidgeError::HttpParse("chunk 游标溢出".into()))?;
                crate::runtime::coop::consume_bytes(step);

                if chunk_size == 0 {
                    *state = ChunkedDecoderState::Trailers { scan_pos: 0 };
                } else {
                    let attempted =
                        body_out
                            .len()
                            .checked_add(chunk_size)
                            .ok_or(MidgeError::BufOverflow {
                                max_cap: body_out.max_cap(),
                                attempted: usize::MAX,
                            })?;
                    if attempted > body_out.max_cap() {
                        return Err(MidgeError::BufOverflow {
                            max_cap: body_out.max_cap(),
                            attempted,
                        });
                    }
                    *state = ChunkedDecoderState::Data {
                        remaining: chunk_size,
                    };
                }
            }
            ChunkedDecoderState::Data { remaining } => {
                let avail = raw.len().saturating_sub(pos);
                if avail == 0 {
                    if pos > 0 {
                        return Ok(ParseDecision::Emit(pos, ChunkStep::Continue));
                    }
                    return Ok(ParseDecision::Incomplete);
                }
                let budget_rem = crate::runtime::coop::bytes_remaining().max(1);
                let take = avail.min(remaining).min(budget_rem);
                body_out.try_extend_from_slice(&raw[pos..pos + take])?;
                pos += take;
                crate::runtime::coop::consume_bytes(take);
                let left = remaining - take;
                if left == 0 {
                    *state = ChunkedDecoderState::DataCrlf;
                } else {
                    *state = ChunkedDecoderState::Data { remaining: left };
                }
            }
            ChunkedDecoderState::DataCrlf => {
                if pos > 0 && 2 > crate::runtime::coop::bytes_remaining() {
                    return Ok(ParseDecision::Emit(pos, ChunkStep::NeedYield));
                }
                let avail = raw.len().saturating_sub(pos);
                if avail < 2 {
                    if pos > 0 {
                        return Ok(ParseDecision::Emit(pos, ChunkStep::Continue));
                    }
                    return Ok(ParseDecision::Incomplete);
                }
                if &raw[pos..pos + 2] != b"\r\n" {
                    return Err(MidgeError::HttpParse("chunk 块末尾缺少 CRLF".into()));
                }
                pos += 2;
                crate::runtime::coop::consume(1, 2);
                *state = ChunkedDecoderState::Size { scan_pos: 0 };
            }
            ChunkedDecoderState::Trailers { mut scan_pos } => {
                let tail = &raw[pos..];
                let Some(rel_crlf) = find_crlf_from(tail, &mut scan_pos) else {
                    if tail.len() > MAX_CHUNK_LINE_BYTES {
                        return Err(MidgeError::HttpParse("chunk trailer 行超出长度上限".into()));
                    }
                    *state = ChunkedDecoderState::Trailers {
                        scan_pos: if pos > 0 { 0 } else { scan_pos },
                    };
                    if pos > 0 {
                        return Ok(ParseDecision::Emit(pos, ChunkStep::Continue));
                    }
                    return Ok(ParseDecision::Incomplete);
                };
                if rel_crlf > MAX_CHUNK_LINE_BYTES {
                    return Err(MidgeError::HttpParse("chunk trailer 行超出长度上限".into()));
                }
                let step = rel_crlf + 2;
                if pos > 0 && step > crate::runtime::coop::bytes_remaining() {
                    *state = ChunkedDecoderState::Trailers { scan_pos: 0 };
                    return Ok(ParseDecision::Emit(pos, ChunkStep::NeedYield));
                }
                pos += step;
                crate::runtime::coop::consume(1, step);
                if rel_crlf == 0 {
                    return Ok(ParseDecision::Emit(pos, ChunkStep::Complete));
                }
                *state = ChunkedDecoderState::Trailers { scan_pos: 0 };
            }
        }
    }
}

#[inline]
fn find_crlf_from(data: &[u8], scan_pos: &mut usize) -> Option<usize> {
    if data.len() < 2 {
        return None;
    }
    let start = (*scan_pos).saturating_sub(1);
    if let Some(rel) = data[start..].windows(2).position(|w| w == b"\r\n") {
        return Some(start + rel);
    }
    *scan_pos = data.len();
    None
}

/// 零堆分配 HTTP 逗号分隔 Token 精确匹配（忽略前后空白与 ASCII 大小写，避免子串误判）。
#[inline]
fn has_http_token(header_val: &[u8], target: &[u8]) -> bool {
    header_val.split(|&b| b == b',').any(|part| {
        let trimmed = trim_ascii_ows(part);
        trimmed.eq_ignore_ascii_case(target)
    })
}

#[inline]
fn trim_ascii_ows(mut s: &[u8]) -> &[u8] {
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
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::coop;

    fn decode_chunked_all(raw: &[u8], body_out: &mut ReusableBuf) -> Result<bool> {
        let mut state = ChunkedDecoderState::Size { scan_pos: 0 };
        let mut offset = 0usize;
        while offset < raw.len() {
            coop::reset_for_poll();
            match step_chunked_decoder(&mut state, &raw[offset..], body_out)? {
                ParseDecision::Emit(consumed, step) => {
                    offset += consumed;
                    if step == ChunkStep::Complete {
                        return Ok(true);
                    }
                }
                ParseDecision::Incomplete => return Ok(false),
                _ => unreachable!(),
            }
        }
        Ok(false)
    }

    #[test]
    fn http_chunked_decoder_handles_1byte_streaming_and_rejects_hex_overflow() {
        let mut body = ReusableBuf::with_capacity(64);
        let full = b"5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: ok\r\n\r\n";

        let mut state = ChunkedDecoderState::Size { scan_pos: 0 };
        let mut acc = ReusableBuf::with_capacity(128);
        let mut finished = false;
        for &b in full {
            acc.try_push(b).unwrap();
            loop {
                if acc.is_empty() {
                    break;
                }
                coop::reset_for_poll();
                match step_chunked_decoder(&mut state, acc.as_slice(), &mut body).unwrap() {
                    ParseDecision::Emit(consumed, step) => {
                        acc.consume(consumed);
                        if step == ChunkStep::Complete {
                            finished = true;
                            break;
                        }
                    }
                    ParseDecision::Incomplete => break,
                    _ => unreachable!(),
                }
            }
        }
        assert!(finished);
        assert!(acc.is_empty());
        assert_eq!(body.as_slice(), b"hello world");

        body.clear();
        let malicious = b"ffffffffffffffff\r\nabcd\r\n";
        let err = decode_chunked_all(malicious, &mut body).unwrap_err();
        assert!(matches!(err, MidgeError::BufOverflow { .. }));

        let mut tiny = ReusableBuf::with_capacity(4);
        let err2 = decode_chunked_all(b"5\r\nhello\r\n0\r\n\r\n", &mut tiny).unwrap_err();
        assert!(matches!(err2, MidgeError::BufOverflow { .. }));

        body.clear();
        let plus_zero = decode_chunked_all(b"+0\r\n\r\n", &mut body).unwrap_err();
        assert!(matches!(plus_zero, MidgeError::HttpParse(_)));
    }

    #[test]
    fn http_chunked_framing_never_exceeds_per_poll_byte_cap() {
        let mut raw1 = Vec::with_capacity(262_160);
        raw1.extend_from_slice(b"3fff8\r\n");
        raw1.resize(raw1.len() + 0x3fff8, b'A');
        raw1.extend_from_slice(b"\r\n0\r\n\r\n");

        let mut body1 = ReusableBuf::with_capacity(300 * 1024);
        let mut state1 = ChunkedDecoderState::Size { scan_pos: 0 };
        coop::reset_for_poll();
        let dec1 = step_chunked_decoder(&mut state1, &raw1, &mut body1).unwrap();
        let ParseDecision::Emit(consumed1, step1) = dec1 else {
            panic!("期望首轮返回 Emit(NeedYield)");
        };
        assert_eq!(step1, ChunkStep::NeedYield);
        assert_eq!(consumed1, 262_143);
        assert!(consumed1 <= coop::COOP_BYTES_PER_POLL);
        assert!(matches!(state1, ChunkedDecoderState::DataCrlf));

        coop::reset_for_poll();
        let dec1b = step_chunked_decoder(&mut state1, &raw1[consumed1..], &mut body1).unwrap();
        assert!(matches!(dec1b, ParseDecision::Emit(7, ChunkStep::Complete)));
        assert_eq!(body1.len(), 0x3fff8);

        let mut raw2 = Vec::with_capacity(262_200);
        raw2.extend_from_slice(b"3fff0\r\n");
        raw2.resize(raw2.len() + 0x3fff0, b'B');
        raw2.extend_from_slice(b"\r\n5;ext=1234\r\nhello\r\n0\r\n\r\n");
        let mut body2 = ReusableBuf::with_capacity(300 * 1024);
        let mut state2 = ChunkedDecoderState::Size { scan_pos: 0 };
        coop::reset_for_poll();
        let dec2 = step_chunked_decoder(&mut state2, &raw2, &mut body2).unwrap();
        let ParseDecision::Emit(consumed2, step2) = dec2 else {
            panic!("期望 Size 延后返回 Emit(NeedYield)");
        };
        assert_eq!(step2, ChunkStep::NeedYield);
        assert_eq!(consumed2, 262_137);
        assert!(matches!(state2, ChunkedDecoderState::Size { scan_pos: 0 }));

        coop::reset_for_poll();
        let dec2b = step_chunked_decoder(&mut state2, &raw2[consumed2..], &mut body2).unwrap();
        assert!(matches!(dec2b, ParseDecision::Emit(_, ChunkStep::Complete)));
        assert_eq!(body2.len(), 0x3fff0 + 5);
        assert_eq!(&body2.as_slice()[0x3fff0..], b"hello");

        let mut raw3 = Vec::with_capacity(262_200);
        raw3.extend_from_slice(b"3fff0\r\n");
        raw3.resize(raw3.len() + 0x3fff0, b'C');
        raw3.extend_from_slice(b"\r\n0\r\nX-Foo: bar123\r\n\r\n");
        let mut body3 = ReusableBuf::with_capacity(300 * 1024);
        let mut state3 = ChunkedDecoderState::Size { scan_pos: 0 };
        coop::reset_for_poll();
        let dec3 = step_chunked_decoder(&mut state3, &raw3, &mut body3).unwrap();
        let ParseDecision::Emit(consumed3, step3) = dec3 else {
            panic!("期望 Trailer 延后返回 Emit(NeedYield)");
        };
        assert_eq!(step3, ChunkStep::NeedYield);
        assert_eq!(consumed3, 262_140);
        assert!(matches!(
            state3,
            ChunkedDecoderState::Trailers { scan_pos: 0 }
        ));

        coop::reset_for_poll();
        let dec3b = step_chunked_decoder(&mut state3, &raw3[consumed3..], &mut body3).unwrap();
        assert!(matches!(
            dec3b,
            ParseDecision::Emit(17, ChunkStep::Complete)
        ));
        assert_eq!(body3.len(), 0x3fff0);
    }

    #[test]
    fn http_head_parser_handles_connection_close_and_case_insensitive_chunked() {
        let raw =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: GZIP, Chunked\r\nConnection: Close\r\n\r\n";
        let (_, head) = parse_http_head(raw).unwrap().unwrap();
        assert_eq!(head.status, 200);
        assert_eq!(head.body_framing, BodyFraming::Chunked);
        assert!(!head.keep_alive);

        let conflict = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 10\r\n\r\n";
        assert!(parse_http_head(conflict).is_err());

        let non_token =
            b"HTTP/1.1 200 OK\r\nConnection: x-close-helper\r\nContent-Length: 2\r\n\r\n";
        let (_, head2) = parse_http_head(non_token).unwrap().unwrap();
        assert_eq!(head2.body_framing, BodyFraming::ContentLength(2));
        assert!(head2.keep_alive);

        let sticky_close =
            b"HTTP/1.1 200 OK\r\nConnection: close\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\n";
        let (_, head3) = parse_http_head(sticky_close).unwrap().unwrap();
        assert!(!head3.keep_alive);

        let non_chunked_te =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nContent-Length: 5\r\n\r\n";
        let (_, head4) = parse_http_head(non_chunked_te).unwrap().unwrap();
        assert_eq!(head4.body_framing, BodyFraming::UntilEof);
        assert!(!head4.keep_alive);

        let non_final_chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked, gzip\r\n\r\n";
        let (_, head5) = parse_http_head(non_final_chunked).unwrap().unwrap();
        assert_eq!(head5.body_framing, BodyFraming::UntilEof);
        assert!(head5.keep_alive);
        let dup_chunked =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert!(parse_http_head(dup_chunked).is_err());
        let quoted_te = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: example; note=\"first,chunked,last\", chunked\r\n\r\n";
        let (_, head_qte) = parse_http_head(quoted_te).unwrap().unwrap();
        assert_eq!(head_qte.body_framing, BodyFraming::Chunked);
        assert!(head_qte.keep_alive);

        let http10_te =
            b"HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
        assert!(parse_http_head(http10_te).is_err());

        let split_empty_te =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding:\r\nTransfer-Encoding: chunked\r\n\r\n";
        let (_, head_split_te) = parse_http_head(split_empty_te).unwrap().unwrap();
        assert_eq!(head_split_te.body_framing, BodyFraming::Chunked);
        let all_empty_te = b"HTTP/1.1 200 OK\r\nTransfer-Encoding:  , \r\n\r\n";
        assert!(parse_http_head(all_empty_te).is_err());

        let plus_cl = b"HTTP/1.1 200 OK\r\nContent-Length: +5\r\n\r\n";
        assert!(parse_http_head(plus_cl).is_err());

        // R5 回归：压测客户端允许真实业务中常见的 []{}|"\^ 与 UTF-8 查询参数，仅拒绝注入与帧破坏字符。
        assert!(is_valid_http_token("GET"));
        assert!(!is_valid_http_token("GET /bad"));
        assert!(!is_valid_http_token("X-Bad\r\nHeader"));
        assert!(is_valid_request_target("*"));
        assert!(is_valid_request_target(
            "/api/v1?a[]=1&q={\"k\":\"中文\"}&pipe=a|b"
        ));
        assert!(is_valid_request_target("/users/@me:1/items(0)"));
        assert!(is_valid_request_target("http://example.test:8080/a?x=1"));
        assert!(is_valid_request_target("https://[::1]:8443/path"));
        assert!(is_valid_request_target("urn:isbn:9780306406157"));
        assert!(!is_valid_request_target(""));
        assert!(!is_valid_request_target("/room#lobby"));
        assert!(!is_valid_request_target("/api HTTP/1.1\r\nEvil: 1"));
        assert!(!is_valid_request_target("http://example.test/a#frag"));
        assert!(!is_valid_request_target("http:///no-host"));
        assert!(!is_valid_request_target("http:missing-slashes"));
        assert!(!is_valid_request_target("relative/path"));

        let interim_close = b"HTTP/1.1 103 Early Hints\r\nConnection: close\r\n\r\n";
        let (_, head_103) = parse_http_head(interim_close).unwrap().unwrap();
        assert_eq!(head_103.status, 103);
        assert!(head_103.saw_close);
        assert!(!head_103.keep_alive);
        assert!(is_valid_http_host("127.0.0.1:8080"));
        assert!(is_valid_http_host("[::1]:8080"));
        assert!(is_valid_http_host("[::1]:"));
        assert!(is_valid_http_host("example.test"));
        assert!(!is_valid_http_host(":"));
        assert!(!is_valid_http_host("::1"));
        assert!(!is_valid_http_host("example.test/path"));
        assert!(!is_valid_http_host("user@example.test"));
        assert!(!is_valid_http_host("example.test:99999"));
        assert!(!is_valid_http_host("evil.com\r\nX-Inject: 1"));
        assert!(is_valid_header_value("Bearer abc\t123"));
        assert!(!is_valid_header_value("bad\r\nval"));
        assert!(!is_valid_header_value("bad\0val"));
    }
}
