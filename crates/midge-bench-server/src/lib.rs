//! 本地轻量高性能 Mock TCP / UDP / HTTP/1.1 服务端。
//!
//! 用途：
//! 1. 供 `midge` 集成测试零外部依赖验证 TCP / UDP / HTTP 压测闭环、白名单指标与内存稳定性；
//! 2. 供本地命令行基准跑测，验证单核高并发吞吐与相位平滑效果。

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use mio::net::{TcpListener, TcpStream, UdpSocket};
use mio::{Events, Interest, Poll, Token};

/// Demo 二进制协议包头长度（4 字节 body_len + 2 字节 opcode + 2 字节 flags）。
pub const PROTO_HEADER_LEN: usize = 8;
/// 登录请求（服务端回 `OP_LOGIN_RESP`）。
pub const OP_LOGIN_REQ: u16 = 1;
/// 登录响应。
pub const OP_LOGIN_RESP: u16 = 2;
/// 回显请求（服务端回 `OP_ECHO_RESP`）。
pub const OP_ECHO_REQ: u16 = 10;
/// 回显响应。
pub const OP_ECHO_RESP: u16 = 11;
/// 单向无回包业务消息（模拟“成功后无回包”的游戏协议，服务端收到不回任何字节）。
pub const OP_FIRE_AND_FORGET: u16 = 20;
/// 心跳请求 / 响应。
pub const OP_HEARTBEAT_REQ: u16 = 30;
pub const OP_HEARTBEAT_RESP: u16 = 31;
/// Protobuf RPC 请求 / 响应（演示局部字段解码，flags=1 时附带一条 24 KiB 广播推送验证 SkipStreaming）。
pub const OP_PB_RPC_REQ: u16 = 40;
pub const OP_PB_RPC_RESP: u16 = 41;
/// 优雅登出请求 / 响应。
pub const OP_LOGOUT_REQ: u16 = 50;
pub const OP_LOGOUT_RESP: u16 = 51;
/// 超大不关心广播快照推送（模拟全量家具/AOI 广播，供客户端 `SkipStreaming` 零分配跳过）。
pub const OP_BIG_SNAPSHOT_PUSH: u16 = 99;

/// UDP 回显首字节标志。
pub const UDP_TAG_ECHO: u8 = 0x01;
/// UDP 单向无回包首字节标志。
pub const UDP_TAG_NO_REPLY: u8 = 0x02;

const TOKEN_TCP_LISTENER: Token = Token(0);
const TOKEN_HTTP_LISTENER: Token = Token(1);
const TOKEN_UDP: Token = Token(2);
const FIRST_CONN_TOKEN: usize = 16;

/// 服务端实时计数快照（用于集成测试断言收发包数量）。
#[derive(Debug, Default)]
pub struct BenchServerCounters {
    pub tcp_packets_in: AtomicU64,
    pub tcp_fire_and_forget_in: AtomicU64,
    pub tcp_heartbeats_in: AtomicU64,
    pub tcp_logouts_in: AtomicU64,
    pub udp_packets_in: AtomicU64,
    pub http_requests_in: AtomicU64,
}

/// 运行中的本地 Mock 服务端句柄（Drop 时自动停止后台线程并回收端口）。
pub struct BenchServerHandle {
    pub tcp_addr: SocketAddr,
    pub udp_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub counters: Arc<BenchServerCounters>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl BenchServerHandle {
    /// 在本机回环随机空闲端口上启动全协议 Mock 服务端（适合单元测试与集成测试）。
    pub fn start_ephemeral() -> io::Result<Self> {
        let local_zero: SocketAddr = "127.0.0.1:0".parse().expect("valid loopback addr");
        Self::start_on(local_zero, local_zero, local_zero)
    }

    /// 在指定地址启动 Mock TCP / UDP / HTTP 服务端。
    pub fn start_on(
        tcp_bind: SocketAddr,
        udp_bind: SocketAddr,
        http_bind: SocketAddr,
    ) -> io::Result<Self> {
        let mut tcp_listener = TcpListener::bind(tcp_bind)?;
        let mut http_listener = TcpListener::bind(http_bind)?;
        let mut udp_socket = UdpSocket::bind(udp_bind)?;

        let tcp_addr = tcp_listener.local_addr()?;
        let http_addr = http_listener.local_addr()?;
        let udp_addr = udp_socket.local_addr()?;

        let poll = Poll::new()?;
        poll.registry()
            .register(&mut tcp_listener, TOKEN_TCP_LISTENER, Interest::READABLE)?;
        poll.registry()
            .register(&mut http_listener, TOKEN_HTTP_LISTENER, Interest::READABLE)?;
        poll.registry()
            .register(&mut udp_socket, TOKEN_UDP, Interest::READABLE)?;

        let counters = Arc::new(BenchServerCounters::default());
        let counters_bg = Arc::clone(&counters);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        let worker = thread::Builder::new()
            .name("midge-bench-srv".to_string())
            .spawn(move || {
                run_server_loop(
                    poll,
                    tcp_listener,
                    http_listener,
                    udp_socket,
                    counters_bg,
                    stop_bg,
                );
            })?;

        Ok(Self {
            tcp_addr,
            udp_addr,
            http_addr,
            counters,
            stop,
            worker: Some(worker),
        })
    }

    /// 主动停止 Mock 服务端并等待线程退出。
    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for BenchServerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnKind {
    BinaryTcp,
    Http,
}

struct ClientConn {
    kind: ConnKind,
    stream: TcpStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
}

fn run_server_loop(
    mut poll: Poll,
    tcp_listener: TcpListener,
    http_listener: TcpListener,
    udp_socket: UdpSocket,
    counters: Arc<BenchServerCounters>,
    stop: Arc<AtomicBool>,
) {
    let mut events = Events::with_capacity(1024);
    let mut conns: HashMap<Token, ClientConn> = HashMap::with_capacity(256);
    let mut next_token = FIRST_CONN_TOKEN;
    let mut udp_buf = vec![0u8; 65_536];
    let mut tmp_read = [0u8; 8192];

    while !stop.load(Ordering::Acquire) {
        if let Err(err) = poll.poll(&mut events, Some(Duration::from_millis(20))) {
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }

        for event in &events {
            match event.token() {
                TOKEN_TCP_LISTENER => {
                    accept_all(
                        &tcp_listener,
                        ConnKind::BinaryTcp,
                        &poll,
                        &mut conns,
                        &mut next_token,
                    );
                }
                TOKEN_HTTP_LISTENER => {
                    accept_all(
                        &http_listener,
                        ConnKind::Http,
                        &poll,
                        &mut conns,
                        &mut next_token,
                    );
                }
                TOKEN_UDP => {
                    while let Ok((n, peer)) = udp_socket.recv_from(&mut udp_buf) {
                        counters.udp_packets_in.fetch_add(1, Ordering::Relaxed);
                        if n > 0 && udp_buf[0] == UDP_TAG_ECHO {
                            let _ = udp_socket.send_to(&udp_buf[..n], peer);
                        }
                    }
                }
                token => {
                    let mut remove = false;
                    if let Some(conn) = conns.get_mut(&token) {
                        if event.is_readable() {
                            loop {
                                match conn.stream.read(&mut tmp_read) {
                                    Ok(0) => {
                                        remove = true;
                                        break;
                                    }
                                    Ok(n) => {
                                        conn.read_buf.extend_from_slice(&tmp_read[..n]);
                                    }
                                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                                        break;
                                    }
                                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => {
                                        continue;
                                    }
                                    Err(_) => {
                                        remove = true;
                                        break;
                                    }
                                }
                            }
                            match conn.kind {
                                ConnKind::BinaryTcp => {
                                    process_binary_frames(conn, &counters);
                                }
                                ConnKind::Http => {
                                    if !process_http_requests(conn, &counters) {
                                        remove = true;
                                    }
                                }
                            }
                        }

                        if !remove && !conn.write_buf.is_empty() {
                            while !conn.write_buf.is_empty() {
                                match conn.stream.write(&conn.write_buf) {
                                    Ok(0) => {
                                        remove = true;
                                        break;
                                    }
                                    Ok(n) => {
                                        conn.write_buf.drain(..n);
                                    }
                                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                                        break;
                                    }
                                    Err(ref err) if err.kind() == io::ErrorKind::Interrupted => {
                                        continue;
                                    }
                                    Err(_) => {
                                        remove = true;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    if remove && let Some(mut conn) = conns.remove(&token) {
                        let _ = poll.registry().deregister(&mut conn.stream);
                    }
                }
            }
        }
    }
}

fn accept_all(
    listener: &TcpListener,
    kind: ConnKind,
    poll: &Poll,
    conns: &mut HashMap<Token, ClientConn>,
    next_token: &mut usize,
) {
    while let Ok((mut stream, _)) = listener.accept() {
        let _ = stream.set_nodelay(true);
        let token = Token(*next_token);
        *next_token = next_token.wrapping_add(1).max(FIRST_CONN_TOKEN);
        if poll
            .registry()
            .register(&mut stream, token, Interest::READABLE | Interest::WRITABLE)
            .is_ok()
        {
            conns.insert(
                token,
                ClientConn {
                    kind,
                    stream,
                    read_buf: Vec::with_capacity(4096),
                    write_buf: Vec::with_capacity(4096),
                },
            );
        }
    }
}

fn process_binary_frames(conn: &mut ClientConn, counters: &BenchServerCounters) {
    let mut consumed = 0usize;
    while conn.read_buf.len().saturating_sub(consumed) >= PROTO_HEADER_LEN {
        let slice = &conn.read_buf[consumed..];
        let body_len = u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
        let opcode = u16::from_be_bytes([slice[4], slice[5]]);
        let flags = u16::from_be_bytes([slice[6], slice[7]]);
        let frame_len = PROTO_HEADER_LEN.saturating_add(body_len);
        if slice.len() < frame_len {
            break;
        }
        let body = &slice[PROTO_HEADER_LEN..frame_len];
        counters.tcp_packets_in.fetch_add(1, Ordering::Relaxed);

        match opcode {
            OP_LOGIN_REQ => {
                // 回 8 字节演示 token。
                let token_body = 0x1122_3344_5566_7788u64.to_be_bytes();
                conn.write_buf
                    .extend_from_slice(&(token_body.len() as u32).to_be_bytes());
                conn.write_buf
                    .extend_from_slice(&OP_LOGIN_RESP.to_be_bytes());
                conn.write_buf.extend_from_slice(&flags.to_be_bytes());
                conn.write_buf.extend_from_slice(&token_body);
            }
            OP_ECHO_REQ => {
                conn.write_buf
                    .extend_from_slice(&(body.len() as u32).to_be_bytes());
                conn.write_buf
                    .extend_from_slice(&OP_ECHO_RESP.to_be_bytes());
                conn.write_buf.extend_from_slice(&flags.to_be_bytes());
                conn.write_buf.extend_from_slice(body);
            }
            OP_FIRE_AND_FORGET => {
                // 明确不回包，模拟无回包协议。
                counters
                    .tcp_fire_and_forget_in
                    .fetch_add(1, Ordering::Relaxed);
            }
            OP_HEARTBEAT_REQ => {
                counters.tcp_heartbeats_in.fetch_add(1, Ordering::Relaxed);
                write_binary_frame(&mut conn.write_buf, OP_HEARTBEAT_RESP, flags, body);
            }
            OP_PB_RPC_REQ => {
                // 若客户端请求附带大快照推送（flags & 1 != 0），先推一条 24 KiB 广播测试 SkipStreaming。
                if (flags & 1) != 0 {
                    let push_len = 24 * 1024usize;
                    conn.write_buf
                        .extend_from_slice(&(push_len as u32).to_be_bytes());
                    conn.write_buf
                        .extend_from_slice(&OP_BIG_SNAPSHOT_PUSH.to_be_bytes());
                    conn.write_buf.extend_from_slice(&0u16.to_be_bytes());
                    conn.write_buf.resize(conn.write_buf.len() + push_len, 0xEE);
                }
                let seq = if body.len() >= 8 {
                    u64::from_be_bytes([
                        body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
                    ])
                } else {
                    0
                };
                // 构造标准 Proto3 响应：field 99(256B 无关噪音) + field 1(seq) + field 2(hp=1000)。
                let mut pb = Vec::with_capacity(288);
                encode_pb_bytes(&mut pb, 99, &[0xAB; 256]);
                encode_pb_varint_field(&mut pb, 1, seq);
                encode_pb_varint_field(&mut pb, 2, 1000);
                write_binary_frame(&mut conn.write_buf, OP_PB_RPC_RESP, flags, &pb);
            }
            OP_LOGOUT_REQ => {
                counters.tcp_logouts_in.fetch_add(1, Ordering::Relaxed);
                write_binary_frame(&mut conn.write_buf, OP_LOGOUT_RESP, flags, b"bye");
            }
            _ => {}
        }
        consumed += frame_len;
    }
    if consumed > 0 {
        conn.read_buf.drain(..consumed);
    }
}

fn write_binary_frame(out: &mut Vec<u8>, opcode: u16, flags: u16, body: &[u8]) {
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&opcode.to_be_bytes());
    out.extend_from_slice(&flags.to_be_bytes());
    out.extend_from_slice(body);
}

fn encode_pb_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn encode_pb_varint_field(out: &mut Vec<u8>, field: u32, v: u64) {
    if v != 0 {
        encode_pb_varint(out, u64::from(field << 3));
        encode_pb_varint(out, v);
    }
}

fn encode_pb_bytes(out: &mut Vec<u8>, field: u32, data: &[u8]) {
    encode_pb_varint(out, u64::from((field << 3) | 2));
    encode_pb_varint(out, data.len() as u64);
    out.extend_from_slice(data);
}

fn process_http_requests(conn: &mut ClientConn, counters: &BenchServerCounters) -> bool {
    let mut consumed = 0usize;
    loop {
        let slice = &conn.read_buf[consumed..];
        if slice.is_empty() {
            break;
        }
        let mut headers = [httparse::EMPTY_HEADER; 32];
        let mut req = httparse::Request::new(&mut headers);
        let header_len = match req.parse(slice) {
            Ok(httparse::Status::Complete(n)) => n,
            Ok(httparse::Status::Partial) => break,
            Err(_) => return false,
        };
        let mut content_length = 0usize;
        for h in req.headers.iter() {
            if h.name.eq_ignore_ascii_case("content-length")
                && let Ok(s) = std::str::from_utf8(h.value)
            {
                content_length = s.trim().parse::<usize>().unwrap_or(0);
            }
        }
        let total = header_len.saturating_add(content_length);
        if slice.len() < total {
            break;
        }
        counters.http_requests_in.fetch_add(1, Ordering::Relaxed);

        let body = match req.path.unwrap_or("/") {
            "/login" => r#"{"ok":true,"token":"demo-token"}"#,
            "/ping" => "pong",
            _ => "ok",
        };
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            body.len(),
            body
        );
        conn.write_buf.extend_from_slice(resp.as_bytes());
        consumed += total;
    }
    if consumed > 0 {
        conn.read_buf.drain(..consumed);
    }
    true
}
