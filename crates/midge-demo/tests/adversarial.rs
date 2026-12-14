//! 协议与运行时对抗性正确性回归测试集。
//!
//! 专门覆盖容易隐藏“阴间 bug”的边界场景：
//! 1. TCP 逐字节拆包（半包）+ 多包粘包 + `ParseDecision::Skip` + 200 KiB 超大包 `SkipStreaming`
//!    + `send_with` 闭包重入 + 编码失败原子回滚 + FIN 伴随可读尾包；
//! 2. UDP 4096B 大数据报完整收发（验证零静默截断）；
//! 3. HTTP/1.1 `HEAD` / `204` / 自定义请求头 / `Connection: close` 连接毒化；
//! 4. 单任务慢 `poll` 卡顿监测；
//! 5. `Draining` 阶段优雅登出全双工收发验证；
//! 6. 全双工并发推送 + 托管心跳 + 主动发包验证；
//! 7. `ParseDecision` 0 字节 / 越界非法返回值防死循环验证；
//! 8. `run_tcp_duplex` 独立读超时（心跳快于读超时时沉默对端必须触发超时）；
//! 9. HTTP/1.1 RFC 9112 §6.3 无 CL/TE EOF 帧读完 + 毒化连接 + 慢滴总超时；
//! 10. 全局共享热读/写缓冲同步重入降级保护（防 0 容量占位误报 EOF / `BufOverflow`）。

use std::future::Future;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, UdpSocket};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use midge::data::{Resettable, ReusableBuf};
use midge::env::{EnvSchema, MapEnv, ValidatedEnv};
use midge::log::LogLevel;
use midge::metrics::MetricRegistry;
use midge::runner::{BotCase, BotSession, CaseFactory, EngineConfig, ErrorPolicy, run_case};
use midge::{BotCtx, MidgeError, ParseDecision, Result};
use midge_demo::proto::{HEADER_LEN, OP_ECHO_REQ, OP_ECHO_RESP, encode_frame, try_decode_frame};

const OP_SKIP_SMALL: u16 = 99;
const OP_SKIP_GIANT: u16 = 77;
const OP_LOGOUT_REQ: u16 = 88;
const OP_LOGOUT_ACK: u16 = 89;

struct SimpleCase<F, S> {
    name: &'static str,
    make_session: F,
    _marker: std::marker::PhantomData<fn() -> S>,
}

impl<F, S> SimpleCase<F, S> {
    fn new(name: &'static str, make_session: F) -> Self {
        Self {
            name,
            make_session,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<F, S> BotCase for SimpleCase<F, S>
where
    S: BotSession + 'static,
    F: Fn(u64, u32) -> S + Send + Sync + Clone + 'static,
{
    fn name(&self) -> &'static str {
        self.name
    }

    fn description(&self) -> &'static str {
        "对抗性正确性测试内部用例"
    }

    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name)
    }

    fn build_factory(
        &self,
        _env: &ValidatedEnv,
        _metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        Ok(Box::new(SimpleFactory {
            make_session: self.make_session.clone(),
            _marker: std::marker::PhantomData,
        }))
    }
}

struct SimpleFactory<F, S> {
    make_session: F,
    _marker: std::marker::PhantomData<fn() -> S>,
}

impl<F, S> CaseFactory for SimpleFactory<F, S>
where
    S: BotSession + 'static,
    F: Fn(u64, u32) -> S,
{
    fn create_session(&self, bot_id: u64, bot_index: u32) -> Box<dyn BotSession> {
        Box::new((self.make_session)(bot_id, bot_index))
    }
}

fn test_engine_cfg(run_id: &str, duration_sec: u64) -> EngineConfig {
    EngineConfig {
        run_id: run_id.to_string(),
        bots: 1,
        spawn_rate: 100.0,
        duration_sec,
        conn_buf_cap: 8 * 1024,
        error_policy: ErrorPolicy::ExitBot,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    }
}

fn accept_bounded(listener: &TcpListener, timeout: Duration) -> Option<std::net::TcpStream> {
    let _ = listener.set_nonblocking(true);
    let start = std::time::Instant::now();
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(timeout));
                let _ = stream.set_write_timeout(Some(timeout));
                return Some(stream);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if start.elapsed() >= timeout {
                    return None;
                }
                #[allow(clippy::disallowed_methods)]
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return None,
        }
    }
}

fn make_frame_bytes(opcode: u16, body: &[u8]) -> Vec<u8> {
    let mut v = Vec::with_capacity(HEADER_LEN + body.len());
    v.extend_from_slice(&(body.len() as u32).to_be_bytes());
    v.extend_from_slice(&opcode.to_be_bytes());
    v.extend_from_slice(&0u16.to_be_bytes());
    v.extend_from_slice(body);
    v
}

struct TcpAdversarialSession {
    addr: SocketAddr,
}

impl Resettable for TcpAdversarialSession {
    fn reset(&mut self) {}
}

impl BotSession for TcpAdversarialSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(3)).await?;

            // 1. 重入测试：在 send_with 闭包内部读取 conn.last_wire_recv_ns()，严禁 RefCell panic。
            let mut probe_body = [0u8; 16];
            probe_body[..8].copy_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
            probe_body[8..].copy_from_slice(&0xAABB_CCDD_EEFF_0011u64.to_be_bytes());

            // 2. 原子回滚测试：闭包先写 4 字节头再刻意失败，不得在 TCP 流中残留半帧！
            let rollback_res = conn.send_with(|wb| {
                let _ts = conn.last_wire_recv_ns();
                wb.try_put_u32_be(0xDEAD_BEEF)?;
                Err(MidgeError::custom_static("intentional encode failure"))
            });
            assert!(rollback_res.is_err());

            // 3. 发送真正合法请求帧（并在闭包内再次重入读取时间戳）。
            conn.send_with(|wb| {
                let _ts = conn.last_wire_recv_ns();
                encode_frame(wb, OP_ECHO_REQ, 0, &probe_body)
            })?;
            ctx.metrics().record_tx_packet(None);

            // 4. 依次解析服务端发回的：逐字节拆包 Skip + 200 KiB 超大包 SkipStreaming + 粘包双响应 + FIN。
            let mut got_seqs = Vec::new();
            for _ in 0..2 {
                let seq = conn
                    .recv_decide_with(Duration::from_secs(5), |slice| {
                        if slice.len() < HEADER_LEN {
                            return Ok(ParseDecision::Incomplete);
                        }
                        let body_len =
                            u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
                        let opcode = u16::from_be_bytes([slice[4], slice[5]]);
                        if opcode == OP_SKIP_GIANT {
                            // 200 KiB 远超 8 KiB conn_buf_cap：走流式跳过，不借 BufPool 不攒整包！
                            return Ok(ParseDecision::SkipStreaming {
                                header_bytes: HEADER_LEN,
                                remaining_body_bytes: body_len,
                            });
                        }
                        let Some((consumed, hdr)) = try_decode_frame(slice)? else {
                            return Ok(ParseDecision::Incomplete);
                        };
                        if hdr.opcode == OP_SKIP_SMALL {
                            return Ok(ParseDecision::Skip(consumed));
                        }
                        assert_eq!(hdr.opcode, OP_ECHO_RESP);
                        assert_eq!(hdr.body_len, 8);
                        Ok(ParseDecision::Emit(consumed, hdr.token_u64))
                    })
                    .await?;
                ctx.metrics().record_rx_packet(None);
                got_seqs.push(seq);
            }
            assert_eq!(got_seqs, vec![1001, 1002]);

            // 5. 紧随两帧粘包后的 FIN 必须在下一次读时干净返回 Closed。
            let eof = conn
                .recv_parse_with(Duration::from_secs(2), try_decode_frame)
                .await;
            assert!(matches!(eof, Err(MidgeError::Closed)));
            Ok(())
        })
    }
}

#[test]
fn adversarial_tcp_split_sticky_skip_streaming_reentrancy_and_rollback() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_nodelay(true);
        // 校验客户端确实没有发来残留半帧（头必须精准匹配 OP_ECHO_REQ + 16 字节载荷）。
        let mut req = [0u8; HEADER_LEN + 16];
        tcp.read_exact(&mut req).unwrap();
        assert_eq!(u32::from_be_bytes([req[0], req[1], req[2], req[3]]), 16);
        assert_eq!(u16::from_be_bytes([req[4], req[5]]), OP_ECHO_REQ);
        assert_eq!(
            u64::from_be_bytes(req[8..16].try_into().unwrap()),
            0x1122_3344_5566_7788
        );

        // A. 逐字节发送一个无关推送帧（极端拆包），验证 Skip。
        let small_skip = make_frame_bytes(OP_SKIP_SMALL, &[0xAB; 24]);
        for &b in &small_skip {
            tcp.write_all(&[b]).unwrap();
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(1));
        }

        // B. 发送 200 KiB 超大家具快照包（远超 8 KiB conn_buf_cap），验证 SkipStreaming 零内存拼接。
        let giant_len: usize = 200 * 1024;
        let mut giant_hdr = [0u8; HEADER_LEN];
        giant_hdr[..4].copy_from_slice(&(giant_len as u32).to_be_bytes());
        giant_hdr[4..6].copy_from_slice(&OP_SKIP_GIANT.to_be_bytes());
        tcp.write_all(&giant_hdr).unwrap();
        let chunk = [0xCDu8; 4096];
        for _ in 0..(giant_len / chunk.len()) {
            tcp.write_all(&chunk).unwrap();
        }

        // C. 将两个合法响应帧合并成一次粘包写 + 立即关闭连接发 FIN。
        let mut sticky = make_frame_bytes(OP_ECHO_RESP, &1001u64.to_be_bytes());
        sticky.extend_from_slice(&make_frame_bytes(OP_ECHO_RESP, &1002u64.to_be_bytes()));
        tcp.write_all(&sticky).unwrap();
        tcp.flush().unwrap();
        drop(tcp);
    });

    let case = SimpleCase::new("adv_tcp", move |_, _| TcpAdversarialSession { addr });
    let report = run_case(&case, test_engine_cfg("adv-tcp-1", 5), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.tx_packets_total, 1);
    assert_eq!(report.final_metrics.rx_packets_total, 2);
    assert_eq!(report.final_metrics.rx_skipped_packets_total, 2);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

struct UdpJumboSession {
    addr: SocketAddr,
}

impl Resettable for UdpJumboSession {
    fn reset(&mut self) {}
}

impl BotSession for UdpJumboSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        Box::pin(async move {
            let udp = ctx.connect_udp(addr)?;
            // 发送 4096 字节 UDP 大报（超过旧 Linux 2048B 硬编码截断线），逐字节校验回显完整性。
            let expected: Vec<u8> = (0..4096).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
            udp.send_bytes(&expected)?;
            ctx.metrics().record_tx_packet(None);

            let matched = udp
                .recv_datagram_with(Duration::from_secs(3), |dgram| {
                    let _ts = udp.last_wire_recv_ns(); // 验证 UDP 接收闭包同样重入安全
                    Ok(dgram == expected.as_slice())
                })
                .await?;
            assert!(matched, "4096B UDP 数据报发生截断或字节错位");
            ctx.metrics().record_rx_packet(None);
            Ok(())
        })
    }
}

#[test]
fn adversarial_udp_jumbo_datagram_no_silent_truncation() {
    let srv_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = srv_sock.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let mut buf = [0u8; 8192];
        let (n, peer) = srv_sock.recv_from(&mut buf).unwrap();
        assert_eq!(n, 4096);
        srv_sock.send_to(&buf[..n], peer).unwrap();
    });

    let case = SimpleCase::new("adv_udp", move |_, _| UdpJumboSession { addr });
    let report = run_case(&case, test_engine_cfg("adv-udp-1", 5), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.rx_packets_total, 1);
    assert_eq!(report.final_metrics.active_udp_conns, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

struct HttpEdgeSession {
    addr: SocketAddr,
    body_buf: ReusableBuf,
}

impl Resettable for HttpEdgeSession {
    fn reset(&mut self) {
        self.body_buf.clear();
    }
}

impl BotSession for HttpEdgeSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        Box::pin(async move {
            let mut http = ctx
                .connect_http_with_host(addr, "api.midge.test", Duration::from_secs(3))
                .await?;

            // 1. HEAD 请求带 Content-Length: 99999，按 RFC 9112 响应体必须为 0 字节且不卡住。
            let m1 = http
                .request_with_headers(
                    "HEAD",
                    "/info",
                    &[("X-Auth-Token", "secret-42")],
                    &[],
                    Duration::from_secs(3),
                    &mut self.body_buf,
                )
                .await?;
            assert_eq!(m1.status, 200);
            assert!(self.body_buf.is_empty());
            assert!(http.is_reusable());

            // 2. 204 No Content 复用同一连接。
            let m2 = http
                .request(
                    "GET",
                    "/empty",
                    None,
                    &[],
                    Duration::from_secs(3),
                    &mut self.body_buf,
                )
                .await?;
            assert_eq!(m2.status, 204);
            assert!(self.body_buf.is_empty());
            assert!(http.is_reusable());

            // 3. Connection: close 响应后句柄必须不可复用，再次请求立返 Closed。
            let m3 = http
                .request(
                    "GET",
                    "/close",
                    None,
                    &[],
                    Duration::from_secs(3),
                    &mut self.body_buf,
                )
                .await?;
            assert_eq!(m3.status, 200);
            assert_eq!(self.body_buf.as_slice(), b"bye-eof");
            assert!(!http.is_reusable());

            let reuse_err = http
                .request(
                    "GET",
                    "/should-fail",
                    None,
                    &[],
                    Duration::from_secs(1),
                    &mut self.body_buf,
                )
                .await;
            assert!(matches!(reuse_err, Err(MidgeError::Closed)));
            ctx.metrics().record_rx_packet(None);
            Ok(())
        })
    }
}

#[test]
fn adversarial_http_head_204_custom_headers_and_connection_close() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut req_buf = [0u8; 2048];

        // Req 1: HEAD /info + Host + X-Auth-Token
        let n1 = tcp.read(&mut req_buf).unwrap();
        let s1 = std::str::from_utf8(&req_buf[..n1]).unwrap();
        assert!(s1.starts_with("HEAD /info HTTP/1.1\r\n"));
        assert!(s1.contains("Host: api.midge.test\r\n"));
        assert!(s1.contains("X-Auth-Token: secret-42\r\n"));
        tcp.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Length: 99999\r\nConnection: keep-alive\r\n\r\n",
        )
        .unwrap();

        // Req 2: GET /empty -> 204
        let n2 = tcp.read(&mut req_buf).unwrap();
        assert!(
            std::str::from_utf8(&req_buf[..n2])
                .unwrap()
                .starts_with("GET /empty ")
        );
        tcp.write_all(b"HTTP/1.1 204 No Content\r\nConnection: keep-alive\r\n\r\n")
            .unwrap();

        // Req 3: GET /close -> EOF-delimited body + Connection: close
        let n3 = tcp.read(&mut req_buf).unwrap();
        assert!(
            std::str::from_utf8(&req_buf[..n3])
                .unwrap()
                .starts_with("GET /close ")
        );
        tcp.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nbye-eof")
            .unwrap();
        tcp.flush().unwrap();
        drop(tcp);
    });

    let case = SimpleCase::new("adv_http", move |_, _| HttpEdgeSession {
        addr,
        body_buf: ReusableBuf::with_capacity(1024),
    });
    let report = run_case(&case, test_engine_cfg("adv-http-1", 5), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.rx_packets_total, 1);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
}

struct SlowPollSession;

impl Resettable for SlowPollSession {
    fn reset(&mut self) {}
}

impl BotSession for SlowPollSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            // 刻意模拟业务代码同步阻塞 15ms，验证慢 poll 探测器精准捕获并递增指标。
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(15));
            ctx.metrics().record_tx_packet(None);
            Ok(())
        })
    }
}

#[test]
fn adversarial_slow_poll_detector_catches_blocking_user_code() {
    let case = SimpleCase::new("adv_slow", |_, _| SlowPollSession);
    let mut cfg = test_engine_cfg("adv-slow-1", 5);
    cfg.slow_poll_warn_ms = 5;
    let report = run_case(&case, cfg, &MapEnv::new()).unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(report.final_metrics.slow_poll_total >= 1);
}

struct GracefulLogoutSession {
    addr: SocketAddr,
    logged_out: Arc<AtomicBool>,
}

impl Resettable for GracefulLogoutSession {
    fn reset(&mut self) {}
}

impl BotSession for GracefulLogoutSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let logged_out = Arc::clone(&self.logged_out);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(3)).await?;
            // 等待压测时长到期进入 Draining 阶段。
            let _ = ctx.sleep(Duration::from_secs(10)).await;
            if ctx.is_draining() {
                conn.send_with(|wb| {
                    encode_frame(wb, OP_LOGOUT_REQ, 0, &ctx.bot_id().to_be_bytes())
                })?;
                conn.flush_all_draining(Duration::from_millis(500)).await?;
                let ack = conn
                    .recv_decide_draining(Duration::from_millis(500), |slice| {
                        match try_decode_frame(slice)? {
                            Some((consumed, hdr)) => Ok(ParseDecision::Emit(consumed, hdr)),
                            None => Ok(ParseDecision::Incomplete),
                        }
                    })
                    .await?;
                assert_eq!(ack.opcode, OP_LOGOUT_ACK);
                logged_out.store(true, Ordering::Release);
            }
            Ok(())
        })
    }
}

#[test]
fn adversarial_draining_phase_supports_graceful_logout_roundtrip() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let logged_out = Arc::new(AtomicBool::new(false));
    let logged_out_c = Arc::clone(&logged_out);

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut req = [0u8; HEADER_LEN + 8];
        tcp.read_exact(&mut req).unwrap();
        assert_eq!(u16::from_be_bytes([req[4], req[5]]), OP_LOGOUT_REQ);
        let ack = make_frame_bytes(OP_LOGOUT_ACK, &req[8..16]);
        tcp.write_all(&ack).unwrap();
        tcp.flush().unwrap();
    });

    let case = SimpleCase::new("adv_drain", move |_, _| GracefulLogoutSession {
        addr,
        logged_out: Arc::clone(&logged_out_c),
    });
    let mut cfg = test_engine_cfg("adv-drain-1", 1);
    cfg.drain_timeout_ms = 1_500;
    let report = run_case(&case, cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert!(
        logged_out.load(Ordering::Acquire),
        "Draining 阶段未完成优雅登出回包"
    );
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.active_bots, 0);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
}

const OP_HEARTBEAT: u16 = 30;
const OP_SERVER_PUSH: u16 = 31;
const OP_ACTIVE_MOVE: u16 = 32;

struct DuplexGameSession {
    addr: SocketAddr,
    push_count: Arc<std::sync::atomic::AtomicU32>,
    hb_sent: Arc<std::sync::atomic::AtomicU32>,
    act_sent: Arc<std::sync::atomic::AtomicU32>,
}

impl Resettable for DuplexGameSession {
    fn reset(&mut self) {}
}

impl BotSession for DuplexGameSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let push_count = Arc::clone(&self.push_count);
        let hb_sent = Arc::clone(&self.hb_sent);
        let act_sent = Arc::clone(&self.act_sent);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(3)).await?;
            let hb_cfg = midge::HeartbeatConfig {
                interval: Duration::from_millis(60),
                jitter: Duration::ZERO,
                metric_slot: None,
                encode: move |_st: &mut (), wb: &mut ReusableBuf| {
                    hb_sent.fetch_add(1, Ordering::Relaxed);
                    encode_frame(wb, OP_HEARTBEAT, 0, &1u64.to_be_bytes())
                },
            };

            let mut state = ();
            midge::run_tcp_duplex(
                ctx,
                &conn,
                &mut state,
                Duration::from_secs(2),
                Some(hb_cfg),
                Some(Duration::from_millis(80)),
                |_st, slice| match try_decode_frame(slice)? {
                    Some((consumed, hdr)) => Ok(ParseDecision::Emit(consumed, hdr)),
                    None => Ok(ParseDecision::Incomplete),
                },
                |_st, c, pkt, _tcp| {
                    if pkt.opcode == OP_SERVER_PUSH {
                        push_count.fetch_add(1, Ordering::Relaxed);
                        c.metrics().record_rx_packet(None);
                    }
                    Ok(midge::LoopControl::Continue)
                },
                |_st, c, tcp| {
                    act_sent.fetch_add(1, Ordering::Relaxed);
                    tcp.send_with(|wb| encode_frame(wb, OP_ACTIVE_MOVE, 0, &2u64.to_be_bytes()))?;
                    c.metrics().record_tx_packet(None);
                    Ok(midge::LoopControl::Continue)
                },
            )
            .await
        })
    }
}

#[test]
fn adversarial_full_duplex_concurrent_push_heartbeat_and_active_action() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_got_hb = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let srv_got_act = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let srv_got_hb_c = Arc::clone(&srv_got_hb);
    let srv_got_act_c = Arc::clone(&srv_got_act);

    let srv = thread::spawn(move || {
        let Some(tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_nodelay(true);
        let mut reader = tcp.try_clone().unwrap();
        let mut writer = tcp;

        // 服务端后台线程持续主动下推广播帧（每 35ms 一条），验证全双工不被心跳或主动发包阻塞。
        let pusher = thread::spawn(move || {
            for i in 0u64..15 {
                let frame = make_frame_bytes(OP_SERVER_PUSH, &i.to_be_bytes());
                if writer.write_all(&frame).is_err() {
                    break;
                }
                #[allow(clippy::disallowed_methods)]
                thread::sleep(Duration::from_millis(35));
            }
        });

        let _ = reader.set_read_timeout(Some(Duration::from_secs(2)));
        let mut hdr = [0u8; HEADER_LEN];
        let mut body = [0u8; 64];
        while reader.read_exact(&mut hdr).is_ok() {
            let blen = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
            let op = u16::from_be_bytes([hdr[4], hdr[5]]);
            if blen > body.len() || reader.read_exact(&mut body[..blen]).is_err() {
                break;
            }
            if op == OP_HEARTBEAT {
                srv_got_hb_c.fetch_add(1, Ordering::Relaxed);
            } else if op == OP_ACTIVE_MOVE {
                srv_got_act_c.fetch_add(1, Ordering::Relaxed);
            }
        }
        let _ = pusher.join();
    });

    let push_count = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let hb_sent = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let act_sent = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let pc = Arc::clone(&push_count);
    let hc = Arc::clone(&hb_sent);
    let ac = Arc::clone(&act_sent);

    let case = SimpleCase::new("adv_duplex", move |_, _| DuplexGameSession {
        addr,
        push_count: Arc::clone(&pc),
        hb_sent: Arc::clone(&hc),
        act_sent: Arc::clone(&ac),
    });
    let report = run_case(&case, test_engine_cfg("adv-duplex-1", 1), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(
        push_count.load(Ordering::Relaxed) >= 10,
        "应并发收到服务端推送"
    );
    assert!(
        srv_got_hb.load(Ordering::Relaxed) >= 8,
        "应并发发出框架托管心跳"
    );
    assert!(
        srv_got_act.load(Ordering::Relaxed) >= 6,
        "应并发发出主动动作包"
    );
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// =========================================================================
// 7. ParseDecision 0 字节与越界非法值防死循环回归测试
// =========================================================================

struct InvalidParseDecisionSession {
    addr: SocketAddr,
    mode: u8,
    got_protocol_err: Arc<AtomicBool>,
}

impl Resettable for InvalidParseDecisionSession {
    fn reset(&mut self) {}
}

impl BotSession for InvalidParseDecisionSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let mode = self.mode;
        let got_protocol_err = Arc::clone(&self.got_protocol_err);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            let res: Result<()> = conn
                .recv_decide_with(Duration::from_secs(1), |slice| match mode {
                    0 => Ok(ParseDecision::Emit(0, ())),
                    1 => Ok(ParseDecision::Skip(0)),
                    2 => Ok(ParseDecision::Skip(slice.len() + 10)),
                    3 => Ok(ParseDecision::Emit(slice.len() + 1, ())),
                    _ => Ok(ParseDecision::SkipStreaming {
                        header_bytes: 0,
                        remaining_body_bytes: 0,
                    }),
                })
                .await;
            if matches!(res, Err(MidgeError::Protocol(_))) {
                got_protocol_err.store(true, Ordering::Relaxed);
                Ok(())
            } else {
                Err(MidgeError::protocol_static(
                    "期望非法 ParseDecision 返回 Protocol 错误",
                ))
            }
        })
    }
}

#[test]
fn adversarial_parse_decision_zero_and_oob_rejected_without_livelock() {
    for mode in 0u8..5 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
                return;
            };
            let _ = tcp.write_all(b"HELLO_FRAME");
            let mut drain = [0u8; 16];
            let _ = tcp.read(&mut drain);
        });

        let got_err = Arc::new(AtomicBool::new(false));
        let got_err_c = Arc::clone(&got_err);
        let case = SimpleCase::new("adv_invalid_parse", move |_, _| {
            InvalidParseDecisionSession {
                addr,
                mode,
                got_protocol_err: Arc::clone(&got_err_c),
            }
        });
        let report = run_case(&case, test_engine_cfg("adv-parse", 2), &MapEnv::new()).unwrap();
        srv.join().unwrap();

        assert!(
            got_err.load(Ordering::Relaxed),
            "mode={mode} 应立刻被判为 Protocol 错误而非死循环或静默截断"
        );
        assert_eq!(report.final_metrics.errors_total, 0);
        assert_eq!(report.final_metrics.buf_pool_in_use, 0);
    }
}

// =========================================================================
// 8. run_tcp_duplex 独立读超时测试（心跳比读超时更快，沉默服务端必须超时）
// =========================================================================

struct SilentPeerDuplexSession {
    addr: SocketAddr,
    hb_sent: Arc<std::sync::atomic::AtomicU32>,
    got_timeout: Arc<AtomicBool>,
}

impl Resettable for SilentPeerDuplexSession {
    fn reset(&mut self) {}
}

impl BotSession for SilentPeerDuplexSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let hb_sent = Arc::clone(&self.hb_sent);
        let got_timeout = Arc::clone(&self.got_timeout);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            let hb_cfg = midge::HeartbeatConfig {
                interval: Duration::from_millis(40),
                jitter: Duration::ZERO,
                metric_slot: None,
                encode: move |_st: &mut (), wb: &mut ReusableBuf| {
                    hb_sent.fetch_add(1, Ordering::Relaxed);
                    encode_frame(wb, OP_HEARTBEAT, 0, &0u64.to_be_bytes())
                },
            };
            let mut st = ();
            let res = midge::run_tcp_duplex(
                ctx,
                &conn,
                &mut st,
                Duration::from_millis(180),
                Some(hb_cfg),
                Some(Duration::from_millis(50)),
                |_st, slice| match try_decode_frame(slice)? {
                    Some((consumed, hdr)) => Ok(ParseDecision::Emit(consumed, hdr)),
                    None => Ok(ParseDecision::Incomplete),
                },
                |_st, _c, _pkt, _tcp| Ok(midge::LoopControl::Continue),
                |_st, _c, tcp| {
                    tcp.send_fast_with(|wb| {
                        encode_frame(wb, OP_ACTIVE_MOVE, 0, &1u64.to_be_bytes())
                    })?;
                    Ok(midge::LoopControl::Continue)
                },
            )
            .await;

            if matches!(res, Err(MidgeError::Timeout)) {
                got_timeout.store(true, Ordering::Relaxed);
                Ok(())
            } else {
                Err(MidgeError::protocol_static(
                    "沉默对端在独立读超时窗口后必须返回 Timeout",
                ))
            }
        })
    }
}

#[test]
fn adversarial_duplex_read_timeout_fires_despite_faster_heartbeat() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(2)));
        let mut buf = [0u8; 256];
        // 只读不回包，模拟服务端僵死但连接未断。
        while let Ok(n) = tcp.read(&mut buf) {
            if n == 0 {
                break;
            }
        }
    });

    let hb_sent = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let got_timeout = Arc::new(AtomicBool::new(false));
    let hc = Arc::clone(&hb_sent);
    let gt = Arc::clone(&got_timeout);

    let start = std::time::Instant::now();
    let case = SimpleCase::new("adv_duplex_read_to", move |_, _| SilentPeerDuplexSession {
        addr,
        hb_sent: Arc::clone(&hc),
        got_timeout: Arc::clone(&gt),
    });
    let report = run_case(&case, test_engine_cfg("adv-duplex-to", 3), &MapEnv::new()).unwrap();
    let elapsed = start.elapsed();
    srv.join().unwrap();

    assert!(
        got_timeout.load(Ordering::Relaxed),
        "心跳频率快于 read_timeout 时，沉默对端仍必须触发 read_timeout"
    );
    assert!(
        hb_sent.load(Ordering::Relaxed) >= 2,
        "超时前心跳分支应正常运转"
    );
    assert!(
        elapsed < Duration::from_millis(1200),
        "应在约 180ms 附近尽快退出，实际耗时 {elapsed:?}"
    );
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// =========================================================================
// 9. HTTP/1.1 RFC 9112 §6.3 无 CL/TE EOF 帧读完 + 连接毒化 + 慢滴总超时
// =========================================================================

struct HttpRfc9112Session {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for HttpRfc9112Session {
    fn reset(&mut self) {}
}

impl BotSession for HttpRfc9112Session {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            let mut body_buf = ReusableBuf::with_capacity(4096);
            // 阶段 A：无 Content-Length 且无 Transfer-Encoding 的 200 OK，必须读到 EOF 完整拿到 body，
            // 且后续复用同一 HttpHandle 必须立即返回 Closed（禁止误当成 keep-alive）。
            let mut client1 = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let resp = client1
                .request(
                    "GET",
                    "/eof-body",
                    None,
                    &[],
                    Duration::from_secs(2),
                    &mut body_buf,
                )
                .await?;
            if resp.status != 200 || body_buf.as_slice() != b"hello-eof-framing" {
                return Err(MidgeError::protocol_static("无 CL/TE 响应未完整读取至 EOF"));
            }
            if client1.is_reusable() {
                return Err(MidgeError::protocol_static(
                    "无 CL/TE 响应后 is_reusable() 必须为 false",
                ));
            }
            let reuse_res = client1
                .request(
                    "GET",
                    "/must-fail",
                    None,
                    &[],
                    Duration::from_secs(1),
                    &mut body_buf,
                )
                .await;
            if !matches!(reuse_res, Err(MidgeError::Closed)) {
                return Err(MidgeError::protocol_static(
                    "无 CL/TE 响应后连接未被毒化为 Closed",
                ));
            }
            drop(client1);

            // 阶段 B：慢滴响应（每 60ms 挤出 1 字节），总超时 180ms 必须准时中断。
            let mut client2 = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let trickle_res = client2
                .request(
                    "GET",
                    "/trickle",
                    None,
                    &[],
                    Duration::from_millis(180),
                    &mut body_buf,
                )
                .await;
            if !matches!(trickle_res, Err(MidgeError::Timeout)) {
                return Err(MidgeError::protocol_static(
                    "HTTP 慢滴响应未在单一总超时截止前返回 Timeout",
                ));
            }

            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_http_eof_framing_poison_and_trickle_total_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        // 连接 1：返回无 Content-Length、无 Transfer-Encoding 的 200 OK 并关闭写端。
        let Some(mut s1) = accept_bounded(&listener, Duration::from_secs(3)) else {
            return;
        };
        let mut req = [0u8; 512];
        let _ = s1.read(&mut req);
        let _ = s1.write_all(b"HTTP/1.1 200 OK\r\nX-Mode: eof\r\n\r\nhello-eof-framing");
        let _ = s1.shutdown(std::net::Shutdown::Write);
        drop(s1);

        // 连接 2：慢滴返回，每 60ms 发 1 字节，总计 600ms 以上，迫使客户端总 deadline 触发。
        let Some(mut s2) = accept_bounded(&listener, Duration::from_secs(3)) else {
            return;
        };
        let _ = s2.read(&mut req);
        let _ = s2.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n");
        for _ in 0..15 {
            if s2.write_all(b"x").is_err() {
                break;
            }
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(60));
        }
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_http_9112", move |_, _| HttpRfc9112Session {
        addr,
        passed: Arc::clone(&passed_c),
    });
    let report = run_case(&case, test_engine_cfg("adv-http-9112", 3), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// =========================================================================
// 10. 全局共享热读/写缓冲同步重入降级保护（双连接嵌套读写）
// =========================================================================

struct ReentrantSharedBufSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for ReentrantSharedBufSession {
    fn reset(&mut self) {}
}

impl BotSession for ReentrantSharedBufSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            let conn_a = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            let conn_b = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;

            // 同步重入写缓冲：在 conn_a.send_with 闭包内部再次调用 conn_b.send_with。
            conn_a.send_with(|wb_a| {
                wb_a.try_extend_from_slice(b"PING_A_1234")?;
                conn_b.send_with(|wb_b| wb_b.try_extend_from_slice(b"PING_B_5678"))?;
                Ok(())
            })?;

            // 等待服务端将两份回包都送达内核后再触发同步重入读缓冲。
            ctx.sleep_ms(50).await?;

            let mut got_a = false;
            let mut got_b = false;
            conn_a
                .recv_decide_with(Duration::from_secs(2), |slice_a| {
                    if slice_a.len() < 11 {
                        return Ok(ParseDecision::Incomplete);
                    }
                    if &slice_a[..11] != b"PING_A_1234" {
                        return Err(MidgeError::protocol_static("conn_a 回包内容错乱"));
                    }
                    got_a = true;
                    // 在 conn_a 占用 shared_read_buf 期间，同步重入读取 conn_b！
                    let drained = conn_b.try_drain_buffered(|slice_b| {
                        if slice_b.len() >= 11 && &slice_b[..11] == b"PING_B_5678" {
                            got_b = true;
                            Ok(11)
                        } else {
                            Ok(0)
                        }
                    })?;
                    if drained != 11 {
                        return Err(MidgeError::protocol_static(
                            "同步重入读取 conn_b 失败（可能误用 0 容量占位缓冲）",
                        ));
                    }
                    Ok(ParseDecision::Emit(11, ()))
                })
                .await?;

            if !got_a || !got_b {
                return Err(MidgeError::protocol_static("双连接同步重入读写未完成"));
            }
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_shared_buffer_synchronous_reentrancy_safe() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let mut handles = Vec::new();
        for _ in 0..2 {
            let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(3)) else {
                break;
            };
            handles.push(thread::spawn(move || {
                let mut buf = [0u8; 64];
                if let Ok(n) = tcp.read(&mut buf)
                    && n > 0
                {
                    let _ = tcp.write_all(&buf[..n]);
                }
                let _ = tcp.read(&mut buf);
            }));
        }
        for h in handles {
            let _ = h.join();
        }
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_reentrant_buf", move |_, _| ReentrantSharedBufSession {
        addr,
        passed: Arc::clone(&passed_c),
    });
    let report = run_case(&case, test_engine_cfg("adv-reentrant", 3), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// ============================================================================
// 11. 同一 TcpHandle 同步重入保护（P0-2）：同句柄嵌套读报错但不丢剩余字节、不泄池块
// ============================================================================

struct SameHandleReentrantSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for SameHandleReentrantSession {
    fn reset(&mut self) {}
}

impl BotSession for SameHandleReentrantSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            let mut inner_rejected = false;
            conn.recv_decide_with(Duration::from_secs(2), |slice| {
                if slice.len() < 4 {
                    return Ok(ParseDecision::Incomplete);
                }
                if &slice[..4] != b"HEAD" {
                    return Err(MidgeError::protocol_static("首帧内容不符"));
                }
                // 恶意/误用：在 conn 的拆包回调内部再次同步读取同一条 conn！
                let re_err = conn.try_drain_buffered(|_| Ok(1));
                if matches!(re_err, Err(MidgeError::Protocol(_))) {
                    inner_rejected = true;
                }
                Ok(ParseDecision::Emit(4, ()))
            })
            .await?;

            if !inner_rejected {
                return Err(MidgeError::protocol_static("同句柄同步重入未被拒绝"));
            }
            // 紧随其后的尾部字节 "TAIL" 必须完好保留，绝不被覆盖丢失。
            conn.recv_decide_with(Duration::from_secs(2), |slice| {
                if slice.len() < 4 {
                    return Ok(ParseDecision::Incomplete);
                }
                if &slice[..4] != b"TAIL" {
                    return Err(MidgeError::protocol_static(
                        "同句柄重入后尾部字节丢失或损坏",
                    ));
                }
                Ok(ParseDecision::Emit(4, ()))
            })
            .await?;
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_same_handle_reentrancy_rejected_without_dropping_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.write_all(b"HEADTAIL");
        let _ = tcp.flush();
        let mut sink = [0u8; 8];
        let _ = tcp.read(&mut sink);
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_same_handle_reentry", move |_, _| {
        SameHandleReentrantSession {
            addr,
            passed: Arc::clone(&passed_c),
        }
    });
    let report = run_case(
        &case,
        test_engine_cfg("adv-same-reentry", 3),
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// ============================================================================
// 12. 全双工纯被动连续跳包活跃续期（P1-4）：持续收到跳过广播不得误报读静默超时
// ============================================================================

struct SkippedAliveDuplexSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for SkippedAliveDuplexSession {
    fn reset(&mut self) {}
}

impl BotSession for SkippedAliveDuplexSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            let conn = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            let mut got_final = false;
            // 读静默超时仅 160ms，但服务端每 45ms 发一条被 Skip 的广播包持续 360ms，随后发业务包 'G'。
            midge::run_tcp_duplex(
                ctx,
                &conn,
                &mut got_final,
                Duration::from_millis(160),
                None::<midge::HeartbeatConfig<fn(&mut bool, &mut ReusableBuf) -> Result<()>>>,
                None,
                |_st, slice| {
                    if slice.is_empty() {
                        return Ok(ParseDecision::Incomplete);
                    }
                    match slice[0] {
                        b'S' => Ok(ParseDecision::Skip(1)),
                        b'G' => Ok(ParseDecision::Emit(1, ())),
                        _ => Err(MidgeError::protocol_static("未知帧字节")),
                    }
                },
                |got, _, (), _| {
                    *got = true;
                    Ok(midge::LoopControl::Stop)
                },
                |_, _, _| Ok(midge::LoopControl::Continue),
            )
            .await?;
            if !got_final {
                return Err(MidgeError::protocol_static("未收到最终业务包"));
            }
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_duplex_skipped_broadcasts_prevent_false_read_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        #[allow(clippy::disallowed_methods)]
        {
            let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
                return;
            };
            for _ in 0..8 {
                thread::sleep(Duration::from_millis(45));
                let _ = tcp.write_all(b"S");
                let _ = tcp.flush();
            }
            thread::sleep(Duration::from_millis(45));
            let _ = tcp.write_all(b"G");
            let _ = tcp.flush();
        }
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_duplex_skip_alive", move |_, _| {
        SkippedAliveDuplexSession {
            addr,
            passed: Arc::clone(&passed_c),
        }
    });
    let report = run_case(&case, test_engine_cfg("adv-skip-alive", 3), &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.rx_skipped_packets_total, 8);
}

// ============================================================================
// 13. HTTP 非 chunked Transfer-Encoding + 粘性 Connection: close + 请求头注入拦截
// ============================================================================

struct HttpStrictBoundarySession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for HttpStrictBoundarySession {
    fn reset(&mut self) {}
}

impl BotSession for HttpStrictBoundarySession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            let mut body = ReusableBuf::with_capacity(256);
            let mut http = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            // 1. 请求构造拦截非法 method / path / 自定义 Content-Length / Transfer-Encoding。
            assert!(
                http.request(
                    "GET /evil",
                    "/ok",
                    None,
                    b"",
                    Duration::from_secs(1),
                    &mut body
                )
                .await
                .is_err()
            );
            assert!(
                http.request(
                    "GET",
                    "/ok HTTP/1.1\r\nX: 1",
                    None,
                    b"",
                    Duration::from_secs(1),
                    &mut body
                )
                .await
                .is_err()
            );
            assert!(
                http.request_with_headers(
                    "POST",
                    "/ok",
                    &[("Content-Length", "999")],
                    b"hi",
                    Duration::from_secs(1),
                    &mut body,
                )
                .await
                .is_err()
            );
            assert!(
                http.request_with_headers(
                    "POST",
                    "/ok",
                    &[("Transfer-Encoding", "chunked")],
                    b"hi",
                    Duration::from_secs(1),
                    &mut body,
                )
                .await
                .is_err()
            );
            // 2. 服务端返回非 chunked 终态 Transfer-Encoding + Content-Length: 2 + 实际 5 字节至 EOF：
            //    客户端必须忽略 CL 读完 5 字节，且禁止复用连接。
            let meta = http
                .request(
                    "GET",
                    "/te-eof",
                    None,
                    b"",
                    Duration::from_secs(2),
                    &mut body,
                )
                .await?;
            assert_eq!(meta.status, 200);
            assert!(!meta.chunked);
            assert!(!meta.keep_alive);
            assert!(!http.is_reusable());
            assert_eq!(body.as_slice(), b"hello");
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_http_non_chunked_te_and_header_injection_rejected() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut req = [0u8; 512];
        let _ = tcp.read(&mut req);
        let resp = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: identity\r\nContent-Length: 2\r\nConnection: close\r\nConnection: keep-alive\r\n\r\nhello";
        let _ = tcp.write_all(resp);
        let _ = tcp.flush();
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_http_strict_te", move |_, _| {
        HttpStrictBoundarySession {
            addr,
            passed: Arc::clone(&passed_c),
        }
    });
    let report = run_case(
        &case,
        test_engine_cfg("adv-http-strict-te", 3),
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
}

// ============================================================================
// 14. Round-16 P1-4 / P1-5 / P1-6 回归：
//     - TCP recv_decide 在 256 KiB 预算让出窗口内保持独占读所有权（并发读取者 B 必被拒）；
//     - SkipStreaming 在 512 KiB 共享读块中丢弃两条 160 KiB 帧零 BufPool 分配；
//     - HTTP 连续 103 临时响应按 16 条单轮配额主动让出执行器。
// ============================================================================

struct R16ReadOwnerAndSkipSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for R16ReadOwnerAndSkipSession {
    fn reset(&mut self) {}
}

impl BotSession for R16ReadOwnerAndSkipSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            // 连接 1：262,144B 跳帧 + 1B 业务帧 'Z'，消耗满 256 KiB coop 预算后主动让出并恢复返回 'Z'。
            let c1 = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            ctx.sleep_ms(30).await?;
            let mut fut_a = Box::pin(c1.recv_decide_with(Duration::from_secs(2), |slice| {
                if slice[0] == b'S' {
                    if slice.len() < 256 * 1024 {
                        return Ok(ParseDecision::Incomplete);
                    }
                    Ok(ParseDecision::Skip(256 * 1024))
                } else {
                    Ok(ParseDecision::Emit(1, slice[0]))
                }
            }));
            std::future::poll_fn(|cx| {
                assert!(
                    matches!(fut_a.as_mut().poll(cx), std::task::Poll::Pending),
                    "消耗满 256 KiB Skip 预算后必须主动让出返回 Pending"
                );
                std::task::Poll::Ready(())
            })
            .await;
            let got = fut_a.await?;
            assert_eq!(got, b'Z');
            drop(c1);

            // 连接 2：512 KiB 连接缓冲下共享块一次读入两条 160 KiB SkipStreaming 帧 + 1B 'K'，
            // 丢弃完两条大帧期间绝不从 BufPool 分配 512 KiB 大块。
            let c2 = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            ctx.sleep_ms(30).await?;
            let mut skip_seen = 0usize;
            let got2 = c2
                .recv_decide_with(Duration::from_secs(2), |slice| {
                    if slice[0] == b'D' {
                        if slice.len() < 4 {
                            return Ok(ParseDecision::Incomplete);
                        }
                        skip_seen += 1;
                        Ok(ParseDecision::SkipStreaming {
                            header_bytes: 4,
                            remaining_body_bytes: 160 * 1024 - 4,
                        })
                    } else {
                        Ok(ParseDecision::Emit(1, slice[0]))
                    }
                })
                .await?;
            assert_eq!(skip_seen, 2);
            assert_eq!(got2, b'K');
            drop(c2);

            // 连接 3：连续 140 条 103 Early Hints + 204 No Content：
            // 首 poll 发请求，等待服务端全部抵达内核后，按统一 64 ops/poll coop 配额连续让出两次再完成。
            let mut http = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let mut body = ReusableBuf::with_capacity(256);
            let mut req_fut = Box::pin(http.request(
                "GET",
                "/many-103",
                None,
                b"",
                Duration::from_secs(2),
                &mut body,
            ));
            let sent_pending = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
            })
            .await;
            assert!(sent_pending);
            ctx.sleep_ms(30).await?;
            let yield_first = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
            })
            .await;
            assert!(
                yield_first,
                "140 条 103 已全部就绪时，消费满 64 ops coop 预算后必须主动让出返回 Pending"
            );
            let yield_second = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
            })
            .await;
            assert!(
                yield_second,
                "140 条 103 继续消费满第二轮 coop 预算后必须再次主动让出返回 Pending"
            );
            let meta = req_fut.await?;
            assert_eq!(meta.status, 204);
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_r16_tcp_yield_ownership_skip_zero_pool_and_http_1xx_yield() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        // 连接 1：256 KiB 'S' + 'Z'
        let Some(mut s1) = accept_bounded(&listener, Duration::from_secs(3)) else {
            return;
        };
        let mut frame = vec![b'S'; 256 * 1024];
        frame.push(b'Z');
        let _ = s1.write_all(&frame);
        let _ = s1.flush();
        let mut sink = [0u8; 16];
        let _ = s1.read(&mut sink);

        // 连接 2：两条 160 KiB 'D' 帧 + 'K'
        let Some(mut s2) = accept_bounded(&listener, Duration::from_secs(3)) else {
            return;
        };
        let mut f2 = vec![b'D'; 160 * 1024];
        f2.extend(std::iter::repeat_n(b'D', 160 * 1024));
        f2.push(b'K');
        let _ = s2.write_all(&f2);
        let _ = s2.flush();
        let _ = s2.read(&mut sink);

        // 连接 3：140 条 103 Early Hints + 204 No Content
        let Some(mut s3) = accept_bounded(&listener, Duration::from_secs(3)) else {
            return;
        };
        let mut req = [0u8; 512];
        let _ = s3.read(&mut req);
        let mut resp = Vec::new();
        for _ in 0..140 {
            resp.extend_from_slice(b"HTTP/1.1 103 Early Hints\r\nLink: </x>; rel=preload\r\n\r\n");
        }
        resp.extend_from_slice(b"HTTP/1.1 204 No Content\r\n\r\n");
        let _ = s3.write_all(&resp);
        let _ = s3.flush();
    });

    let passed = Arc::new(AtomicBool::new(false));
    let passed_c = Arc::clone(&passed);
    let case = SimpleCase::new("adv_r16", move |_, _| R16ReadOwnerAndSkipSession {
        addr,
        passed: Arc::clone(&passed_c),
    });
    let mut cfg = test_engine_cfg("adv-r16", 4);
    cfg.conn_buf_cap = 512 * 1024;
    let report = run_case(&case, cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();

    assert!(passed.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
}

// ============================================================================
// 15. Round-17 P1-3 & P1-8 回归：
//     - 512 KiB 连接缓冲连续跳过 3×160 KiB SkipStreaming 帧 + 'K'，全程 0 BufPool 分配（pooled==0 && in_use==0）；
//     - HTTP 150×1B chunked 响应按 64 块单轮配额主动让出（避免数万个 1B chunk 独占单核）。
// ============================================================================

struct R17ZeroPoolSkipSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for R17ZeroPoolSkipSession {
    fn reset(&mut self) {}
}

impl BotSession for R17ZeroPoolSkipSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            // 3×160 KiB SkipStreaming 帧 + 'K'，单次新鲜拉取上限 256 KiB 确保全程零 BufPool 借用。
            let c1 = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
            ctx.sleep_ms(30).await?;
            let mut skipped = 0usize;
            let got = c1
                .recv_decide_with(Duration::from_secs(2), |slice| {
                    if slice[0] == b'D' {
                        if slice.len() < 4 {
                            return Ok(ParseDecision::Incomplete);
                        }
                        skipped += 1;
                        Ok(ParseDecision::SkipStreaming {
                            header_bytes: 4,
                            remaining_body_bytes: 160 * 1024 - 4,
                        })
                    } else {
                        Ok(ParseDecision::Emit(1, slice[0]))
                    }
                })
                .await?;
            assert_eq!(skipped, 3);
            assert_eq!(got, b'K');
            drop(c1);
            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

struct R17HttpChunkedYieldSession {
    addr: SocketAddr,
    passed: Arc<AtomicBool>,
}

impl Resettable for R17HttpChunkedYieldSession {
    fn reset(&mut self) {}
}

impl BotSession for R17HttpChunkedYieldSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
        let addr = self.addr;
        let passed = Arc::clone(&self.passed);
        Box::pin(async move {
            // 150 个 1 字节 chunk 的 HTTP 响应，全部抵达内核后按 64 块单轮配额连续让出两次再完成。
            let mut http = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let mut body = ReusableBuf::with_capacity(512);
            let mut req_fut = Box::pin(http.request(
                "GET",
                "/many-chunks",
                None,
                b"",
                Duration::from_secs(2),
                &mut body,
            ));
            assert!(
                std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
                })
                .await
            );
            ctx.sleep_ms(30).await?;
            assert!(
                std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
                })
                .await,
                "150 个 1B chunk 在第 64 块处必须主动让出"
            );
            assert!(
                std::future::poll_fn(|cx| {
                    std::task::Poll::Ready(req_fut.as_mut().poll(cx).is_pending())
                })
                .await,
                "150 个 1B chunk 在第 128 块处必须再次主动让出"
            );
            let meta = req_fut.await?;
            assert_eq!(meta.status, 200);
            assert!(meta.chunked);
            assert_eq!(body.len(), 150);
            assert!(body.as_slice().iter().all(|&b| b == b'x'));
            drop(http);

            // Round-18 P1-1：服务端同段粘连两条重复 HTTP/1.1 响应，第一请求结束后必须关闭 Keep-Alive，
            // 第二请求必须被拒（Closed），绝不得把滞留的重复响应错当第二次请求的应答。
            let mut http_dup = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let mut body_dup = ReusableBuf::with_capacity(64);
            let meta1 = http_dup
                .request(
                    "GET",
                    "/dup1",
                    None,
                    b"",
                    Duration::from_secs(2),
                    &mut body_dup,
                )
                .await?;
            assert_eq!(meta1.status, 200);
            assert_eq!(body_dup.as_slice(), b"ok");
            assert!(
                !meta1.keep_alive,
                "同段粘连多余响应字节后必须禁用 Keep-Alive（RFC 9112 §6.3）"
            );
            let err2 = http_dup
                .request(
                    "GET",
                    "/dup2",
                    None,
                    b"",
                    Duration::from_secs(2),
                    &mut body_dup,
                )
                .await
                .expect_err("存在多余响应字节后复用连接必须返回 Closed");
            assert!(matches!(err2, MidgeError::Closed), "意外错误: {err2:?}");
            drop(http_dup);

            // 首响恰好占满默认 8192 字节读边界（用户态 read_buf 为空）且第二条重复响应滞留内核套接字时，
            // 响应结束保持零 syscall 快路径，下次复用前由 FLAG_READABLE + MSG_PEEK 拦截并返回 Closed（绝不发出第二次请求）。
            let mut http_8k = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let mut body_8k = ReusableBuf::with_capacity(8192);
            let meta_8k = http_8k
                .request(
                    "GET",
                    "/exact-8k",
                    None,
                    b"",
                    Duration::from_secs(2),
                    &mut body_8k,
                )
                .await?;
            assert_eq!(meta_8k.status, 200);
            assert!(matches!(
                http_8k
                    .request(
                        "GET",
                        "/exact-8k-2",
                        None,
                        b"",
                        Duration::from_secs(2),
                        &mut body_8k,
                    )
                    .await,
                Err(MidgeError::Closed)
            ));
            drop(http_8k);

            // Round-19 P1-6：明文 HTTP POST 带 Duration::ZERO 必须在提交任何字节前返回 Timeout（对端读 0 字节）。
            let mut http_zero = ctx.connect_http(addr, Duration::from_secs(2)).await?;
            let mut body_zero = ReusableBuf::with_capacity(64);
            let err_zero = http_zero
                .request(
                    "POST",
                    "/zero-timeout",
                    None,
                    b"must-not-be-sent",
                    Duration::ZERO,
                    &mut body_zero,
                )
                .await
                .expect_err("明文 HTTP POST 0 超时必须返回 Timeout");
            assert!(
                matches!(err_zero, MidgeError::Timeout),
                "意外错误: {err_zero:?}"
            );
            drop(http_zero);

            passed.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn adversarial_r17_three_160k_skip_zero_pool_and_http_chunked_yield() {
    // 阶段 1：独立引擎实例验证 512 KiB conn_buf_cap 下 3×160 KiB SkipStreaming 全程 0 BufPool 借用/分配。
    let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr1 = l1.local_addr().unwrap();
    let srv1 = thread::spawn(move || {
        let Some(mut s1) = accept_bounded(&l1, Duration::from_secs(5)) else {
            return;
        };
        let mut f = vec![b'D'; 3 * 160 * 1024];
        f.push(b'K');
        let _ = s1.write_all(&f);
        let _ = s1.flush();
        let mut sink = [0u8; 16];
        let _ = s1.read(&mut sink);
    });

    let passed1 = Arc::new(AtomicBool::new(false));
    let passed1_c = Arc::clone(&passed1);
    let case1 = SimpleCase::new("adv_r17_skip", move |_, _| R17ZeroPoolSkipSession {
        addr: addr1,
        passed: Arc::clone(&passed1_c),
    });
    let mut cfg1 = test_engine_cfg("adv-r17-skip", 4);
    cfg1.conn_buf_cap = 512 * 1024;
    let report1 = run_case(&case1, cfg1, &MapEnv::new()).unwrap();
    srv1.join().unwrap();

    assert!(passed1.load(Ordering::Relaxed));
    assert_eq!(report1.final_metrics.errors_total, 0);
    assert_eq!(report1.final_metrics.buf_pool_in_use, 0);
    assert_eq!(
        report1.final_metrics.buf_pool_pooled, 0,
        "3×160 KiB SkipStreaming 全程不应借用或分配任何 BufPool 大块"
    );

    // 阶段 1b（Round-18 P1-3 回归）：首读恰好返回 160 KiB（剩余预算 96 KiB），紧接着同轮第二读就绪 320 KiB，
    // 第二次新鲜拉取必须受剩余预算 96 KiB 约束，全程零 BufPool 分配。
    let l1b = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr1b = l1b.local_addr().unwrap();
    let trigger_part2 = Arc::new(AtomicBool::new(false));
    let part2_written = Arc::new(AtomicBool::new(false));
    let trigger_srv = Arc::clone(&trigger_part2);
    let written_srv = Arc::clone(&part2_written);
    let srv1b = thread::spawn(move || {
        let _ = l1b.set_nonblocking(true);
        let accept_start = std::time::Instant::now();
        let mut s = loop {
            match l1b.accept() {
                Ok((stream, _)) => break stream,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if accept_start.elapsed() >= Duration::from_secs(2) {
                        return;
                    }
                    std::thread::yield_now();
                }
                Err(_) => return,
            }
        };
        let _ = s.set_nonblocking(false);
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
        let _ = s.set_nodelay(true);
        let f1 = vec![b'D'; 160 * 1024];
        let _ = s.write_all(&f1);
        let _ = s.flush();
        let trigger_start = std::time::Instant::now();
        while !trigger_srv.load(Ordering::Acquire) {
            if trigger_start.elapsed() >= Duration::from_secs(2) {
                return;
            }
            std::thread::yield_now();
        }
        // 非阻塞先尽可能灌入内核缓冲后立即释放 written_srv（杜绝小 SO_SNDBUF 主机上客户端自旋与服务端阻塞写的环路死锁），
        // 随后切回阻塞写补齐剩余尾部字节。
        let mut rest = vec![b'D'; 2 * 160 * 1024];
        rest.push(b'K');
        let _ = s.set_nonblocking(true);
        let mut sent = 0usize;
        while sent < rest.len() {
            match s.write(&rest[sent..]) {
                Ok(0) => break,
                Ok(n) => sent += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        written_srv.store(true, Ordering::Release);
        let _ = s.set_nonblocking(false);
        if sent < rest.len() {
            let _ = s.write_all(&rest[sent..]);
            let _ = s.flush();
        }
        let mut sink = [0u8; 16];
        let _ = s.read(&mut sink);
    });

    struct R18SplitSkipSession {
        addr: SocketAddr,
        trigger: Arc<AtomicBool>,
        written: Arc<AtomicBool>,
        passed: Arc<AtomicBool>,
    }
    impl Resettable for R18SplitSkipSession {
        fn reset(&mut self) {}
    }
    impl BotSession for R18SplitSkipSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            let addr = self.addr;
            let trigger = Arc::clone(&self.trigger);
            let written = Arc::clone(&self.written);
            let passed = Arc::clone(&self.passed);
            Box::pin(async move {
                let c = ctx.connect_tcp(addr, Duration::from_secs(2)).await?;
                ctx.sleep_ms(20).await?;
                let mut skipped = 0usize;
                let got = c
                    .recv_decide_with(Duration::from_secs(2), |slice| {
                        if slice[0] == b'D' {
                            if slice.len() < 4 {
                                return Ok(ParseDecision::Incomplete);
                            }
                            skipped += 1;
                            if skipped == 1 {
                                // 在首帧 160 KiB 即将消费完且同轮尚剩 96 KiB 预算时，让对端非阻塞灌入后续帧（有界 50ms 护栏绝不挂死），
                                // 验证同轮第二读被精确限制在 96 KiB 内而不溢出至 512 KiB BufPool 块。
                                trigger.store(true, Ordering::Release);
                                let wait_start = std::time::Instant::now();
                                while !written.load(Ordering::Acquire)
                                    && wait_start.elapsed() < Duration::from_millis(50)
                                {
                                    std::hint::spin_loop();
                                }
                            }
                            Ok(ParseDecision::SkipStreaming {
                                header_bytes: 4,
                                remaining_body_bytes: 160 * 1024 - 4,
                            })
                        } else {
                            Ok(ParseDecision::Emit(1, slice[0]))
                        }
                    })
                    .await?;
                assert_eq!(skipped, 3);
                assert_eq!(got, b'K');
                drop(c);
                passed.store(true, Ordering::Relaxed);
                Ok(())
            })
        }
    }
    let passed1b = Arc::new(AtomicBool::new(false));
    let passed1b_c = Arc::clone(&passed1b);
    let trig_c = Arc::clone(&trigger_part2);
    let writ_c = Arc::clone(&part2_written);
    let case1b = SimpleCase::new("adv_r18_split_skip", move |_, _| R18SplitSkipSession {
        addr: addr1b,
        trigger: Arc::clone(&trig_c),
        written: Arc::clone(&writ_c),
        passed: Arc::clone(&passed1b_c),
    });
    let mut cfg1b = test_engine_cfg("adv-r18-split-skip", 4);
    cfg1b.conn_buf_cap = 512 * 1024;
    let report1b = run_case(&case1b, cfg1b, &MapEnv::new()).unwrap();
    srv1b.join().unwrap();

    assert!(passed1b.load(Ordering::Relaxed));
    assert_eq!(report1b.final_metrics.errors_total, 0);
    assert_eq!(report1b.final_metrics.buf_pool_in_use, 0);
    assert_eq!(
        report1b.final_metrics.buf_pool_pooled, 0,
        "分段 160 KiB + 320 KiB SkipStreaming 全程不应分配任何 BufPool 块"
    );

    // 阶段 2：独立验证 HTTP 150×1B chunked 响应单轮 64 块配额让出与完整重组，以及重复粘连响应禁止复用（RFC 9112 §6.3）。
    let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = l2.local_addr().unwrap();
    let srv2 = thread::spawn(move || {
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
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if start.elapsed() >= Duration::from_secs(3) {
                            return None;
                        }
                        std::thread::yield_now();
                    }
                    Err(_) => return None,
                }
            }
        };
        let Some(mut s2) = accept_bounded(&l2) else {
            return;
        };
        let mut req = [0u8; 512];
        let _ = s2.read(&mut req);
        let mut resp = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for _ in 0..150 {
            resp.extend_from_slice(b"1\r\nx\r\n");
        }
        resp.extend_from_slice(b"0\r\n\r\n");
        let _ = s2.write_all(&resp);
        let _ = s2.flush();

        // 连接 2：同段发送两条重复 HTTP/1.1 200 响应，验证 HttpHandle 识别多余字节并禁止复用。
        let Some(mut s3) = accept_bounded(&l2) else {
            return;
        };
        let mut req2 = [0u8; 512];
        let _ = s3.read(&mut req2);
        let dup = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nokHTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nstale";
        let _ = s3.write_all(dup);
        let _ = s3.flush();
        let mut sink = [0u8; 16];
        let _ = s3.read(&mut sink);

        // 连接 3（Round-19 P1-1）：首响精确 8192 字节，后紧跟第二条完整响应滞留内核套接字。
        let Some(mut s4) = accept_bounded(&l2) else {
            return;
        };
        let mut req3 = [0u8; 512];
        let _ = s4.read(&mut req3);
        let hdr = b"HTTP/1.1 200 OK\r\nContent-Length: 8151\r\n\r\n";
        assert_eq!(hdr.len() + 8151, 8192);
        let mut exact_8k_plus_dup = Vec::with_capacity(8192 + 64);
        exact_8k_plus_dup.extend_from_slice(hdr);
        exact_8k_plus_dup.resize(8192, b'B');
        exact_8k_plus_dup.extend_from_slice(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nstale");
        let _ = s4.write_all(&exact_8k_plus_dup);
        let _ = s4.flush();
        let _ = s4.read(&mut sink);

        // 连接 4（Round-19 P1-6）：明文 HTTP POST 带 Duration::ZERO 绝不能向服务端提交任何字节（必须读到 0 字节 EOF）。
        let Some(mut s5) = accept_bounded(&l2) else {
            return;
        };
        let mut zero_buf = [0u8; 64];
        let got_zero = s5.read(&mut zero_buf).unwrap();
        assert_eq!(got_zero, 0, "0 超时明文 HTTP POST 绝不得向对端发送任何字节");
    });

    let passed2 = Arc::new(AtomicBool::new(false));
    let passed2_c = Arc::clone(&passed2);
    let case2 = SimpleCase::new("adv_r17_http", move |_, _| R17HttpChunkedYieldSession {
        addr: addr2,
        passed: Arc::clone(&passed2_c),
    });
    let report2 = run_case(&case2, test_engine_cfg("adv-r17-http", 4), &MapEnv::new()).unwrap();
    srv2.join().unwrap();

    assert!(passed2.load(Ordering::Relaxed));
    assert_eq!(report2.final_metrics.errors_total, 0);
    assert_eq!(report2.final_metrics.buf_pool_in_use, 0);
}
