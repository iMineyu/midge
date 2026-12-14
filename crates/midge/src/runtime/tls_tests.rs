use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;

use rustls::pki_types::PrivateKeyDer;

use crate::data::Resettable;
use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
use crate::log::LogLevel;
use crate::metrics::MetricRegistry;
use crate::runner::{BotCase, BotSession, CaseFactory, EngineConfig, run_case};
use crate::runtime::ctx::BotCtx;

fn accept_bounded(listener: &TcpListener, timeout: Duration) -> Option<std::net::TcpStream> {
    let _ = listener.set_nonblocking(true);
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((s, _)) => {
                let _ = s.set_nonblocking(false);
                let _ = s.set_read_timeout(Some(timeout));
                let _ = s.set_write_timeout(Some(timeout));
                return Some(s);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    return None;
                }
                #[allow(clippy::disallowed_methods)]
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return None,
        }
    }
}

pub(crate) fn make_test_server_cfg() -> Arc<rustls::ServerConfig> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("生成测试自签证书失败");
    let cert_der = cert.cert.der().clone();
    let key_der = PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());

    let provider = Arc::new(ring_provider());
    Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .expect("构造测试 TLS 服务端配置失败"),
    )
}

struct TlsEchoTestCase {
    addr: std::net::SocketAddr,
    tls_cfg: TlsConfig,
    large_write_test: bool,
}

impl BotCase for TlsEchoTestCase {
    fn name(&self) -> &'static str {
        "tls_unit"
    }
    fn description(&self) -> &'static str {
        "内部 TLS 握手、大包写背压与 HTTPS Keep-Alive 单元测试用例"
    }
    fn env_schema(&self) -> EnvSchema {
        EnvSchema::for_case(self.name())
    }
    fn build_factory(
        &self,
        _env: &ValidatedEnv,
        _metrics: &MetricRegistry,
    ) -> Result<Box<dyn CaseFactory>> {
        Ok(Box::new(TlsEchoTestFactory {
            addr: self.addr,
            tls_cfg: self.tls_cfg.clone(),
            large_write_test: self.large_write_test,
        }))
    }
}

struct TlsEchoTestFactory {
    addr: std::net::SocketAddr,
    tls_cfg: TlsConfig,
    large_write_test: bool,
}

impl CaseFactory for TlsEchoTestFactory {
    fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
        Box::new(TlsEchoTestSession {
            addr: self.addr,
            tls_cfg: self.tls_cfg.clone(),
            large_write_test: self.large_write_test,
            resp_buf: ReusableBuf::with_capacity(2048),
        })
    }
}

struct TlsEchoTestSession {
    addr: std::net::SocketAddr,
    tls_cfg: TlsConfig,
    large_write_test: bool,
    resp_buf: ReusableBuf,
}

impl Resettable for TlsEchoTestSession {
    fn reset(&mut self) {
        self.resp_buf.clear();
    }
}

impl BotSession for TlsEchoTestSession {
    fn run<'a>(
        &'a mut self,
        ctx: &'a mut BotCtx,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
        Box::pin(async move {
            if self.large_write_test {
                let tls = ctx
                    .connect_tls(
                        self.addr,
                        "localhost",
                        &self.tls_cfg,
                        Duration::from_secs(3),
                    )
                    .await?;
                let big_payload = vec![0x5Au8; 100 * 1024];
                tls.send_all_bytes(&big_payload, Duration::from_secs(3))
                    .await?;
                let ack = tls
                    .recv_parse_with(Duration::from_secs(3), |s| {
                        if s.len() < 4 {
                            Ok(None)
                        } else {
                            let v = u32::from_be_bytes([s[0], s[1], s[2], s[3]]);
                            Ok(Some((4, v)))
                        }
                    })
                    .await?;
                assert_eq!(ack, big_payload.len() as u32);
                ctx.metrics().record_tx_packet(None);
                ctx.metrics().record_rx_packet(None);
                return Ok(());
            }

            let mut https = ctx
                .connect_https(
                    self.addr,
                    "localhost",
                    &self.tls_cfg,
                    Duration::from_secs(3),
                )
                .await?;
            let meta = https
                .request(
                    "GET",
                    "/chunked",
                    None,
                    &[],
                    Duration::from_secs(3),
                    &mut self.resp_buf,
                )
                .await?;
            assert_eq!(meta.status, 200);
            assert_eq!(self.resp_buf.as_slice(), b"hello-tls-chunked!");
            ctx.metrics().record_tx_packet(None);
            ctx.metrics().record_rx_packet(None);
            Ok(())
        })
    }
}

#[test]
fn tls_handshake_and_https_chunked_roundtrip() {
    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定 TLS 测试端口失败");
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        for _ in 0..4 {
            let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
                break;
            };
            let mut conn = rustls::ServerConnection::new(Arc::clone(&server_cfg)).unwrap();
            let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
            let mut req = [0u8; 512];
            let _ = stream.read(&mut req);
            let resp = concat!(
                "HTTP/1.1 200 OK\r\n",
                "Transfer-Encoding: chunked\r\n",
                "Connection: keep-alive\r\n\r\n",
                "a\r\nhello-tls-\r\n",
                "8\r\nchunked!\r\n",
                "0\r\n\r\n"
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    let case = TlsEchoTestCase {
        addr,
        tls_cfg: TlsConfig::insecure_skip_verify(),
        large_write_test: false,
    };
    let cfg = EngineConfig {
        run_id: "test-tls-1".to_string(),
        bots: 4,
        spawn_rate: 100.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&case, cfg, &MapEnv::new()).expect("HTTPS chunked 测试失败");
    let _ = srv.join();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.tx_packets_total, 4);
    assert_eq!(report.final_metrics.rx_packets_total, 4);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
}

#[test]
fn tls_large_write_exceeding_conn_buf_cap_succeeds_without_write_zero() {
    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定 TLS 测试端口失败");
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut conn = rustls::ServerConnection::new(Arc::clone(&server_cfg)).unwrap();
        let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
        let mut total = 0usize;
        let mut buf = [0u8; 4096];
        while total < 100 * 1024 {
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            assert!(buf[..n].iter().all(|&b| b == 0x5A));
            total += n;
        }
        let _ = stream.write_all(&(total as u32).to_be_bytes());
        let _ = stream.flush();
    });

    let case = TlsEchoTestCase {
        addr,
        tls_cfg: TlsConfig::insecure_skip_verify(),
        large_write_test: true,
    };
    let cfg = EngineConfig {
        run_id: "test-tls-large".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        conn_buf_cap: 8 * 1024,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&case, cfg, &MapEnv::new()).expect("TLS 大包背压测试失败");
    let _ = srv.join();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.tx_packets_total, 1);
    assert_eq!(report.final_metrics.rx_packets_total, 1);
}

#[test]
fn tls_14k_single_record_exceeding_8k_plain_cap_with_skip_streaming_never_deadlocks() {
    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").expect("绑定 TLS 端口失败");
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut conn = rustls::ServerConnection::new(Arc::clone(&server_cfg)).unwrap();
        let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
        let mut req = [0u8; 4];
        stream.read_exact(&mut req).unwrap();

        let mut batch = Vec::with_capacity(14 * 1024 + 12);
        batch.push(0xFF);
        batch.extend_from_slice(&(10_240u32).to_be_bytes());
        batch.resize(batch.len() + 10_240, 0xCC);
        batch.push(0x01);
        batch.extend_from_slice(&(4_000u32).to_be_bytes());
        batch.resize(batch.len() + 4_000, 0x77);

        stream.write_all(&batch).unwrap();
        stream.flush().unwrap();
        #[allow(clippy::disallowed_methods)]
        thread::sleep(Duration::from_millis(300));
        stream.conn.send_close_notify();
        let _ = stream.flush();
    });

    struct TlsSkipCase {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
    }
    struct TlsSkipFactory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
    }
    struct TlsSkipSession {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
    }
    impl Resettable for TlsSkipSession {
        fn reset(&mut self) {}
    }
    impl BotSession for TlsSkipSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let addr = self.addr;
            let cfg = self.tls_cfg.clone();
            Box::pin(async move {
                let tls = ctx
                    .connect_tls(addr, "localhost", &cfg, Duration::from_secs(3))
                    .await?;
                tls.send_all_bytes(b"PING", Duration::from_secs(3)).await?;
                let target_len = tls
                    .recv_decide_with(Duration::from_millis(200), |slice| {
                        if slice.len() < 5 {
                            return Ok(ParseDecision::Incomplete);
                        }
                        let kind = slice[0];
                        let body_len =
                            u32::from_be_bytes([slice[1], slice[2], slice[3], slice[4]]) as usize;
                        if kind == 0xFF {
                            return Ok(ParseDecision::SkipStreaming {
                                header_bytes: 5,
                                remaining_body_bytes: body_len,
                            });
                        }
                        if slice.len() < 5 + body_len {
                            return Ok(ParseDecision::Incomplete);
                        }
                        assert!(slice[5..5 + body_len].iter().all(|&b| b == 0x77));
                        Ok(ParseDecision::Emit(5 + body_len, body_len))
                    })
                    .await?;
                assert_eq!(target_len, 4_000);
                ctx.metrics().record_rx_packet(None);
                tls.shutdown(Duration::from_secs(1)).await?;
                Ok(())
            })
        }
    }
    impl CaseFactory for TlsSkipFactory {
        fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
            Box::new(TlsSkipSession {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
            })
        }
    }
    impl BotCase for TlsSkipCase {
        fn name(&self) -> &'static str {
            "tls_skip_16k"
        }
        fn description(&self) -> &'static str {
            "TLS 超 plain_cap 单记录流式跳包防死锁回归测试"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(TlsSkipFactory {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
            }))
        }
    }

    let cfg = EngineConfig {
        run_id: "test-tls-16k-skip".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        conn_buf_cap: 8 * 1024,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &TlsSkipCase {
            addr,
            tls_cfg: TlsConfig::insecure_skip_verify(),
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    let _ = srv.join();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.rx_packets_total, 1);
    assert_eq!(report.final_metrics.rx_skipped_packets_total, 1);
}

#[test]
fn tls_handshake_peer_fin_returns_unexpected_eof_immediately() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let Some(mut stream) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut client_hello = [0u8; 1024];
        let _ = io::Read::read(&mut stream, &mut client_hello);
        let _ = stream.shutdown(std::net::Shutdown::Write);
        let mut drain = [0u8; 64];
        let _ = io::Read::read(&mut stream, &mut drain);
    });

    let got_eof = Arc::new(AtomicBool::new(false));
    let got_eof_c = Arc::clone(&got_eof);

    struct FinCase {
        addr: std::net::SocketAddr,
        got_eof: Arc<AtomicBool>,
    }
    struct FinFactory {
        addr: std::net::SocketAddr,
        got_eof: Arc<AtomicBool>,
    }
    struct FinSession {
        addr: std::net::SocketAddr,
        got_eof: Arc<AtomicBool>,
    }
    impl Resettable for FinSession {
        fn reset(&mut self) {}
    }
    impl BotSession for FinSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let addr = self.addr;
            let got_eof = Arc::clone(&self.got_eof);
            Box::pin(async move {
                let tls_cfg = TlsConfig::insecure_skip_verify();
                let res = ctx
                    .connect_tls(addr, "localhost", &tls_cfg, Duration::from_secs(3))
                    .await;
                if let Err(MidgeError::Io(ref e)) = res
                    && e.kind() == io::ErrorKind::UnexpectedEof
                {
                    got_eof.store(true, Ordering::Relaxed);
                    return Ok(());
                }
                Err(MidgeError::protocol(format!(
                    "期望 TLS 握手遇 FIN 立即返回 UnexpectedEof，实得: {:?}",
                    res.err()
                )))
            })
        }
    }
    impl CaseFactory for FinFactory {
        fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
            Box::new(FinSession {
                addr: self.addr,
                got_eof: Arc::clone(&self.got_eof),
            })
        }
    }
    impl BotCase for FinCase {
        fn name(&self) -> &'static str {
            "tls_fin_handshake"
        }
        fn description(&self) -> &'static str {
            "TLS 握手期间收到 TCP FIN 立即返回 UnexpectedEof 回归测试"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(FinFactory {
                addr: self.addr,
                got_eof: Arc::clone(&self.got_eof),
            }))
        }
    }

    let cfg = EngineConfig {
        run_id: "test-tls-fin".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &FinCase {
            addr,
            got_eof: got_eof_c,
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    let _ = srv.join();
    assert!(got_eof.load(Ordering::Relaxed));
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(report.elapsed_ms < 1_000);
}

#[test]
fn tls_shutdown_closes_write_permanently_and_cancel_normal_send_never_poisons() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let release = Arc::new(AtomicBool::new(false));
    let release_srv = Arc::clone(&release);
    let expected = Arc::new(AtomicUsize::new(0));
    let expected_srv = Arc::clone(&expected);

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(4)));
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        while server.is_handshaking() {
            let _ = server.complete_io(&mut tcp).unwrap();
        }
        let wait = std::time::Instant::now();
        while !release_srv.load(Ordering::Acquire) {
            assert!(wait.elapsed() < Duration::from_secs(3));
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(2));
        }
        let want = expected_srv.load(Ordering::Acquire);
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let mut got = 0usize;
        let mut buf = [0u8; 16 * 1024];
        while got < want {
            let n = stream
                .read(&mut buf)
                .unwrap_or_else(|e| panic!("srv read err={e:?} got={got} want={want}"));
            assert!(n > 0, "srv got EOF early: got={got} want={want}");
            got += n;
        }
        // 读完客户端全部数据后再回写 "OK"，避免客户端在未消费 TLS 1.3 NewSessionTicket 时过早 close(fd) 触发 macOS RST。
        stream.write_all(b"OK").unwrap();
        stream.flush().unwrap();
        let _ = stream.read(&mut buf);
    });

    struct R3R8Case {
        addr: std::net::SocketAddr,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    struct R3R8Factory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    struct R3R8Session {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    impl Resettable for R3R8Session {
        fn reset(&mut self) {}
    }
    impl BotSession for R3R8Session {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let tls = ctx
                    .connect_tls(self.addr, "localhost", &self.tls_cfg, t)
                    .await?;

                // 1. 填满内核缓冲进入真实 TCP 背压（每次迭代重置 coop 预算以填满 loopback 套接字缓冲）。
                let mut total = 0usize;
                let fill = vec![0x41u8; 4096];
                for _ in 0..4096 {
                    coop::reset_for_poll();
                    total += tls.send_bytes(&fill)?;
                    if tls.tcp.has_pending_write() {
                        break;
                    }
                }
                assert!(tls.tcp.has_pending_write());

                // 2. R3：常规大小（<= pending_plain_cap）的 send_all_bytes 遇背压被取消，绝不毒化连接！
                let cancel_msg = vec![0x42u8; 32 * 1024];
                {
                    let mut fut = Box::pin(tls.send_all_bytes(&cancel_msg, t));
                    let mut cx = Context::from_waker(Waker::noop());
                    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
                }
                total += cancel_msg.len();
                assert!(
                    !tls.inner.borrow().write_poisoned,
                    "常规写取消绝不能毒化连接"
                );
                assert!(tls.has_pending_plain());

                // 3. R8：持续背压撑满 pending_plain 时，同步 send_bytes 必须返回 Backpressure 而非 BufOverflow。
                let chunk_20k = vec![0x43u8; 20 * 1024];
                let mut saw_backpressure = false;
                for _ in 0..16 {
                    match tls.send_bytes(&chunk_20k) {
                        Ok(n) => total += n,
                        Err(MidgeError::Backpressure) => {
                            saw_backpressure = true;
                            break;
                        }
                        Err(other) => panic!("期望 Backpressure，实得: {other:?}"),
                    }
                }
                assert!(
                    saw_backpressure,
                    "慢服务端背压必须返回 MidgeError::Backpressure"
                );

                // 4. 放行服务端读取，flush_all 刷空后验证 R8b：大容量 pending_plain 自动释放回 None！
                self.expected.store(total, Ordering::Release);
                self.release.store(true, Ordering::Release);
                tls.flush_all(t).await?;
                assert!(
                    tls.inner.borrow().pending_plain.is_none(),
                    "R8b: >16 KiB pending_plain 排空后必须自动释放回 None"
                );

                // 5. shutdown 永久半关闭写端，重复 shutdown 返回 Ok；同时读端仍可接收服务端 "OK" 确认。
                tls.shutdown(t).await?;
                assert!(matches!(tls.send_bytes(b"after"), Err(MidgeError::Closed)));
                assert!(matches!(
                    tls.send_all_bytes(b"after", t).await,
                    Err(MidgeError::Closed)
                ));
                tls.shutdown(t).await?;
                let ok = tls
                    .recv_decide_with(t, |s| {
                        if s.len() >= 2 {
                            Ok(ParseDecision::Emit(2, [s[0], s[1]]))
                        } else {
                            Ok(ParseDecision::Incomplete)
                        }
                    })
                    .await?;
                assert_eq!(ok, *b"OK");
                Ok(())
            })
        }
    }
    impl CaseFactory for R3R8Factory {
        fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
            Box::new(R3R8Session {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
                release: Arc::clone(&self.release),
                expected: Arc::clone(&self.expected),
            })
        }
    }
    impl BotCase for R3R8Case {
        fn name(&self) -> &'static str {
            "tls_r3_r8_r8b_shutdown"
        }
        fn description(&self) -> &'static str {
            "验证 R3 取消不毒化、R8 Backpressure、R8b 大缓冲释放与 shutdown 永久半关闭"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(R3R8Factory {
                addr: self.addr,
                tls_cfg: TlsConfig::insecure_skip_verify(),
                release: Arc::clone(&self.release),
                expected: Arc::clone(&self.expected),
            }))
        }
    }

    let cfg = EngineConfig {
        run_id: "test-tls-r3-r8".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 6,
        conn_buf_cap: 8 * 1024,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &R3R8Case {
            addr,
            release,
            expected,
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
}

#[test]
fn tls_idle_duplex_wakes_and_flushes_pending_plain_from_external_send_bytes() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::Poll;

    use crate::runtime::{LoopControl, run_tls_duplex};

    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let release_srv_read = Arc::new(AtomicBool::new(false));
    let release_srv = Arc::clone(&release_srv_read);
    let expected_total = Arc::new(AtomicUsize::new(0));
    let expected_srv = Arc::clone(&expected_total);

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(4)));
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        while server.is_handshaking() {
            let _ = server.complete_io(&mut tcp).unwrap();
        }
        let wait = std::time::Instant::now();
        while !release_srv.load(Ordering::Acquire) {
            assert!(wait.elapsed() < Duration::from_secs(3));
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(2));
        }
        let want = expected_srv.load(Ordering::Acquire);
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let mut got = 0usize;
        let mut buf = [0u8; 16 * 1024];
        while got < want {
            let n = stream
                .read(&mut buf)
                .unwrap_or_else(|e| panic!("srv read err={e:?} got={got} want={want}"));
            assert!(n > 0, "srv got EOF early: got={got} want={want}");
            got += n;
        }
        stream.write_all(b"OK48").unwrap();
        stream.flush().unwrap();
    });

    struct WakeCase {
        addr: std::net::SocketAddr,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    struct WakeFactory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    struct WakeSession {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    impl Resettable for WakeSession {
        fn reset(&mut self) {}
    }
    impl BotSession for WakeSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            Box::pin(async move {
                let t = Duration::from_secs(2);
                let tls = ctx
                    .connect_tls(self.addr, "localhost", &self.tls_cfg, t)
                    .await?;
                let mut got_ok = false;
                let mut dup = Box::pin(run_tls_duplex::<
                    _,
                    (),
                    fn(&mut bool, &mut ReusableBuf) -> Result<()>,
                    _,
                    _,
                    _,
                >(
                    ctx,
                    &tls,
                    &mut got_ok,
                    t,
                    None,
                    None,
                    |_st, slice| {
                        if slice.len() >= 4 && &slice[..4] == b"OK48" {
                            Ok(ParseDecision::Emit(4, ()))
                        } else {
                            Ok(ParseDecision::Incomplete)
                        }
                    },
                    |st, _c, (), _tls| {
                        *st = true;
                        Ok(LoopControl::Stop)
                    },
                    |_st, _c, _tls| Ok(LoopControl::Continue),
                ));
                thread_local! {
                    static REENTRANT_TLS_PTR: std::cell::Cell<*const TlsHandle> =
                        const { std::cell::Cell::new(std::ptr::null()) };
                }
                struct ReentrantProbeWaker(AtomicBool);
                impl std::task::Wake for ReentrantProbeWaker {
                    fn wake(self: Arc<Self>) {
                        self.wake_by_ref();
                    }
                    fn wake_by_ref(self: &Arc<Self>) {
                        let ptr = REENTRANT_TLS_PTR.with(std::cell::Cell::get);
                        assert!(!ptr.is_null());
                        // SAFETY: 仅在当前测试任务同步栈帧内由 send_bytes 触发，tls 此时存活。
                        let has_pw = unsafe { (&*ptr).has_pending_write() };
                        assert!(has_pw);
                        self.0.store(true, Ordering::Release);
                    }
                }
                struct ClearTlsPtr;
                impl Drop for ClearTlsPtr {
                    fn drop(&mut self) {
                        REENTRANT_TLS_PTR.with(|c| c.set(std::ptr::null()));
                    }
                }
                let probe_flag = Arc::new(ReentrantProbeWaker(AtomicBool::new(false)));
                let probe_waker = Waker::from(Arc::clone(&probe_flag));
                let mut probe_cx = std::task::Context::from_waker(&probe_waker);
                REENTRANT_TLS_PTR.with(|c| c.set(&tls as *const TlsHandle));
                let _clear_ptr = ClearTlsPtr;
                assert!(matches!(dup.as_mut().poll(&mut probe_cx), Poll::Pending));
                assert!(tls.inner.borrow().state_waker.is_some());

                let mut total_sent = 0usize;
                let fill = vec![0x61u8; 4096];
                for _ in 0..4096 {
                    coop::reset_for_poll();
                    total_sent += tls.send_bytes(&fill)?;
                    if tls.tcp.has_pending_write() {
                        break;
                    }
                }
                assert!(probe_flag.0.load(Ordering::Acquire));
                let req_48k = vec![0x62u8; 48 * 1024];
                total_sent += tls.send_bytes(&req_48k)?;
                assert!(tls.has_pending_plain());
                drop(_clear_ptr);
                self.expected.store(total_sent, Ordering::Release);
                self.release.store(true, Ordering::Release);
                dup.await?;
                assert!(got_ok);
                Ok(())
            })
        }
    }
    impl CaseFactory for WakeFactory {
        fn create_session(&self, _bot_id: u64, _bot_index: u32) -> Box<dyn BotSession> {
            Box::new(WakeSession {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
                release: Arc::clone(&self.release),
                expected: Arc::clone(&self.expected),
            })
        }
    }
    impl BotCase for WakeCase {
        fn name(&self) -> &'static str {
            "tls_idle_duplex_pending_plain_wake"
        }
        fn description(&self) -> &'static str {
            "验证空闲 run_tls_duplex 在外部同步 send_bytes 留下 pending_plain 后立即唤醒并刷完尾部"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(WakeFactory {
                addr: self.addr,
                tls_cfg: TlsConfig::insecure_skip_verify(),
                release: Arc::clone(&self.release),
                expected: Arc::clone(&self.expected),
            }))
        }
    }

    let cfg = EngineConfig {
        run_id: "test-tls-idle-wake".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 6,
        conn_buf_cap: 8192,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &WakeCase {
            addr,
            release: release_srv_read,
            expected: expected_total,
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
}

#[test]
fn tls_duplex_callback_send_bytes_shares_256k_write_budget() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    use crate::runtime::{LoopControl, run_tls_duplex};

    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(4)));
        let _ = tcp.set_write_timeout(Some(Duration::from_secs(4)));
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        while server.is_handshaking() {
            let _ = server.complete_io(&mut tcp).unwrap();
        }
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        // 单条 TLS 记录一次性发送 4 字节同步头 + 32 字节测试载荷，消除客户端靠 sleep 猜测到达时机的竞态。
        let mut init_payload = Vec::with_capacity(36);
        init_payload.extend_from_slice(b"SYNC");
        init_payload.extend_from_slice(&[b'M'; 32]);
        stream.write_all(&init_payload).unwrap();
        stream.flush().unwrap();
        let mut got = 0usize;
        let want = 8 * 48 * 1024;
        let mut buf = [0u8; 16 * 1024];
        while got < want {
            let n = stream
                .read(&mut buf)
                .unwrap_or_else(|e| panic!("srv read err={e:?} got={got} want={want}"));
            assert!(n > 0, "srv got EOF early: got={got} want={want}");
            got += n;
        }
    });

    struct CbBudgetSession {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
    }
    impl Resettable for CbBudgetSession {
        fn reset(&mut self) {}
    }
    impl BotSession for CbBudgetSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let tls = ctx
                    .connect_tls(self.addr, "localhost", &self.tls_cfg, t)
                    .await?;
                // 先消费 4 字节同步头，确保剩余 32 字节载荷已解密就绪于 plain_rx，再切换新轮次获得完整 256 KiB 预算。
                tls.recv_decide_with(t, |slice| {
                    if slice.len() >= 4 {
                        assert_eq!(&slice[..4], b"SYNC");
                        Ok(ParseDecision::Emit(4, ()))
                    } else {
                        Ok(ParseDecision::Incomplete)
                    }
                })
                .await?;
                ctx.sleep_ms(1).await?;

                let reply_48k = vec![0x5Au8; 48 * 1024];
                let mut replies = 0usize;
                let mut dup = Box::pin(run_tls_duplex::<
                    _,
                    (),
                    fn(&mut usize, &mut ReusableBuf) -> Result<()>,
                    _,
                    _,
                    _,
                >(
                    ctx,
                    &tls,
                    &mut replies,
                    t,
                    None,
                    None,
                    |_st, slice| {
                        if slice.len() >= 4 {
                            Ok(ParseDecision::Emit(4, ()))
                        } else {
                            Ok(ParseDecision::Incomplete)
                        }
                    },
                    |st, _c, (), conn| {
                        conn.send_bytes(&reply_48k)?;
                        *st += 1;
                        Ok(if *st >= 8 {
                            LoopControl::Stop
                        } else {
                            LoopControl::Continue
                        })
                    },
                    |_st, _c, _conn| Ok(LoopControl::Continue),
                ));

                let mut cx = Context::from_waker(Waker::noop());
                assert!(
                    matches!(dup.as_mut().poll(&mut cx), Poll::Pending),
                    "单次外层 poll 必须在 256 KiB coop 写预算耗尽处让出，不得一次写完 384 KiB"
                );
                assert!(tls.has_pending_write());

                dup.await?;
                assert_eq!(replies, 8);
                Ok(())
            })
        }
    }
    struct CbBudgetFactory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
    }
    impl CaseFactory for CbBudgetFactory {
        fn create_session(&self, _id: u64, _idx: u32) -> Box<dyn BotSession> {
            Box::new(CbBudgetSession {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
            })
        }
    }
    struct CbBudgetCase {
        addr: std::net::SocketAddr,
    }
    impl BotCase for CbBudgetCase {
        fn name(&self) -> &'static str {
            "tls_duplex_cb_budget"
        }
        fn description(&self) -> &'static str {
            "验证 run_tls_duplex 回调调用公开 send_bytes 共享 256 KiB coop 写预算"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(CbBudgetFactory {
                addr: self.addr,
                tls_cfg: TlsConfig::insecure_skip_verify(),
            }))
        }
    }
    let cfg = EngineConfig {
        run_id: "test-tls-cb-budget".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 4,
        conn_buf_cap: 16 * 1024,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&CbBudgetCase { addr }, cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
}

#[test]
fn tls_duplex_shares_coop_skip_budget_across_delivered_packets() {
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    use crate::runtime::{LoopControl, run_tls_duplex};

    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        while server.is_handshaking() {
            let _ = server.complete_io(&mut tcp).unwrap();
        }
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let mut batch = Vec::with_capacity(132);
        batch.extend_from_slice(b"SYNC");
        for _ in 0..2 {
            batch.extend(std::iter::repeat_n(b'S', 63));
            batch.push(b'E');
        }
        let _ = stream.write_all(&batch);
        let _ = stream.flush();
    });

    struct TlsSkipShareSession {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        skips_live: Arc<AtomicUsize>,
        emits_live: Arc<AtomicUsize>,
    }
    impl Resettable for TlsSkipShareSession {
        fn reset(&mut self) {}
    }
    impl BotSession for TlsSkipShareSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            let skips_live = Arc::clone(&self.skips_live);
            let emits_live = Arc::clone(&self.emits_live);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let tls = ctx
                    .connect_tls(self.addr, "localhost", &self.tls_cfg, t)
                    .await?;
                // 先消费 4 字节同步头，确保剩余 128 字节测试载荷已解密就绪于 plain_rx，再切入新轮次获取完整 coop 预算。
                tls.recv_decide_with(t, |slice| {
                    if slice.len() >= 4 {
                        assert_eq!(&slice[..4], b"SYNC");
                        Ok(ParseDecision::Emit(4, ()))
                    } else {
                        Ok(ParseDecision::Incomplete)
                    }
                })
                .await?;
                ctx.sleep_ms(1).await?;

                let skips_cb = Arc::clone(&skips_live);
                let emits_cb = Arc::clone(&emits_live);
                let mut emits = 0usize;
                let mut dup = Box::pin(run_tls_duplex::<
                    _,
                    u8,
                    fn(&mut usize, &mut ReusableBuf) -> Result<()>,
                    _,
                    _,
                    _,
                >(
                    ctx,
                    &tls,
                    &mut emits,
                    t,
                    None,
                    None,
                    move |_st, slice| {
                        if slice[0] == b'S' {
                            skips_cb.fetch_add(1, Ordering::Release);
                            Ok(ParseDecision::Skip(1))
                        } else {
                            Ok(ParseDecision::Emit(1, slice[0]))
                        }
                    },
                    move |st, _c, b, _conn| {
                        assert_eq!(b, b'E');
                        *st += 1;
                        emits_cb.store(*st, Ordering::Release);
                        Ok(if *st >= 2 {
                            LoopControl::Stop
                        } else {
                            LoopControl::Continue
                        })
                    },
                    |_st, _c, _conn| Ok(LoopControl::Continue),
                ));

                // 64 ops coop 预算（63 Skip + 1 Emit = 64 ops），单轮 poll 必须在 64 ops 处让出。
                let mut cx = Context::from_waker(Waker::noop());
                assert!(matches!(dup.as_mut().poll(&mut cx), Poll::Pending));
                assert!(skips_live.load(Ordering::Acquire) <= 64);

                dup.await?;
                assert_eq!(skips_live.load(Ordering::Acquire), 126);
                assert_eq!(emits, 2);

                // Phase 2：预缓冲 512 KiB 跳过体 + 'Z'，每轮严格最多排空 256 KiB。
                {
                    let mut inner = tls.inner.borrow_mut();
                    inner.plain_read_buf.clear();
                    inner
                        .plain_read_buf
                        .try_extend_from_slice(&vec![b'S'; 512 * 1024])?;
                    inner.plain_read_buf.try_extend_from_slice(b"Z")?;
                }
                let mut p3_marker = 0u8;
                let p3_delivered = Arc::new(AtomicUsize::new(0));
                let p3_delivered_cb = Arc::clone(&p3_delivered);
                {
                    let mut dup3 = Box::pin(run_tls_duplex::<
                        _,
                        u8,
                        fn(&mut u8, &mut ReusableBuf) -> Result<()>,
                        _,
                        _,
                        _,
                    >(
                        ctx,
                        &tls,
                        &mut p3_marker,
                        t,
                        None,
                        None,
                        |_st, slice| {
                            if slice[0] == b'S' {
                                Ok(ParseDecision::SkipStreaming {
                                    header_bytes: 0,
                                    remaining_body_bytes: 512 * 1024,
                                })
                            } else {
                                Ok(ParseDecision::Emit(1, slice[0]))
                            }
                        },
                        move |st, _c, b, _conn| {
                            *st = b;
                            p3_delivered_cb.fetch_add(1, Ordering::Release);
                            Ok(LoopControl::Stop)
                        },
                        |_st, _c, _conn| Ok(LoopControl::Continue),
                    ));
                    coop::reset_for_poll();
                    assert!(matches!(dup3.as_mut().poll(&mut cx), Poll::Pending));
                    assert_eq!(tls.inner.borrow().skip_remaining, 256 * 1024);
                    assert_eq!(p3_delivered.load(Ordering::Acquire), 0);

                    coop::reset_for_poll();
                    assert!(matches!(dup3.as_mut().poll(&mut cx), Poll::Pending));
                    assert_eq!(tls.inner.borrow().skip_remaining, 0);
                    assert_eq!(p3_delivered.load(Ordering::Acquire), 0);

                    coop::reset_for_poll();
                    assert!(matches!(dup3.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
                }
                assert_eq!(p3_delivered.load(Ordering::Acquire), 1);
                assert_eq!(p3_marker, b'Z');
                Ok(())
            })
        }
    }
    struct TlsSkipShareFactory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        skips_live: Arc<AtomicUsize>,
        emits_live: Arc<AtomicUsize>,
    }
    impl CaseFactory for TlsSkipShareFactory {
        fn create_session(&self, _id: u64, _idx: u32) -> Box<dyn BotSession> {
            Box::new(TlsSkipShareSession {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
                skips_live: Arc::clone(&self.skips_live),
                emits_live: Arc::clone(&self.emits_live),
            })
        }
    }
    struct TlsSkipShareCase {
        addr: std::net::SocketAddr,
        skips_live: Arc<AtomicUsize>,
        emits_live: Arc<AtomicUsize>,
    }
    impl BotCase for TlsSkipShareCase {
        fn name(&self) -> &'static str {
            "tls_duplex_skip_coop_share"
        }
        fn description(&self) -> &'static str {
            "验证 run_tls_duplex 跨多次 Emit 共享执行器级 coop 预算"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(TlsSkipShareFactory {
                addr: self.addr,
                tls_cfg: TlsConfig::insecure_skip_verify(),
                skips_live: Arc::clone(&self.skips_live),
                emits_live: Arc::clone(&self.emits_live),
            }))
        }
    }
    let skips_live = Arc::new(AtomicUsize::new(0));
    let emits_live = Arc::new(AtomicUsize::new(0));
    let cfg = EngineConfig {
        run_id: "test-tls-skip-coop".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 4,
        conn_buf_cap: 512 * 1024 + 64,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &TlsSkipShareCase {
            addr,
            skips_live: Arc::clone(&skips_live),
            emits_live: Arc::clone(&emits_live),
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(skips_live.load(Ordering::Acquire), 126);
    assert_eq!(emits_live.load(Ordering::Acquire), 2);
}

#[test]
fn tls_standalone_recv_flushes_queued_768k_send_bytes_without_stalling() {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    const REQ_LEN: usize = 768 * 1024;
    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let release_p3 = Arc::new(AtomicBool::new(false));
    let release_p3_srv = Arc::clone(&release_p3);
    let p3_expected = Arc::new(AtomicUsize::new(0));
    let p3_expected_srv = Arc::clone(&p3_expected);

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let mut buf = [0u8; 16 * 1024];
        let mut got = 0usize;
        while got < REQ_LEN {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            assert!(buf[..n].iter().all(|&b| b == 0x5A));
            got += n;
        }
        stream.write_all(b"OK").unwrap();
        stream.flush().unwrap();

        got = 0;
        while got < REQ_LEN {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            assert!(buf[..n].iter().all(|&b| b == 0x5B));
            got += n;
        }
        stream.write_all(b"O2").unwrap();
        stream.flush().unwrap();

        let wait = std::time::Instant::now();
        while !release_p3_srv.load(Ordering::Acquire) {
            assert!(wait.elapsed() < Duration::from_secs(3));
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(2));
        }
        let want3 = p3_expected_srv.load(Ordering::Acquire);
        got = 0;
        while got < want3 {
            let n = stream.read(&mut buf).unwrap();
            assert!(n > 0);
            got += n;
        }
        stream.write_all(b"O3").unwrap();
        stream.flush().unwrap();
    });

    struct LargeReqSession {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        got_ok: Arc<AtomicBool>,
        release_p3: Arc<AtomicBool>,
        p3_expected: Arc<AtomicUsize>,
    }
    impl Resettable for LargeReqSession {
        fn reset(&mut self) {}
    }
    impl BotSession for LargeReqSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            let got_ok = Arc::clone(&self.got_ok);
            let release_p3 = Arc::clone(&self.release_p3);
            let p3_expected = Arc::clone(&self.p3_expected);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let tls = ctx
                    .connect_tls(self.addr, "localhost", &self.tls_cfg, t)
                    .await?;

                // Phase 1：先 send_bytes(768 KiB) 再独立 recv_decide_with，并发冲刷并收 "OK"。
                let payload1 = vec![0x5Au8; REQ_LEN];
                assert_eq!(tls.send_bytes(&payload1)?, REQ_LEN);
                assert!(tls.has_pending_write());
                let reply1 = tls
                    .recv_decide_with(t, |slice| {
                        if slice.len() >= 2 {
                            Ok(ParseDecision::Emit(2, [slice[0], slice[1]]))
                        } else {
                            Ok(ParseDecision::Incomplete)
                        }
                    })
                    .await?;
                assert_eq!(reply1, *b"OK");
                assert!(!tls.has_pending_write());

                // Phase 2：空闲 recv_decide_with 先挂起，再由另一分支写入 768 KiB，立刻唤醒冲刷并收 "O2"。
                let mut cx = Context::from_waker(Waker::noop());
                let mut recv2 = Box::pin(tls.recv_decide_with(t, |slice| {
                    if slice.len() >= 2 {
                        Ok(ParseDecision::Emit(2, [slice[0], slice[1]]))
                    } else {
                        Ok(ParseDecision::Incomplete)
                    }
                }));
                assert!(matches!(recv2.as_mut().poll(&mut cx), Poll::Pending));
                assert!(tls.inner.borrow().state_waker.is_some());
                let payload2 = vec![0x5Bu8; REQ_LEN];
                assert_eq!(tls.send_bytes(&payload2)?, REQ_LEN);
                let reply2 = recv2.await?;
                assert_eq!(reply2, *b"O2");

                // Phase 3：单任务共享 Waker 模型下，recv_decide_with 与显式 flush_all 可在同一连接背压期无冲突共存。
                let mut p3_total = 0usize;
                let fill = vec![0x5Cu8; 4096];
                for _ in 0..4096 {
                    coop::reset_for_poll();
                    p3_total += tls.send_bytes(&fill)?;
                    if tls.tcp.has_pending_write() {
                        break;
                    }
                }
                let mut recv3 = Box::pin(tls.recv_decide_with(t, |slice| {
                    if slice.len() >= 2 {
                        Ok(ParseDecision::Emit(2, [slice[0], slice[1]]))
                    } else {
                        Ok(ParseDecision::Incomplete)
                    }
                }));
                assert!(matches!(recv3.as_mut().poll(&mut cx), Poll::Pending));
                let mut flush3 = Box::pin(tls.flush_all(t));
                assert!(matches!(flush3.as_mut().poll(&mut cx), Poll::Pending));
                p3_expected.store(p3_total, Ordering::Release);
                release_p3.store(true, Ordering::Release);
                flush3.await?;
                let reply3 = recv3.await?;
                assert_eq!(reply3, *b"O3");

                got_ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct LargeReqFactory {
        addr: std::net::SocketAddr,
        tls_cfg: TlsConfig,
        got_ok: Arc<AtomicBool>,
        release_p3: Arc<AtomicBool>,
        p3_expected: Arc<AtomicUsize>,
    }
    impl CaseFactory for LargeReqFactory {
        fn create_session(&self, _id: u64, _idx: u32) -> Box<dyn BotSession> {
            Box::new(LargeReqSession {
                addr: self.addr,
                tls_cfg: self.tls_cfg.clone(),
                got_ok: Arc::clone(&self.got_ok),
                release_p3: Arc::clone(&self.release_p3),
                p3_expected: Arc::clone(&self.p3_expected),
            })
        }
    }
    struct LargeReqCase {
        addr: std::net::SocketAddr,
        got_ok: Arc<AtomicBool>,
        release_p3: Arc<AtomicBool>,
        p3_expected: Arc<AtomicUsize>,
    }
    impl BotCase for LargeReqCase {
        fn name(&self) -> &'static str {
            "tls_standalone_768k_req"
        }
        fn description(&self) -> &'static str {
            "验证独立 recv_decide_with 并发冲刷、空闲唤醒与背压显式 flush_all 无冲突共存"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(LargeReqFactory {
                addr: self.addr,
                tls_cfg: TlsConfig::insecure_skip_verify(),
                got_ok: Arc::clone(&self.got_ok),
                release_p3: Arc::clone(&self.release_p3),
                p3_expected: Arc::clone(&self.p3_expected),
            }))
        }
    }

    let got_ok = Arc::new(AtomicBool::new(false));
    let cfg = EngineConfig {
        run_id: "test-tls-768k-req".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 4,
        conn_buf_cap: 1024 * 1024,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &LargeReqCase {
            addr,
            got_ok: Arc::clone(&got_ok),
            release_p3,
            p3_expected,
        },
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(got_ok.load(Ordering::Acquire));
}

#[test]
fn tls_streaming_write_with_concurrent_normal_send_never_livelocks() {
    use crate::data::Resettable;
    use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
    use crate::log::LogLevel;
    use crate::metrics::MetricRegistry;
    use crate::runner::{BotCase, BotSession, CaseFactory, EngineConfig, run_case};
    use crate::runtime::duplex::{Either2, select2};
    use std::future::Future;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let srv_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = std::thread::spawn(move || {
        let mut tcp = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let mut conn = rustls::ServerConnection::new(srv_cfg).unwrap();
        let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
        let want = 320 * 1024 + 4;
        let mut got = 0usize;
        let mut buf = [0u8; 8192];
        while got < want {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => panic!("tls server read error: {e}"),
            }
        }
        assert_eq!(got, want);
        stream.write_all(b"OK").unwrap();
        stream.flush().unwrap();
    });

    struct S {
        addr: std::net::SocketAddr,
        bot_idx: u32,
        tls_cfg: TlsConfig,
        ok: Arc<AtomicBool>,
        ticks: Arc<AtomicUsize>,
    }
    impl Resettable for S {
        fn reset(&mut self) {}
    }
    impl BotSession for S {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut crate::runtime::BotCtx,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            let addr = self.addr;
            let bot_idx = self.bot_idx;
            let tls_cfg = self.tls_cfg.clone();
            let ok = Arc::clone(&self.ok);
            let ticks = Arc::clone(&self.ticks);
            Box::pin(async move {
                if bot_idx == 1 {
                    for _ in 0..5 {
                        ctx.sleep_ms(15).await?;
                        ticks.fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(());
                }
                let tls = ctx
                    .connect_tls(addr, "localhost", &tls_cfg, Duration::from_secs(2))
                    .await?;
                let big = vec![0x33u8; 320 * 1024];
                let big_fut = tls.send_all_bytes(&big, Duration::from_secs(2));
                let small_fut = tls.send_all_bytes(b"PING", Duration::from_secs(2));
                match select2(big_fut, small_fut).await {
                    Either2::First(res) => {
                        assert_eq!(res?, 320 * 1024);
                        assert_eq!(
                            tls.send_all_bytes(b"PING", Duration::from_secs(2)).await?,
                            4
                        );
                    }
                    Either2::Second(res) => {
                        assert_eq!(res?, 4);
                        assert_eq!(
                            tls.send_all_bytes(&big, Duration::from_secs(2)).await?,
                            320 * 1024
                        );
                    }
                }
                let ack = tls
                    .recv_decide_with(Duration::from_secs(2), |s| {
                        if s.len() < 2 {
                            Ok(ParseDecision::Incomplete)
                        } else {
                            Ok(ParseDecision::Emit(2, [s[0], s[1]]))
                        }
                    })
                    .await?;
                assert_eq!(&ack, b"OK");
                ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(
        std::net::SocketAddr,
        TlsConfig,
        Arc<AtomicBool>,
        Arc<AtomicUsize>,
    );
    impl CaseFactory for F {
        fn create_session(&self, _: u64, idx: u32) -> Box<dyn BotSession> {
            Box::new(S {
                addr: self.0,
                bot_idx: idx,
                tls_cfg: self.1.clone(),
                ok: Arc::clone(&self.2),
                ticks: Arc::clone(&self.3),
            })
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>, Arc<AtomicUsize>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "tls_stream_concurrent_send"
        }
        fn description(&self) -> &'static str {
            "验证 TLS 流式大帧与并发常规写不会在 select2 中活锁"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _: &ValidatedEnv,
            _: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(F(
                self.0,
                TlsConfig::insecure_skip_verify(),
                Arc::clone(&self.1),
                Arc::clone(&self.2),
            )))
        }
    }

    let ok = Arc::new(AtomicBool::new(false));
    let ticks = Arc::new(AtomicUsize::new(0));
    let cfg = EngineConfig {
        run_id: "test-tls-stream-concurrent".to_string(),
        bots: 2,
        spawn_rate: 1000.0,
        duration_sec: 4,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &C(addr, Arc::clone(&ok), Arc::clone(&ticks)),
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ok.load(Ordering::Acquire));
    assert_eq!(ticks.load(Ordering::Relaxed), 5);
}

#[test]
fn tls_events_pull_roundtrip_heartbeat_packet_and_deadline() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::case_spec;
    use crate::runtime::events::{Deadline, Event, EventsConfig, TlsEvents};
    use crate::script::script;

    let server_cfg = make_test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        while server.is_handshaking() {
            let _ = server.complete_io(&mut tcp).unwrap();
        }
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let mut hb = [0u8; 4];
        stream.read_exact(&mut hb).unwrap();
        assert_eq!(&hb, b"PING");
        stream.write_all(b"PONG").unwrap();
        stream.flush().unwrap();
        #[allow(clippy::disallowed_methods)]
        thread::sleep(Duration::from_millis(120));
    });

    case_spec! {
        /// TLS Pull event loop test.
        tls_events_test as TlsEventsCfg {
            env {
                /// Target TLS address
                target_addr: std::net::SocketAddr,
            }
        }
    }

    static GOT_PONG: AtomicBool = AtomicBool::new(false);
    static GOT_DEADLINE: AtomicBool = AtomicBool::new(false);

    async fn run_tls(ctx: &mut BotCtx, cfg: &TlsEventsCfg) -> Result<()> {
        let tls_cfg = TlsConfig::insecure_skip_verify();
        let tls = ctx
            .connect_tls(
                cfg.target_addr,
                "localhost",
                &tls_cfg,
                Duration::from_secs(3),
            )
            .await?;
        let mut io = TlsEvents::new(
            ctx,
            &tls,
            EventsConfig {
                idle_timeout: Some(Duration::from_secs(2)),
                heartbeat: Some(Duration::from_millis(20)),
                ..Default::default()
            },
        )?;
        let mut sent_hb = false;
        let end = Deadline::after(ctx, Duration::from_millis(100));
        loop {
            match io
                .next(ctx, Some(end), |buf| {
                    if buf.len() < 4 {
                        Ok(ParseDecision::Incomplete)
                    } else {
                        Ok(ParseDecision::Emit(4, [buf[0], buf[1], buf[2], buf[3]]))
                    }
                })
                .await?
            {
                Event::Heartbeat if !sent_hb => {
                    tls.send_bytes(b"PING")?;
                    sent_hb = true;
                }
                Event::Heartbeat => {}
                Event::Packet(msg) => {
                    assert_eq!(&msg, b"PONG");
                    GOT_PONG.store(true, Ordering::Relaxed);
                }
                Event::Deadline => {
                    GOT_DEADLINE.store(true, Ordering::Relaxed);
                    break;
                }
                Event::Action | Event::Stopping => break,
            }
        }
        Ok(())
    }

    let mut env = MapEnv::new();
    env.insert("TLS_EVENTS_TEST_TARGET_ADDR", addr.to_string());
    let cfg = EngineConfig {
        run_id: "test-tls-events".to_string(),
        bots: 1,
        spawn_rate: 100.0,
        duration_sec: 4,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&script(run_tls), cfg, &env).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(GOT_PONG.load(Ordering::Relaxed));
    assert!(GOT_DEADLINE.load(Ordering::Relaxed));
}
