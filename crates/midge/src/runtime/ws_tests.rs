use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use crate::data::Resettable;
use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
use crate::log::LogLevel;
use crate::metrics::MetricRegistry;
use crate::runner::{BotCase, BotSession, CaseFactory, EngineConfig, run_case};
use crate::runtime::ctx::BotCtx;
use crate::runtime::{HeartbeatConfig, LoopControl, run_ws_duplex};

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
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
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

fn ws_server_handshake(stream: &mut impl ReadWrite) -> String {
    let mut req = Vec::new();
    let mut tmp = [0u8; 1024];
    while !req.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut tmp).unwrap();
        assert!(n > 0);
        req.extend_from_slice(&tmp[..n]);
    }
    let req_str = String::from_utf8_lossy(&req);
    let key = req_str
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| v.trim().to_string())
        })
        .expect("missing Sec-WebSocket-Key");
    let accept = compute_ws_accept(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).unwrap();
    stream.flush().unwrap();
    req_str.into_owned()
}

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

fn write_unmasked_server_frame(stream: &mut impl Write, fin: bool, op: u8, payload: &[u8]) {
    let mut hdr = Vec::with_capacity(10);
    hdr.push((if fin { 0x80 } else { 0 }) | (op & 0x0F));
    if payload.len() < 126 {
        hdr.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        hdr.push(126);
        hdr.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        hdr.push(127);
        hdr.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    stream.write_all(&hdr).unwrap();
    stream.write_all(payload).unwrap();
    stream.flush().unwrap();
}

fn read_masked_client_frame(stream: &mut impl Read) -> (u8, Vec<u8>) {
    let mut b2 = [0u8; 2];
    stream.read_exact(&mut b2).unwrap();
    let op = b2[0] & 0x0F;
    assert_ne!(b2[1] & 0x80, 0, "client frame must be masked");
    let len7 = (b2[1] & 0x7F) as usize;
    let len = if len7 < 126 {
        len7
    } else if len7 == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).unwrap();
        u16::from_be_bytes(ext) as usize
    } else {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).unwrap();
        u64::from_be_bytes(ext) as usize
    };
    let mut mask = [0u8; 4];
    stream.read_exact(&mut mask).unwrap();
    let mut data = vec![0u8; len];
    stream.read_exact(&mut data).unwrap();
    apply_mask_fast(&mut data, mask);
    (op, data)
}

#[test]
fn rfc6455_accept_vector_matches_spec() {
    // RFC 6455 §4.2.2 官方标准向量
    assert_eq!(
        compute_ws_accept("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
}

#[test]
fn ws_binary_text_fragmented_ping_pong_and_close_roundtrip() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut s) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = ws_server_handshake(&mut s);

        let (op1, data1) = read_masked_client_frame(&mut s);
        assert_eq!(op1, OP_BINARY);
        assert_eq!(data1, b"hello-ws-bin");

        // 服务端穿插 Ping + 分片 Text（含跨分片多字节 UTF-8 中文 "你好世界"）
        write_unmasked_server_frame(&mut s, false, OP_TEXT, &"你好".as_bytes()[..4]);
        write_unmasked_server_frame(&mut s, true, OP_PING, b"ping-1");
        let (pong_op, pong_body) = read_masked_client_frame(&mut s);
        assert_eq!(pong_op, OP_PONG);
        assert_eq!(pong_body, b"ping-1");
        write_unmasked_server_frame(&mut s, false, OP_CONT, &"你好".as_bytes()[4..]);
        write_unmasked_server_frame(&mut s, true, OP_CONT, "世界".as_bytes());

        // 发送标准 Close 1000，并校验客户端回传 Close 1000
        write_unmasked_server_frame(&mut s, true, OP_CLOSE, &1000u16.to_be_bytes());
        let (close_op, close_body) = read_masked_client_frame(&mut s);
        assert_eq!(close_op, OP_CLOSE);
        assert_eq!(close_body, 1000u16.to_be_bytes());
    });

    struct RoundtripSession {
        addr: std::net::SocketAddr,
        ok: Arc<AtomicBool>,
    }
    impl Resettable for RoundtripSession {
        fn reset(&mut self) {}
    }
    impl BotSession for RoundtripSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let ok = Arc::clone(&self.ok);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let ws = ctx
                    .connect_ws(self.addr, "127.0.0.1", "/ws?a[]=1&q=中文", &[], t)
                    .await?;
                ws.send_binary(b"hello-ws-bin", t).await?;

                let mut rx = ReusableBuf::with_capacity(4096);
                let op = ws.recv_message(t, &mut rx).await?;
                assert_eq!(op, WsOpcode::Text);
                assert_eq!(std::str::from_utf8(rx.as_slice()).unwrap(), "你好世界");

                assert!(matches!(
                    ws.recv_message(t, &mut rx).await,
                    Err(MidgeError::Closed)
                ));
                assert!(ws.is_closed());
                assert!(matches!(
                    ws.send_binary(b"late", t).await,
                    Err(MidgeError::Closed)
                ));
                ws.send_close(t).await?;
                ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicBool>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(RoundtripSession {
                addr: self.0,
                ok: Arc::clone(&self.1),
            })
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_roundtrip"
        }
        fn description(&self) -> &'static str {
            "WS 基础收发、分片 UTF-8、Ping/Pong 与 Close 回归"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _: &ValidatedEnv,
            _: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(F(self.0, Arc::clone(&self.1))))
        }
    }

    let ok = Arc::new(AtomicBool::new(false));
    let cfg = EngineConfig {
        run_id: "test-ws-rt".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, Arc::clone(&ok)), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ok.load(Ordering::Acquire));
}

#[test]
fn ws_peer_nonstandard_close_code_and_gbk_reason_close_gracefully() {
    // R4 回归：服务端发送非标准关闭码（如 1005/2000）或非 UTF-8（GBK）关闭原因时，
    // 必须按正常优雅关闭返回 MidgeError::Closed 并回复 1000，绝不毒化连接或误报 Protocol。
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        // 连接 1：非标准关闭码 1005 + GBK 非 UTF-8 原因字节
        if let Some(mut s1) = accept_bounded(&listener, Duration::from_secs(5)) {
            let _ = ws_server_handshake(&mut s1);
            let mut close_payload = Vec::new();
            close_payload.extend_from_slice(&1005u16.to_be_bytes());
            close_payload.extend_from_slice(&[0xB9, 0xD8, 0xB1, 0xD5]); // GBK "关闭"
            write_unmasked_server_frame(&mut s1, true, OP_CLOSE, &close_payload);
            let (op, body) = read_masked_client_frame(&mut s1);
            assert_eq!(op, OP_CLOSE);
            assert_eq!(body, 1000u16.to_be_bytes());
        }
        // 连接 2：1 字节畸形 Close 载荷亦优雅按 Closed 处理并回 1000
        if let Some(mut s2) = accept_bounded(&listener, Duration::from_secs(5)) {
            let _ = ws_server_handshake(&mut s2);
            write_unmasked_server_frame(&mut s2, true, OP_CLOSE, &[0x03]);
            let (op, body) = read_masked_client_frame(&mut s2);
            assert_eq!(op, OP_CLOSE);
            assert_eq!(body, 1000u16.to_be_bytes());
        }
    });

    struct R4Session(std::net::SocketAddr, Arc<AtomicUsize>);
    impl Resettable for R4Session {
        fn reset(&mut self) {}
    }
    impl BotSession for R4Session {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let done = Arc::clone(&self.1);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let mut rx = ReusableBuf::with_capacity(1024);
                for _ in 0..2 {
                    let ws = ctx.connect_ws(self.0, "127.0.0.1", "/kick", &[], t).await?;
                    match ws.recv_message(t, &mut rx).await {
                        Err(MidgeError::Closed) => {
                            assert!(!ws.state.borrow().poisoned);
                            done.fetch_add(1, Ordering::Release);
                        }
                        other => panic!("R4: 对端非标 Close 应返回 Closed 而非 {other:?}"),
                    }
                }
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicUsize>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(R4Session(self.0, Arc::clone(&self.1)))
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicUsize>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_r4_close"
        }
        fn description(&self) -> &'static str {
            "R4 非标准 Close 码与 GBK 原因优雅关闭回归"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _: &ValidatedEnv,
            _: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(F(self.0, Arc::clone(&self.1))))
        }
    }

    let done = Arc::new(AtomicUsize::new(0));
    let cfg = EngineConfig {
        run_id: "test-ws-r4".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, Arc::clone(&done)), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(done.load(Ordering::Acquire), 2);
}

#[test]
fn ws_recv_cancel_safe_under_run_ws_duplex_and_rejects_bad_rsv_or_masked_server() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        // 连接 1：半帧慢发，验证 run_ws_duplex 心跳取消接收不丢字节
        if let Some(mut s1) = accept_bounded(&listener, Duration::from_secs(5)) {
            let _ = ws_server_handshake(&mut s1);
            let msg = vec![0xABu8; 40 * 1024];
            let mut hdr = Vec::with_capacity(4);
            hdr.push(0x80 | OP_BINARY);
            hdr.push(126);
            hdr.extend_from_slice(&(msg.len() as u16).to_be_bytes());
            s1.write_all(&hdr).unwrap();
            s1.write_all(&msg[..10_000]).unwrap();
            s1.flush().unwrap();
            // 等客户端在半帧期间发出至少 1 次心跳 Ping
            let (hb_op, _) = read_masked_client_frame(&mut s1);
            assert_eq!(hb_op, OP_PING);
            s1.write_all(&msg[10_000..]).unwrap();
            s1.flush().unwrap();
            write_unmasked_server_frame(&mut s1, true, OP_CLOSE, &1000u16.to_be_bytes());
            // 客户端启用了 20ms 周期心跳，在高负载 CI 上关闭确认前可能合法穿插额外 OP_PING。
            let mut cl_op = 0u8;
            for _ in 0..32 {
                let (op, _) = read_masked_client_frame(&mut s1);
                if op == OP_PING {
                    continue;
                }
                cl_op = op;
                break;
            }
            assert_eq!(cl_op, OP_CLOSE);
        }
        // 连接 2：发送非零 RSV1 位帧，必须拒绝并毒化
        if let Some(mut s2) = accept_bounded(&listener, Duration::from_secs(5)) {
            let _ = ws_server_handshake(&mut s2);
            s2.write_all(&[0xC0 | OP_BINARY, 0x02, b'h', b'i']).unwrap();
            s2.flush().unwrap();
        }
        // 连接 3：服务端发送带 MASK 位的帧，必须拒绝
        if let Some(mut s3) = accept_bounded(&listener, Duration::from_secs(5)) {
            let _ = ws_server_handshake(&mut s3);
            s3.write_all(&[0x80 | OP_BINARY, 0x81, 1, 2, 3, 4, 5])
                .unwrap();
            s3.flush().unwrap();
        }
    });

    struct DupSession(std::net::SocketAddr, Arc<AtomicBool>);
    impl Resettable for DupSession {
        fn reset(&mut self) {}
    }
    impl BotSession for DupSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let ok = Arc::clone(&self.1);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                // 1. run_ws_duplex 取消安全 + R8b 大 partial_msg 自动释放
                let ws1 = ctx.connect_ws(self.0, "127.0.0.1", "/dup", &[], t).await?;
                let mut rx = ReusableBuf::with_capacity(64 * 1024);
                let mut tx = ReusableBuf::with_capacity(4096);
                let mut got_40k = false;
                let res = run_ws_duplex(
                    ctx,
                    &ws1,
                    &mut got_40k,
                    &mut rx,
                    &mut tx,
                    t,
                    Some(HeartbeatConfig {
                        interval: Duration::from_millis(20),
                        jitter: Duration::ZERO,
                        metric_slot: None,
                        encode: |_st: &mut bool, _wb: &mut ReusableBuf| Ok(()),
                    }),
                    None,
                    |st, _c, op, payload| {
                        assert_eq!(op, WsOpcode::Binary);
                        assert_eq!(payload.len(), 40 * 1024);
                        assert!(payload.iter().all(|&b| b == 0xAB));
                        *st = true;
                        Ok(LoopControl::Continue)
                    },
                    |_st, _c, _tb| Ok(LoopControl::Continue),
                )
                .await;
                assert!(matches!(res, Err(MidgeError::Closed)));
                assert!(got_40k);
                assert!(
                    ws1.state.borrow().partial_msg.is_none(),
                    "R8b: >16 KiB partial_msg 交付后必须释放回 None"
                );

                // 2. 非零 RSV 拒收
                let ws2 = ctx.connect_ws(self.0, "127.0.0.1", "/rsv", &[], t).await?;
                assert!(matches!(
                    ws2.recv_message(t, &mut rx).await,
                    Err(MidgeError::Protocol(_))
                ));

                // 3. 服务端带掩码拒收
                let ws3 = ctx.connect_ws(self.0, "127.0.0.1", "/mask", &[], t).await?;
                assert!(matches!(
                    ws3.recv_message(t, &mut rx).await,
                    Err(MidgeError::Protocol(_))
                ));

                ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicBool>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(DupSession(self.0, Arc::clone(&self.1)))
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_dup_cancel_safe"
        }
        fn description(&self) -> &'static str {
            "WS 全双工取消安全、R8b 大缓冲释放与畸形帧头校验"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _: &ValidatedEnv,
            _: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(F(self.0, Arc::clone(&self.1))))
        }
    }

    let ok = Arc::new(AtomicBool::new(false));
    let cfg = EngineConfig {
        run_id: "test-ws-dup".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, Arc::clone(&ok)), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ok.load(Ordering::Acquire));
}

#[test]
fn ws_send_cancel_under_backpressure_never_poisons_and_releases_large_pending_tx() {
    // R3 & R8b 回归：select2(ws.send_binary(..), tick) 遇背压被取消绝不毒化连接，
    // 后续 recv_message 并发刷完该帧且刷空后释放 >16 KiB 的 pending_tx。
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let release = Arc::new(AtomicBool::new(false));
    let release_srv = Arc::clone(&release);
    let expected_frames = Arc::new(AtomicUsize::new(0));
    let expected_srv = Arc::clone(&expected_frames);

    let srv = thread::spawn(move || {
        let Some(mut s) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = ws_server_handshake(&mut s);
        let wait = std::time::Instant::now();
        while !release_srv.load(Ordering::Acquire) {
            assert!(wait.elapsed() < Duration::from_secs(3));
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(2));
        }
        let n_fill = expected_srv.load(Ordering::Acquire);
        for _ in 0..n_fill {
            let (op, body) = read_masked_client_frame(&mut s);
            assert_eq!(op, OP_BINARY);
            assert_eq!(body.len(), 4096);
        }
        // 紧接着必须完整收到被取消的 48 KiB 帧！
        let (op_c, body_c) = read_masked_client_frame(&mut s);
        assert_eq!(op_c, OP_BINARY);
        assert_eq!(body_c.len(), 48 * 1024);
        assert!(body_c.iter().all(|&b| b == 0x7E));
        write_unmasked_server_frame(&mut s, true, OP_TEXT, b"DELIVERED");
        write_unmasked_server_frame(&mut s, true, OP_CLOSE, &1000u16.to_be_bytes());
        let (cl_op, _) = read_masked_client_frame(&mut s);
        assert_eq!(cl_op, OP_CLOSE);
    });

    struct CancelSendSession {
        addr: std::net::SocketAddr,
        release: Arc<AtomicBool>,
        expected: Arc<AtomicUsize>,
    }
    impl Resettable for CancelSendSession {
        fn reset(&mut self) {}
    }
    impl BotSession for CancelSendSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let ws = ctx
                    .connect_ws(self.addr, "127.0.0.1", "/bp", &[], t)
                    .await?;
                let fill = vec![0x11u8; 4096];
                let mut fill_count = 0usize;
                for _ in 0..4096 {
                    coop::reset_for_poll();
                    if ws.enqueue_frame_slice(OP_BINARY, &fill).is_ok() {
                        fill_count += 1;
                    }
                    if ws.has_transport_backpressure() || ws.has_pending_write() {
                        break;
                    }
                }
                assert!(ws.has_pending_write());

                // 在背压状态下发起 48 KiB send_binary 并立即取消：必须先排队入 pending_tx（或等前帧）且绝不毒化！
                let payload_48k = vec![0x7Eu8; 48 * 1024];
                // 先在已背压状态下直接确保 pending_tx 空闲（仅 tcp 有背压），再取消 send_binary(48 KiB)
                {
                    let mut send_fut = Box::pin(ws.send_binary(&payload_48k, t));
                    let mut cx = Context::from_waker(Waker::noop());
                    assert!(matches!(send_fut.as_mut().poll(&mut cx), Poll::Pending));
                }
                assert!(
                    !ws.state.borrow().poisoned,
                    "R3: send_binary 背压取消绝不能毒化连接"
                );

                self.expected.store(fill_count, Ordering::Release);
                self.release.store(true, Ordering::Release);

                // 若 send_binary 取消发生在排队等待前帧期间，再调用一次完成入队并等待回包（确保服务端一定收到 48 KiB 帧）。
                if !ws
                    .state
                    .borrow()
                    .pending_tx
                    .as_ref()
                    .is_some_and(|p| p.payload.len() == 48 * 1024)
                {
                    ws.send_binary(&payload_48k, t).await?;
                }
                let mut rx = ReusableBuf::with_capacity(1024);
                let op = ws.recv_message(t, &mut rx).await?;
                assert_eq!(op, WsOpcode::Text);
                assert_eq!(rx.as_slice(), b"DELIVERED");
                assert!(
                    ws.state.borrow().pending_tx.is_none(),
                    "R8b: >16 KiB pending_tx 刷空后必须释放回 None"
                );
                assert!(matches!(
                    ws.recv_message(t, &mut rx).await,
                    Err(MidgeError::Closed)
                ));
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicBool>, Arc<AtomicUsize>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(CancelSendSession {
                addr: self.0,
                release: Arc::clone(&self.1),
                expected: Arc::clone(&self.2),
            })
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>, Arc<AtomicUsize>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_r3_r8b_cancel_send"
        }
        fn description(&self) -> &'static str {
            "WS R3 取消不毒化与 R8b 大缓冲自动释放回归"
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
                Arc::clone(&self.1),
                Arc::clone(&self.2),
            )))
        }
    }

    let cfg = EngineConfig {
        run_id: "test-ws-r3".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        conn_buf_cap: 8192,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, release, expected_frames), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
}

#[test]
fn ws_handshake_early_hints_subprotocol_and_oversized_streaming_send() {
    // 验证：103 Early Hints 跳过、子协议协商校验、以及 >256 KiB 超大流式帧发送。
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        // 连接 1：103 Early Hints + 101 + 合法子协议 + 320 KiB 大帧回环
        if let Some(mut s1) = accept_bounded(&listener, Duration::from_secs(5)) {
            let mut req = Vec::new();
            let mut tmp = [0u8; 1024];
            while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = s1.read(&mut tmp).unwrap();
                req.extend_from_slice(&tmp[..n]);
            }
            let req_str = String::from_utf8_lossy(&req);
            let key = req_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| v.trim().to_string())
                })
                .unwrap();
            let accept = compute_ws_accept(&key);
            let resp = format!(
                "HTTP/1.1 103 Early Hints\r\nLink: </app.js>; rel=preload\r\n\r\n\
                 HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                 Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: game.v1\r\n\r\n"
            );
            s1.write_all(resp.as_bytes()).unwrap();
            s1.flush().unwrap();

            let (op, body) = read_masked_client_frame(&mut s1);
            assert_eq!(op, OP_BINARY);
            assert_eq!(body.len(), 320 * 1024);
            assert!(body.iter().all(|&b| b == 0x5E));
            write_unmasked_server_frame(&mut s1, true, OP_BINARY, b"BIGOK");
        }
        // 连接 2：服务端返回未请求的子协议，握手必须失败
        if let Some(mut s2) = accept_bounded(&listener, Duration::from_secs(5)) {
            let mut req = Vec::new();
            let mut tmp = [0u8; 1024];
            while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = s2.read(&mut tmp).unwrap();
                req.extend_from_slice(&tmp[..n]);
            }
            let req_str = String::from_utf8_lossy(&req);
            let key = req_str
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("sec-websocket-key")
                        .then(|| v.trim().to_string())
                })
                .unwrap();
            let accept = compute_ws_accept(&key);
            let resp = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                 Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: unrequested\r\n\r\n"
            );
            s2.write_all(resp.as_bytes()).unwrap();
            s2.flush().unwrap();
        }
    });

    assert!(WsHandle::validate_handshake_args("127.0.0.1:80", "/room#frag", &[], false).is_err());
    assert!(WsHandle::validate_handshake_args("127.0.0.1:80", "/ws?a[]=1", &[], false).is_ok());

    struct HandshakeSession(std::net::SocketAddr, Arc<AtomicBool>);
    impl Resettable for HandshakeSession {
        fn reset(&mut self) {}
    }
    impl BotSession for HandshakeSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let ok = Arc::clone(&self.1);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let ws1 = ctx
                    .connect_ws(
                        self.0,
                        "127.0.0.1",
                        "/early",
                        &[("Sec-WebSocket-Protocol", "game.v1, chat")],
                        t,
                    )
                    .await?;
                let big = vec![0x5Eu8; 320 * 1024];
                ws1.send_binary(&big, t).await?;
                let mut rx = ReusableBuf::with_capacity(1024);
                let op = ws1.recv_message(t, &mut rx).await?;
                assert_eq!(op, WsOpcode::Binary);
                assert_eq!(rx.as_slice(), b"BIGOK");

                let bad = ctx
                    .connect_ws(
                        self.0,
                        "127.0.0.1",
                        "/badproto",
                        &[("Sec-WebSocket-Protocol", "game.v1")],
                        t,
                    )
                    .await;
                assert!(matches!(bad, Err(MidgeError::Protocol(_))));
                ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicBool>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(HandshakeSession(self.0, Arc::clone(&self.1)))
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_handshake_and_big"
        }
        fn description(&self) -> &'static str {
            "WS 103 Early Hints、子协议协商与超大流式发送回归"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _: &ValidatedEnv,
            _: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(F(self.0, Arc::clone(&self.1))))
        }
    }

    let ok = Arc::new(AtomicBool::new(false));
    let cfg = EngineConfig {
        run_id: "test-ws-hs".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, Arc::clone(&ok)), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ok.load(Ordering::Acquire));
}

#[cfg(feature = "tls")]
#[test]
fn wss_roundtrip_and_large_frame() {
    use crate::runtime::tls::{TlsConfig, test_server_cfg};

    let server_cfg = test_server_cfg();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut tcp) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let mut server = rustls::ServerConnection::new(server_cfg).unwrap();
        let mut stream = rustls::Stream::new(&mut server, &mut tcp);
        let _ = ws_server_handshake(&mut stream);
        let (op, body) = read_masked_client_frame(&mut stream);
        assert_eq!(op, OP_BINARY);
        assert_eq!(body.len(), 64 * 1024);
        write_unmasked_server_frame(&mut stream, true, OP_BINARY, b"WSSOK");
        write_unmasked_server_frame(&mut stream, true, OP_CLOSE, &1000u16.to_be_bytes());
        let (cl_op, _) = read_masked_client_frame(&mut stream);
        assert_eq!(cl_op, OP_CLOSE);
    });

    struct WssSession(std::net::SocketAddr, TlsConfig, Arc<AtomicBool>);
    impl Resettable for WssSession {
        fn reset(&mut self) {}
    }
    impl BotSession for WssSession {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut BotCtx,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
            let ok = Arc::clone(&self.2);
            Box::pin(async move {
                let t = Duration::from_secs(3);
                let wss = ctx
                    .connect_wss(self.0, "localhost", "/wss", &[], &self.1, t)
                    .await?;
                let payload = vec![0x33u8; 64 * 1024];
                wss.send_binary(&payload, t).await?;
                let mut rx = ReusableBuf::with_capacity(4096);
                let op = wss.recv_message(t, &mut rx).await?;
                assert_eq!(op, WsOpcode::Binary);
                assert_eq!(rx.as_slice(), b"WSSOK");
                assert!(matches!(
                    wss.recv_message(t, &mut rx).await,
                    Err(MidgeError::Closed)
                ));
                ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, TlsConfig, Arc<AtomicBool>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, _: u32) -> Box<dyn BotSession> {
            Box::new(WssSession(self.0, self.1.clone(), Arc::clone(&self.2)))
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "wss_roundtrip"
        }
        fn description(&self) -> &'static str {
            "WSS 加密 WebSocket 64 KiB 帧与优雅关闭回归"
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
            )))
        }
    }

    let ok = Arc::new(AtomicBool::new(false));
    let cfg = EngineConfig {
        run_id: "test-wss".to_string(),
        bots: 1,
        spawn_rate: 10.0,
        duration_sec: 5,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&C(addr, Arc::clone(&ok)), cfg, &MapEnv::new()).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ok.load(Ordering::Acquire));
}

#[test]
fn ws_streaming_write_with_concurrent_ping_never_livelocks_and_recv_flushes_after_cancel() {
    use crate::data::{Resettable, ReusableBuf};
    use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
    use crate::log::LogLevel;
    use crate::metrics::MetricRegistry;
    use crate::runner::{BotCase, BotSession, CaseFactory, EngineConfig, run_case};
    use crate::runtime::duplex::{Either2, select2};
    use std::future::Future;
    use std::net::TcpListener;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = std::thread::spawn(move || {
        // 连接 1（P0-1）：接收 320 KiB 流式大帧与并发 Ping，均回复确认
        let mut s1 = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let _ = ws_server_handshake(&mut s1);

        let (op_a, body_a) = read_masked_client_frame(&mut s1);
        assert_eq!(op_a, OP_BINARY);
        assert_eq!(body_a.len(), 320 * 1024);
        let (op_b, body_b) = read_masked_client_frame(&mut s1);
        assert_eq!(op_b, OP_PING);
        assert_eq!(body_b, b"hb");
        write_unmasked_server_frame(&mut s1, true, OP_TEXT, b"P0_OK");

        // 连接 2（P1-2）：等待客户端先挂起 recv_message 再取消 64 KiB 发送后由 recv_message 推完的帧
        let mut s2 = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let _ = ws_server_handshake(&mut s2);
        let (op_c, body_c) = read_masked_client_frame(&mut s2);
        assert_eq!(op_c, OP_BINARY);
        assert_eq!(body_c.len(), 64 * 1024);
        write_unmasked_server_frame(&mut s2, true, OP_TEXT, b"P1_OK");
    });

    struct S {
        addr: std::net::SocketAddr,
        bot_idx: u32,
        ws_ok: Arc<AtomicBool>,
        sibling_ticks: Arc<AtomicUsize>,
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
            let ws_ok = Arc::clone(&self.ws_ok);
            let sibling_ticks = Arc::clone(&self.sibling_ticks);
            Box::pin(async move {
                if bot_idx == 1 {
                    for _ in 0..5 {
                        ctx.sleep_ms(15).await?;
                        sibling_ticks.fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(());
                }

                // 场景 1（P0-1）：select2 同时驱动 320 KiB 流式发送与 Ping 发送
                let ws1 = ctx
                    .connect_ws(addr, "localhost", "/p0", &[], Duration::from_secs(2))
                    .await?;
                let big = vec![0xABu8; 320 * 1024];
                let big_fut = ws1.send_binary(&big, Duration::from_secs(2));
                let ping_fut = ws1.send_ping(b"hb", Duration::from_secs(2));
                match select2(big_fut, ping_fut).await {
                    Either2::First(res) => {
                        assert_eq!(res?, 320 * 1024);
                        ws1.send_ping(b"hb", Duration::from_secs(2)).await?;
                    }
                    Either2::Second(res) => {
                        res?;
                        assert_eq!(
                            ws1.send_binary(&big, Duration::from_secs(2)).await?,
                            320 * 1024
                        );
                    }
                }
                let mut out = ReusableBuf::with_capacity(64);
                assert_eq!(
                    ws1.recv_message(Duration::from_secs(2), &mut out).await?,
                    WsOpcode::Text
                );
                assert_eq!(out.as_slice(), b"P0_OK");
                drop(ws1);

                // 场景 2（P1-2）：先挂起 recv_message，再把 64 KiB 常规帧入队并取消，已挂起的 recv 必须唤醒并刷完
                let ws2 = ctx
                    .connect_ws(addr, "localhost", "/p1", &[], Duration::from_secs(2))
                    .await?;
                let mut out2 = ReusableBuf::with_capacity(64);
                let mut recv_fut = Box::pin(ws2.recv_message(Duration::from_secs(2), &mut out2));
                std::future::poll_fn(|cx| {
                    assert!(recv_fut.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;

                crate::runtime::coop::set_remaining_for_test(64, 1024);
                let frame64 = vec![0x55u8; 64 * 1024];
                {
                    let mut send_fut = Box::pin(ws2.send_binary(&frame64, Duration::from_secs(2)));
                    std::future::poll_fn(|cx| {
                        assert!(send_fut.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                }
                assert!(ws2.has_pending_write());
                assert_eq!(recv_fut.await?, WsOpcode::Text);
                assert_eq!(out2.as_slice(), b"P1_OK");
                ws_ok.store(true, Ordering::Release);
                Ok(())
            })
        }
    }
    struct F(std::net::SocketAddr, Arc<AtomicBool>, Arc<AtomicUsize>);
    impl CaseFactory for F {
        fn create_session(&self, _: u64, idx: u32) -> Box<dyn BotSession> {
            Box::new(S {
                addr: self.0,
                bot_idx: idx,
                ws_ok: Arc::clone(&self.1),
                sibling_ticks: Arc::clone(&self.2),
            })
        }
    }
    struct C(std::net::SocketAddr, Arc<AtomicBool>, Arc<AtomicUsize>);
    impl BotCase for C {
        fn name(&self) -> &'static str {
            "ws_p0_stream_and_p1_cancel"
        }
        fn description(&self) -> &'static str {
            "验证 WS 并发流式写不活锁且先挂起的 recv 可唤醒刷完取消后的 pending_tx"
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
                Arc::clone(&self.1),
                Arc::clone(&self.2),
            )))
        }
    }

    let ws_ok = Arc::new(AtomicBool::new(false));
    let sibling_ticks = Arc::new(AtomicUsize::new(0));
    let cfg = EngineConfig {
        run_id: "test-ws-p0-p1".to_string(),
        bots: 2,
        spawn_rate: 1000.0,
        duration_sec: 4,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(
        &C(addr, Arc::clone(&ws_ok), Arc::clone(&sibling_ticks)),
        cfg,
        &MapEnv::new(),
    )
    .unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(ws_ok.load(Ordering::Acquire));
    assert_eq!(sibling_ticks.load(Ordering::Relaxed), 5);
}

#[test]
fn ws_events_pull_roundtrip_heartbeat_message_and_deadline() {
    use crate::case_spec;
    use crate::runtime::events::{Deadline, Event, EventsConfig, WsEvents};
    use crate::script::script;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let srv = thread::spawn(move || {
        let Some(mut s) = accept_bounded(&listener, Duration::from_secs(5)) else {
            return;
        };
        let _ = ws_server_handshake(&mut s);
        let (op, body) = read_masked_client_frame(&mut s);
        assert_eq!(op, OP_BINARY);
        assert_eq!(body, b"HI");
        write_unmasked_server_frame(&mut s, true, OP_BINARY, b"OK");
        let (close_op, close_body) = read_masked_client_frame(&mut s);
        assert_eq!(close_op, OP_CLOSE);
        assert_eq!(close_body, [0x03, 0xE8, b'r', b'o', b't', b'a', b't', b'e']);
    });

    case_spec! {
        /// WS Pull event loop test.
        ws_events_test as WsEventsCfg {
            env {
                /// Target WS address
                target_addr: std::net::SocketAddr,
            }
        }
    }

    static GOT_OK: AtomicBool = AtomicBool::new(false);
    static GOT_DEADLINE: AtomicBool = AtomicBool::new(false);

    async fn run_ws(ctx: &mut BotCtx, cfg: &WsEventsCfg) -> Result<()> {
        let ws = ctx
            .connect_ws(
                cfg.target_addr,
                "127.0.0.1",
                "/ev",
                &[],
                Duration::from_secs(3),
            )
            .await?;
        let mut io = WsEvents::new(
            ctx,
            &ws,
            EventsConfig {
                idle_timeout: Some(Duration::from_secs(2)),
                heartbeat: Some(Duration::from_millis(20)),
                ..Default::default()
            },
        )?;
        let mut rx = ReusableBuf::with_capacity(4096);
        let mut sent = false;
        let end = Deadline::after(ctx, Duration::from_millis(100));
        loop {
            match io
                .next(ctx, Some(end), &mut rx, |op, payload| {
                    assert_eq!(op, WsOpcode::Binary);
                    Ok(payload.len())
                })
                .await?
            {
                Event::Heartbeat if !sent => {
                    ws.send_binary(b"HI", Duration::from_secs(2)).await?;
                    sent = true;
                }
                Event::Heartbeat => {}
                Event::Packet(len) => {
                    assert_eq!(len, 2);
                    GOT_OK.store(true, Ordering::Relaxed);
                }
                Event::Deadline => {
                    GOT_DEADLINE.store(true, Ordering::Relaxed);
                    break;
                }
                Event::Action | Event::Stopping => break,
            }
        }
        let too_long = ws
            .send_close_with(1000, &[b'x'; 124], Duration::from_secs(1))
            .await;
        assert!(matches!(too_long, Err(MidgeError::Protocol(_))));
        ws.send_close_with(1000, b"rotate", Duration::from_secs(2))
            .await?;
        Ok(())
    }

    let mut env = MapEnv::new();
    env.insert("WS_EVENTS_TEST_TARGET_ADDR", addr.to_string());
    let cfg = EngineConfig {
        run_id: "test-ws-events".to_string(),
        bots: 1,
        spawn_rate: 100.0,
        duration_sec: 4,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&script(run_ws), cfg, &env).unwrap();
    srv.join().unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    assert!(GOT_OK.load(Ordering::Relaxed));
    assert!(GOT_DEADLINE.load(Ordering::Relaxed));
}
