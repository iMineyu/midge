//! 端到端集成测试：结合本地 `midge-bench-server` 验证 TCP / UDP / HTTP 全链路压测、
//! 环境变量规范校验、无回包协议兼容、资源零泄漏与 Prometheus `/metrics` 导出。

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::Ordering;
use std::time::Duration;

use midge::env::MapEnv;
use midge::log::LogLevel;
use midge::runner::{EngineConfig, run_case};
use midge_bench_server::BenchServerHandle;
use midge_demo::build_demo_registry;
use midge_demo::cases::game_duplex::GameDuplexCase;
use midge_demo::cases::http_login::HttpLoginCase;
use midge_demo::cases::tcp_echo::TcpEchoCase;
use midge_demo::cases::udp_burst::UdpBurstCase;

#[test]
fn all_registered_cases_conform_to_env_schema_rules() {
    let registry = build_demo_registry();
    let mut names = Vec::new();
    for case in registry.iter() {
        let schema = case.env_schema();
        schema
            .validate_schema()
            .unwrap_or_else(|e| panic!("用例 `{}` 的环境变量规范校验失败: {e}", case.name()));
        let rendered = schema.render_description(case.description());
        assert!(rendered.contains(case.name()));
        assert!(
            !names.contains(&case.name()),
            "存在重复注册的用例名: {}",
            case.name()
        );
        names.push(case.name());
    }
    for required in ["tcp_echo", "game_duplex", "udp_burst", "http_login"] {
        assert!(
            names.contains(&required),
            "缺少预期黄金模板用例 `{required}`"
        );
    }
}

#[test]
fn e2e_game_duplex_heartbeat_pb_rpc_skip_streaming_and_graceful_logout() {
    let server = BenchServerHandle::start_ephemeral().expect("启动 Mock 服务端失败");
    let mut env = MapEnv::new();
    env.insert("GAME_DUPLEX_TARGET_ADDR", server.tcp_addr.to_string())
        .insert("GAME_DUPLEX_HEARTBEAT_MS", "60")
        .insert("GAME_DUPLEX_ACTION_MS", "30")
        .insert("GAME_DUPLEX_LOGIN_RATE", "5000")
        .insert("GAME_DUPLEX_TRIGGER_BIG_PUSH", "true");

    let cfg = EngineConfig {
        run_id: "test-game-duplex-001".to_string(),
        bots: 16,
        spawn_rate: 1000.0,
        duration_sec: 1,
        conn_buf_cap: 8 * 1024, // 刻意保持 8 KiB 默认上限，验证 24 KiB 广播走 SkipStreaming 零溢出！
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&GameDuplexCase, cfg, &env).expect("game_duplex 压测执行失败");
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.active_bots, 0);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
    assert_eq!(report.final_metrics.buf_pool_in_use, 0);
    assert!(report.final_metrics.rx_skipped_packets_total >= 16);
    assert!(server.counters.tcp_heartbeats_in.load(Ordering::Relaxed) >= 16);
    assert!(
        server.counters.tcp_logouts_in.load(Ordering::Relaxed) >= 16,
        "全部 16 个 Bot 应在优雅收尾窗口内完成登出（实测 {}）",
        server.counters.tcp_logouts_in.load(Ordering::Relaxed)
    );
    // 白名单槽位顺序：0=login, 1=heartbeat, 2=pb_rpc, 3=pb_rpc_untracked, 4=logout。
    let (login_tx, login_rx, login_lat) = report.final_metrics.protocol_slot_counts(0).unwrap();
    assert_eq!(login_tx, 16);
    assert_eq!(login_rx, 16);
    assert_eq!(login_lat, 16);
    let (rpc_tx, rpc_rx, rpc_lat) = report.final_metrics.protocol_slot_counts(2).unwrap();
    assert!(rpc_tx >= 16 && rpc_rx >= 16 && rpc_lat == rpc_rx);
    let (logout_tx, logout_rx, _) = report.final_metrics.protocol_slot_counts(4).unwrap();
    assert_eq!(
        logout_tx, 16,
        "全部 16 个 Bot 应发送登出包（实测 {logout_tx}）"
    );
    assert_eq!(
        logout_rx, 16,
        "全部 16 个 Bot 应在客户端收到登出确认 ACK（实测 {logout_rx}）"
    );
}

#[test]
fn e2e_tcp_echo_login_fire_and_forget_and_zero_conn_leak() {
    let server = BenchServerHandle::start_ephemeral().expect("启动 Mock 服务端失败");
    let mut env = MapEnv::new();
    env.insert("TCP_ECHO_TARGET_ADDR", server.tcp_addr.to_string())
        .insert("TCP_ECHO_INTERVAL_MS", "20")
        .insert("TCP_ECHO_LOGIN_RATE", "5000");

    let cfg = EngineConfig {
        run_id: "test-tcp-001".to_string(),
        bots: 32,
        spawn_rate: 1000.0,
        duration_sec: 1,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&TcpEchoCase, cfg, &env).expect("tcp_echo 压测执行失败");
    assert_eq!(report.run_id, "test-tcp-001");
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.active_bots, 0);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
    assert!(report.final_metrics.connect_ok_total >= 32);
    assert!(report.final_metrics.tx_packets_total > 200);
    assert!(report.final_metrics.rx_packets_total > 150);
    // 验证服务端确实收到了无回包协议包，且客户端零报错、无泄漏。
    assert!(
        server
            .counters
            .tcp_fire_and_forget_in
            .load(Ordering::Relaxed)
            > 0
    );
}

#[test]
fn e2e_udp_burst_batched_echo_and_zero_socket_leak() {
    let server = BenchServerHandle::start_ephemeral().expect("启动 Mock 服务端失败");
    let mut env = MapEnv::new();
    env.insert("UDP_BURST_TARGET_ADDR", server.udp_addr.to_string())
        .insert("UDP_BURST_INTERVAL_MS", "20")
        .insert("UDP_BURST_BATCH_COUNT", "4")
        .insert("UDP_BURST_WAIT_REPLY", "true");

    let cfg = EngineConfig {
        run_id: "test-udp-001".to_string(),
        bots: 16,
        spawn_rate: 1000.0,
        duration_sec: 1,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&UdpBurstCase, cfg, &env).expect("udp_burst 压测执行失败");
    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.active_udp_conns, 0);
    assert!(report.final_metrics.tx_packets_total >= 200);
    assert!(report.final_metrics.rx_packets_total >= 200);
    assert!(server.counters.udp_packets_in.load(Ordering::Relaxed) >= 200);
}

#[test]
fn e2e_http_login_keepalive_and_prometheus_scrape() {
    let server = BenchServerHandle::start_ephemeral().expect("启动 Mock 服务端失败");
    let mut env = MapEnv::new();
    env.insert("HTTP_LOGIN_TARGET_ADDR", server.http_addr.to_string())
        .insert("HTTP_LOGIN_INTERVAL_MS", "25");

    // 占用一个固定高端口或端口 0 自动分配？为了在运行中主动 scrape，先找一个本地可用端口。
    let probe_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind probe port");
    let metrics_addr = probe_listener.local_addr().expect("probe addr");
    drop(probe_listener);

    // 另起测试抓取线程，在压测运行中访问一次 `/metrics` 验证 run_id 与白名单指标格式。
    let scrape_thread = std::thread::spawn(move || {
        for _ in 0..40 {
            if let Ok(mut conn) =
                TcpStream::connect_timeout(&metrics_addr, Duration::from_millis(50))
            {
                let _ = conn.set_read_timeout(Some(Duration::from_millis(200)));
                let _ = conn.write_all(
                    b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                );
                let mut text = String::new();
                if conn.read_to_string(&mut text).is_ok() && text.contains("midge_active_bots") {
                    return Some(text);
                }
            }
            // 仅集成测试抓取线程短等端口就绪。
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(30));
        }
        None
    });

    let cfg = EngineConfig {
        run_id: "test-http-run-99".to_string(),
        bots: 16,
        spawn_rate: 1000.0,
        duration_sec: 1,
        log_level: LogLevel::Warn,
        metrics_addr: Some(metrics_addr),
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&HttpLoginCase, cfg, &env).expect("http_login 压测执行失败");
    let scraped = scrape_thread.join().expect("scrape thread panicked");

    assert_eq!(report.final_metrics.errors_total, 0);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
    assert!(report.final_metrics.tx_packets_total >= 100);
    assert!(server.counters.http_requests_in.load(Ordering::Relaxed) >= 100);

    let body = scraped.expect("未能从 Prometheus /metrics 端点抓到有效指标");
    assert!(body.contains("run_id=\"test-http-run-99\",case=\"http_login\""));
    assert!(body.contains("midge_protocol_packets_total{run_id=\"test-http-run-99\",case=\"http_login\",protocol=\"http_login\""));
    assert!(body.contains("midge_protocol_latency_seconds_bucket{run_id=\"test-http-run-99\",case=\"http_login\",protocol=\"http_ping\""));
    assert!(body.contains("midge_process_resident_memory_bytes"));
}

#[test]
fn e2e_reconnect_backoff_prevents_storm_and_leaks() {
    // 绑定并立刻释放一个本地端口，确保连接被拒绝以触发 Bot 重启与抖动退避逻辑。
    let dead_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind dead port");
    let dead_addr = dead_listener.local_addr().expect("dead addr");
    drop(dead_listener);

    let mut env = MapEnv::new();
    env.insert("TCP_ECHO_TARGET_ADDR", dead_addr.to_string())
        .insert("TCP_ECHO_TIMEOUT_MS", "200");

    let cfg = EngineConfig {
        run_id: "test-backoff-001".to_string(),
        bots: 16,
        spawn_rate: 1000.0,
        duration_sec: 1,
        backoff_base_ms: 100,
        backoff_max_ms: 400,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&TcpEchoCase, cfg, &env).expect("退避重启回归测试失败");
    // 确认确实触发了退避重启，且在抖动指数退避下不会发生空转死循环（1 秒内 16 个 Bot 重试次数受控）。
    assert!(report.final_metrics.bot_restarts_total >= 16);
    assert!(report.final_metrics.bot_restarts_total < 500);
    assert_eq!(report.final_metrics.active_bots, 0);
    assert_eq!(report.final_metrics.backoff_bots, 0);
    assert_eq!(report.final_metrics.active_tcp_conns, 0);
}

#[test]
fn e2e_staggered_ticker_keeps_live_packet_flow_smooth() {
    // 验证 StaggeredTicker 在真实网络运行中能够打散 64 个 Bot 的 200ms 周期发包，避免锯齿脉冲。
    let server = BenchServerHandle::start_ephemeral().expect("启动 Mock 服务端失败");
    let counters = std::sync::Arc::clone(&server.counters);

    let mut env = MapEnv::new();
    env.insert("UDP_BURST_TARGET_ADDR", server.udp_addr.to_string())
        .insert("UDP_BURST_INTERVAL_MS", "200")
        .insert("UDP_BURST_BATCH_COUNT", "1")
        .insert("UDP_BURST_WAIT_REPLY", "false");

    // 另起采样线程每 50ms 记录一次服务端收包增量，检验稳态区间波动受控。
    let sampler = std::thread::spawn(move || {
        let mut deltas = Vec::with_capacity(20);
        let mut prev = 0u64;
        for _ in 0..18 {
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(Duration::from_millis(50));
            let cur = counters.udp_packets_in.load(Ordering::Relaxed);
            deltas.push(cur.saturating_sub(prev));
            prev = cur;
        }
        deltas
    });

    let cfg = EngineConfig {
        run_id: "test-phase-smooth".to_string(),
        bots: 64,
        spawn_rate: 10_000.0,
        duration_sec: 1,
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };

    let report = run_case(&UdpBurstCase, cfg, &env).expect("相位平滑集成测试失败");
    let deltas = sampler.join().expect("sampler panicked");
    assert_eq!(report.final_metrics.errors_total, 0);

    // 取中间稳态窗口（跳过启动前 200ms 与末尾 200ms），理论每 50ms 约 16 包；
    // 若存在相位聚集则会表现为某 50ms 冲到 64 包而其余为 0 包。
    let steady = &deltas[4..14];
    let non_zero_slices = steady.iter().filter(|&&d| d > 0).count();
    let max_slice = steady.iter().copied().max().unwrap_or(0);
    assert!(
        non_zero_slices >= 8,
        "发包过于集中在个别时间片（存在相位同步）: {steady:?}"
    );
    assert!(
        max_slice < 40,
        "单个 50ms 时间片出现突发尖峰（未有效错峰）: {steady:?}"
    );
}
