use super::*;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

fn read_framed(stream: &mut TcpStream) -> io::Result<ClusterEnvelope> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    decode_envelope(&body).map_err(|e| io::Error::other(e.to_string()))
}

fn write_framed(stream: &mut TcpStream, env: &ClusterEnvelope) -> io::Result<()> {
    let body = encode_envelope(env);
    stream.write_all(&(body.len() as u32).to_be_bytes())?;
    stream.write_all(&body)?;
    stream.flush()
}

fn accept_bounded(listener: &TcpListener, timeout: Duration) -> Option<TcpStream> {
    let _ = listener.set_nonblocking(true);
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((s, _)) => {
                let _ = s.set_nonblocking(false);
                let _ = s.set_read_timeout(Some(timeout));
                let _ = s.set_write_timeout(Some(timeout));
                return Some(s);
            }
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return None;
                }
                #[allow(clippy::disallowed_methods)]
                thread::sleep(Duration::from_millis(2));
            }
            Err(_) => return None,
        }
    }
}

fn sample_reg_info(run_id: &str, inst: &str) -> ClusterRegisterInfo {
    ClusterRegisterInfo {
        run_id: run_id.to_string(),
        instance_id: inst.to_string(),
        case_name: "game_duplex".to_string(),
        cluster_role: "worker".to_string(),
        bot_id_start: 1,
        target_bots: 100,
        labels: HashMap::new(),
    }
}

#[test]
fn proto3_wire_roundtrip_and_validation() {
    let mut labels = HashMap::new();
    labels.insert("zone".to_string(), "cn-1".to_string());
    let mut shared_kv = HashMap::new();
    shared_kv.insert("match_mode".to_string(), "ranked".to_string());

    let cases = vec![
        EnvelopePayload::RegisterReq(ClusterRegisterInfo {
            run_id: "run-1".to_string(),
            instance_id: "node-a".to_string(),
            case_name: "game_duplex".to_string(),
            cluster_role: "host".to_string(),
            bot_id_start: 1001,
            target_bots: 2000,
            labels,
        }),
        EnvelopePayload::RegisterResp {
            accepted: true,
            error_message: String::new(),
            heartbeat_interval_ms: 1500,
            shared_kv,
        },
        EnvelopePayload::HeartbeatReq(ClusterHeartbeat {
            active_bots: 1998,
            active_connections: 1998,
            tx_packets_total: 123_456,
            rx_packets_total: 123_450,
            errors_total: 2,
        }),
        EnvelopePayload::HeartbeatResp {
            server_time_ms: 1_700_000_000_000,
        },
        EnvelopePayload::BarrierArriveReq {
            barrier_name: "login_done".to_string(),
            ready_bots: 2000,
        },
        EnvelopePayload::BarrierReleased(BarrierRelease {
            barrier_name: "login_done".to_string(),
            total_ready_bots: 4000,
            attachment: b"go!".to_vec(),
        }),
        EnvelopePayload::BroadcastEvent(ClusterBroadcast {
            topic: "room_created".to_string(),
            target_role: "joiner".to_string(),
            body: vec![1, 2, 3, 4],
        }),
        EnvelopePayload::ControlCommand(ClusterCommand::UpdateRate {
            rate_limit_per_sec: 5000,
        }),
        EnvelopePayload::ControlCommand(ClusterCommand::GracefulStop {
            reason: "done".to_string(),
        }),
        EnvelopePayload::ControlCommand(ClusterCommand::PauseSpawn),
        EnvelopePayload::ControlCommand(ClusterCommand::ResumeSpawn),
        EnvelopePayload::ControlAck {
            command_seq: 99,
            ok: true,
            message: "ok".to_string(),
        },
    ];

    for (idx, payload) in cases.into_iter().enumerate() {
        let env = ClusterEnvelope {
            seq: idx as u64 + 1,
            timestamp_ms: 1_700_000_000_123,
            run_id: "run-1".to_string(),
            instance_id: "node-a".to_string(),
            payload,
        };
        let bytes = encode_envelope(&env);
        let decoded = decode_envelope(&bytes).expect("roundtrip 解码必须成功");
        assert_eq!(decoded.seq, env.seq);
        assert_eq!(decoded.timestamp_ms, env.timestamp_ms);
        assert_eq!(decoded.run_id, env.run_id);
        assert_eq!(decoded.instance_id, env.instance_id);
    }

    // 缺少 payload 必须报错
    assert!(decode_envelope(&[]).is_err());
    // 非法 UTF-8 run_id 必须报 Protocol 错误
    let mut bad_utf8 = Vec::new();
    put_bytes(&mut bad_utf8, 3, &[0xFF, 0xFE]);
    assert!(matches!(
        decode_envelope(&bad_utf8),
        Err(MidgeError::Protocol(_))
    ));
}

#[test]
fn tcp_cluster_bus_two_instances_barrier_broadcast_and_stop_command() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let a = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let b = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let mut s1 = None;
        let mut s2 = None;

        for mut s in [a, b] {
            let req = read_framed(&mut s).unwrap();
            assert!(matches!(req.payload, EnvelopePayload::RegisterReq(_)));
            let inst = req.instance_id.clone();
            let mut kv = HashMap::new();
            kv.insert("env".to_string(), "staging".to_string());
            write_framed(
                &mut s,
                &ClusterEnvelope {
                    seq: req.seq,
                    timestamp_ms: now_unix_ms(),
                    run_id: req.run_id,
                    instance_id: "coord".to_string(),
                    payload: EnvelopePayload::RegisterResp {
                        accepted: true,
                        error_message: String::new(),
                        heartbeat_interval_ms: 500,
                        shared_kv: kv,
                    },
                },
            )
            .unwrap();
            if inst == "inst-1" {
                s1 = Some(s);
            } else {
                s2 = Some(s);
            }
        }
        let mut s1 = s1.expect("inst-1 connected");
        let mut s2 = s2.expect("inst-2 connected");

        // 栅栏同步：收集两实例到达并统一放行
        let b1 = read_framed(&mut s1).unwrap();
        let b2 = read_framed(&mut s2).unwrap();
        let total = match (&b1.payload, &b2.payload) {
            (
                EnvelopePayload::BarrierArriveReq { ready_bots: r1, .. },
                EnvelopePayload::BarrierArriveReq { ready_bots: r2, .. },
            ) => r1 + r2,
            other => panic!("unexpected barrier payloads: {other:?}"),
        };
        for s in [&mut s1, &mut s2] {
            write_framed(
                s,
                &ClusterEnvelope {
                    seq: 10,
                    timestamp_ms: now_unix_ms(),
                    run_id: "run-sync-1".to_string(),
                    instance_id: "coord".to_string(),
                    payload: EnvelopePayload::BarrierReleased(BarrierRelease {
                        barrier_name: "all_logged_in".to_string(),
                        total_ready_bots: total,
                        attachment: b"fire".to_vec(),
                    }),
                },
            )
            .unwrap();
        }

        // 转发广播事件 s1 -> s2，并下发 GracefulStop
        let ev = read_framed(&mut s1).unwrap();
        write_framed(&mut s2, &ev).unwrap();
        write_framed(
            &mut s2,
            &ClusterEnvelope {
                seq: 77,
                timestamp_ms: now_unix_ms(),
                run_id: "run-sync-1".to_string(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::ControlCommand(ClusterCommand::GracefulStop {
                    reason: "test_complete".to_string(),
                }),
            },
        )
        .unwrap();

        let ack = read_framed(&mut s2).unwrap();
        match ack.payload {
            EnvelopePayload::ControlAck {
                command_seq, ok, ..
            } => {
                assert_eq!(command_seq, 77);
                assert!(ok);
            }
            other => panic!("expected ControlAck, got {other:?}"),
        }
    });

    let c1_handle = thread::spawn(move || {
        let mut c1 =
            TcpClusterBusClient::connect(addr, "run-sync-1", "inst-1", Duration::from_secs(2))
                .unwrap();
        let kv = c1
            .register(&sample_reg_info("run-sync-1", "inst-1"))
            .unwrap();
        assert_eq!(kv.get("env").map(String::as_str), Some("staging"));
        assert_eq!(c1.heartbeat_interval_ms(), 500);
        let rel = c1
            .wait_barrier("all_logged_in", 1000, Duration::from_secs(3))
            .unwrap();
        assert_eq!(rel.total_ready_bots, 2000);
        assert_eq!(rel.attachment, b"fire");
        c1.publish(&ClusterBroadcast {
            topic: "room".to_string(),
            target_role: "worker".to_string(),
            body: b"room-42".to_vec(),
        })
        .unwrap();
        // publish 为只入队，显式 flush 推向网络
        assert!(c1.has_pending_write());
        c1.flush_pending_write().unwrap();
    });

    let mut c2 =
        TcpClusterBusClient::connect(addr, "run-sync-1", "inst-2", Duration::from_secs(2)).unwrap();
    c2.register(&sample_reg_info("run-sync-1", "inst-2"))
        .unwrap();
    let rel = c2
        .wait_barrier("all_logged_in", 1000, Duration::from_secs(3))
        .unwrap();
    assert_eq!(rel.total_ready_bots, 2000);

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut got_event = None;
    let mut got_stop = None;
    while Instant::now() < deadline && (got_event.is_none() || got_stop.is_none()) {
        c2.pump().unwrap();
        if got_event.is_none() {
            got_event = c2.poll_event();
        }
        if got_stop.is_none() {
            got_stop = c2.poll_command_with_seq();
        }
        if got_event.is_none() || got_stop.is_none() {
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(got_event.unwrap().body, b"room-42");
    let (cmd_seq, cmd) = got_stop.unwrap();
    assert_eq!(cmd_seq, 77);
    assert!(matches!(cmd, ClusterCommand::GracefulStop { .. }));
    c2.ack_command(cmd_seq, true, "draining").unwrap();

    c1_handle.join().unwrap();
    server.join().unwrap();
}

#[test]
fn cluster_bad_frame_never_jams_subsequent_stop() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        // 1. 合法帧长但内部是非法 payload（缺少 payload 的空消息）
        s.write_all(&0u32.to_be_bytes()).unwrap();
        // 2. 紧随其后的正常 GracefulStop 必须仍能被解出
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: 55,
                timestamp_ms: now_unix_ms(),
                run_id: "run-bad".to_string(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::ControlCommand(ClusterCommand::GracefulStop {
                    reason: "after_bad".to_string(),
                }),
            },
        )
        .unwrap();
    });

    let mut c =
        TcpClusterBusClient::connect(addr, "run-bad", "inst-1", Duration::from_secs(2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut saw_err = false;
    let mut got_stop = false;
    while Instant::now() < deadline && !got_stop {
        if c.pump().is_err() {
            saw_err = true;
        }
        if let Some((seq, ClusterCommand::GracefulStop { reason })) = c.poll_command_with_seq() {
            assert_eq!(seq, 55);
            assert_eq!(reason, "after_bad");
            got_stop = true;
        }
        #[allow(clippy::disallowed_methods)]
        thread::sleep(Duration::from_millis(5));
    }
    assert!(saw_err);
    assert!(got_stop);
    server.join().unwrap();
}

#[test]
fn cluster_half_close_preserves_ack_and_detects_truncated_eof() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: 88,
                timestamp_ms: now_unix_ms(),
                run_id: "run-hc".to_string(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::ControlCommand(ClusterCommand::GracefulStop {
                    reason: "half_close".to_string(),
                }),
            },
        )
        .unwrap();
        // 追加 2 字节截断半帧后仅关闭写半边，服务端仍等待客户端发回 ACK + 尾条广播
        s.write_all(&[0x00, 0x01]).unwrap();
        s.flush().unwrap();
        s.shutdown(std::net::Shutdown::Write).unwrap();

        let ack = read_framed(&mut s).unwrap();
        assert!(matches!(
            ack.payload,
            EnvelopePayload::ControlAck {
                command_seq: 88,
                ok: true,
                ..
            }
        ));
        let tail = read_framed(&mut s).unwrap();
        match tail.payload {
            EnvelopePayload::BroadcastEvent(ev) => assert_eq!(ev.body, b"bye"),
            other => panic!("expected tail broadcast, got {other:?}"),
        }
    });

    let mut c =
        TcpClusterBusClient::connect(addr, "run-hc", "inst-hc", Duration::from_secs(2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut saw_trunc = false;
    let mut got_cmd = None;
    while Instant::now() < deadline && (got_cmd.is_none() || !saw_trunc) {
        if let Err(MidgeError::Io(ref e)) = c.pump()
            && e.kind() == io::ErrorKind::UnexpectedEof
        {
            saw_trunc = true;
        }
        if got_cmd.is_none() {
            got_cmd = c.poll_command_with_seq();
        }
        #[allow(clippy::disallowed_methods)]
        thread::sleep(Duration::from_millis(5));
    }
    assert!(saw_trunc, "对端半关闭伴随截断半帧必须报 UnexpectedEof");
    assert_eq!(got_cmd.unwrap().0, 88);
    assert!(c.can_write(), "对端读半关闭后写半边必须仍保持可写");

    c.ack_command(88, true, "ok").unwrap();
    c.publish(&ClusterBroadcast {
        topic: "exit".to_string(),
        target_role: "coord".to_string(),
        body: b"bye".to_vec(),
    })
    .unwrap();
    c.flush_pending_write().unwrap();
    server.join().unwrap();
}

#[test]
fn cluster_ack_preempts_queued_broadcasts_and_distinguishes_overflow_vs_backpressure() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        release_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        // 第一帧必须是插队的 ControlAck，而非先入队的普通广播
        let first = read_framed(&mut s).unwrap();
        assert!(
            matches!(
                first.payload,
                EnvelopePayload::ControlAck {
                    command_seq: 999,
                    ok: true,
                    ..
                }
            ),
            "高优先级 ACK 必须抢占未开始写出的普通广播，实际收到: {:?}",
            first.payload
        );
    });

    let mut c =
        TcpClusterBusClient::connect(addr, "run-prio", "inst-1", Duration::from_secs(2)).unwrap();

    // 1. 单帧 > 1 MiB 返回 BufOverflow
    let huge = ClusterBroadcast {
        topic: "t".to_string(),
        target_role: "r".to_string(),
        body: vec![b'x'; MAX_CLUSTER_FRAME_BYTES + 1],
    };
    assert!(matches!(
        c.publish(&huge),
        Err(MidgeError::BufOverflow { .. })
    ));

    // 2. 连续入队 > 2 MiB 普通广播（publish 只入队不刷写）触发 Backpressure
    let chunk = ClusterBroadcast {
        topic: "b".to_string(),
        target_role: "r".to_string(),
        body: vec![b'a'; 512 * 1024],
    };
    let mut enqueued = 0usize;
    let mut hit_backpressure = false;
    for _ in 0..8 {
        match c.publish(&chunk) {
            Ok(()) => enqueued += 1,
            Err(MidgeError::Backpressure) => {
                hit_backpressure = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other}"),
        }
    }
    assert!(enqueued >= 3);
    assert!(
        hit_backpressure,
        "写队列满 2 MiB 必须返回 MidgeError::Backpressure"
    );

    // 3. 高优先级 ACK 立即抢占未开始写出的普通广播并发往对端
    c.ack_command(999, true, "preempt").unwrap();
    release_tx.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn cluster_command_cap_applies_read_backpressure_without_dropping_65th_stop() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        for seq in 1..=64u64 {
            write_framed(
                &mut s,
                &ClusterEnvelope {
                    seq,
                    timestamp_ms: now_unix_ms(),
                    run_id: "run-cap".to_string(),
                    instance_id: "coord".to_string(),
                    payload: EnvelopePayload::ControlCommand(ClusterCommand::UpdateRate {
                        rate_limit_per_sec: 100 + seq,
                    }),
                },
            )
            .unwrap();
        }
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: 65,
                timestamp_ms: now_unix_ms(),
                run_id: "run-cap".to_string(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::ControlCommand(ClusterCommand::GracefulStop {
                    reason: "65th".to_string(),
                }),
            },
        )
        .unwrap();
    });

    let mut c =
        TcpClusterBusClient::connect(addr, "run-cap", "inst-1", Duration::from_secs(2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut got = Vec::new();
    while Instant::now() < deadline && got.len() < 65 {
        let _ = c.pump();
        while let Some(item) = c.poll_command_with_seq() {
            got.push(item);
        }
        if got.len() < 65 {
            #[allow(clippy::disallowed_methods)]
            thread::sleep(Duration::from_millis(5));
        }
    }
    assert_eq!(got.len(), 65);
    assert_eq!(got[64].0, 65);
    assert!(matches!(got[64].1, ClusterCommand::GracefulStop { .. }));
    server.join().unwrap();
}

#[test]
fn cluster_registered_client_forbids_identity_switch_and_duration_max_safe() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let req = read_framed(&mut s).unwrap();
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: req.seq,
                timestamp_ms: now_unix_ms(),
                run_id: req.run_id,
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::RegisterResp {
                    accepted: true,
                    error_message: String::new(),
                    heartbeat_interval_ms: 1000,
                    shared_kv: HashMap::new(),
                },
            },
        )
        .unwrap();
        // 放行 Duration::MAX 栅栏
        let b = read_framed(&mut s).unwrap();
        assert!(matches!(
            b.payload,
            EnvelopePayload::BarrierArriveReq { .. }
        ));
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: 2,
                timestamp_ms: now_unix_ms(),
                run_id: "run-id-1".to_string(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::BarrierReleased(BarrierRelease {
                    barrier_name: "max_dur".to_string(),
                    total_ready_bots: 1,
                    attachment: Vec::new(),
                }),
            },
        )
        .unwrap();
    });

    let mut c =
        TcpClusterBusClient::connect(addr, "run-id-1", "inst-1", Duration::from_secs(2)).unwrap();
    c.register(&sample_reg_info("run-id-1", "inst-1")).unwrap();
    // 已注册连接尝试切换身份必须返回 Protocol 错误
    let switch_err = c
        .register(&sample_reg_info("run-id-2", "inst-2"))
        .unwrap_err();
    assert!(matches!(switch_err, MidgeError::Protocol(_)));

    // Duration::MAX 不得触发 Instant::now() + timeout 溢出 panic
    let rel = c.wait_barrier("max_dur", 1, Duration::MAX).unwrap();
    assert_eq!(rel.total_ready_bots, 1);
    server.join().unwrap();
}

#[test]
fn cluster_runner_end_to_end_commands_pause_resume_and_exit_drain() {
    use crate::data::Resettable;
    use crate::env::{EnvSchema, MapEnv, ValidatedEnv};
    use crate::log::LogLevel;
    use crate::metrics::MetricRegistry;
    use crate::runner::{BotCase, BotSession, CaseFactory, EngineConfig, run_case};
    use std::future::Future;
    use std::pin::Pin;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_acks = Arc::new(Mutex::new(Vec::<(u64, bool)>::new()));
    let seen_tail = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
    let seen_acks_bg = Arc::clone(&seen_acks);
    let seen_tail_bg = Arc::clone(&seen_tail);

    let server = thread::spawn(move || {
        let mut s = accept_bounded(&listener, Duration::from_secs(3)).unwrap();
        let reg = read_framed(&mut s).unwrap();
        write_framed(
            &mut s,
            &ClusterEnvelope {
                seq: reg.seq,
                timestamp_ms: now_unix_ms(),
                run_id: reg.run_id.clone(),
                instance_id: "coord".to_string(),
                payload: EnvelopePayload::RegisterResp {
                    accepted: true,
                    error_message: String::new(),
                    heartbeat_interval_ms: 1000,
                    shared_kv: HashMap::new(),
                },
            },
        )
        .unwrap();

        // 下发 PauseSpawn -> UpdateRate -> ResumeSpawn -> GracefulStop
        for (seq, cmd) in [
            (101u64, ClusterCommand::PauseSpawn),
            (
                102,
                ClusterCommand::UpdateRate {
                    rate_limit_per_sec: 500,
                },
            ),
            (103, ClusterCommand::ResumeSpawn),
        ] {
            write_framed(
                &mut s,
                &ClusterEnvelope {
                    seq,
                    timestamp_ms: now_unix_ms(),
                    run_id: reg.run_id.clone(),
                    instance_id: "coord".to_string(),
                    payload: EnvelopePayload::ControlCommand(cmd),
                },
            )
            .unwrap();
        }

        // 等收到 Bot 发出的广播后再发 GracefulStop
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut stop_sent = false;
        while Instant::now() < deadline {
            match read_framed(&mut s) {
                Ok(env) => match env.payload {
                    EnvelopePayload::ControlAck {
                        command_seq, ok, ..
                    } => {
                        seen_acks_bg.lock().unwrap().push((command_seq, ok));
                        if command_seq == 104 {
                            break;
                        }
                    }
                    EnvelopePayload::BroadcastEvent(ev) => {
                        seen_tail_bg.lock().unwrap().push(ev.body);
                        if !stop_sent {
                            stop_sent = true;
                            write_framed(
                                &mut s,
                                &ClusterEnvelope {
                                    seq: 104,
                                    timestamp_ms: now_unix_ms(),
                                    run_id: reg.run_id.clone(),
                                    instance_id: "coord".to_string(),
                                    payload: EnvelopePayload::ControlCommand(
                                        ClusterCommand::GracefulStop {
                                            reason: "e2e_done".to_string(),
                                        },
                                    ),
                                },
                            )
                            .unwrap();
                        }
                    }
                    _ => {}
                },
                Err(_) => break,
            }
        }
    });

    struct ClusterTestBot;
    impl Resettable for ClusterTestBot {
        fn reset(&mut self) {}
    }
    impl BotSession for ClusterTestBot {
        fn run<'a>(
            &'a mut self,
            ctx: &'a mut crate::runtime::BotCtx,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> {
            Box::pin(async move {
                ctx.cluster_publish("ready", "coord", b"bot-alive".to_vec())?;
                while !ctx.is_stopping() {
                    let _ = ctx.sleep(Duration::from_millis(20)).await;
                }
                Ok(())
            })
        }
    }
    struct ClusterTestFactory;
    impl CaseFactory for ClusterTestFactory {
        fn configure_limiters(&self, register: &mut dyn FnMut(&str, f64, u32)) {
            register("login", 100.0, 10);
        }
        fn create_session(&self, _id: u64, _idx: u32) -> Box<dyn BotSession> {
            Box::new(ClusterTestBot)
        }
    }
    struct ClusterTestCase;
    impl BotCase for ClusterTestCase {
        fn name(&self) -> &'static str {
            "cluster_e2e_test"
        }
        fn description(&self) -> &'static str {
            "验证集群指令、Pause/Resume 与退出排空"
        }
        fn env_schema(&self) -> EnvSchema {
            EnvSchema::for_case(self.name())
        }
        fn build_factory(
            &self,
            _env: &ValidatedEnv,
            _metrics: &MetricRegistry,
        ) -> Result<Box<dyn CaseFactory>> {
            Ok(Box::new(ClusterTestFactory))
        }
    }

    let cfg = EngineConfig {
        run_id: "run-e2e-cluster".to_string(),
        instance_id: "inst-e2e".to_string(),
        bots: 4,
        spawn_rate: 100.0,
        duration_sec: 5,
        cluster_addr: Some(addr),
        log_level: LogLevel::Warn,
        summary_interval_sec: 0,
        install_signal_handlers: false,
        ..EngineConfig::default()
    };
    let report = run_case(&ClusterTestCase, cfg, &MapEnv::new()).unwrap();
    assert_eq!(report.final_metrics.errors_total, 0);
    server.join().unwrap();

    let acks = seen_acks.lock().unwrap();
    for seq in [101u64, 102, 103, 104] {
        assert!(
            acks.contains(&(seq, true)),
            "缺少指令 seq={seq} 的成功 ACK: {acks:?}"
        );
    }
    assert!(!seen_tail.lock().unwrap().is_empty());
}
