//! 在同一主节点纪元内验证部分提交、断连时的变更拒绝，以及备机进程重启后对同一 WAL 尾部的补传。
use super::*;
use matching_domain::{CancelOrder, EngineEvent, OrderId, Side, UserId};
use matching_runtime::{Health, HealthDependency};
use std::io;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};

#[path = "standby_process.rs"]
mod standby_process;

const CLUSTER: ClusterId = ClusterId(137);
const SHARD_ID: ShardId = ShardId(138);
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_FRAME: usize = 32 * 1024 * 1024;

fn deadline() -> Instant {
    Instant::now().checked_add(TIMEOUT).unwrap()
}

fn eventually(mut check: impl FnMut() -> bool) {
    let until = deadline();
    while !check() {
        assert!(Instant::now() < until, "等待状态切换超时");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn enqueue<T>(mut submit: impl FnMut() -> Result<T, ShardError>) -> T {
    let until = deadline();
    loop {
        match submit() {
            Ok(reply) => return reply,
            Err(ShardError::Busy) if Instant::now() < until => std::thread::yield_now(),
            Err(other) => panic!("请求无法入队：{other:?}"),
        }
    }
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn authenticated_partial_commit_blocks_ingress_and_catches_up_in_same_epoch() {
    if let Some(root) = std::env::var_os(standby_process::PROCESS_ROOT) {
        standby_process::serve(std::path::Path::new(&root));
        return;
    }
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root =
        std::env::temp_dir().join(format!("tide-live-replica-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    for dir in [
        "primary-wal",
        "primary-manifest",
        "standby-wal",
        "standby-manifest",
        "gateway",
    ] {
        std::fs::create_dir(root.join(dir)).unwrap();
    }
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    let client = EtcdClient::new(endpoints, Duration::from_secs(3), true).unwrap();
    let (cluster, shard_id, market) = (CLUSTER, SHARD_ID, MarketId(139));
    let prefix = format!("/tide-test/live-replica/{}-{stamp}", std::process::id());
    let log = FencedLog::new(client.clone(), &prefix, cluster, shard_id).unwrap();
    let writer = log.acquire_bound(30, CLIENT_CERT).unwrap();
    let identity = writer.replica_identity();
    let (client_config, _) = replica_tls_configs();
    let mut standby = standby_process::Peer::start(&root, &prefix, identity, false);
    let reconnect_allowed = Arc::new(AtomicBool::new(false));
    let routes = RouteTable::new([MarketRoute {
        market_id: market,
        shard_id,
        route_epoch: 1,
        state: RouteState::Active,
    }])
    .unwrap();
    let math = MarketMath::try_new(0, 0, 0, 1, 1).unwrap();
    let policy = LimitReservePolicy::new((AssetId(1), 0), (AssetId(2), 0), math, 1, 1, 0).unwrap();
    let place = PlaceSupportConfig::new(
        RiskKeySet::new(
            1,
            [(
                1,
                ed25519_dalek::SigningKey::from_bytes(&[7; 32]).verifying_key(),
            )],
        )
        .unwrap(),
        [(market, policy)],
        PlaceLimits {
            active_orders: 8,
            terminal_history: 8,
            client_id_bytes: 32,
        },
    )
    .unwrap()
    .require_route_authority();
    let mut authority =
        EtcdRouteAuthority::create(client, &prefix, cluster, routes.clone()).unwrap();
    authority.acquire_lease(30).unwrap();

    std::thread::scope(|scope| {
        let addresses = root.clone();
        let connect = move |until: Instant| {
            let ready = if addresses.join("restarted").exists() {
                "restarted"
            } else {
                "initial"
            };
            let address = standby_process::address(&addresses, ready);
            let socket = TcpStream::connect_timeout(
                &address,
                until.saturating_duration_since(Instant::now()),
            )?;
            TlsReplicaStream::connect(
                socket,
                client_config.clone(),
                ServerName::try_from("server.test").unwrap(),
                SERVER_CERT,
                until,
            )
        };
        let initial = connect(deadline()).unwrap();
        let allowed = reconnect_allowed.clone();
        let mut shard = Shard::start_replicated_group_place_support(
            (shard_id, cluster),
            routes,
            vec![(market, QueuePriorityPolicy::try_new(100).unwrap())],
            (ReservationRegistry::new([]).unwrap(), LogicalTime::new(0)),
            (IdempotencyConfig::default(), identity.epoch, 8, place),
            (
                (root.join("primary-wal"), root.join("primary-manifest")),
                (2, 250_000),
            ),
            |local| {
                ReplicatedAppender::new_authenticated_reconnecting(
                    local,
                    initial,
                    writer,
                    MAX_FRAME,
                    Duration::from_secs(3),
                    move |until| {
                        if !allowed.load(Ordering::Acquire) {
                            return Err(io::Error::new(
                                io::ErrorKind::ConnectionRefused,
                                "备机仍离线",
                            ));
                        }
                        connect(until)
                    },
                )
            },
        )
        .unwrap();
        let handle = shard.handle();
        let coordinator =
            RouteCoordinator::with_authority(authority, vec![handle.clone()]).unwrap();
        let monitor = coordinator
            .start_monitor(Duration::from_millis(200))
            .unwrap();
        let health = Health::new(vec![handle.clone()]).unwrap();
        for dependency in [
            HealthDependency::Persistence,
            HealthDependency::Recovery,
            HealthDependency::Control,
        ] {
            health.set_healthy(dependency, true);
        }
        eventually(|| health.ready());
        let fee = fee_update_command(1, market);
        let maker = signed_limit_command(2, market, Side::Sell);
        let first = enqueue(|| handle.submit_command(fee.clone()));
        let tail = enqueue(|| handle.submit_command(maker.clone()));
        let fee_events = first.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(fee_events.seq, 1);
        assert!(
            handle.replication_blocked(),
            "部分回执已交付，未确认的后缀必须关闭准入"
        );
        assert!(!health.ready());
        let metrics = health.prometheus().unwrap();
        assert!(metrics.contains("engine_replication_blocked{shard_id=\"138\"} 1"));
        assert!(metrics.contains("engine_replication_lag{shard_id=\"138\"} 1"));
        assert_eq!(log.committed().unwrap(), 1);
        assert!(log.read_prepared(identity.epoch, 2).unwrap().is_some());
        assert!(log.read_digest_checkpoint(2).unwrap().is_none());
        assert!(matches!(
            tail.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        let mut cancel = maker.clone();
        cancel.command_id = CommandId(3);
        cancel.client_seq = 2;
        cancel.payload = Command::Cancel(CancelOrder {
            market_id: market,
            user_id: UserId(2),
            order_id: OrderId(2),
            client_order_id: None,
        });
        assert!(matches!(
            handle.submit_command(cancel.clone()),
            Err(ShardError::ReplicationUnavailable)
        ));
        // 先核对线协议拒绝，再允许会话断连屏障随本地在途批次排空。
        let (confirmed, rejection) = std::sync::mpsc::sync_channel(1);
        let gateway_shard = handle.clone();
        let gateway_dir = root.join("gateway");
        let gateway = scope.spawn(move || {
            tcp::assert_rejected(
                &gateway_dir,
                market,
                std::slice::from_ref(&gateway_shard),
                &[(1, 42, 5004)],
                false,
                || confirmed.send(()).unwrap(),
            )
        });
        rejection.recv_timeout(TIMEOUT).unwrap();
        assert!(
            enqueue(|| handle.order(market, OrderId(2)))
                .recv_timeout(TIMEOUT)
                .unwrap()
                .unwrap()
                .is_none()
        );
        let image = enqueue(|| handle.take_snapshot(123))
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(image.snapshot_seq(), 1);
        let mut expected = matching_runtime::EventHasher::new();
        for event in &fee_events.events {
            expected.update(event).unwrap()
        }
        let checkpoint = log.read_digest_checkpoint(1).unwrap().unwrap();
        assert_eq!(
            checkpoint.state_digest,
            image.state_digest(1024 * 1024).unwrap()
        );
        assert_eq!(checkpoint.event_hash, expected.clone().finish());
        assert!(matches!(
            tail.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        reconnect_allowed.store(true, Ordering::Release);
        standby.wait_for(&root.join("suffix-arrived"));
        // 备机已在连接上探测到数据，正在等待放行，尚未处理尾帧。此时主节点仍只能确认第一条。
        reconnect_allowed.store(false, Ordering::Release);
        assert_eq!(log.committed().unwrap(), 1);
        assert!(handle.replication_blocked());
        assert!(!health.ready());
        assert!(matches!(
            tail.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        std::fs::write(root.join("cut-ack"), []).unwrap();
        standby.wait_for(&root.join("ack-lost"));
        standby.kill_and_wait();

        assert_eq!(log.committed().unwrap(), 1);
        assert!(matches!(
            tail.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        // 新进程只从原备机磁盘和共享权威恢复，重新认证后重收未确认的尾帧。
        let mut restarted = standby_process::Peer::start(&root, &prefix, identity, true);
        reconnect_allowed.store(true, Ordering::Release);
        let placed = tail.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(placed.seq, 2);
        assert!(matches!(
            placed.events.last().unwrap().payload,
            EngineEvent::OrderOpened {
                order_id: OrderId(2)
            }
        ));
        for event in &placed.events {
            expected.update(event).unwrap()
        }
        eventually(|| health.ready());
        let metrics = health.prometheus().unwrap();
        assert!(metrics.contains("engine_replication_blocked{shard_id=\"138\"} 0"));
        assert!(metrics.contains("engine_replication_lag{shard_id=\"138\"} 0"));
        assert_eq!(log.committed().unwrap(), 2);
        let checkpoint = log.read_digest_checkpoint(2).unwrap().unwrap();
        assert_eq!(checkpoint.event_hash, expected.finish());
        let image = enqueue(|| handle.take_snapshot(456))
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(image.snapshot_seq(), 2);
        assert!(image.order(market, OrderId(2)).unwrap().is_some());
        assert_eq!(
            checkpoint.state_digest,
            image.state_digest(1024 * 1024).unwrap()
        );
        gateway.join().unwrap();
        let duplicate = enqueue(|| handle.submit_command(maker.clone()))
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        assert!(duplicate.deduplicated);
        assert_eq!(duplicate.seq, 2);
        reconnect_allowed.store(false, Ordering::Release);
        let cancelled = enqueue(|| handle.submit_command(cancel.clone()))
            .recv_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.seq, 3);
        assert_eq!(log.committed().unwrap(), 3);
        // 最后一条确认后备机关闭连接。即使没有新命令，心跳也必须关闭准入。
        eventually(|| handle.replication_blocked());
        assert!(!health.ready());
        assert!(
            health
                .prometheus()
                .unwrap()
                .contains("engine_replication_lag{shard_id=\"138\"} 0")
        );
        assert!(matches!(
            handle.submit_command(cancel.clone()),
            Err(ShardError::ReplicationUnavailable)
        ));
        let alerts = handle.take_diagnostics();
        assert!(alerts.iter().any(|e| e.kind
            == matching_runtime::DiagnosticKind::ReplicationBlocked
            && e.shard_seq == Some(3)));
        reconnect_allowed.store(true, Ordering::Release);
        eventually(|| health.ready());
        assert_eq!(
            enqueue(|| handle.barrier(98))
                .recv_timeout(TIMEOUT)
                .unwrap(),
            (98, 3)
        );
        std::fs::write(root.join("finish"), []).unwrap();
        shard.shutdown(TIMEOUT).unwrap();
        drop(monitor);
        restarted.wait_for_exit();
    });
    let mut recovered = Vec::new();
    for node in ["primary", "standby"] {
        recovered.push(
            matching_persistence::recover_local(
                root.join(format!("{node}-wal")),
                root.join(format!("{node}-manifest")),
                0,
                cluster.0,
                shard_id.0,
            )
            .unwrap(),
        );
    }
    assert_eq!(recovered[0], recovered[1]);
    assert_eq!(
        recovered[0]
            .iter()
            .map(|r| (r.shard_seq, r.command_id, r.epoch))
            .collect::<Vec<_>>(),
        [
            (1, 1, identity.epoch),
            (2, 2, identity.epoch),
            (3, 3, identity.epoch)
        ]
    );
    let target = root.canonicalize().unwrap();
    assert_eq!(
        target.parent(),
        Some(std::env::temp_dir().canonicalize().unwrap().as_path())
    );
    assert!(
        target
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("tide-live-replica-")
    );
    std::fs::remove_dir_all(target).unwrap();
}
