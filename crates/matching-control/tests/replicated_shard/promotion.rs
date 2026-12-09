//! 验证原备机持久前缀的晋升与事件补发，以及摘要不符、缺少必需消费者配置时的拒绝。
use super::*;
use matching_control::{ManualPromotion, PromotionConfig, PromotionRole};

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn former_standby_promotes_its_durable_unacknowledged_prefix() {
    role_swap(None);
}

#[derive(Clone, Copy)]
enum Fault {
    /// 管理员指定了实际旧主纪元，来源备机却落后一个任期。
    StaleSource,
    /// 双摘要正确但尚未配置必需消费者。
    MissingSinks,
    /// 篡改独立影子状态摘要。
    State,
    /// 篡改独立有序事件哈希。
    Events,
    /// 影子节点落盘另一条合法命令，在相同序号得到不同的重放结果。
    DivergentWal,
    /// 替换备机的 WAL 比原备机多一条记录，该记录只在权威端登记了旧主复制意图。
    Ahead,
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn promotion_halts_on_state_or_event_divergence_or_extra_replica_tail() {
    for fault in [Fault::State, Fault::Events, Fault::Ahead] {
        role_swap(Some(fault));
    }
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn divergent_shadow_wal_blocks_promotion_and_reports_digest_fault() {
    role_swap(Some(Fault::DivergentWal));
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn stale_standby_cannot_consume_epoch_or_adopt_its_own_shorter_floor() {
    role_swap(Some(Fault::StaleSource));
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn promotion_stays_blocked_when_publication_cannot_restore_required_sinks() {
    role_swap(Some(Fault::MissingSinks));
}

fn role_swap(fault: Option<Fault>) {
    use matching_persistence::{DurableAppender, WalRecord};
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("tide-promote-{}-{stamp}", std::process::id());
    let root = std::env::temp_dir().join(&name);
    let source = root.join("candidate");
    let replacement = root.join("replacement");
    for dir in [&source, &replacement] {
        for child in ["wal", "manifest", "snapshots"] {
            std::fs::create_dir_all(dir.join(child)).unwrap();
        }
    }
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    let client = EtcdClient::new(endpoints, Duration::from_secs(3), true).unwrap();
    let cluster = ClusterId(if fault.is_some() { 182 } else { 181 });
    let shard = ShardId(14);
    let market = MarketId(3);
    let log = FencedLog::new(client.clone(), &format!("/{name}"), cluster, shard).unwrap();
    let cursors =
        matching_control::CursorStore::new(client.clone(), &format!("/{name}"), cluster, shard)
            .unwrap();
    if !matches!(fault, Some(Fault::MissingSinks)) {
        cursors.set_required_sinks(None, &[7]).unwrap();
    }
    let mut old = log.acquire_bound(30, CLIENT_CERT).unwrap();
    let before = old.replica_identity();
    let deadline = || Instant::now() + Duration::from_secs(8);
    old.initialize_genesis_protocol(deadline()).unwrap();
    let config = DurabilityConfig {
        profile: Profile::Development,
        mode: DurabilityMode::FsyncEach,
        replication: ReplicationMode::LocalDurable,
        crash_recovery_required: true,
        ha_enabled: false,
        allow_data_loss_on_failover: false,
    };
    let record = |id: u64| WalRecord {
        cluster_id: cluster.0,
        shard_id: shard.0,
        epoch: before.epoch,
        flags: 0,
        shard_seq: id,
        engine_time: 0,
        command_id: u128::from(id),
        payload: matching_domain::encode_wal_command(&fee_update_command(u128::from(id), market))
            .unwrap(),
    };
    for seq in [1, 2] {
        old.prepare(&record(seq)).unwrap();
    }
    // 来源备机只同步第一条；第二条虽有旧主意图，却没有备机持久证明。
    let create_replica = |dir: &std::path::Path, records: &[WalRecord]| {
        let mut local = RegisteredAppender::new(
            SegmentWriter::new(dir.join("wal"), 4096).unwrap(),
            ManifestManager::<FileManifestStorage>::open(dir.join("manifest")).unwrap(),
        )
        .unwrap();
        for record in records {
            local.append(record).unwrap();
        }
        local.sync().unwrap();
        drop(local);
        let manager =
            ManifestManager::<FileManifestStorage>::open_recovery(dir.join("manifest")).unwrap();
        let local = RegisteredAppender::recover_local(
            dir.join("wal"),
            4096,
            manager,
            0,
            cluster.0,
            shard.0,
        )
        .unwrap();
        let batcher = DurableBatcher::resume_local(local, config, before.epoch).unwrap();
        let standby = StandbyReplica::new(batcher, cluster.0, shard.0, before.epoch, 8).unwrap();
        FencedStandbyReplica::new(
            standby,
            ReplicaEpochStore::create(
                dir.join("epoch"),
                cluster.0,
                shard.0,
                before.epoch,
                u64::try_from(records.len()).unwrap(),
            )
            .unwrap(),
        )
        .unwrap()
    };
    let mut replacement_records = vec![record(1)];
    if matches!(fault, Some(Fault::Ahead)) {
        replacement_records.push(record(2));
    }
    let mut replacement_replica = create_replica(&replacement, &replacement_records);
    let routes = RouteTable::new([MarketRoute {
        market_id: market,
        shard_id: shard,
        route_epoch: 1,
        state: RouteState::Active,
    }])
    .unwrap();
    let policy = LimitReservePolicy::new(
        (AssetId(1), 0),
        (AssetId(2), 0),
        MarketMath::try_new(0, 0, 0, 1, 1).unwrap(),
        1,
        1,
        0,
    )
    .unwrap();
    let mut trusted = SnapshotRestoreConfig {
        cluster,
        shard,
        primary_epoch: before.epoch,
        routes: routes.clone(),
        user_capacity: 8,
        idempotency: IdempotencyConfig::default(),
        expect_registry: true,
        max_markets: 1,
        max_bytes: 1024 * 1024,
        place: Some(
            PlaceSupportConfig::new(
                RiskKeySet::new(1, []).unwrap(),
                [(market, policy)],
                PlaceLimits {
                    active_orders: 8,
                    terminal_history: 8,
                    client_id_bytes: 32,
                },
            )
            .unwrap()
            .require_route_authority(),
        ),
    };
    let policies = [(market, QueuePriorityPolicy::try_new(100).unwrap())];
    // 从独立影子文件按旧纪元重放；新主重放不得自己生成预期摘要。
    let shadow = root.join("shadow");
    for child in ["wal", "manifest"] {
        std::fs::create_dir_all(shadow.join(child)).unwrap();
    }
    let mut shadow_record = record(1);
    if matches!(fault, Some(Fault::DivergentWal)) {
        shadow_record.command_id = 99;
        shadow_record.payload =
            matching_domain::encode_wal_command(&fee_update_command(99, market)).unwrap();
    }
    drop(create_replica(&shadow, &[shadow_record]));
    let manager =
        ManifestManager::<FileManifestStorage>::open_recovery(shadow.join("manifest")).unwrap();
    let shadow_replay = matching_runtime::recover_market_data_from_genesis(
        shadow.join("wal"),
        &manager,
        &trusted,
        &policies,
    )
    .unwrap();
    let mut shadow_digest = matching_runtime::ReplayCheckpoint {
        shard_seq: 1,
        state_digest: shadow_replay.image.state_digest(trusted.max_bytes).unwrap(),
        event_hash: shadow_replay.event_hash,
        max_state_bytes: trusted.max_bytes,
    };
    drop(manager);
    match fault {
        Some(Fault::State) => shadow_digest.state_digest[0] ^= 1,
        Some(Fault::Events) => shadow_digest.event_hash[0] ^= 1,
        _ => {}
    }
    let mut promotion =
        ManualPromotion::standby(log.clone(), create_replica(&source, &[record(1)]));
    assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Standby);
    assert_eq!(log.committed().unwrap(), 0);
    old.revoke().unwrap();
    if matches!(fault, Some(Fault::StaleSource)) {
        let mut previous = log.acquire_bound(30, CLIENT_CERT).unwrap();
        let previous_epoch = previous.epoch();
        previous.revoke().unwrap();
        assert!(
            promotion
                .begin(previous_epoch, 30, CLIENT_CERT, deadline())
                .is_err()
        );
        assert_eq!(log.committed().unwrap(), 0);
        let mut next = log.promote_bound(previous_epoch, 30, CLIENT_CERT).unwrap();
        next.revoke().unwrap();
        drop(replacement_replica);
        std::fs::remove_dir_all(root).unwrap();
        return;
    }
    if fault.is_none() {
        promotion =
            promotion.with_reconnect(|_| Err(std::io::Error::other("本例的认证连接应保持有效")));
    }
    assert_eq!(cursors.load(7).unwrap(), None);
    assert!(
        cursors
            .received(
                7,
                matching_control::CursorPosition {
                    shard_seq: 1,
                    event_index: 0
                }
            )
            .unwrap()
            .is_none()
    );
    let next = promotion
        .begin(before.epoch, 30, CLIENT_CERT, deadline())
        .unwrap();
    assert_eq!(next.epoch, before.epoch.checked_add(1).unwrap());
    assert_eq!(
        promotion.role(deadline()).unwrap(),
        PromotionRole::Promoting
    );
    assert_eq!(log.committed().unwrap(), 1);
    assert!(old.commit_prepared(&record(2)).is_err());
    trusted.primary_epoch = next.epoch;
    let (clients, servers) = replica_tls_configs();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let server = scope.spawn(|| {
            let (tcp, _) = listener.accept().unwrap();
            let mut stream =
                TlsReplicaStream::accept(tcp, servers, CLIENT_CERT, deadline()).unwrap();
            let prefix = matching_control::serve_authenticated_fenced_prefix(
                &mut stream,
                &log,
                &mut replacement_replica,
                next,
                0,
                deadline(),
            );
            if matches!(fault, Some(Fault::Ahead)) {
                assert!(prefix.is_err() || prefix.unwrap() == 2);
                return;
            }
            assert_eq!(prefix.unwrap(), 1);
            let resume = matching_control::receive_authenticated_replica_resume(
                &mut stream,
                &log,
                &mut replacement_replica,
                next,
                0,
                deadline(),
            );
            if matches!(fault, Some(Fault::MissingSinks)) {
                assert_eq!(resume.unwrap(), 1);
                return;
            }
            if fault.is_some() {
                assert!(resume.is_err());
                return;
            }
            assert_eq!(resume.unwrap(), 1);
            let mut receive = || {
                matching_control::serve_authenticated_replica_request(
                    &mut stream,
                    &log,
                    &mut replacement_replica,
                    next,
                    8,
                    32 * 1024 * 1024,
                    Duration::from_secs(8),
                )
                .unwrap()
            };
            // 可重连会话在晋升完成前必须取得基线心跳，再按相同协议复制业务批次。
            assert!(receive().is_none());
            while receive().is_none() {}
        });
        let stream = TlsReplicaStream::connect(
            std::net::TcpStream::connect(address).unwrap(),
            clients,
            ServerName::try_from("server.test").unwrap(),
            SERVER_CERT,
            deadline(),
        )
        .unwrap();
        let result = promotion.complete(
            PromotionConfig {
                wal: &source.join("wal"),
                manifest: &source.join("manifest"),
                snapshots: &source.join("snapshots"),
                trusted: &trusted,
                policies: &policies,
                group_commit: (1, 1000),
                shadow: shadow_digest,
                publication: matching_control::PublicationConfig::new(source.join("events")),
                max_frame: 32 * 1024 * 1024,
                timeout: Duration::from_secs(8),
            },
            stream,
        );
        if fault.is_some() {
            let error = result.err().expect("故障晋升应在开放准入前失败");
            if matches!(
                fault,
                Some(Fault::State | Fault::Events | Fault::DivergentWal)
            ) {
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
                let cause = match fault {
                    Some(Fault::State) => "状态摘要不符",
                    Some(Fault::Events) => "有序事件摘要不符",
                    Some(Fault::DivergentWal) => "状态摘要与有序事件摘要均不符",
                    _ => unreachable!(),
                };
                assert_eq!(
                    error.to_string(),
                    format!(
                        "集群 {} 分片 {} 晋升纪元 {} 在持久水位 1 核验失败：{cause}",
                        cluster.0, shard.0, next.epoch
                    )
                );
                assert!(!source.join("events").exists());
                assert!(cursors.load(7).unwrap().is_none());
                for event in &shadow_replay.executions[0].events {
                    let position = matching_control::CursorPosition {
                        shard_seq: event.shard_seq,
                        event_index: event.event_index,
                    };
                    assert!(cursors.received(7, position).unwrap().is_none());
                }
            }
            assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Blocked);
            assert_eq!(log.committed().unwrap(), 1);
            assert_eq!(log.read(1).unwrap().unwrap(), record(1));
            assert!(log.read(2).unwrap().is_none());
            server.join().unwrap();
            return;
        }
        let mut promoted = result.unwrap();
        for event in &shadow_replay.executions[0].events {
            let mut canonical =
                matching_domain::snapshot_wire::SnapshotEncoder::new(trusted.max_bytes);
            matching_domain::encode_event_for_hash(&mut canonical, event).unwrap();
            let position = matching_control::CursorPosition {
                shard_seq: event.shard_seq,
                event_index: event.event_index,
            };
            assert_eq!(
                cursors.received(7, position).unwrap(),
                Some(canonical.finish())
            );
        }
        let restored = cursors
            .load(7)
            .unwrap()
            .expect("晋升开放前应已续发并持久确认影子前缀");
        assert_eq!(restored.position.shard_seq, 1);
        assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Primary);
        assert!(!promoted.handle().observation().route_ready);
        let mut authority =
            EtcdRouteAuthority::create(client.clone(), &format!("/{name}-route"), cluster, routes)
                .unwrap();
        authority.acquire_lease(30).unwrap();
        let router = RouteCoordinator::with_authority(authority, vec![promoted.handle()]).unwrap();
        let monitor = router.start_monitor(Duration::from_millis(200)).unwrap();
        let command = fee_update_command(3, market);
        let end = deadline();
        let reply = loop {
            match promoted.handle().submit_command(command.clone()) {
                Ok(reply) => break reply,
                Err(ShardError::Busy) if Instant::now() < end => std::thread::yield_now(),
                Err(error) => panic!("晋升后命令无法入队：{error:?}"),
            }
        };
        assert_eq!(
            reply
                .recv_timeout(Duration::from_secs(8))
                .unwrap()
                .unwrap()
                .seq,
            2
        );
        let committed = log.read(2).unwrap().unwrap();
        assert_eq!((committed.epoch, committed.command_id), (next.epoch, 3));
        assert_eq!(log.read(1).unwrap().unwrap(), record(1));
        let end = deadline();
        while cursors.load(7).unwrap().unwrap().position.shard_seq < 2 {
            assert!(Instant::now() < end, "新主提交的事件未续发");
            std::thread::sleep(Duration::from_millis(10));
        }
        promoted.shutdown(Duration::from_secs(8)).unwrap();
        assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Blocked);
        drop(monitor);
        server.join().unwrap();
    });
    drop(replacement_replica);
    assert_eq!(root.parent(), Some(std::env::temp_dir().as_path()));
    assert_eq!(root.file_name().unwrap(), name.as_str());
    std::fs::remove_dir_all(root).unwrap();
}
