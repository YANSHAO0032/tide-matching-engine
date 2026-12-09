//! 子进程运行原主分片，父进程持有原备机。备机同步完成后，父进程可以在发回 ACK 前终止原主，再从同一备机晋升。
use super::*;
use matching_control::{
    CursorPosition, ManualPromotion, PromotionConfig, PromotionRole, PublicationConfig,
    ReplicaBatchSink, ReplicaWriterIdentity,
};
use matching_domain::{EngineEvent, OrderId, Side};
use matching_persistence::{ReplicaDurableAck, WalRecord};
use matching_runtime::{FormalExecution, RouteMonitor, ShardHandle};
use std::{
    fs, io,
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command as ChildCommand, ExitStatus},
    thread,
};

const CLUSTER: ClusterId = ClusterId(240);
const SHARD: ShardId = ShardId(14);
const MARKET: MarketId = MarketId(3);
const WAIT: Duration = Duration::from_secs(15);
const FRAME: usize = 32 * 1024 * 1024;
const STATE: usize = 1024 * 1024;
const SINK: u64 = 7;
type Replica = FencedStandbyReplica<RegisteredAppender<FileManifestStorage>>;

#[test]
#[ignore = "需要独立三节点 etcd 并创建真实主节点子进程"]
fn graceful_shutdown_then_promote() {
    drill(false, "ha_failover::graceful_shutdown_then_promote");
}

#[test]
#[ignore = "需要独立三节点 etcd 并强制终止真实主节点子进程"]
fn kill_before_ack_then_promote_and_fence_restarted_primary() {
    drill(
        true,
        "ha_failover::kill_before_ack_then_promote_and_fence_restarted_primary",
    );
}

fn deadline() -> Instant {
    Instant::now() + WAIT
}

fn client() -> EtcdClient {
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS").unwrap();
    EtcdClient::new(
        endpoints.trim().split(',').map(str::to_owned).collect(),
        Duration::from_secs(3),
        true,
    )
    .unwrap()
}

fn namespace(root: &Path) -> String {
    format!("/{}", root.file_name().unwrap().to_str().unwrap())
}

fn trusted(epoch: u64) -> SnapshotRestoreConfig {
    let policy = LimitReservePolicy::new(
        (AssetId(1), 0),
        (AssetId(2), 0),
        MarketMath::try_new(0, 0, 0, 1, 1).unwrap(),
        1,
        1,
        0,
    )
    .unwrap();
    let place = PlaceSupportConfig::new(
        RiskKeySet::new(
            1,
            [(
                1,
                ed25519_dalek::SigningKey::from_bytes(&[7; 32]).verifying_key(),
            )],
        )
        .unwrap(),
        [(MARKET, policy)],
        PlaceLimits {
            active_orders: 8,
            terminal_history: 8,
            client_id_bytes: 32,
        },
    )
    .unwrap()
    .require_route_authority();
    SnapshotRestoreConfig {
        cluster: CLUSTER,
        shard: SHARD,
        primary_epoch: epoch,
        routes: RouteTable::new([MarketRoute {
            market_id: MARKET,
            shard_id: SHARD,
            route_epoch: 1,
            state: RouteState::Active,
        }])
        .unwrap(),
        user_capacity: 8,
        idempotency: IdempotencyConfig::default(),
        place: Some(place),
        expect_registry: true,
        max_markets: 1,
        max_bytes: STATE,
    }
}

fn policies() -> [(MarketId, QueuePriorityPolicy); 1] {
    [(MARKET, QueuePriorityPolicy::try_new(100).unwrap())]
}

fn open_routes(root: &Path, handle: ShardHandle) -> RouteMonitor {
    let mut authority =
        EtcdRouteAuthority::open(client(), &format!("{}/route", namespace(root)), CLUSTER).unwrap();
    authority.acquire_lease(5).unwrap();
    RouteCoordinator::with_authority(authority, vec![handle])
        .unwrap()
        .start_monitor(Duration::from_millis(200))
        .unwrap()
}

fn submit(shard: &Shard, command: CommandEnvelope) -> FormalExecution {
    let end = deadline();
    loop {
        match shard.handle().submit_command(command.clone()) {
            Ok(reply) => return reply.recv_timeout(WAIT).unwrap().unwrap(),
            Err(ShardError::Busy) if Instant::now() < end => thread::yield_now(),
            Err(error) => panic!("命令入队失败：{error:?}"),
        }
    }
}

fn wait_for(mut ready: impl FnMut() -> bool) {
    let end = deadline();
    while !ready() {
        assert!(Instant::now() < end, "等待进程、租约或检查点超时");
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_cursor(log: &FencedLog, position: CursorPosition) {
    wait_for(|| {
        log.cursor_store()
            .load(SINK)
            .unwrap()
            .is_some_and(|checkpoint| checkpoint.position == position)
    });
}

fn connect(addr: SocketAddr) -> TlsReplicaStream {
    let socket = TcpStream::connect_timeout(&addr, WAIT).unwrap();
    TlsReplicaStream::connect(
        socket,
        replica_tls_configs().0,
        ServerName::try_from("server.test").unwrap(),
        SERVER_CERT,
        deadline(),
    )
    .unwrap()
}

fn accept(listener: &TcpListener) -> TlsReplicaStream {
    listener.set_nonblocking(true).unwrap();
    let end = deadline();
    let stream = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < end => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(error) => panic!("备机等待主机建连失败：{error}"),
        }
    };
    stream.set_nonblocking(false).unwrap();
    TlsReplicaStream::accept(stream, replica_tls_configs().1, CLIENT_CERT, deadline()).unwrap()
}

fn read_identity(root: &Path) -> ReplicaWriterIdentity {
    let bytes: [u8; 16] = fs::read(root.join("writer")).unwrap().try_into().unwrap();
    ReplicaWriterIdentity {
        cluster_id: CLUSTER.0,
        shard_id: SHARD.0,
        epoch: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
        lease_id: i64::from_be_bytes(bytes[8..].try_into().unwrap()),
    }
}

fn primary(root: &Path, addr: SocketAddr) {
    let log = FencedLog::new(client(), &namespace(root), CLUSTER, SHARD).unwrap();
    let writer = log.acquire_bound(5, CLIENT_CERT).unwrap();
    let identity = writer.replica_identity();
    fs::write(
        root.join("identity.tmp"),
        [
            identity.epoch.to_be_bytes(),
            identity.lease_id.to_be_bytes(),
        ]
        .concat(),
    )
    .unwrap();
    fs::rename(root.join("identity.tmp"), root.join("writer")).unwrap();
    let stream = connect(addr);
    let config = trusted(identity.epoch);
    let dir = root.join("primary");
    let mut shard = Shard::start_replicated_group_with_event_output(
        (SHARD, CLUSTER),
        config.routes,
        policies().to_vec(),
        (ReservationRegistry::new([]).unwrap(), LogicalTime::new(0)),
        (
            config.idempotency,
            identity.epoch,
            config.user_capacity,
            config.place.unwrap(),
        ),
        ((dir.join("wal"), dir.join("manifest")), (1, 1000)),
        |local| {
            let mut publication = PublicationConfig::new(dir.join("events"));
            publication.ttl_seconds = 5;
            let events = publication.start_empty(&writer)?;
            Ok((
                ReplicatedAppender::new_authenticated(local, stream, writer, FRAME, WAIT)?,
                Some(events),
            ))
        },
    )
    .unwrap();
    let _monitor = open_routes(root, shard.handle());
    assert_eq!(submit(&shard, fee_update_command(1, MARKET)).seq, 1);
    wait_cursor(
        &log,
        CursorPosition {
            shard_seq: 1,
            event_index: 0,
        },
    );
    let maker = submit(&shard, signed_limit_command(2, MARKET, Side::Sell));
    assert_eq!(maker.seq, 2);
    assert!(matches!(
        maker.events.last().unwrap().payload,
        EngineEvent::OrderOpened {
            order_id: OrderId(2)
        }
    ));
    wait_cursor(
        &log,
        CursorPosition {
            shard_seq: 2,
            event_index: 1,
        },
    );
    shard.shutdown(WAIT).unwrap();
}

fn read_wal(dir: &Path) -> Vec<WalRecord> {
    matching_persistence::recover_local(
        dir.join("wal"),
        dir.join("manifest"),
        0,
        CLUSTER.0,
        SHARD.0,
    )
    .unwrap()
}

fn restarted_primary(root: &Path, addr: SocketAddr) {
    let log = FencedLog::new(client(), &namespace(root), CLUSTER, SHARD).unwrap();
    let old = read_identity(root);
    let wal = read_wal(&root.join("primary"));
    assert_eq!(wal.len(), 2);
    assert!(wal.iter().all(|record| record.epoch == old.epoch));
    assert_eq!(
        log.verify_bound_replica_writer(old, CLIENT_CERT, deadline())
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert_eq!(
        log.acquire_bound(5, CLIENT_CERT)
            .err()
            .expect("新主仍持有写权")
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    assert_eq!(
        log.promote_bound(old.epoch, 5, CLIENT_CERT)
            .err()
            .expect("旧纪元不能再次接任")
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    // 旧进程按本地尾部生成下一条合法业务记录；接收端仍须按远端写权拒绝相同证书的旧纪元。
    let record = WalRecord {
        shard_seq: 3,
        command_id: 99,
        payload: matching_domain::encode_wal_command(&signed_limit_command(99, MARKET, Side::Buy))
            .unwrap(),
        ..wal[1].clone()
    };
    assert!(
        matching_control::send_replication_batch(&mut connect(addr), &[record], FRAME).is_err()
    );
    assert_eq!(read_wal(&root.join("primary")), wal);
}

struct NodeProcess(
    /// 测试启动的主机进程，异常结束演练时也需要回收。
    Child,
);

impl NodeProcess {
    fn spawn(test: &str, root: &Path, role: &str, addr: SocketAddr) -> Self {
        let mut command = ChildCommand::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", test, "--ignored", "--nocapture"])
            .env("TIDE_HA_DRILL_ROOT", root)
            .env("TIDE_HA_DRILL_ROLE", role)
            .env("TIDE_HA_DRILL_ADDR", addr.to_string());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000);
        }
        Self(command.spawn().unwrap())
    }

    fn wait(&mut self) -> ExitStatus {
        let end = deadline();
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < end, "主进程没有按期退出");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            self.0.kill().expect("终止演练子进程");
            self.0.wait().expect("回收演练子进程");
        }
    }
}

struct KillBeforeAck<'a> {
    /// 持有 WAL、清单和持久栅栏的原备机，用于同步已通过认证和意图核验的记录。
    replica: &'a mut Replica,
    /// 只终止持有原主分片的子进程。
    primary: &'a mut NodeProcess,
    /// 分片写权权威。备机刷盘后从这里核对原主登记的提交水位仍为上一条。
    log: &'a FencedLog,
}

impl ReplicaBatchSink for KillBeforeAck<'_> {
    fn append_verified(
        &mut self,
        records: &[WalRecord],
        now: Instant,
    ) -> io::Result<ReplicaDurableAck> {
        let ack = self.replica.append_verified(records, now)?;
        assert_eq!((ack.first_seq, ack.through_seq), (2, 2));
        assert_eq!(self.log.committed()?, 1);
        assert!(self.primary.0.try_wait()?.is_none());
        self.primary.0.kill()?;
        let status = self.primary.wait();
        assert!(!status.success());
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(9));
        }
        Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "备机落盘后、发送 ACK 前原主已终止",
        ))
    }
}

fn initialize_wal(dir: &Path) {
    RegisteredAppender::new(
        SegmentWriter::new(dir.join("wal"), 4096).unwrap(),
        ManifestManager::<FileManifestStorage>::open(dir.join("manifest")).unwrap(),
    )
    .unwrap();
}

fn standby(dir: &Path, epoch: u64) -> Replica {
    let appender = RegisteredAppender::recover_local(
        dir.join("wal"),
        4096,
        ManifestManager::<FileManifestStorage>::open_recovery(dir.join("manifest")).unwrap(),
        0,
        CLUSTER.0,
        SHARD.0,
    )
    .unwrap();
    let durable_seq = appender.manifest_state().local_durable_seq;
    let config = DurabilityConfig {
        profile: Profile::Development,
        mode: DurabilityMode::FsyncEach,
        replication: ReplicationMode::LocalDurable,
        crash_recovery_required: true,
        ha_enabled: false,
        allow_data_loss_on_failover: false,
    };
    let batcher = DurableBatcher::resume_local(appender, config, epoch).unwrap();
    let replica = StandbyReplica::new(batcher, CLUSTER.0, SHARD.0, epoch, 8).unwrap();
    let epochs =
        ReplicaEpochStore::create(dir.join("epoch"), CLUSTER.0, SHARD.0, epoch, durable_seq)
            .unwrap();
    FencedStandbyReplica::new(replica, epochs).unwrap()
}

fn drill(kill: bool, test: &str) {
    if let Some(path) = std::env::var_os("TIDE_HA_DRILL_ROOT") {
        let root = PathBuf::from(path);
        let addr = std::env::var("TIDE_HA_DRILL_ADDR")
            .unwrap()
            .parse()
            .unwrap();
        match std::env::var("TIDE_HA_DRILL_ROLE").unwrap().as_str() {
            "primary" => primary(&root, addr),
            "stale" => restarted_primary(&root, addr),
            role => panic!("未知子进程职责：{role}"),
        }
        return;
    }
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("tide-ha-{}-{stamp}", std::process::id()));
    fs::create_dir(&root).unwrap();
    for name in ["primary", "candidate", "replacement"] {
        for child in ["wal", "manifest", "snapshots"] {
            fs::create_dir_all(root.join(name).join(child)).unwrap();
        }
    }
    let log = FencedLog::new(client(), &namespace(&root), CLUSTER, SHARD).unwrap();
    log.cursor_store()
        .set_required_sinks(None, &[SINK])
        .unwrap();
    EtcdRouteAuthority::create(
        client(),
        &format!("{}/route", namespace(&root)),
        CLUSTER,
        trusted(1).routes,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (old, candidate) = stop_original_primary(test, &root, &listener, &log, kill);
    let source = root.join("candidate");
    let old_publisher_epoch = log
        .cursor_store()
        .load(SINK)
        .unwrap()
        .unwrap()
        .publisher_epoch;
    wait_for_expired_owners(&root, &log, old);
    let mut promotion = ManualPromotion::standby(log.clone(), candidate);
    assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Standby);
    let next = promotion
        .begin(old.epoch, 30, CLIENT_CERT, deadline())
        .unwrap();
    assert_eq!(next.epoch, old.epoch.checked_add(1).unwrap());
    assert_eq!(log.committed().unwrap(), 2);
    // 新备机从权威已采纳的前缀独立重放。晋升期间无需原主磁盘。
    let dir = root.join("replacement");
    let adopted = [1, 2].map(|seq| log.read(seq).unwrap().unwrap());
    initialize_wal(&dir);
    let old_config = trusted(old.epoch);
    let mut manager =
        ManifestManager::<FileManifestStorage>::open_recovery(dir.join("manifest")).unwrap();
    log.prepare_replacement_wal(
        (next, CLIENT_CERT),
        2,
        &dir.join("wal"),
        &mut manager,
        4096,
        deadline(),
    )
    .unwrap();
    let shadow = matching_runtime::recover_market_data_from_genesis(
        dir.join("wal"),
        &manager,
        &old_config,
        &policies(),
    )
    .unwrap();
    drop(manager);
    assert_eq!(shadow.executions.len(), 2);
    let mut replacement = standby(&dir, old.epoch);
    let addr = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            serve_replacement(&listener, &log, &mut replacement, old, next, kill);
        });
        let config = trusted(next.epoch);
        let mut promoted = promotion
            .complete(
                PromotionConfig {
                    wal: &source.join("wal"),
                    manifest: &source.join("manifest"),
                    snapshots: &source.join("snapshots"),
                    trusted: &config,
                    policies: &policies(),
                    group_commit: (1, 1000),
                    shadow: matching_runtime::ReplayCheckpoint {
                        shard_seq: 2,
                        state_digest: shadow.image.state_digest(STATE).unwrap(),
                        event_hash: shadow.event_hash,
                        max_state_bytes: STATE,
                    },
                    publication: PublicationConfig::new(source.join("events")),
                    max_frame: FRAME,
                    timeout: WAIT,
                },
                connect(addr),
            )
            .unwrap();
        assert_eq!(promotion.role(deadline()).unwrap(), PromotionRole::Primary);
        assert!(!promoted.handle().observation().route_ready);
        let cursor = log.cursor_store().load(SINK).unwrap().unwrap();
        assert_eq!(
            cursor.position,
            CursorPosition {
                shard_seq: 2,
                event_index: 1
            }
        );
        let _monitor = verify_new_orders(&root, &promoted, &log, &shadow, old_publisher_epoch);
        if kill {
            let mut stale = NodeProcess::spawn(test, &root, "stale", addr);
            assert!(stale.wait().success());
        }
        assert_eq!(log.committed().unwrap(), 3);
        assert!(log.read(4).unwrap().is_none());
        assert!(log.read_prepared(old.epoch, 3).unwrap().is_none());
        promoted.shutdown(WAIT).unwrap();
        server.join().unwrap();
    });
    drop(replacement);
    let records = read_wal(&source);
    assert_eq!(records, read_wal(&root.join("replacement")));
    assert_eq!(records[..2], adopted);
    assert_eq!(read_wal(&root.join("primary")), adopted);
    assert_eq!(records.len(), 3);
    assert_eq!((records[2].epoch, records[2].command_id), (next.epoch, 3));
    for record in records {
        assert_eq!(log.read(record.shard_seq).unwrap(), Some(record));
    }
    fs::remove_dir_all(root).unwrap();
}

/// 备机与原主独立运行；两条命令分别覆盖已确认前缀与故障边界。
fn stop_original_primary(
    test: &str,
    root: &Path,
    listener: &TcpListener,
    log: &FencedLog,
    kill: bool,
) -> (ReplicaWriterIdentity, Replica) {
    let mut process = NodeProcess::spawn(test, root, "primary", listener.local_addr().unwrap());
    let mut stream = accept(listener);
    let old = read_identity(root);
    let source = root.join("candidate");
    initialize_wal(&source);
    let mut candidate = standby(&source, old.epoch);
    matching_control::activate_replica_writer(log, &mut candidate, old, deadline()).unwrap();
    candidate
        .confirm_reconciled(0, |_, _, _| {
            log.verify_bound_replica_writer(old, CLIENT_CERT, deadline())
        })
        .unwrap();
    assert_eq!(
        matching_control::receive_authenticated_replication_batch(
            &mut stream,
            log,
            &mut candidate,
            old,
            8,
            FRAME,
            WAIT
        )
        .unwrap()
        .through_seq,
        1
    );
    let before = if kill {
        let mut sink = KillBeforeAck {
            replica: &mut candidate,
            primary: &mut process,
            log,
        };
        assert_eq!(
            matching_control::receive_authenticated_replication_batch(
                &mut stream,
                log,
                &mut sink,
                old,
                8,
                FRAME,
                WAIT
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::ConnectionAborted
        );
        assert!(
            log.cursor_store()
                .received(
                    SINK,
                    CursorPosition {
                        shard_seq: 2,
                        event_index: 0
                    }
                )
                .unwrap()
                .is_none()
        );
        1
    } else {
        assert_eq!(
            matching_control::receive_authenticated_replication_batch(
                &mut stream,
                log,
                &mut candidate,
                old,
                8,
                FRAME,
                WAIT
            )
            .unwrap()
            .through_seq,
            2
        );
        assert!(process.wait().success());
        2
    };
    drop(stream);
    assert_eq!(log.committed().unwrap(), before);
    assert_eq!(candidate.promotion_source().unwrap().1, 2);
    assert!(!source.join("events").exists());
    assert_eq!(
        log.cursor_store()
            .load(SINK)
            .unwrap()
            .unwrap()
            .position
            .shard_seq,
        before
    );
    (old, candidate)
}

fn wait_for_expired_owners(root: &Path, log: &FencedLog, old: ReplicaWriterIdentity) {
    // 原主验权已拒绝且路由、发布者的所有者键均已消失后，才开始晋升。
    let ns = namespace(root);
    let cursor_owner = format!(
        "{ns}/cluster/{:04x}/shard/{:04x}/publisher/owner",
        CLUSTER.0, SHARD.0
    );
    let route_owner = format!("{ns}/route/owner");
    let store = client();
    wait_for(|| {
        let writer_gone = match log.verify_bound_replica_writer(old, CLIENT_CERT, deadline()) {
            Ok(()) => false,
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => true,
            Err(error) => panic!("原主验权出错：{error}"),
        };
        writer_gone
            && store.get(cursor_owner.as_bytes()).unwrap().is_none()
            && store.get(route_owner.as_bytes()).unwrap().is_none()
    });
}

/// 替换备机提供历史前缀，确认恢复复制后同步新主的订单 WAL；重启的旧主发来的复制请求在写盘前被拒绝。
fn serve_replacement(
    listener: &TcpListener,
    log: &FencedLog,
    replacement: &mut Replica,
    old: ReplicaWriterIdentity,
    next: ReplicaWriterIdentity,
    kill: bool,
) {
    let mut stream = accept(listener);
    assert_eq!(
        matching_control::serve_authenticated_fenced_prefix(
            &mut stream,
            log,
            replacement,
            next,
            0,
            deadline()
        )
        .unwrap(),
        2
    );
    assert_eq!(
        matching_control::receive_authenticated_replica_resume(
            &mut stream,
            log,
            replacement,
            next,
            0,
            deadline()
        )
        .unwrap(),
        2
    );
    assert_eq!(
        matching_control::receive_authenticated_replication_batch(
            &mut stream,
            log,
            replacement,
            next,
            8,
            FRAME,
            WAIT
        )
        .unwrap()
        .through_seq,
        3
    );
    if kill {
        let mut stale = accept(listener);
        let error = matching_control::serve_authenticated_replica_request(
            &mut stale,
            log,
            replacement,
            old,
            8,
            FRAME,
            WAIT,
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(replacement.promotion_source().unwrap().1, 3);
    }
}

/// 通过恢复后的分片入口重试原挂单并下达对手单，逐个校验收件箱与权威双摘要。
fn verify_new_orders(
    root: &Path,
    promoted: &Shard,
    log: &FencedLog,
    shadow: &matching_runtime::SnapshotReplayResult,
    old_publisher_epoch: u64,
) -> RouteMonitor {
    let monitor = open_routes(root, promoted.handle());
    let retry = submit(promoted, signed_limit_command(2, MARKET, Side::Sell));
    assert!(retry.deduplicated && retry.events.is_empty());
    assert_eq!(retry.seq, 2);
    let buyer = submit(promoted, signed_limit_command(3, MARKET, Side::Buy));
    assert_eq!(buyer.seq, 3);
    let trades: Vec<_> = buyer
        .events
        .iter()
        .filter_map(|event| match &event.payload {
            EngineEvent::Trade(trade) => Some(trade),
            _ => None,
        })
        .collect();
    assert_eq!(trades.len(), 1);
    assert_eq!(
        (trades[0].maker_order_id, trades[0].taker_order_id),
        (OrderId(2), OrderId(3))
    );
    assert_eq!(trades[0].qty, matching_domain::Qty::try_new(2).unwrap());
    let last = buyer.events.last().unwrap();
    wait_cursor(
        log,
        CursorPosition {
            shard_seq: last.shard_seq,
            event_index: last.event_index,
        },
    );
    let mut hash = matching_runtime::EventHasher::new();
    for event in shadow
        .executions
        .iter()
        .flat_map(|e| &e.events)
        .chain(&buyer.events)
    {
        hash.update(event).unwrap();
        let mut bytes = matching_domain::snapshot_wire::SnapshotEncoder::new(STATE);
        matching_domain::encode_event_for_hash(&mut bytes, event).unwrap();
        assert_eq!(
            log.cursor_store()
                .received(
                    SINK,
                    CursorPosition {
                        shard_seq: event.shard_seq,
                        event_index: event.event_index
                    }
                )
                .unwrap(),
            Some(bytes.finish())
        );
    }
    let checkpoint = log.read_digest_checkpoint(3).unwrap().unwrap();
    assert_eq!(hash.finish(), checkpoint.event_hash);
    let handle = promoted.handle();
    let end = deadline();
    let image = loop {
        match handle.take_snapshot(3) {
            Ok(reply) => break reply.recv_timeout(WAIT).unwrap().unwrap(),
            Err(ShardError::Busy) if Instant::now() < end => thread::yield_now(),
            Err(error) => panic!("读取成交后快照失败：{error:?}"),
        }
    };
    assert_eq!(image.snapshot_seq(), 3);
    assert_eq!(image.state_digest(STATE).unwrap(), checkpoint.state_digest);
    assert!(
        log.cursor_store()
            .load(SINK)
            .unwrap()
            .unwrap()
            .publisher_epoch
            > old_publisher_epoch
    );
    monitor
}
