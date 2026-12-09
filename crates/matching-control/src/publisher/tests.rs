//! 在真实共享控制存储中检查保守游标重放、两个独立所有权与日志回收竞态。
use super::*;
use crate::{EtcdClient, FencedLog, FencedLogWriter};
use matching_domain::{
    AssetId, AssetReserve, ClusterId, CommandId, EngineEvent, EventEnvelope, OrderId,
    ReservationId, ReservationReleaseReason, ShardId,
};
use std::{fs, path::PathBuf, time::Duration};

/// 隔离本测试的控制存储命名空间和事件日志目录。
struct Fixture {
    /// 管理者读取游标和配置必需消费者的入口。
    log: FencedLog,
    /// 用于在测试 etcd 中写入残留分块或损坏收件记录的客户端。
    client: EtcdClient,
    /// 测试专用的控制存储根前缀。
    prefix: String,
    /// 每个测试独占的日志目录。
    dir: PathBuf,
}
impl Fixture {
    /// 使用已运行的隔离测试集群。
    fn new(label: &str) -> Self {
        let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
            .unwrap()
            .split(',')
            .map(str::to_owned)
            .collect();
        let client = EtcdClient::new(endpoints, Duration::from_secs(5), true).unwrap();
        let prefix = format!("/tide-publisher/{label}/{}", std::process::id());
        let log = FencedLog::new(client.clone(), &prefix, ClusterId(3), ShardId(5)).unwrap();
        let dir =
            std::env::temp_dir().join(format!("tide-publisher-{label}-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self {
            log,
            dir,
            client,
            prefix,
        }
    }
    /// 打开当前分片的本地持久日志。
    fn journal(&self) -> EventJournal {
        EventJournal::open(&self.dir, ClusterId(3), ShardId(5)).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.dir).unwrap()
    }
}

/// 向已核验的主写者申请发布权，并恢复该分片的全部持久检查点。
fn recover(writer: &FencedLogWriter, journal: &EventJournal) -> JournalPublisher {
    let (store, primary) = writer.publication_authority().unwrap();
    let lease = store.acquire_publisher(180, primary).unwrap();
    JournalPublisher::recover(store, lease, journal).unwrap()
}

/// 产生一个可通过命令序号、批内索引区分的提交事件。
fn event(seq: u64, index: u32) -> EventEnvelope {
    EventEnvelope {
        cluster_id: ClusterId(3),
        shard_id: ShardId(5),
        shard_seq: seq,
        event_index: index,
        command_id: CommandId(u128::from(seq)),
        engine_time: 0,
        market_id: None,
        payload: EngineEvent::FeeScheduleUpdated {
            version: u64::from(index),
        },
    }
}
/// 读取指定消费者的连续后继并投递。
fn send(
    p: &mut JournalPublisher,
    j: &EventJournal,
    sink: u64,
) -> io::Result<Option<CursorPosition>> {
    p.publish_next_with(sink, |acked| j.next_after(acked))
}
/// 对照由测试预先生成的位置，不使用发布器的内存进度生成期望值。
fn pos(seq: u64, index: u32) -> CursorPosition {
    CursorPosition {
        shard_seq: seq,
        event_index: index,
    }
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn stale_checkpoint_replays_exact_suffix_and_gc_tracks_slowest_durable_sink() {
    let f = Fixture::new("replay");
    let mut journal = f.journal();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3, 7]).unwrap();
    let mut writer = f.log.acquire_bound(200, b"primary").unwrap();
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    journal.append(2, &[]).unwrap();
    let suffix = (0..128).map(|i| event(3, i)).collect::<Vec<_>>();
    journal.append(3, &suffix).unwrap();
    let mut publisher = recover(&writer, &journal);

    assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(1, 0)));
    publisher.checkpoint(3).unwrap();
    assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(1, 1)));
    for i in 0..120 {
        assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(3, i)))
    }
    assert_eq!(
        publisher
            .collect_with(|_| panic!("另一消费者尚无持久检查点"))
            .unwrap(),
        0
    );
    publisher.revoke().unwrap();
    drop(publisher);
    drop(journal);
    let mut journal = f.journal();
    let mut publisher = recover(&writer, &journal);
    assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(1, 1)));
    // 不在内存确认处跳过：前一任已送达的 120 条和剩余 8 条均按原序确认。
    for i in 0..128 {
        assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(3, i)))
    }
    assert_eq!(send(&mut publisher, &journal, 3).unwrap(), None);
    publisher.checkpoint(3).unwrap();
    for i in 0..2 {
        assert_eq!(send(&mut publisher, &journal, 7).unwrap(), Some(pos(1, i)))
    }
    publisher.checkpoint(7).unwrap();
    assert_eq!(
        publisher
            .collect_with(|p| journal.collect(p, Duration::from_secs(3600)))
            .unwrap(),
        0
    );
    assert_eq!(
        publisher
            .collect_with(|p| journal.collect(p, Duration::ZERO))
            .unwrap(),
        1
    );
    assert!(admin.set_required_sinks(Some(1), &[3, 7, 9]).is_err());
    // 检查点成功后重开应从其真正后继恢复。
    publisher.revoke().unwrap();
    let mut next = recover(&writer, &journal);
    assert_eq!(send(&mut next, &journal, 3).unwrap(), None);
    assert_eq!(send(&mut next, &journal, 7).unwrap(), Some(pos(3, 0)));
    admin.set_required_sinks(Some(1), &[3]).unwrap();
    assert!(send(&mut next, &journal, 7).is_err());
    assert!(next.checkpoint(7).is_err());
    assert!(next.collect_with(|_| panic!("配置版本已过期")).is_err());
    next.revoke().unwrap();
    let mut final_session = recover(&writer, &journal);
    assert_eq!(
        final_session
            .collect_with(|p| journal.collect(p, Duration::ZERO))
            .unwrap(),
        3
    );
    final_session.revoke().unwrap();
    writer.revoke().unwrap();
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn primary_loss_fences_delivery_checkpoint_renewal_and_gc() {
    let f = Fixture::new("fenced");
    let mut journal = f.journal();
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[1]).unwrap();
    let mut writer = f.log.acquire_bound(100, b"first").unwrap();
    let mut active = recover(&writer, &journal);
    assert_eq!(send(&mut active, &journal, 1).unwrap(), Some(pos(1, 0)));
    writer.revoke().unwrap();
    let mut other = f.log.promote_bound(1, 100, b"second").unwrap();
    assert!(send(&mut active, &journal, 1).is_err());
    assert!(active.checkpoint(1).is_err());
    assert!(active.collect_with(|_| panic!("旧主无法批准回收")).is_err());
    assert!(active.lease.keep_alive().is_err());
    assert!(admin.received(1, pos(1, 1)).unwrap().is_none());
    assert_eq!(admin.load(1).unwrap(), None);
    active.revoke().unwrap();
    let mut next = recover(&other, &journal);
    for i in 0..2 {
        assert_eq!(send(&mut next, &journal, 1).unwrap(), Some(pos(1, i)))
    }
    next.checkpoint(1).unwrap();
    assert_eq!(admin.load(1).unwrap().unwrap().publisher_epoch, 2);
    next.revoke().unwrap();
    other.revoke().unwrap();
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn oversized_release_is_replayed_byte_for_byte() {
    let f = Fixture::new("chunks");
    let mut journal = f.journal();
    let mut e = event(1, 0);
    e.payload = EngineEvent::ReservationReleased {
        order_id: OrderId(1),
        reservation_id: ReservationId(2),
        reason: ReservationReleaseReason::MassCancel,
        released: Some(
            (0..14000)
                .map(|id| AssetReserve {
                    asset: AssetId(id),
                    atoms: 1,
                })
                .collect(),
        ),
    };
    journal.append(1, &[e]).unwrap();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3]).unwrap();
    let mut writer = f.log.acquire_bound(100, b"primary").unwrap();
    let expected = journal.next_after(None).unwrap().unwrap().bytes;
    assert!(expected.len() > crate::etcd::MAX_VALUE);
    // 恢复现场只留下第一块。读者不能把它当作已确认事件，重试须核对已有分块再提交清单。
    let chunk_key = format!(
        "{}/cluster/0003/shard/0005/inbox/0000000000000003/0000000000000001/00000000/chunk/00000000",
        f.prefix
    );
    f.client
        .compare_and_swap(
            chunk_key.as_bytes(),
            crate::KvVersion::Absent,
            &expected[..crate::etcd::MAX_VALUE],
        )
        .unwrap()
        .unwrap();
    assert!(admin.received(3, pos(1, 0)).unwrap().is_none());
    for _ in 0..2 {
        let mut publisher = recover(&writer, &journal);
        assert_eq!(send(&mut publisher, &journal, 3).unwrap(), Some(pos(1, 0)));
        assert_eq!(admin.received(3, pos(1, 0)).unwrap().unwrap(), expected);
        publisher.revoke().unwrap();
    }
    writer.revoke().unwrap();
}

/// 子进程将同一事件投递给两个必需消费者，仅为其中一个写回检查点就退出。接任者分别核对重复事件和下一条事件。
#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn process_exit_before_and_after_checkpoint_cas() {
    const CHILD_DIR: &str = "TIDE_PUBLISHER_CRASH_CHILD_DIR";
    const CHILD_PREFIX: &str = "TIDE_PUBLISHER_CRASH_CHILD_PREFIX";
    if let Some(path) = std::env::var_os(CHILD_DIR) {
        let dir = PathBuf::from(path);
        let prefix = std::env::var(CHILD_PREFIX).unwrap();
        let client = EtcdClient::new(
            std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
                .unwrap()
                .split(',')
                .map(str::to_owned)
                .collect(),
            Duration::from_secs(3),
            true,
        )
        .unwrap();
        let log = FencedLog::new(client, &prefix, ClusterId(3), ShardId(5)).unwrap();
        let journal = EventJournal::open(&dir, ClusterId(3), ShardId(5)).unwrap();
        let writer = log.acquire_bound(3, b"child").unwrap();
        let (store, primary) = writer.publication_authority().unwrap();
        let lease = store.acquire_publisher(2, primary).unwrap();
        let mut p = JournalPublisher::recover(store, lease, &journal).unwrap();
        for sink in [3, 7] {
            assert_eq!(send(&mut p, &journal, sink).unwrap(), Some(pos(1, 0)))
        }
        p.checkpoint(7).unwrap();
        std::process::exit(43)
    }
    let f = Fixture::new("crash");
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3, 7]).unwrap();
    let mut j = f.journal();
    j.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    drop(j);
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "publisher::tests::process_exit_before_and_after_checkpoint_cas",
            "--ignored",
            "--exact",
        ])
        .env(CHILD_DIR, &f.dir)
        .env(
            CHILD_PREFIX,
            format!("/tide-publisher/crash/{}", std::process::id()),
        )
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(43));
    assert_eq!(admin.load(3).unwrap(), None);
    assert_eq!(admin.load(7).unwrap().unwrap().position, pos(1, 0));
    for sink in [3, 7] {
        assert!(admin.received(sink, pos(1, 0)).unwrap().is_some())
    }
    // 新主独占另一份日志目录。用相同的已提交事件重建，不读取旧进程的日志水位。
    let successor_dir = f.dir.join("successor");
    let mut j = EventJournal::open(&successor_dir, ClusterId(3), ShardId(5)).unwrap();
    j.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut writer = loop {
        match f.log.promote_bound(1, 60, b"parent") {
            Ok(w) => break w,
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(100))
            }
            Err(e) => panic!("接任写权失败：{e}"),
        }
    };
    let mut p = recover(&writer, &j);
    let previous_epoch = admin.load(7).unwrap().unwrap().publisher_epoch;
    assert!(p.lease.token().epoch() > previous_epoch);
    assert_eq!(
        p.collect_with(|_| panic!("未写检查点的消费者阻止回收"))
            .unwrap(),
        0
    );
    assert_eq!(send(&mut p, &j, 3).unwrap(), Some(pos(1, 0)));
    assert_eq!(send(&mut p, &j, 7).unwrap(), Some(pos(1, 1)));
    assert_eq!(send(&mut p, &j, 3).unwrap(), Some(pos(1, 1)));
    for sink in [3, 7] {
        assert_eq!(send(&mut p, &j, sink).unwrap(), None);
        p.checkpoint(sink).unwrap();
        let cursor = admin.load(sink).unwrap().unwrap();
        assert_eq!(cursor.position, pos(1, 1));
        assert_eq!(cursor.publisher_epoch, p.lease.token().epoch());
        for index in [0, 1] {
            let mut canonical = matching_domain::snapshot_wire::SnapshotEncoder::new(4096);
            matching_domain::encode_event_for_hash(&mut canonical, &event(1, index)).unwrap();
            assert_eq!(
                admin.received(sink, pos(1, index)).unwrap(),
                Some(canonical.finish())
            );
        }
        if sink == 3 {
            assert_eq!(
                p.collect_with(|floor| j.collect(floor, Duration::ZERO))
                    .unwrap(),
                0
            );
        }
    }
    assert_eq!(
        p.collect_with(|floor| j.collect(floor, Duration::ZERO))
            .unwrap(),
        1
    );
    p.revoke().unwrap();
    writer.revoke().unwrap();
}

/// 将一次真实的初始化探测转发到 etcd 后关闭本地端点，模拟控制链路临时中断。
fn disconnected_client() -> EtcdClient {
    use std::io::{BufRead, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let mut socket = listener.accept().unwrap().0;
        let mut input = std::io::BufReader::new(&mut socket);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(input.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            headers.push_str(&line);
        }
        let length: usize = headers
            .lines()
            .find_map(|l| {
                l.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse().ok())
            })
            .unwrap();
        let mut body = vec![0; length];
        input.read_exact(&mut body).unwrap();
        let upstream = std::env::var("TIDE_ETCD_TEST_ENDPOINTS").unwrap();
        let range = format!("{}/v3/kv/range", upstream.split(',').next().unwrap());
        let response = ureq::post(&range)
            .set("content-type", "application/json")
            .send_bytes(&body)
            .unwrap()
            .into_string()
            .unwrap();
        write!(socket,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",response.len(),response).unwrap();
    });
    let client = EtcdClient::new(vec![url], Duration::from_secs(3), true).unwrap();
    server.join().unwrap();
    client
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn unavailable_cursor_store_cannot_ack_publish_or_authorize_gc() {
    let f = Fixture::new("unavailable");
    let mut journal = f.journal();
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3]).unwrap();
    let mut writer = f.log.acquire_bound(60, b"primary").unwrap();
    let mut active = recover(&writer, &journal);
    assert_eq!(send(&mut active, &journal, 3).unwrap(), Some(pos(1, 0)));
    // 同一命名空间的测试链路中断，独立管理客户端仍能核对实际落盘结果。
    active.store = CursorStore::new(
        disconnected_client(),
        &format!("/tide-publisher/unavailable/{}", std::process::id()),
        ClusterId(3),
        ShardId(5),
    )
    .unwrap();
    assert!(send(&mut active, &journal, 3).is_err());
    assert!(active.collect_with(|_| panic!("控制链路不可用")).is_err());
    assert!(active.checkpoint(3).is_err());
    assert_eq!(admin.load(3).unwrap(), None);
    assert!(admin.received(3, pos(1, 1)).unwrap().is_none());
    active.revoke().unwrap();
    let mut resumed = recover(&writer, &journal);
    for i in 0..2 {
        assert_eq!(send(&mut resumed, &journal, 3).unwrap(), Some(pos(1, i)))
    }
    resumed.checkpoint(3).unwrap();
    resumed.revoke().unwrap();
    writer.revoke().unwrap();
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn expired_publication_lease_fences_sink_while_primary_remains_current() {
    let f = Fixture::new("publisher-epoch");
    let mut journal = f.journal();
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[1]).unwrap();
    let mut writer = f.log.acquire_bound(60, b"primary").unwrap();
    let (store, primary) = writer.publication_authority().unwrap();
    let lease = store.acquire_publisher(1, primary.clone()).unwrap();
    let token = lease.token();
    let mut old = JournalPublisher::recover(store, lease, &journal).unwrap();
    assert_eq!(send(&mut old, &journal, 1).unwrap(), Some(pos(1, 0)));
    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    let successor = loop {
        match admin.acquire_publisher(60, primary.clone()) {
            Ok(lease) => break lease,
            Err(e)
                if e.kind() == io::ErrorKind::AlreadyExists
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(100))
            }
            Err(e) => panic!("无法取得后继发布权：{e}"),
        }
    };
    assert!(!token.is_locally_invalidated());
    assert!(send(&mut old, &journal, 1).is_err());
    assert!(old.checkpoint(1).is_err());
    assert!(admin.received(1, pos(1, 1)).unwrap().is_none());
    assert!(admin.load(1).unwrap().is_none());
    let mut fresh = JournalPublisher::recover(admin, successor, &journal).unwrap();
    for i in 0..2 {
        assert_eq!(send(&mut fresh, &journal, 1).unwrap(), Some(pos(1, i)))
    }
    fresh.revoke().unwrap();
    writer.revoke().unwrap();
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn renewal_continues_while_local_journal_read_is_blocked_and_stops_on_primary_loss() {
    let f = Fixture::new("renewal");
    let mut journal = f.journal();
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3]).unwrap();
    let mut writer = f.log.acquire_bound(60, b"primary").unwrap();
    let (store, primary) = writer.publication_authority().unwrap();
    let lease = store.acquire_publisher(1, primary).unwrap();
    let token = lease.token();
    let (send_loss, loss) = std::sync::mpsc::sync_channel(1);
    let renewal = lease
        .start_renewal(1, move || send_loss.send(()).unwrap())
        .unwrap();
    let mut active = JournalPublisher::recover(store, lease, &journal).unwrap();
    // 模拟日志读取占用发布线程四秒，超过一秒租期；这期间只有独立续租线程维持租约。
    assert_eq!(
        active
            .publish_next_with(3, |p| {
                std::thread::sleep(Duration::from_secs(4));
                journal.next_after(p)
            })
            .unwrap(),
        Some(pos(1, 0))
    );
    active.checkpoint(3).unwrap();
    writer.revoke().unwrap();
    loss.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(token.is_locally_invalidated());
    assert!(send(&mut active, &journal, 3).is_err());
    assert!(admin.received(3, pos(1, 1)).unwrap().is_none());
    drop(renewal);
    // 主写权已撤销，续租线程已退出，残余发布租约由 etcd 到期释放。
    drop(active);
}

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn received_rejects_corrupt_inline_frame_and_relocated_event_identity() {
    let f = Fixture::new("inbox-corrupt");
    let admin = f.log.cursor_store();
    admin.set_required_sinks(None, &[3]).unwrap();
    let mut writer = f.log.acquire_bound(60, b"primary").unwrap();
    let mut journal = f.journal();
    journal.append(1, &[event(1, 0)]).unwrap();
    let mut active = recover(&writer, &journal);
    send(&mut active, &journal, 3).unwrap();
    let prefix = format!(
        "{}/cluster/0003/shard/0005/inbox/0000000000000003",
        f.prefix
    );
    let key = format!("{prefix}/0000000000000001/00000000");
    let other = format!("{prefix}/0000000000000001/00000001");
    let (rev, mut stored) = f.client.get(key.as_bytes()).unwrap().unwrap();
    f.client
        .compare_and_swap(other.as_bytes(), crate::KvVersion::Absent, &stored)
        .unwrap()
        .unwrap();
    assert!(admin.received(3, pos(1, 1)).is_err());
    *stored.last_mut().unwrap() ^= 1;
    f.client
        .compare_and_swap(key.as_bytes(), crate::KvVersion::Revision(rev), &stored)
        .unwrap()
        .unwrap();
    assert!(admin.received(3, pos(1, 0)).is_err());
    active.revoke().unwrap();
    writer.revoke().unwrap();
}
