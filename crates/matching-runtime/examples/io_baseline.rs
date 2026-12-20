//! 在独立的本地目录测量 WAL 追加、组提交、分片快照和持久后缀恢复。

#[path = "../tests/t22_support/mod.rs"]
mod t22_support;

use matching_domain::{
    ApplyUserControlFenceShard, ClusterId, Command, CommandEnvelope, CommandId, LogicalTime,
    ShardId, UserFenceAction, UserId, encode_wal_command,
};
use matching_persistence::{
    DurabilityConfig, DurabilityMode, DurableBatcher, ManifestManager, Profile, RegisteredAppender,
    ReplicationMode, SegmentWriter, WalRecord, scan_segments,
};
use matching_risk::ReservationRegistry;
use matching_runtime::{
    EventHasher, FormalOutcome, IdempotencyConfig, RouteTable, Shard, ShardError, ShardHandle,
    SnapshotImage, SnapshotRestoreConfig, SnapshotWriter, recover_snapshot_records,
};
use std::{
    io,
    num::NonZeroUsize,
    ops::RangeInclusive,
    path::Path,
    time::{Duration, Instant},
};
use t22_support::TestDirectory;

/// 每个提交组以及恢复时的快照后缀均有 32 条命令。
const GROUP: usize = 32;
/// 镜像编码与解码采用同一字节上限。
const IMAGE_LIMIT: usize = 1024 * 1024;
/// 测试宿主等待已入队回复的最长时间。
const TIMEOUT: Duration = Duration::from_secs(30);

/// 固定用户每次递增控制版本，命令身份及会话序号与期望 WAL 序号一一对应。
fn command(seq: u64) -> CommandEnvelope {
    let id = CommandId(u128::from(seq));
    CommandEnvelope {
        command_id: id,
        session_id: 1,
        client_seq: seq,
        market_id: None,
        user_id: Some(UserId(6)),
        route_epoch: None,
        client_timestamp: None,
        received_at_unix_ns: None,
        payload: Command::ApplyUserControlFenceShard(ApplyUserControlFenceShard {
            parent_command_id: id,
            user_id: UserId(6),
            new_epoch: seq,
            action: UserFenceAction::FenceOnly,
            expected_primary_epoch: 7,
        }),
    }
}

/// 预编码命令载荷，计时从 WAL 记录的封装与追加开始。
fn records() -> Vec<WalRecord> {
    (1..=32)
        .map(|seq| WalRecord {
            cluster_id: 2,
            shard_id: 19,
            flags: 0,
            epoch: 7,
            shard_seq: seq,
            engine_time: 0,
            command_id: u128::from(seq),
            payload: encode_wal_command(&command(seq)).unwrap(),
        })
        .collect()
}

/// 从空目录追加一批记录，事后扫描核对每条的身份、载荷、顺序及完整性。
fn wal_append(base: &Path) -> io::Result<Duration> {
    let wal = base.join("wal");
    let input = records();
    let mut writer = SegmentWriter::new(&wal, 1024 * 1024)?;
    let start = Instant::now();
    for record in &input {
        writer.append(record)?;
    }
    let duration = start.elapsed();
    drop(writer);
    let scan = scan_segments(wal)?;
    assert_eq!(scan.segments.len(), 1);
    assert!(!scan.segments[0].torn_tail);
    assert_eq!(scan.records, input);
    Ok(duration)
}

/// 计入容量触发的单批追加、WAL 同步及清单持久登记，重开严格清单复查水位。
fn group_fsync(base: &Path) -> io::Result<Duration> {
    let wal = base.join("wal");
    let manifest = base.join("manifest");
    let input = records();
    let appender = RegisteredAppender::new(
        SegmentWriter::new(&wal, 1024 * 1024)?,
        ManifestManager::open(&manifest)?,
    )?;
    let mut batcher = DurableBatcher::new_with_config(
        appender,
        DurabilityConfig {
            profile: Profile::Benchmark,
            mode: DurabilityMode::GroupCommit {
                max_batch: GROUP,
                max_delay_micros: 10_000_000,
            },
            replication: ReplicationMode::LocalDurable,
            crash_recovery_required: true,
            ha_enabled: false,
            allow_data_loss_on_failover: false,
        },
        7,
    )?;
    let start = Instant::now();
    for record in &input {
        batcher.append_at(record, Instant::now())?;
    }
    let duration = start.elapsed();
    assert_eq!(batcher.committed(), 32);
    let sizes = batcher.metrics().batch_size();
    assert_eq!(sizes.buckets.iter().sum::<u64>(), 1);
    assert_eq!(sizes.sum, 32);
    drop(batcher);
    let manager = ManifestManager::open_recovery(manifest)?;
    assert_eq!(manager.state().local_durable_seq, 32);
    assert_eq!(scan_segments(wal)?.records, input);
    Ok(duration)
}

/// 只重试未入队的繁忙结果；已入队的命令或屏障只等一次回复。
fn admit<T>(mut send: impl FnMut() -> Result<T, ShardError>) -> T {
    let start = Instant::now();
    loop {
        match send() {
            Ok(accepted) => return accepted,
            Err(ShardError::Busy) if start.elapsed() < TIMEOUT => std::thread::yield_now(),
            Err(error) => panic!("分片入队失败 {error:?}"),
        }
    }
}

/// 在真实写者上执行一段连续命令，按回复原序计算事件摘要。
fn apply(handle: &ShardHandle, range: RangeInclusive<u64>) -> [u8; 32] {
    let mut pending = Vec::with_capacity(GROUP);
    for seq in range {
        let input = command(seq);
        pending.push((seq, admit(|| handle.submit_command(input.clone()))));
    }
    let mut hash = EventHasher::new();
    for (seq, response) in pending {
        let executed = response.recv_timeout(TIMEOUT).unwrap().unwrap();
        assert_eq!(executed.seq, seq);
        assert_eq!(executed.outcome, FormalOutcome::UserFence(seq));
        assert!(!executed.deduplicated);
        for event in &executed.events {
            hash.update(event).unwrap();
        }
    }
    hash.finish()
}

/// 在分片单写者的屏障取得不可变镜像。
fn capture(handle: &ShardHandle) -> SnapshotImage {
    admit(|| handle.take_snapshot(1))
        .recv_timeout(TIMEOUT)
        .unwrap()
        .unwrap()
}

/// 同一份 32 条命令的前缀用于快照写入基准及恢复基准的起点。
fn snapshot_or_recovery(base: &Path, recovery: bool) -> io::Result<Duration> {
    let wal = base.join("wal");
    let manifest = base.join("manifest");
    let snapshots = base.join("snapshot");
    std::fs::create_dir(&snapshots)?;
    let config = SnapshotRestoreConfig {
        cluster: ClusterId(2),
        shard: ShardId(19),
        primary_epoch: 7,
        routes: RouteTable::new([]).unwrap(),
        user_capacity: 8,
        idempotency: IdempotencyConfig {
            command_capacity: GROUP,
            session_capacity: 4,
            aliases_per_session: 16,
        },
        place: None,
        expect_registry: true,
        max_markets: 0,
        max_bytes: IMAGE_LIMIT,
    };
    let mut shard = Shard::start_group_fence_only(
        config.shard,
        config.cluster,
        ReservationRegistry::new([]).unwrap(),
        LogicalTime::new(0),
        (
            config.idempotency,
            config.primary_epoch,
            config.user_capacity,
        ),
        (&wal, &manifest),
        (GROUP, 10_000),
    )
    .unwrap();
    let handle = shard.handle();
    let mut writer = SnapshotWriter::start(shard.handle(), snapshots.clone(), IMAGE_LIMIT)?;
    apply(&handle, 1..=32);
    let prefix = capture(&handle);
    assert_eq!(prefix.snapshot_seq(), 32);
    let expected_prefix = prefix.state_digest(IMAGE_LIMIT).unwrap();
    drop(prefix);
    let start = Instant::now();
    writer
        .submit(1, capture(&handle))
        .unwrap()
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    let write_time = start.elapsed();
    writer.shutdown()?;
    let suffix_events = recovery.then(|| apply(&handle, 33..=64));
    let expected_final = capture(&handle).state_digest(IMAGE_LIMIT).unwrap();
    shard.shutdown(TIMEOUT).unwrap();
    let start = Instant::now();
    let manager = ManifestManager::open_recovery(manifest)?;
    if let Some(expected_events) = suffix_events {
        let replay = recover_snapshot_records(wal, snapshots, &manager, &config)?
            .expect("需要已提交快照及后缀")
            .replay()?;
        let duration = start.elapsed();
        assert_eq!(replay.executions.len(), GROUP);
        assert!(
            replay
                .executions
                .iter()
                .map(|execution| execution.seq)
                .eq(33..=64)
        );
        assert_eq!(replay.image.snapshot_seq(), 64);
        assert_eq!(
            replay.image.state_digest(IMAGE_LIMIT).unwrap(),
            expected_final
        );
        assert_eq!(replay.event_hash, expected_events);
        return Ok(duration);
    }
    assert_eq!(manager.state().latest_snapshot, Some((1, 32)));
    let restored = SnapshotImage::read_committed_snapshot(snapshots, &manager, &config)?
        .expect("需要已登记的快照");
    assert_eq!(restored.snapshot_seq(), 32);
    assert_eq!(restored.state_digest(IMAGE_LIMIT).unwrap(), expected_prefix);
    Ok(write_time)
}

/// 各样本只在完成校验后输出计时纳秒数及完成的单位数。
fn main() -> io::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [name, count] = args.as_slice() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "需要场景名称及正整数样本数",
        ));
    };
    let samples: NonZeroUsize = count
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "样本数须为正整数"))?;
    for _ in 0..samples.get() {
        let directory = TestDirectory::new();
        let base = &directory.0;
        let (duration, units) = match name.as_str() {
            "wal-append" => (wal_append(base)?, GROUP),
            "group-fsync" => (group_fsync(base)?, GROUP),
            "snapshot" => (snapshot_or_recovery(base, false)?, 1),
            "recovery" => (snapshot_or_recovery(base, true)?, GROUP),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "未知的持久化场景",
                ));
            }
        };
        println!("{},{units}", duration.as_nanos());
    }
    Ok(())
}
