//! 在新备机的独占目录验证角色互换后的 WAL 预置和旧尾部隔离。
use matching_control::{EtcdClient, FencedLog};
use matching_domain::{ClusterId, ShardId};
use matching_persistence::{
    DurableAppender, FileManifestStorage, ManifestManager, RegisteredAppender, SegmentWriter,
    WalRecord, recover_local_with_manifest,
};
use std::time::{Duration, Instant};

#[test]
#[ignore = "需要独立本地 etcd 测试集群"]
fn replacement_uses_committed_bytes_and_never_adopts_old_primary_tail() {
    let endpoints = std::env::var("TIDE_ETCD_TEST_ENDPOINTS")
        .unwrap()
        .split(',')
        .map(str::to_owned)
        .collect();
    let client = EtcdClient::new(endpoints, Duration::from_secs(3), true).unwrap();
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let log = FencedLog::new(
        client,
        &format!("/tide-test/replacement/{}-{stamp}", std::process::id()),
        ClusterId(7),
        ShardId(8),
    )
    .unwrap();
    let mut original = log.acquire_bound(30, b"original").unwrap();
    let old_id = original.replica_identity();
    let first = WalRecord {
        cluster_id: 7,
        shard_id: 8,
        epoch: old_id.epoch,
        flags: 0,
        shard_seq: 1,
        engine_time: 0,
        command_id: 97,
        payload: vec![1],
    };
    let extra = WalRecord {
        shard_seq: 2,
        command_id: 98,
        ..first.clone()
    };
    original.append(&first).unwrap();
    original.prepare(&extra).unwrap();
    original.revoke().unwrap();
    let mut next = log.acquire_bound(30, b"successor").unwrap();
    let id = next.replica_identity();
    let dir = std::env::temp_dir().join(format!("tide-replacement-{}-{stamp}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    for (name, records) in [
        ("fresh", vec![]),
        ("aligned", vec![first.clone()]),
        ("interrupted-trim", vec![first.clone()]),
        ("ahead", vec![first.clone(), extra.clone()]),
        (
            "unexpected-epoch",
            vec![
                first.clone(),
                WalRecord {
                    epoch: id.epoch,
                    ..extra.clone()
                },
            ],
        ),
        (
            "conflict",
            vec![
                WalRecord {
                    payload: vec![77],
                    ..first.clone()
                },
                extra.clone(),
            ],
        ),
    ] {
        let wal = dir.join(format!("{name}-wal"));
        let manifest = dir.join(format!("{name}-manifest"));
        std::fs::create_dir(&wal).unwrap();
        std::fs::create_dir(&manifest).unwrap();
        let mut local = RegisteredAppender::new(
            SegmentWriter::new(&wal, 4096).unwrap(),
            ManifestManager::open(&manifest).unwrap(),
        )
        .unwrap();
        for record in &records {
            local.append(record).unwrap();
        }
        if !records.is_empty() {
            local.sync().unwrap();
        }
        drop(local);
        if name == "interrupted-trim" {
            // 模拟新清单已同步，旧主尾部的物理截断尚未完成便中断。
            use std::io::Write;
            let mut segment = std::fs::OpenOptions::new()
                .append(true)
                .open(wal.join("00000000000000000001.wal"))
                .unwrap();
            segment.write_all(&extra.encode().unwrap()).unwrap();
            segment.sync_all().unwrap();
            assert_eq!(
                matching_persistence::scan_segments(&wal)
                    .unwrap()
                    .records
                    .len(),
                2
            );
        }
        let mut manager = ManifestManager::<FileManifestStorage>::open_recovery(&manifest).unwrap();
        for (identity, cert, floor) in [
            (old_id, b"original".as_slice(), 1),
            (id, b"original".as_slice(), 1),
            (id, b"successor".as_slice(), 0),
        ] {
            assert!(
                log.prepare_replacement_wal(
                    (identity, cert),
                    floor,
                    &wal,
                    &mut manager,
                    4096,
                    deadline()
                )
                .is_err()
            );
            assert_eq!(
                recover_local_with_manifest(&wal, &manager, 0, 7, 8).unwrap(),
                records
            );
        }
        let result = log.prepare_replacement_wal(
            (id, b"successor"),
            1,
            &wal,
            &mut manager,
            4096,
            deadline(),
        );
        if matches!(name, "conflict" | "unexpected-epoch") {
            assert!(result.is_err());
            assert_eq!(
                recover_local_with_manifest(&wal, &manager, 0, 7, 8).unwrap(),
                records
            );
        } else {
            result.unwrap();
            let retained = recover_local_with_manifest(&wal, &manager, 0, 7, 8).unwrap();
            assert_eq!(retained.as_slice(), std::slice::from_ref(&first));
            assert_eq!(
                matching_persistence::scan_segments(&wal).unwrap().records,
                retained
            );
        }
    }
    assert_eq!(log.committed().unwrap(), 1);
    assert!(log.read(2).unwrap().is_none());
    next.revoke().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
