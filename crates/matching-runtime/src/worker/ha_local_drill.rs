//! 显式启用本地持久后，用原主的成功回复与备机磁盘实际恢复出的命令核算损失条数。

use super::*;
use crate::test_directory::TestDirectory;
use crate::{AuditAction, AuditLog, AuditOutcome, AuditRecord};
use matching_domain::{ApplyUserControlFenceShard, UserFenceAction, UserId};
use matching_persistence::{
    DurabilityConfig, DurabilityMode, DurableBatcher, FileManifestStorage, ManifestManager,
    Profile, RegisteredAppender, ReplicationMode, SegmentWriter, StandbyReplica,
};
use sha2::{Digest, Sha256};
use std::path::Path;

/// 在指定副本的目录下创建空 WAL 写入器并初始化双槽清单。
fn appender(root: &Path) -> RegisteredAppender<FileManifestStorage> {
    RegisteredAppender::new(
        SegmentWriter::new(root.join("wal"), 64 * 1024).unwrap(),
        ManifestManager::open(root.join("manifest")).unwrap(),
    )
    .unwrap()
}

/// 为同一用户构造栅栏命令，用序号同时标识命令、客户端请求和预期的新控制纪元。
fn fence(seq: u64) -> CommandEnvelope {
    CommandEnvelope {
        command_id: CommandId(u128::from(seq)),
        session_id: 1,
        client_seq: seq,
        market_id: None,
        user_id: Some(UserId(6)),
        route_epoch: None,
        client_timestamp: None,
        received_at_unix_ns: None,
        payload: Command::ApplyUserControlFenceShard(ApplyUserControlFenceShard {
            parent_command_id: CommandId(200),
            user_id: UserId(6),
            new_epoch: seq,
            action: UserFenceAction::FenceOnly,
            expected_primary_epoch: 7,
        }),
    }
}

#[test]
fn audited_local_durable_loses_only_the_acknowledged_suffix_missing_on_standby() {
    let primary = TestDirectory::new();
    let standby = TestDirectory::new();
    let config = DurabilityConfig {
        profile: Profile::Production,
        mode: DurabilityMode::FsyncEach,
        replication: ReplicationMode::LocalDurable,
        ha_enabled: true,
        crash_recovery_required: true,
        allow_data_loss_on_failover: false,
    };
    assert!(config.validate().is_err());

    // 演练宿主先同步管理意图，再用显式配置创建批处理器，最后登记启用结果。
    let path = standby.0.join("operator.audit");
    let mut audit = AuditLog::create(&path, 2).unwrap();
    let mut change = AuditRecord {
        actor_id: 17,
        command_id: 88,
        action: AuditAction::Control,
        outcome: AuditOutcome::Attempt,
        market_id: None,
        route_epoch: None,
        primary_epoch: Some(7),
        scope: Some((2, 1)),
        command_digest: Sha256::digest(b"LocalDurable/FsyncEach/allow_data_loss_on_failover=true")
            .into(),
    };
    audit.append(&change).unwrap();
    let local = DurableBatcher::new_with_config(
        appender(&primary.0),
        DurabilityConfig {
            allow_data_loss_on_failover: true,
            ..config
        },
        7,
    )
    .unwrap();
    let replica_disk = DurableBatcher::new_with_config(
        appender(&standby.0),
        DurabilityConfig {
            ha_enabled: false,
            ..config
        },
        7,
    )
    .unwrap();
    let mut replica = StandbyReplica::new(replica_disk, 2, 1, 7, 1).unwrap();
    let mut shard = Shard::start_inner(
        ShardId(1),
        ClusterId(2),
        RouteTable::new([]).unwrap(),
        vec![],
        ShardConfig::default(),
        Some(ReservationRegistry::new([]).unwrap()),
        (
            LogicalTime::new(0),
            IdempotencyConfig::default(),
            7,
            8,
            None,
            Some(LocalDurableCommit {
                event_output: None,
                event_hasher: None,
                batcher: local.into_boxed(),
                epoch: 7,
                group: None,
                pending_replication: None,
                _wal_lease: Some(acquire_wal_directory(&primary.0.join("wal")).unwrap()),
            }),
        ),
    )
    .unwrap();
    change.outcome = AuditOutcome::Succeeded;
    audit.append(&change).unwrap();
    drop(audit);

    let mut acknowledged = Vec::new();
    for seq in 1..=3 {
        let command = fence(seq);
        let reply = super::tests::retry_busy(|| shard.handle().submit_command(command.clone()))
            .recv_timeout(Duration::from_secs(8))
            .unwrap()
            .unwrap();
        assert_eq!(reply.seq, seq);
        assert!(!reply.deduplicated);
        assert_eq!(reply.outcome, FormalOutcome::UserFence(seq));
        assert_eq!(reply.command_id, command.command_id);
        acknowledged.push(command);
        if seq == 1 {
            let wal = matching_persistence::scan_segments(primary.0.join("wal")).unwrap();
            let ack = replica.append_batch(&wal.records, Instant::now()).unwrap();
            assert_eq!(ack.through_seq, 1);
        }
    }
    shard.shutdown(Duration::from_secs(8)).unwrap();
    drop(replica);

    // 两边均走严格恢复，分别比对完整命令，防止仅凭水位计数误判内容。
    let restore = |root: &Path| {
        crate::recover_local_commands(root.join("wal"), root.join("manifest"), 0, 2, 1)
            .unwrap()
            .into_iter()
            .map(|entry| entry.command)
            .collect::<Vec<_>>()
    };
    assert_eq!(restore(&primary.0), acknowledged);
    assert_eq!(restore(&standby.0), acknowledged[..1]);
    assert_eq!(acknowledged[1..], [fence(2), fence(3)]);
    let recovered_audit = AuditLog::open(path, 2).unwrap();
    assert_eq!(
        recovered_audit.records(),
        &[
            AuditRecord {
                outcome: AuditOutcome::Attempt,
                ..change.clone()
            },
            change
        ]
    );
}
