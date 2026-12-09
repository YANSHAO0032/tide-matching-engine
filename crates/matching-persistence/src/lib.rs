//! WAL 记录、持久提交、清单、本地恢复与安全回收。

mod durability;
mod manifest;
mod manifest_file;
mod metrics;
/// WAL 写入和批量提交的指标与快照。
pub use metrics::{BatchSizeSnapshot, DurabilityMetrics, LATENCY_BOUNDS_US, LatencySnapshot};
mod record;
mod recovery;
mod replica_epoch;
mod scan;
mod segment;
mod snapshot;
mod wal_gc;
pub use durability::{
    BoxedDurableAppender, CommitWatermark, DurabilityConfig, DurabilityError, DurabilityMode,
    DurableAppender, DurableBatcher, FencedStandbyReplica, PrimaryWriteFence, Profile,
    RegisteredAppender, ReplicaDurableAck, ReplicationMode, StandbyReplica,
};
pub use manifest::{ManifestIntent, ManifestManager, ManifestState, ManifestStorage};
pub use manifest_file::{FileManifestStorage, sync_directory};
pub use record::{WalError, WalRecord};
pub use recovery::{
    extend_local_prefix, reconcile_local_prefix, recover_committed, recover_local,
    recover_local_with_manifest, repair_local_wal, repair_local_wal_with_manifest,
};
pub use replica_epoch::{ReplicaEpochState, ReplicaEpochStore};
pub use scan::{ScanError, ScanResult, scan_segment};
pub use segment::{SegmentMeta, SegmentScan, SegmentWriter, scan_segments, truncate_torn_tail};
pub use snapshot::{
    commit_snapshot, read_committed_snapshot, read_previous_snapshot, read_snapshot,
    write_migration_snapshot_file, write_snapshot_file,
};
pub use wal_gc::{WalGcPolicy, run_wal_gc};

/// 计算 Castagnoli 多项式的 CRC32C，用于检测持久化记录损坏。
///
/// 按字节输入顺序计算，初始值与最终异或值均为全一。
pub fn crc32c(bytes: &[u8]) -> u32 {
    extend_crc32c(0, bytes)
}

/// 从前缀的 CRC32C 继续累积下一段；空前缀的校验值为零。
pub fn extend_crc32c(previous: u32, bytes: &[u8]) -> u32 {
    let mut crc = !previous;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82f6_3b78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}
