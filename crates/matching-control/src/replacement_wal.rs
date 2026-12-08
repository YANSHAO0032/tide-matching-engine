//! 按原备机已经协调的水位预置接任后的复制目标。
use crate::{FencedLog, ReplicaWriterIdentity};
use matching_persistence::{
    FileManifestStorage, ManifestManager, WalRecord, extend_local_prefix, reconcile_local_prefix,
    recover_local_with_manifest, repair_local_wal_with_manifest,
};
use std::{cmp::Ordering, io, path::Path, time::Instant};

impl FencedLog {
    /// 用新主的证书绑定身份和已协调水位，校准替换备机的完整创世 WAL。
    ///
    /// 在替换备机停写且目录独占时调用。清单须经严格恢复打开，新目录应先初始化双槽。
    /// 保留区间须逐条匹配权威记录。落后时按序同步并登记缺失记录；超前时先持久降低清单水位，再按清单截断尾部。
    /// 发生 I/O 错误或验权失败后，从严格恢复的清单水位继续协调。恢复复制还须通过新纪元的认证握手。
    pub fn prepare_replacement_wal(
        &self,
        (identity, certificate): (ReplicaWriterIdentity, &[u8]),
        through_seq: u64,
        wal: &Path,
        manager: &mut ManifestManager<FileManifestStorage>,
        max_segment_size: u64,
        deadline: Instant,
    ) -> io::Result<()> {
        if !manager.recovery_checked()
            || manager.state().generation < 2
            || !(64..=64 * 1024 * 1024).contains(&max_segment_size)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "替换备机需要严格双槽清单和有效段容量",
            ));
        }
        let check_floor = || {
            self.verify_bound_replica_writer(identity, certificate, deadline)?;
            if self.committed_until(deadline)? != through_seq {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "权威水位与晋升前缀不同",
                ));
            }
            Ok(())
        };
        check_floor()?;
        let read = |seq| {
            self.read_until(seq, deadline)?
                .filter(|r| r.epoch > 0 && r.epoch < identity.epoch)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "权威历史记录缺失或纪元无效")
                })
        };
        let verify_prefix = |records: &[WalRecord]| {
            for record in records {
                if read(record.shard_seq)? != *record {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "替换备机 WAL 与权威记录不一致",
                    ));
                }
            }
            check_floor()
        };
        let (cluster, shard) = (identity.cluster_id, identity.shard_id);
        let local = manager.state().local_durable_seq;
        match local.cmp(&through_seq) {
            Ordering::Less => {
                let mut suffix = Vec::new();
                let mut seq = local;
                while seq < through_seq {
                    seq = seq
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("复制序号溢出"))?;
                    suffix.try_reserve(1).map_err(io::Error::other)?;
                    suffix.push(read(seq)?);
                }
                extend_local_prefix(
                    wal,
                    manager,
                    max_segment_size,
                    cluster,
                    shard,
                    &suffix,
                    |prefix, _| verify_prefix(prefix),
                )?;
            }
            Ordering::Greater => {
                // 只能丢弃旧纪元遗留的尾部。出现本纪元记录或纪元倒退时先保留现场。
                let history = recover_local_with_manifest(wal, manager, 0, cluster, shard)?;
                if history
                    .iter()
                    .any(|r| r.epoch == 0 || r.epoch >= identity.epoch)
                    || history.windows(2).any(|pair| pair[0].epoch > pair[1].epoch)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "本地 WAL 不是旧主的连续历史",
                    ));
                }
                drop(history);
                reconcile_local_prefix(wal, manager, through_seq, cluster, shard, |prefix, _| {
                    verify_prefix(prefix)
                })?;
            }
            Ordering::Equal => {
                verify_prefix(&recover_local_with_manifest(
                    wal, manager, 0, cluster, shard,
                )?)?;
                // 协调清单已经落盘但文件截断尚未完成时，从同一水位继续修复。
                repair_local_wal_with_manifest(wal, manager, 0, cluster, shard)?;
            }
        }
        check_floor()
    }
}
