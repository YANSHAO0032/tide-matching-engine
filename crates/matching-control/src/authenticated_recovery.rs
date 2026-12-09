//! 证书绑定写权下的无快照分片接任协调。
use crate::{FencedLogWriter, ReplicatedAppender, TlsReplicaStream};
use matching_persistence::{FileManifestStorage, ManifestManager, RegisteredAppender};
use matching_runtime::{
    ReplicatedRecoveryCoordinator, SnapshotRecoveryRecords, SnapshotReplayResult,
    SnapshotRestoreConfig,
};
use std::{
    io,
    path::Path,
    time::{Duration, Instant},
};

/// 在指定可信状态和事件摘要下协调权威前缀、业务重放及认证复制。
///
/// 使用完整创世 WAL。主节点重启时从现有备机取得持久前缀，按需要补齐本地日志，
/// 或在重放验证后裁去本地超前的尾部。人工晋升以原备机的持久水位为准，替换备机
/// 必须逐条匹配该前缀，重放还须核对原备机同水位的独立影子状态与累计事件摘要。
/// 配置事件发布后，恢复器将事件日志及消费者游标的恢复交给运行时，在复制写者启动后执行。
pub struct AuthenticatedRecovery {
    /// 注册的发布恢复入口，在重放证据齐备后消费一次。
    recover_events: Option<matching_runtime::EventOutputRecovery>,
    /// 与本次接任绑定的权威写者。
    writer: FencedLogWriter,
    /// 已完成证书认证的备节点连接。
    stream: TlsReplicaStream,
    /// 接任验证完成后，以同一写者身份重连备节点的部署回调。
    reconnect: Option<Box<dyn FnMut(Instant) -> io::Result<TlsReplicaStream> + Send>>,
    /// 外围提供或从权威检查点读取的状态摘要。
    state_digest: [u8; 32],
    /// 外围提供或从权威检查点读取的累计事件摘要。
    event_hash: [u8; 32],
    /// 是否在恢复时读取最新权威检查点。
    authority_digest: bool,
    /// 已取得的权威检查点序号。
    checkpoint_seq: Option<u64>,
    /// 没有摘要时是否已验证首次回复前摘要协议的创世标记。
    genesis_verified: bool,
    /// 计算状态摘要的容量上限。
    max_state_bytes: usize,
    /// 单个复制帧的容量上限。
    max_frame: usize,
    /// 一个恢复阶段的外围请求共用的超时时长，下一阶段重新计算截止时刻。
    timeout: Duration,
    /// 已由备节点和权威日志协调的连续水位。
    baseline: Option<u64>,
    /// 人工晋升时原备机记录的旧主纪元，以及独立影子重放得到的末端水位和双摘要。
    /// 配置了发布恢复时，来源资格的清理随此记录移交给发布恢复回调。
    promoted_prefix: Option<(u64, matching_runtime::ReplayCheckpoint)>,
    /// 是否已经核对重放生成的状态及事件。
    replay_verified: bool,
}

impl AuthenticatedRecovery {
    /// 使用可信外围给出的状态摘要、事件摘要及已认证 TLS 连接构造恢复器。
    pub fn new(
        writer: FencedLogWriter,
        stream: TlsReplicaStream,
        (state_digest, event_hash): ([u8; 32], [u8; 32]),
        max_state_bytes: usize,
        max_frame: usize,
        timeout: Duration,
    ) -> io::Result<Self> {
        crate::replication::validate_limit(max_frame)?;
        if max_state_bytes == 0
            || timeout.is_zero()
            || Instant::now().checked_add(timeout).is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "恢复容量或期限无效",
            ));
        }
        Ok(Self {
            writer,
            stream,
            reconnect: None,
            state_digest,
            event_hash,
            authority_digest: false,
            checkpoint_seq: None,
            genesis_verified: false,
            max_state_bytes,
            max_frame,
            timeout,
            baseline: None,
            promoted_prefix: None,
            replay_verified: false,
            recover_events: None,
        })
    }
    /// 构造使用权威摘要的恢复器；协调时读取最新检查点。
    ///
    /// 没有检查点时，必须验证创世协议标记并从完整创世 WAL 重放。
    pub fn from_authority(
        writer: FencedLogWriter,
        stream: TlsReplicaStream,
        max_state_bytes: usize,
        max_frame: usize,
        timeout: Duration,
    ) -> io::Result<Self> {
        let mut recovery = Self::new(
            writer,
            stream,
            ([0; 32], [0; 32]),
            max_state_bytes,
            max_frame,
            timeout,
        )?;
        recovery.authority_digest = true;
        Ok(recovery)
    }
    /// 登记接任完成后使用的拨号回调。回调须在给定的绝对期限内完成连接及双向 TLS 握手，且对端证书与初始连接一致。
    pub fn with_reconnect(
        mut self,
        connect: impl FnMut(Instant) -> io::Result<TlsReplicaStream> + Send + 'static,
    ) -> Self {
        self.reconnect = Some(Box::new(connect));
        self
    }
    /// 固定本次晋升已采纳的原备机前缀；替换备机只能证明相同的历史。
    pub(crate) fn with_promoted_prefix(
        mut self,
        previous_epoch: u64,
        shadow: matching_runtime::ReplayCheckpoint,
    ) -> Self {
        self.promoted_prefix = Some((previous_epoch, shadow));
        self
    }
    /// 提供本次写者身份，供事件发布恢复绑定同一控制存储和命名空间。
    pub(crate) fn publication_writer(&self) -> &FencedLogWriter {
        &self.writer
    }
    /// 配置只在当前写者的业务重放核验后调用一次的发布恢复操作。
    pub(crate) fn with_event_recovery(
        mut self,
        recover: impl FnOnce(
            &SnapshotReplayResult,
        ) -> io::Result<Box<dyn matching_runtime::CommittedEventOutput>>
        + Send
        + 'static,
    ) -> Self {
        self.recover_events = Some(Box::new(recover));
        self
    }

    fn deadline(&self) -> io::Result<Instant> {
        Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "恢复期限溢出"))
    }
}

impl ReplicatedRecoveryCoordinator for AuthenticatedRecovery {
    type Appender = ReplicatedAppender<RegisteredAppender<FileManifestStorage>>;
    fn replay_checkpoint(&self) -> Option<matching_runtime::ReplayCheckpoint> {
        self.checkpoint_seq
            .map(|shard_seq| matching_runtime::ReplayCheckpoint {
                shard_seq,
                state_digest: self.state_digest,
                event_hash: self.event_hash,
                max_state_bytes: self.max_state_bytes,
            })
    }
    fn recover(
        &mut self,
        wal: &Path,
        _snapshots: &Path,
        manager: &mut ManifestManager<FileManifestStorage>,
        trusted: &SnapshotRestoreConfig,
        policies: &[(
            matching_domain::MarketId,
            matching_orderbook::QueuePriorityPolicy,
        )],
    ) -> io::Result<SnapshotRecoveryRecords> {
        if self.baseline.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "恢复器只支持一次创世前缀协调",
            ));
        }
        if self.recover_events.is_none() {
            self.writer
                .ingress_owner(self.timeout)
                .claim_replication_only()?;
        }
        let deadline = self.deadline()?;
        let baseline = if let Some((_, shadow)) = self.promoted_prefix {
            if manager.state().local_durable_seq != shadow.shard_seq {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "原备机清单与晋升水位不一致",
                ));
            }
            self.writer
                .verify_replacement_replica(&mut self.stream, shadow.shard_seq, deadline)?;
            shadow.shard_seq
        } else {
            self.writer
                .reconcile_authenticated_remote_prefix(&mut self.stream, 0, deadline)?
        };
        if self.authority_digest {
            if let Some(checkpoint) = self.writer.load_latest_digest(deadline)? {
                if checkpoint.shard_seq > baseline {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "摘要与备节点水位不一致",
                    ));
                }
                self.state_digest = checkpoint.state_digest;
                self.event_hash = checkpoint.event_hash;
                self.checkpoint_seq = Some(checkpoint.shard_seq);
            } else {
                self.writer.verify_genesis_protocol(deadline)?;
                self.genesis_verified = true;
            }
        }
        if manager.state().local_durable_seq < baseline {
            self.writer
                .extend_verified_local_prefix(wal, manager, 64 * 1024 * 1024, deadline)?;
        }
        let result = self
            .writer
            .recover_verified_genesis_prefix(wal, manager, trusted, policies, deadline)?;
        if result.snapshot().committed_through != baseline {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "本地与备节点水位不一致",
            ));
        }
        self.baseline = Some(baseline);
        Ok(result)
    }
    fn verify_replay(&mut self, replay: &SnapshotReplayResult) -> io::Result<()> {
        if self.baseline.is_none()
            || self.replay_verified
            || (self.checkpoint_seq.is_none()
                && !self.genesis_verified
                && (replay
                    .image
                    .state_digest(self.max_state_bytes)
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "恢复状态摘要计算失败")
                    })?
                    != self.state_digest
                    || replay.event_hash != self.event_hash))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "恢复状态或事件摘要不一致",
            ));
        }
        if let Some((previous_epoch, shadow)) = self.promoted_prefix {
            let digest = replay
                .image
                .promotion_source_digest(previous_epoch, self.max_state_bytes)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "晋升末端摘要计算失败"))?;
            if replay.image.snapshot_seq() != shadow.shard_seq
                || digest != shadow.state_digest
                || replay.event_hash != shadow.event_hash
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "晋升末端状态或有序事件摘要不匹配",
                ));
            }
        }
        self.writer.verify_bound_lease(self.deadline()?)?;
        self.replay_verified = true;
        Ok(())
    }
    /// 取出一次性回调。启用发布的人工晋升在必需收件箱追平后清除原备机的来源资格；仅复制模式由恢复写入器完成这一步。
    fn take_event_recovery(&mut self) -> io::Result<Option<matching_runtime::EventOutputRecovery>> {
        if !self.replay_verified {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "恢复事件前缀未经核验",
            ));
        }
        let Some(recover) = self.recover_events.take() else {
            return Ok(None);
        };
        let Some((previous, shadow)) = self.promoted_prefix.take() else {
            return Ok(Some(recover));
        };
        let complete = self
            .writer
            .complete_promotion_operation(previous, shadow.shard_seq)?;
        let timeout = self.timeout;
        Ok(Some(Box::new(move |replay| {
            let output = recover(replay)?;
            let deadline = Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| io::Error::other("晋升确认期限溢出"))?;
            complete(deadline)?;
            Ok(output)
        })))
    }
    fn reconcile_local(
        &mut self,
        wal: &Path,
        manager: &mut ManifestManager<FileManifestStorage>,
        trusted: &SnapshotRestoreConfig,
        baseline: u64,
    ) -> io::Result<()> {
        if !self.replay_verified || self.baseline != Some(baseline) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "重放尚未验证"));
        }
        if manager.state().local_durable_seq > baseline {
            let deadline = self.deadline()?;
            matching_persistence::reconcile_local_prefix(
                wal,
                manager,
                baseline,
                trusted.cluster.get(),
                trusted.shard.get(),
                |records, target| {
                    self.writer
                        .verify_reconciliation_prefix(records, target, deadline)
                },
            )?;
        }
        if manager.state().local_durable_seq != baseline {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "本地与权威水位不一致",
            ));
        }
        Ok(())
    }
    fn finish(
        mut self,
        local: RegisteredAppender<FileManifestStorage>,
        baseline: u64,
        _replay: &SnapshotReplayResult,
    ) -> io::Result<Self::Appender> {
        if !self.replay_verified || self.baseline != Some(baseline) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "恢复阶段或水位不一致",
            ));
        }
        let deadline = self.deadline()?;
        self.writer.verify_bound_lease(deadline)?;
        crate::send_replica_resume(
            &mut self.stream,
            self.writer.replica_identity(),
            baseline,
            deadline,
        )?;
        if let Some((previous, shadow)) = self.promoted_prefix {
            self.writer
                .finish_promotion_source(previous, shadow.shard_seq, deadline)?;
        }
        self.writer.verify_bound_lease(deadline)?;
        if let Some(connect) = self.reconnect {
            return ReplicatedAppender::new_authenticated_reconnecting(
                local,
                self.stream,
                self.writer,
                self.max_frame,
                self.timeout,
                connect,
            );
        }
        ReplicatedAppender::new_authenticated(
            local,
            self.stream,
            self.writer,
            self.max_frame,
            self.timeout,
        )
    }
}
