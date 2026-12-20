//! 原备节点在管理请求下取得新写权，并按自己的持久前缀接任分片。
use crate::{
    AuthenticatedRecovery, FencedLog, FencedLogWriter, ReplicaWriterIdentity, TlsReplicaStream,
};
use matching_persistence::{FencedStandbyReplica, FileManifestStorage, RegisteredAppender};
use matching_runtime::{ReplayCheckpoint, Shard, ShardHandle, SnapshotRestoreConfig};
use std::{
    io,
    path::Path,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

/// 分片的写者角色；服务就绪还取决于路由、复制和发布恢复。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromotionRole {
    /// 只持有备节点，不接收业务变更。
    Standby,
    /// 已取得新纪元并采纳原备节点的持久前缀，尚未开放写入。
    Promoting,
    /// 替换备机和重放摘要已核验，事件已补发，当前仍持有主写权。路由及发布健康由分片单独报告。
    Primary,
    /// 晋升失败、分片停止或写权丢失。
    Blocked,
}

/// 晋升时使用的可信创世配置、末端影子摘要及持久目录。
pub struct PromotionConfig<'a> {
    /// 原备节点的完整 WAL 目录。
    pub wal: &'a Path,
    /// 原备节点的双槽清单目录。
    pub manifest: &'a Path,
    /// 分片的快照目录；本入口从创世 WAL 重放。
    pub snapshots: &'a Path,
    /// 已绑定本次新纪元的可信分片配置。
    pub trusted: &'a SnapshotRestoreConfig,
    /// 各市场的创世优先级策略。
    pub policies: &'a [(
        matching_domain::MarketId,
        matching_orderbook::QueuePriorityPolicy,
    )],
    /// 每个提交批次的最大记录数，以及该批次的最长等待时间（微秒）。
    pub group_commit: (usize, u64),
    /// 独立影子重放的末端序号、状态摘要、累计有序事件哈希及状态编码字节上限。末端序号须等于原备机持久水位。
    pub shadow: ReplayCheckpoint,
    /// 人工晋升必需的发布配置。接任者恢复本机事件日志、取得新的发布者租约，再向各必需消费者补发至已验证前缀。
    pub publication: crate::PublicationConfig,
    /// 单个复制帧的字节数上限。
    pub max_frame: usize,
    /// 每个恢复阶段用于控制存储和复制通信的超时时长。
    pub timeout: Duration,
}

/// 阶段专有资源；进入错误分支时丢弃写者，不能恢复旧角色。
enum Stage {
    /// 独占真实备机写入器和持久栅栏。
    Standby(Box<FencedStandbyReplica<RegisteredAppender<FileManifestStorage>>>),
    /// 新写者、原备机最后接收复制的主任期、该备机的连续持久水位。
    Promoting(FencedLogWriter, u64, u64),
    /// 新写者身份、随其租约绑定的证书、分片工作线程的观测句柄。
    Primary(ReplicaWriterIdentity, Vec<u8>, ShardHandle),
    /// 本次晋升已终止。
    Blocked,
}

/// 单次人工晋升；消耗原备机的独占写入器，新主仍在路由暂停状态启动。
pub struct ManualPromotion {
    /// 线性一致的分片写权权威。
    log: FencedLog,
    /// 备机阶段独占写入器，晋升中持有新写者，接任后保存验权身份和运行句柄。
    stage: Stage,
    /// 接任后连接同一认证备机的有界拨号回调。
    reconnect: Option<Box<dyn FnMut(Instant) -> io::Result<TlsReplicaStream> + Send>>,
}

impl ManualPromotion {
    /// 将真实备节点的独占权移交给人工晋升流程。
    pub fn standby(
        log: FencedLog,
        standby: FencedStandbyReplica<RegisteredAppender<FileManifestStorage>>,
    ) -> Self {
        Self {
            log,
            stage: Stage::Standby(Box::new(standby)),
            reconnect: None,
        }
    }
    /// 配置接任后的同纪元重连。回调须在给定期限内完成双向 TLS 握手。
    pub fn with_reconnect(
        mut self,
        connect: impl FnMut(Instant) -> io::Result<TlsReplicaStream> + Send + 'static,
    ) -> Self {
        self.reconnect = Some(Box::new(connect));
        self
    }
    /// 核验当前角色。证书绑定写权失效时报告受阻；权威不可读时返回错误。
    /// 此次观测仅反映检查时刻的写权，后续业务请求仍逐次核验。
    pub fn role(&self, deadline: Instant) -> io::Result<PromotionRole> {
        let (identity, cert, role) = match &self.stage {
            Stage::Standby(_) => return Ok(PromotionRole::Standby),
            Stage::Blocked => return Ok(PromotionRole::Blocked),
            Stage::Promoting(writer, ..) => (
                writer.replica_identity(),
                writer.promotion_certificate()?,
                PromotionRole::Promoting,
            ),
            Stage::Primary(identity, cert, handle) => {
                let observed = handle.observation();
                if !observed.thread_running || observed.shard_halted || observed.failed {
                    return Ok(PromotionRole::Blocked);
                }
                (*identity, cert.as_slice(), PromotionRole::Primary)
            }
        };
        match self
            .log
            .verify_bound_replica_writer(identity, cert, deadline)
        {
            Ok(()) => Ok(role),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(PromotionRole::Blocked),
            Err(e) => Err(e),
        }
    }
    /// 用预期旧纪元竞争新写权。在本地备机顺序点采纳已同步尾部后才能准备替换备机。
    /// 从备机阶段开始后若发生错误，本对象进入受阻状态。中断续办需重新打开原备机并核对持久来源记录。
    pub fn begin(
        &mut self,
        expected_primary_epoch: u64,
        ttl_seconds: u64,
        certificate: &[u8],
        deadline: Instant,
    ) -> io::Result<ReplicaWriterIdentity> {
        if !matches!(self.stage, Stage::Standby(_)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "只有备节点可以发起晋升",
            ));
        }
        let Stage::Standby(mut standby) = std::mem::replace(&mut self.stage, Stage::Blocked) else {
            unreachable!()
        };
        if Instant::now() >= deadline {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "晋升期限已过"));
        }
        let (state, floor) = standby.promotion_source()?;
        let claim = self.log.promotion_claim(
            state,
            floor,
            expected_primary_epoch,
            certificate,
            deadline,
        )?;
        let previous = claim.source_epoch;
        let mut writer = self.log.promote_source_until(
            expected_primary_epoch,
            ttl_seconds,
            certificate,
            claim,
            deadline,
        )?;
        let identity = writer.replica_identity();
        writer.adopt_promotion_source(&mut standby, previous, floor, deadline)?;
        self.stage = Stage::Promoting(writer, previous, floor);
        Ok(identity)
    }
    /// 严格核对替换备机、持久历史摘要和原备机末端双摘要；成功后启动路由仍暂停的分片。
    /// 从已验证前缀重建事件日志，并从持久游标补发后才交还分片。路由开放由外围协调。
    /// 入口先检查影子水位及可信配置的纪元。重放过程中若末端与影子检查点不符，返回的
    /// `InvalidData` 携带集群、分片、新纪元、持久水位及分歧类别。
    pub fn complete(
        &mut self,
        config: PromotionConfig<'_>,
        stream: TlsReplicaStream,
    ) -> io::Result<Shard> {
        if !matches!(self.stage, Stage::Promoting(..)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "当前没有待完成的晋升",
            ));
        }
        let Stage::Promoting(writer, previous, through) =
            std::mem::replace(&mut self.stage, Stage::Blocked)
        else {
            unreachable!()
        };
        let identity = writer.replica_identity();
        if config.shadow.shard_seq != through || config.trusted.primary_epoch != identity.epoch {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "影子水位或恢复纪元不匹配",
            ));
        }
        let certificate = writer.promotion_certificate()?.to_vec();
        let mismatch = Arc::new(OnceLock::new());
        let mut recovery = AuthenticatedRecovery::from_authority(
            writer,
            stream,
            config.shadow.max_state_bytes,
            config.max_frame,
            config.timeout,
        )?
        .with_promoted_prefix(previous, config.shadow, Arc::clone(&mismatch))
        .with_publication(config.publication)?;
        if let Some(connect) = self.reconnect.take() {
            recovery = recovery.with_reconnect(connect);
        }
        let shard = Shard::recover_replicated_group_with_genesis(
            config.wal,
            config.manifest,
            config.snapshots,
            config.trusted,
            config.policies,
            config.group_commit,
            recovery,
        )
        .map_err(|error| match mismatch.get() {
            Some(reason) => io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "集群 {} 分片 {} 晋升纪元 {} 在持久水位 {through} 核验失败：{reason}",
                    identity.cluster_id, identity.shard_id, identity.epoch
                ),
            ),
            None => io::Error::other(format!("晋升恢复失败：{error:?}")),
        })?;
        self.stage = Stage::Primary(identity, certificate, shard.handle());
        Ok(shard)
    }
}
