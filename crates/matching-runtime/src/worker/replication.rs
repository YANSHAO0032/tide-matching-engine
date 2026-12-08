//! 在唯一分片写者上按备节点确认前缀安装候选，保留未完成批次等待同一纪元补传。
use super::*;

/// 复制分片空闲时的停放时长，亦用于限制两次补传轮询的频率。
pub(super) const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// 单写者检查复制链健康和本地待确认记录数，发布变更准入状态。补传回执先安装，再重新开放入口。
pub(super) fn observe(
    gate: &LocalDurableCommit,
    metrics: &ExecutionMetrics,
    diagnostics: &DiagnosticBuffer,
    cluster: ClusterId,
    shard: ShardId,
) -> bool {
    let blocked = gate.batcher.local_durable() != gate.batcher.committed()
        || gate.batcher.appender().replication_ready() != Some(true);
    if blocked {
        block(gate, metrics, diagnostics, cluster, shard);
    } else {
        metrics.replication_lag.store(0, Ordering::Release);
        metrics.replication_blocked.store(false, Ordering::Release);
    }
    blocked
}

/// 先发布本地已同步但尚未提交的记录数，再关闭变更准入；每次转入阻塞时记录一条告警。
pub(super) fn block(
    gate: &LocalDurableCommit,
    metrics: &ExecutionMetrics,
    diagnostics: &DiagnosticBuffer,
    cluster: ClusterId,
    shard: ShardId,
) {
    let lag = gate
        .batcher
        .local_durable()
        .checked_sub(gate.batcher.committed())
        .expect("提交超过本地持久水位");
    metrics.replication_lag.store(lag, Ordering::Release);
    if !metrics.replication_blocked.swap(true, Ordering::AcqRel) {
        diagnostics.record(DiagnosticEvent {
            kind: DiagnosticKind::ReplicationBlocked,
            cluster_id: cluster,
            shard_id: shard,
            shard_seq: Some(gate.batcher.committed()),
            command_id: None,
            io_kind: None,
        });
    }
}

/// 回复依赖的顺序点包含它之前的所有命令，去重命中也不能越过未提交尾部。
pub(super) struct PlannedReply {
    /// 本次请求的一次性回复端，去重命中和前置拒绝也使用此通道。
    pub(super) reply: CommandReply<Result<FormalExecution, FormalError>>,
    /// 在私有批次候选中得到的结果和未发布事件。
    pub(super) result: Result<FormalExecution, FormalError>,
    /// 本请求执行后候选的最后应用序号。即使去重返回历史序号，此回复也须等待此前缀提交。
    pub(super) after: u64,
    /// 仅复制模式保留首次执行的命令，用于重建部分提交的候选。
    pub(super) command: Option<CommandEnvelope>,
}

/// 批次末尾的私有状态和仍待返回的有序结果。
pub(super) struct PendingFormalBatch {
    /// 完整批次确认时可以直接安装的候选。
    pub(super) complete: FormalBatchCandidate,
    /// 按请求顺序保留的回复，数量受批次上限约束。
    pub(super) replies: Vec<PlannedReply>,
}
impl PendingFormalBatch {
    /// 部分确认时从上次安装的状态执行新增前缀；完整确认复用批次末尾候选。
    pub(super) fn release_committed(
        mut self,
        gate: &mut LocalDurableCommit,
        context: FormalGroupContext<'_>,
    ) {
        let through = gate.batcher.committed();
        assert!(
            (context.seq.last_applied()..=self.complete.fence.seq.last_applied())
                .contains(&through),
            "确认水位超出候选范围"
        );
        let count = self.replies.partition_point(|reply| reply.after <= through);
        let (candidate, replies) = if count == self.replies.len() {
            (self.complete, self.replies)
        } else {
            if count == 0 {
                gate.pending_replication = Some(self);
                return;
            }
            let prefix = self.replies.drain(..count).collect::<Vec<_>>();
            let mut candidate =
                FormalBatchCandidate::new(&context, gate.epoch).expect("部分提交候选分配失败");
            for reply in &prefix {
                if let Some(command) = &reply.command {
                    let applied = candidate
                        .stage(command.clone(), context.routes)
                        .expect("持久命令无法重放");
                    assert!(
                        reply
                            .result
                            .as_ref()
                            .is_ok_and(|planned| planned == &applied),
                        "重放前缀与初次执行的业务结果、原序事件或行情不一致"
                    );
                }
            }
            gate.pending_replication = Some(self);
            (candidate, prefix)
        };
        assert_eq!(
            candidate.fence.seq.last_applied(),
            through,
            "安装水位不等于提交水位"
        );
        install_committed(gate, context, candidate, replies);
    }
}

/// 按写入器配置登记提交前缀的摘要，再安装状态，并依请求顺序交付结果和事件。
fn install_committed(
    gate: &mut LocalDurableCommit,
    context: FormalGroupContext<'_>,
    candidate: FormalBatchCandidate,
    replies: Vec<PlannedReply>,
) {
    if candidate.fence.seq.last_applied() > context.seq.last_applied()
        && let Some(event_hasher) = gate.event_hasher.as_mut()
    {
        for planned in &replies {
            if let Ok(execution) = &planned.result
                && !execution.deduplicated
            {
                for event in &execution.events {
                    wal_or_halt(
                        event_hasher
                            .update(event)
                            .map_err(|_| std::io::Error::other("事件摘要编码失败")),
                        DiagnosticKind::WalSync,
                        Some(execution.command_id),
                        Some(execution.seq),
                    );
                }
            }
        }
        let image = candidate
            .digest_image(&context)
            .expect("摘要候选状态分配失败");
        let state = image
            .state_digest(256 * 1024 * 1024)
            .expect("状态摘要编码失败");
        let events = event_hasher.clone().finish();
        wal_or_halt(
            gate.batcher
                .checkpoint_digest(candidate.fence.seq.last_applied(), state, events),
            DiagnosticKind::WalSync,
            None,
            Some(candidate.fence.seq.last_applied()),
        );
    }
    *context.epochs = candidate.fence.epochs;
    *context.dedup = candidate.fence.dedup;
    *context.seq = candidate.fence.seq;
    *context.markets = candidate.markets;
    *context.managed_markets = candidate.managed_markets;
    *context.registry = candidate.registry;
    *context.place = candidate.place;
    if let Some(metrics) = context.metrics {
        metrics.shard_halted.store(
            context
                .place
                .as_ref()
                .is_some_and(|state| state.shard_kill_active),
            Ordering::Release,
        );
    }
    for PlannedReply { reply, result, .. } in replies {
        if let Some(metrics) = context.metrics {
            metrics.observe_formal(&result);
        }
        let _ = reply.send(result);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use matching_domain::{ApplyUserControlFenceShard, UserFenceAction, UserId};
    use matching_persistence::{
        DurabilityConfig, DurabilityMode, DurableBatcher, Profile, ReplicaDurableAck,
        ReplicationMode, WalRecord,
    };
    use std::io;

    /// 控制测试批次的本地同步、备机确认水位和重连后的健康状态。
    struct ControlledReplica {
        /// 告知测试线程已追加且正在等待同步。
        syncing: SyncSender<()>,
        /// 允许本机同步完成。
        synced: Receiver<()>,
        /// 在部分前缀登记摘要前向测试线程发送通知。
        checkpointing: SyncSender<()>,
        /// 允许部分前缀的摘要登记完成。
        checkpointed: Receiver<()>,
        /// 测试线程推进的备节点连续水位。
        through: Arc<AtomicU64>,
        /// 备机心跳是否允许接受下一个批次。
        healthy: Arc<AtomicBool>,
        /// 模拟备机向主节点返回的最后一个连续序号。
        acked: u64,
    }

    impl DurableAppender for ControlledReplica {
        fn primary_write_fence(&self) -> Option<matching_persistence::PrimaryWriteFence> {
            Some(matching_persistence::PrimaryWriteFence::new(
                237,
                37,
                7,
                || Ok(()),
            ))
        }
        fn would_rotate(&self, _: &WalRecord) -> io::Result<bool> {
            Ok(false)
        }
        fn append(&mut self, _: &WalRecord) -> io::Result<()> {
            Ok(())
        }
        fn sync(&mut self) -> io::Result<()> {
            self.syncing.send(()).unwrap();
            self.synced.recv_timeout(Duration::from_secs(5)).unwrap();
            self.healthy.store(false, Ordering::Release);
            Ok(())
        }
        fn take_replica_ack(&mut self) -> Option<ReplicaDurableAck> {
            self.retry_replication().unwrap()
        }
        fn checkpoint_digest(&mut self, seq: u64, _: [u8; 32], _: [u8; 32]) -> io::Result<()> {
            if seq == 1 {
                self.checkpointing.send(()).unwrap();
                self.checkpointed
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            Ok(())
        }
        fn supports_replication_retry(&self) -> bool {
            true
        }
        fn retry_replication(&mut self) -> io::Result<Option<ReplicaDurableAck>> {
            let through = self.through.load(Ordering::Acquire);
            if self.acked == through {
                return Ok(None);
            }
            let first_seq = self.acked.checked_add(1).unwrap();
            self.acked = through;
            Ok(Some(ReplicaDurableAck {
                cluster_id: 237,
                shard_id: 37,
                epoch: 7,
                first_seq,
                through_seq: through,
            }))
        }
        fn replication_ready(&self) -> Option<bool> {
            Some(self.healthy.load(Ordering::Acquire))
        }
    }

    fn command(id: u64) -> CommandEnvelope {
        CommandEnvelope {
            command_id: CommandId(u128::from(id)),
            session_id: 1,
            client_seq: id,
            market_id: None,
            user_id: Some(UserId(2)),
            route_epoch: None,
            client_timestamp: None,
            received_at_unix_ns: None,
            payload: Command::ApplyUserControlFenceShard(ApplyUserControlFenceShard {
                parent_command_id: CommandId(3),
                user_id: UserId(2),
                new_epoch: id,
                action: UserFenceAction::FenceOnly,
                expected_primary_epoch: 7,
            }),
        }
    }

    fn admitted<T>(mut send: impl FnMut() -> Result<T, ShardError>) -> T {
        let deadline = Instant::now().checked_add(Duration::from_secs(5)).unwrap();
        loop {
            match send() {
                Ok(reply) => return reply,
                Err(ShardError::Busy) if Instant::now() < deadline => thread::yield_now(),
                Err(error) => panic!("入队失败：{error:?}"),
            }
        }
    }

    #[test]
    fn blocked_tail_holds_queued_mutation_barrier_and_shutdown_until_prefix_applied() {
        for partial_on_sync in [false, true] {
            exercise_blocked_batch(partial_on_sync);
        }
    }

    #[test]
    fn owner_loss_rejects_ingress_and_already_queued_mutation_before_wal() {
        let wait = Duration::from_secs(5);
        let owner = Arc::new(AtomicBool::new(true));
        let append_count = Arc::new(AtomicU64::new(0));
        let appender = OwnerProbe {
            owner: owner.clone(),
            append_count: append_count.clone(),
            ack: None,
        };
        let mut batcher = DurableBatcher::new_with_config(
            appender,
            DurabilityConfig {
                profile: Profile::Production,
                mode: DurabilityMode::GroupCommit {
                    max_batch: 1,
                    max_delay_micros: 100,
                },
                replication: ReplicationMode::StandbyDurable,
                crash_recovery_required: true,
                ha_enabled: true,
                allow_data_loss_on_failover: false,
            },
            7,
        )
        .unwrap();
        batcher.set_standby_available(true);
        let place = PlaceSupportConfig::empty_for_migration(
            matching_risk::RiskKeySet::new(1, []).unwrap(),
            crate::PlaceLimits {
                active_orders: 4,
                terminal_history: 4,
                client_id_bytes: 8,
            },
        )
        .unwrap();
        let mut shard = Shard::start_inner(
            ShardId(38),
            ClusterId(238),
            RouteTable::new([]).unwrap(),
            vec![],
            ShardConfig::default(),
            Some(ReservationRegistry::new([]).unwrap()),
            (
                LogicalTime::new(0),
                IdempotencyConfig::default(),
                7,
                8,
                Some(place),
                Some(LocalDurableCommit {
                    pending_replication: None,
                    event_hasher: None,
                    batcher: batcher.into_boxed(),
                    epoch: 7,
                    group: Some((1, 100)),
                    _wal_lease: None,
                }),
            ),
        )
        .unwrap();
        let handle = shard.handle();
        let health = crate::Health::new(vec![handle.clone()]).unwrap();
        for dependency in [
            crate::HealthDependency::Recovery,
            crate::HealthDependency::Persistence,
            crate::HealthDependency::Control,
        ] {
            health.set_healthy(dependency, true);
        }
        assert!(health.ready());
        let mut kill = command(19);
        let parent = CommandId(17);
        kill.user_id = None;
        kill.command_id = crate::ControlCoordinator::derive_shard_kill_id(
            ClusterId(238),
            ShardId(38),
            parent,
            false,
        );
        kill.payload = Command::ShardKillSwitch(matching_domain::ShardKillSwitch {
            target_shard_id: ShardId(38),
            parent_command_id: parent,
            expected_primary_epoch: 7,
            active: false,
            cancel_all: false,
        });
        // 此复制分片没有本机主节点租约。写权有效时可执行分片开关，重复请求命中幂等结果。
        let first = admitted(|| handle.submit_command(kill.clone()))
            .recv_timeout(wait)
            .unwrap()
            .unwrap();
        assert_eq!(first.seq, 1);
        assert!(!first.deduplicated);
        assert!(
            admitted(|| handle.submit_command(kill.clone()))
                .recv_timeout(wait)
                .unwrap()
                .unwrap()
                .deduplicated
        );
        let (entered, blocked) = sync_channel(1);
        let (release, resume) = sync_channel(1);
        handle.block_for_test(entered, resume).unwrap();
        blocked.recv_timeout(wait).unwrap();
        let queued = admitted(|| handle.submit_command(command(1)));
        let duplicate = admitted(|| handle.submit_command(kill.clone()));
        owner.store(false, Ordering::Release);
        release.send(()).unwrap();
        assert_eq!(
            queued.recv_timeout(wait).unwrap().unwrap_err(),
            FormalError::Rejected(RejectReason::StalePrimaryEpoch)
        );
        assert_eq!(
            duplicate.recv_timeout(wait).unwrap().unwrap_err(),
            FormalError::Rejected(RejectReason::StalePrimaryEpoch)
        );
        assert!(matches!(
            handle.submit_command(command(2)),
            Err(ShardError::StalePrimaryEpoch)
        ));
        assert_eq!(
            health.check_admission(),
            Err(RejectReason::StalePrimaryEpoch)
        );
        assert_eq!(append_count.load(Ordering::Acquire), 1);
        assert_eq!(
            admitted(|| handle.barrier(7)).recv_timeout(wait).unwrap(),
            (7, 1)
        );
        shard.shutdown(wait).unwrap();
    }

    /// 入口和出队检查读取同一可撤销写权，复制健康报告始终保持就绪。
    struct OwnerProbe {
        /// 测试权威当前是否仍承认纪元 7。
        owner: Arc<AtomicBool>,
        /// 统计实际进入 WAL 追加接口的记录数。
        append_count: Arc<AtomicU64>,
        /// 仅限此前追加的单条记录，供同步后取走确认。
        ack: Option<ReplicaDurableAck>,
    }

    impl DurableAppender for OwnerProbe {
        fn primary_write_fence(&self) -> Option<matching_persistence::PrimaryWriteFence> {
            let owner = self.owner.clone();
            Some(matching_persistence::PrimaryWriteFence::new(
                238,
                38,
                7,
                move || {
                    if owner.load(Ordering::Acquire) {
                        Ok(())
                    } else {
                        Err(io::Error::from(io::ErrorKind::PermissionDenied))
                    }
                },
            ))
        }
        fn would_rotate(&self, _: &WalRecord) -> io::Result<bool> {
            Ok(false)
        }
        fn take_replica_ack(&mut self) -> Option<ReplicaDurableAck> {
            self.ack.take()
        }
        fn append(&mut self, record: &WalRecord) -> io::Result<()> {
            self.ack = Some(ReplicaDurableAck {
                cluster_id: record.cluster_id,
                shard_id: record.shard_id,
                epoch: record.epoch,
                first_seq: record.shard_seq,
                through_seq: record.shard_seq,
            });
            self.append_count.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn replication_ready(&self) -> Option<bool> {
            Some(true)
        }
    }

    fn exercise_blocked_batch(partial_on_sync: bool) {
        let wait = Duration::from_secs(5);
        let through = Arc::new(AtomicU64::new(u64::from(partial_on_sync)));
        let healthy = Arc::new(AtomicBool::new(true));
        let (syncing, entered) = sync_channel(1);
        let (release, synced) = sync_channel(1);
        let (checkpointing, observed_checkpoint) = sync_channel(1);
        let (allow_checkpoint, checkpointed) = sync_channel(1);
        let mut batcher = DurableBatcher::new_with_config(
            ControlledReplica {
                syncing,
                synced,
                checkpointing,
                checkpointed,
                through: Arc::clone(&through),
                healthy: Arc::clone(&healthy),
                acked: 0,
            },
            DurabilityConfig {
                profile: Profile::Production,
                mode: DurabilityMode::GroupCommit {
                    max_batch: 2,
                    max_delay_micros: 1_000_000,
                },
                replication: ReplicationMode::StandbyDurable,
                crash_recovery_required: true,
                ha_enabled: true,
                allow_data_loss_on_failover: false,
            },
            7,
        )
        .unwrap();
        batcher.set_standby_available(true);
        let place = PlaceSupportConfig::empty_for_migration(
            matching_risk::RiskKeySet::new(1, []).unwrap(),
            crate::PlaceLimits {
                active_orders: 4,
                terminal_history: 4,
                client_id_bytes: 8,
            },
        )
        .unwrap();
        let mut shard = Shard::start_inner(
            ShardId(37),
            ClusterId(237),
            RouteTable::new([]).unwrap(),
            vec![],
            ShardConfig::default(),
            Some(ReservationRegistry::new([]).unwrap()),
            (
                LogicalTime::new(0),
                IdempotencyConfig::default(),
                7,
                8,
                Some(place),
                Some(LocalDurableCommit {
                    pending_replication: None,
                    event_hasher: Some(crate::EventHasher::new()),
                    batcher: batcher.into_boxed(),
                    epoch: 7,
                    group: Some((2, 1_000_000)),
                    _wal_lease: None,
                }),
            ),
        )
        .unwrap();
        let handle = shard.handle();
        let first = admitted(|| handle.submit_command(command(1)));
        let second = admitted(|| handle.submit_command(command(2)));
        entered.recv_timeout(wait).unwrap();
        // 这些消息在第一次复制结果返回之前获准，随后必须分别按其顺序语义处理。
        let queued = admitted(|| handle.submit_command(command(3)));
        let barrier = admitted(|| handle.barrier(44));
        let snapshot = admitted(|| handle.take_snapshot(45));
        release.send(()).unwrap();
        if !partial_on_sync {
            assert_eq!(
                snapshot.recv_timeout(wait).unwrap().unwrap().snapshot_seq(),
                0
            );
            assert!(handle.replication_blocked());
            assert_eq!(handle.observation().replication_lag, Some(2));
            through.store(1, Ordering::Release);
        }
        observed_checkpoint.recv_timeout(wait).unwrap();
        assert!(matches!(
            first.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            handle.submit_command(command(4)),
            Err(ShardError::ReplicationUnavailable)
        ));
        allow_checkpoint.send(()).unwrap();
        if partial_on_sync {
            assert_eq!(
                snapshot.recv_timeout(wait).unwrap().unwrap().snapshot_seq(),
                1
            );
        }
        assert_eq!(first.recv_timeout(wait).unwrap().unwrap().seq, 1);
        let current = admitted(|| handle.take_snapshot(46))
            .recv_timeout(wait)
            .unwrap()
            .unwrap();
        assert_eq!(current.snapshot_seq(), 1);
        assert!(current.contains_command(&command(1)).unwrap());
        assert!(!current.contains_command(&command(2)).unwrap());
        assert_eq!(
            handle
                .take_diagnostics()
                .iter()
                .filter(|e| e.kind == DiagnosticKind::ReplicationBlocked)
                .count(),
            1
        );
        handle.fence_route_ingress();
        assert_eq!(
            shard.shutdown(Duration::from_millis(50)),
            Err(ShardError::Timeout)
        );
        assert!(matches!(
            second.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            barrier.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        assert!(matches!(
            queued.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));
        through.store(2, Ordering::Release);
        assert_eq!(second.recv_timeout(wait).unwrap().unwrap().seq, 2);
        // 此时复制滞后已归零，健康窗口通过后才可恢复变更准入。
        assert!(handle.replication_blocked());
        healthy.store(true, Ordering::Release);
        assert!(matches!(
            queued.recv_timeout(wait).unwrap(),
            Err(FormalError::Rejected(RejectReason::EngineBusy))
        ));
        assert_eq!(barrier.recv_timeout(wait).unwrap(), (44, 2));
        shard.shutdown(wait).unwrap();
    }
}
