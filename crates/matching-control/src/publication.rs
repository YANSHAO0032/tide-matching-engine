//! 已提交事件的本机落盘、晋升补发和分片发布背压。
use crate::{
    AuthenticatedRecovery, CursorStore, journal::EventJournal, publisher::JournalPublisher,
};
use matching_domain::EventEnvelope;
use matching_runtime::{CommittedEventOutput, SnapshotReplayResult};
use std::{
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

/// 认证主节点启动和人工晋升共用的发布配置。
pub struct PublicationConfig {
    /// 独占的本地事件目录。父目录必须存在。
    pub directory: PathBuf,
    /// 在线写入时，已登记日志水位可领先全部必需消费者的共同完成水位的最大命令数，含零事件命令。
    pub capacity: u64,
    /// 每个消费者累计收到指定条数的持久确认时写回检查点。送达本轮目标水位时也写回剩余进度。
    pub checkpoint_every: usize,
    /// 向控制存储申请的发布者租约秒数。
    pub ttl_seconds: u64,
    /// 允许删除已确认日志批次前的最短本机留存时长。
    pub retention: Duration,
}

impl PublicationConfig {
    /// 启动前验证背压余量、检查点周期及租约时长。
    fn validate(&self) -> io::Result<()> {
        if self.capacity < 2 || self.ttl_seconds == 0 || self.checkpoint_every == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "发布背压、租约或检查点间隔无效",
            ));
        }
        Ok(())
    }

    /// 原主从空分片开始发布。权威已有提交或本机日志非空时必须走完整恢复。
    pub fn start_empty(
        self,
        writer: &crate::FencedLogWriter,
    ) -> io::Result<Box<dyn CommittedEventOutput>> {
        self.validate()?;
        let identity = writer.replica_identity();
        let (store, primary) = writer.publication_authority()?;
        let end = Instant::now()
            .checked_add(Duration::from_secs(self.ttl_seconds))
            .ok_or_else(|| io::Error::other("创世核验期限溢出"))?;
        if writer.replication_baseline(end)? != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "创世发布要求空提交前缀",
            ));
        }
        let journal = EventJournal::open(
            &self.directory,
            matching_domain::ClusterId(identity.cluster_id),
            matching_domain::ShardId(identity.shard_id),
        )?;
        if journal.through() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "创世发布要求空事件日志",
            ));
        }
        Publication::start(self, store, primary, journal, identity.epoch)
    }

    /// 默认保留一天，最多积压 256 条已提交命令，每 64 条事件登记检查点。
    pub fn new(directory: impl AsRef<Path>) -> Self {
        Self {
            directory: directory.as_ref().to_owned(),
            capacity: 256,
            checkpoint_every: 64,
            ttl_seconds: 30,
            retention: Duration::from_secs(86400),
        }
    }
}

impl AuthenticatedRecovery {
    /// 在独立重放通过后，按当前证书和主写权恢复事件日志、发布者租约与持久游标。
    pub fn with_publication(self, config: PublicationConfig) -> io::Result<Self> {
        config.validate()?;
        let epoch = self.publication_writer().epoch();
        let (store, primary) = self.publication_writer().publication_authority()?;
        Ok(self.with_event_recovery(move |replay| {
            Publication::recover(config, store, primary, epoch, replay)
        }))
    }
}

/// 由分片写入日志，发布线程单独维护所有消费者的发送和确认进度。
struct Publication {
    /// 不可更改的业务集群、分片和本次主写者纪元。
    identity: (matching_domain::ClusterId, matching_domain::ShardId, u64),
    /// 分片和发布线程共享的本地进度。
    shared: Arc<Shared>,
    /// 结束时等待发布线程释放文件和租约。
    worker: Option<JoinHandle<()>>,
}

/// 同一把锁保护日志和共同完成水位。启动期间持锁读取 etcd 检查点并在日志中定位。
/// 分片开放后，发布线程在锁外访问 etcd，分片写入日志时无需等待网络往返。
struct State {
    /// 独占本分片日志目录，维护水位文件和每条已提交命令的批文件。
    journal: EventJournal,
    /// 各必需收件箱均已追平的连续命令水位。有事件时须写回检查点，空批次也计入水位。
    drained: u64,
}
/// 分片与发布线程共同观察的日志和准入状态。
struct Shared {
    /// 日志和连续水位共用同一把锁，保证背压计算与更新一致。
    state: Mutex<State>,
    /// 新增已落盘命令或关闭服务时唤醒发布线程。
    wake: Condvar,
    /// 永久关闭标志。与准入位一起更新，续租失败时无需等待文件读写。
    stopped: Mutex<bool>,
    /// 发布服务仍在运行且有可分配的新命令槽位时为真。
    healthy: Arc<AtomicBool>,
    /// 积压命令的硬上限。
    capacity: u64,
}
impl Shared {
    /// 加锁失败时阻止继续读写可能已中断的文件状态。
    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other("事件日志锁不可用"))
    }

    /// 硬上限前预留一条余量；已在途批次用到余量时，新批次预算为零。
    fn slots(&self, state: &State) -> io::Result<u64> {
        let lag = state
            .journal
            .through()
            .checked_sub(state.drained)
            .ok_or_else(|| io::Error::other("发布确认水位超前"))?;
        let free = self
            .capacity
            .checked_sub(lag)
            .ok_or_else(|| io::Error::other("发布积压已超出硬上限"))?;
        Ok(free.saturating_sub(1))
    }

    /// 在发布水位变化时更新准入。失权后的服务只能由重新恢复的实例接任。
    fn refresh(&self, state: &State) -> io::Result<()> {
        let stopped = self
            .stopped
            .lock()
            .map_err(|_| io::Error::other("发布准入锁不可用"))?;
        self.healthy
            .store(!*stopped && self.slots(state)? != 0, Ordering::Release);
        Ok(())
    }
    /// 锁中毒时拒绝继续投递。
    fn is_stopped(&self) -> bool {
        self.stopped.lock().map_or(true, |stopped| *stopped)
    }

    /// 标记关闭并唤醒可能正在等待新水位的发布线程。
    fn stop(&self) {
        let mut stopped = self.stopped.lock().unwrap_or_else(|e| e.into_inner());
        *stopped = true;
        self.healthy.store(false, Ordering::Release);
        self.wake.notify_one();
    }
}

/// 发布线程正常退出、返回错误或展开栈时，立即关闭业务准入。
struct StopOnExit(
    /// 退出时需要关闭的分片发布准入状态。
    Arc<Shared>,
);
impl Drop for StopOnExit {
    fn drop(&mut self) {
        self.0.stop();
    }
}

impl Publication {
    /// 对照已核验的创世重放补齐日志，再开始恢复消费者。
    fn recover(
        config: PublicationConfig,
        store: CursorStore,
        primary: Vec<serde_json::Value>,
        epoch: u64,
        replay: &SnapshotReplayResult,
    ) -> io::Result<Box<dyn CommittedEventOutput>> {
        let (cluster, shard) = replay.image.identity();
        let through = replay.image.snapshot_seq();
        let mut journal = EventJournal::open(&config.directory, cluster, shard)?;
        if journal.through() > through {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "事件日志超出已核验的提交前缀",
            ));
        }
        for execution in &replay.executions {
            journal.append(execution.seq, &execution.events)?;
        }
        if journal.through() != through {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "事件日志未覆盖完整提交前缀",
            ));
        }
        Self::start(config, store, primary, journal, epoch)
    }

    /// 取得发布租约后立即启动独立续租线程。追平所有消费者并验权后，启动后台投递线程。
    fn start(
        config: PublicationConfig,
        store: CursorStore,
        primary: Vec<serde_json::Value>,
        journal: EventJournal,
        epoch: u64,
    ) -> io::Result<Box<dyn CommittedEventOutput>> {
        let identity = (journal.cluster(), journal.shard(), epoch);
        let through = journal.through();
        let lease = store.acquire_publisher(config.ttl_seconds, primary)?;
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                journal,
                drained: 0,
            }),
            wake: Condvar::new(),
            stopped: Mutex::new(false),
            healthy: Arc::new(AtomicBool::new(false)),
            capacity: config.capacity,
        });
        let on_loss = Arc::clone(&shared);
        let renewal = lease.start_renewal(config.ttl_seconds, move || on_loss.stop())?;
        let mut publisher = JournalPublisher::recover(store, lease, &shared.lock()?.journal)?;
        if let Err(error) = deliver(&mut publisher, &shared, through, &config) {
            publisher.revoke()?;
            return Err(error);
        }
        if let Err(error) = publisher.verify() {
            publisher.revoke()?;
            return Err(error);
        }
        {
            let mut state = shared.lock()?;
            state.drained = through;
            shared.refresh(&state)?;
        }
        let events = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("event-publisher".into())
            .spawn(move || {
                let _close = StopOnExit(events.clone());
                let result = publish_loop(&mut publisher, &events, &config);
                events.stop();
                drop(renewal);
                if let Err(error) = result.and(publisher.revoke()) {
                    eprintln!("分片事件发布已停止：{error}");
                }
            })?;
        Ok(Box::new(Self {
            identity,
            shared,
            worker: Some(worker),
        }))
    }
}

impl CommittedEventOutput for Publication {
    fn identity(&self) -> (matching_domain::ClusterId, matching_domain::ShardId, u64) {
        self.identity
    }

    fn available_slots(&self) -> io::Result<u64> {
        let state = self.shared.lock()?;
        if self.shared.is_stopped() {
            return Ok(0);
        }
        self.shared.slots(&state)
    }

    fn health(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shared.healthy)
    }

    fn append(&mut self, seq: u64, events: &[EventEnvelope]) -> io::Result<()> {
        let mut state = self.shared.lock()?;
        if self.shared.is_stopped()
            || seq
                .checked_sub(state.drained)
                .is_none_or(|lag| lag > self.shared.capacity)
        {
            return Err(io::Error::other("事件发布已停止或积压达到硬上限"));
        }
        state.journal.append(seq, events)?;
        self.shared.refresh(&state)?;
        self.shared.wake.notify_one();
        Ok(())
    }
}
impl Drop for Publication {
    fn drop(&mut self) {
        self.shared.stop();
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            eprintln!("分片事件发布线程异常退出");
        }
    }
}

/// 每个消费者只读到本次取出的连续水位。网络调用前释放本机日志锁。
fn deliver(
    publisher: &mut JournalPublisher,
    shared: &Shared,
    through: u64,
    config: &PublicationConfig,
) -> io::Result<()> {
    for sink in publisher.required_sinks().to_vec() {
        let mut pending = 0usize;
        loop {
            let position = publisher.publish_next_with(sink, |acked| {
                let state = shared.lock()?;
                if shared.is_stopped() {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "发布服务已关闭"));
                }
                Ok(state
                    .journal
                    .next_after(acked)?
                    .filter(|event| event.position.shard_seq <= through))
            })?;
            if position.is_none() {
                break;
            }
            pending = pending
                .checked_add(1)
                .ok_or_else(|| io::Error::other("确认计数耗尽"))?;
            if pending == config.checkpoint_every {
                publisher.checkpoint(sink)?;
                pending = 0;
            }
        }
        if pending > 0 {
            publisher.checkpoint(sink)?;
        }
    }
    Ok(())
}

/// 以已登记日志和共同完成水位之间的磁盘批次表示待发队列，按消费者逐条投递。
fn publish_loop(
    publisher: &mut JournalPublisher,
    shared: &Shared,
    config: &PublicationConfig,
) -> io::Result<()> {
    let interval = Duration::from_secs(1);
    let mut maintenance = Instant::now();
    loop {
        let (state, _) = shared
            .wake
            .wait_timeout_while(shared.lock()?, interval, |s| {
                !shared.is_stopped() && s.journal.through() == s.drained
            })
            .map_err(|_| io::Error::other("事件发布进度锁不可用"))?;
        if shared.is_stopped() {
            return Ok(());
        }
        let through = state.journal.through();
        let work = through > state.drained;
        drop(state);
        if work {
            deliver(publisher, shared, through, config)?;
            let mut state = shared.lock()?;
            state.drained = through;
            shared.refresh(&state)?;
        }
        if maintenance.elapsed() >= interval {
            publisher.verify()?;
            publisher.collect_with(|durable| {
                shared.lock()?.journal.collect(durable, config.retention)
            })?;
            maintenance = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use matching_domain::{ClusterId, ShardId};

    #[test]
    fn slow_sink_closes_ingress_before_hard_limit_and_drain_reopens_it() {
        let dir = std::env::temp_dir().join(format!("tide-publication-lag-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let journal = EventJournal::open(&dir, ClusterId(1), ShardId(1)).unwrap();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                journal,
                drained: 0,
            }),
            wake: Condvar::new(),
            stopped: Mutex::new(false),
            healthy: Arc::new(AtomicBool::new(true)),
            capacity: 3,
        });
        let mut writer = Publication {
            identity: (ClusterId(1), ShardId(1), 1),
            shared: shared.clone(),
            worker: None,
        };
        let health = writer.health();
        assert_eq!(writer.available_slots().unwrap(), 2);
        writer.append(1, &[]).unwrap();
        assert!(health.load(Ordering::Acquire));
        assert_eq!(writer.available_slots().unwrap(), 1);
        writer.append(2, &[]).unwrap();
        assert_eq!(writer.available_slots().unwrap(), 0);
        assert!(!health.load(Ordering::Acquire));
        writer.append(3, &[]).unwrap();
        assert!(writer.append(4, &[]).is_err());
        {
            let mut state = shared.lock().unwrap();
            assert_eq!(state.journal.through(), 3);
            state.drained = 3;
            shared.refresh(&state).unwrap();
        }
        assert!(health.load(Ordering::Acquire));
        writer.append(4, &[]).unwrap();
        drop(writer);
        assert!(!health.load(Ordering::Acquire));
        drop(shared);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
