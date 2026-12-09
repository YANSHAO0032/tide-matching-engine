//! 本地 WAL 与外围复制线程之间的有界同步交接。
use crate::replication::{send_replication_batch, validate_limit};
use matching_persistence::{DurableAppender, ReplicaDurableAck, WalRecord};
use std::io::{self, Read, Write};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// 已由外围认证的复制连接，可为底层读写设置超时。
pub trait ReplicationStream: Read + Write + Send + 'static {
    /// 为后续底层读写设置剩余时限。启动和传输期间都要检查设置结果。
    fn set_io_timeout(&mut self, timeout: Duration) -> io::Result<()>;
}

/// 在备节点持久确认后，以当前写权推进权威连续前缀。
///
/// 实现者须保证比较写权与推进前缀属于同一原子操作；错误或结果未知不得视为成功。
pub trait ReplicaCommitFence: Send + 'static {
    /// 为接入层提供限时的只读写权凭据。正式主分片启动时要求提供此凭据。
    fn primary_write_fence(
        &self,
        _timeout: Duration,
    ) -> Option<matching_persistence::PrimaryWriteFence> {
        None
    }
    /// 正式分片在分配业务序号前、认证写入器在追加本地 WAL 前，以此核验当前主写者。提交复制前缀时仍须重新比较写权。
    fn verify_control_owner(&mut self, _epoch: u64, _deadline: Instant) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "复制权威未提供控制命令凭据",
        ))
    }
    /// 在发送备节点之前持久登记完整复制意图；它不是提交确认。
    fn prepare(&mut self, records: &[WalRecord], deadline: Instant) -> io::Result<()>;
    /// 比较写权并提交一条连续记录，返回其已确认序号。
    /// 超过截止时间不得发起新请求；已发出的请求可能在超时后提交。
    fn commit(&mut self, record: &WalRecord, deadline: Instant) -> io::Result<u64>;
    /// 在已提交水位登记可信业务摘要。
    fn checkpoint_digest(
        &mut self,
        _seq: u64,
        _state: [u8; 32],
        _events: [u8; 32],
        _deadline: Instant,
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "权威不支持摘要检查点",
        ))
    }
    /// 返回需周期续持的间隔；无到期时间的权威可返回空值。
    fn renewal_interval(&self) -> Option<Duration> {
        None
    }
    /// 刷新写权；不需要续持的权威可使用默认实现。
    fn renew(&mut self) -> io::Result<()> {
        Ok(())
    }
    /// 在剩余总期限内续持写权；已发出的请求可能在超时后完成。
    fn renew_until(&mut self, deadline: Instant) -> io::Result<()> {
        remaining(deadline)?;
        self.renew()
    }
}

impl<F> ReplicaCommitFence for F
where
    F: FnMut(&WalRecord, Instant) -> io::Result<u64> + Send + 'static,
{
    fn prepare(&mut self, _: &[WalRecord], deadline: Instant) -> io::Result<()> {
        remaining(deadline)?;
        Ok(())
    }
    fn commit(&mut self, record: &WalRecord, deadline: Instant) -> io::Result<u64> {
        self(record, deadline)
    }
}

impl ReplicaCommitFence for crate::FencedLogWriter {
    fn primary_write_fence(
        &self,
        timeout: Duration,
    ) -> Option<matching_persistence::PrimaryWriteFence> {
        Some(self.ingress_owner(timeout))
    }
    fn verify_control_owner(&mut self, epoch: u64, deadline: Instant) -> io::Result<()> {
        if self.epoch() != epoch {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "主写者纪元不一致",
            ));
        }
        self.verify_bound_lease(deadline)
    }
    fn prepare(&mut self, records: &[WalRecord], deadline: Instant) -> io::Result<()> {
        for record in records {
            self.prepare_until(record, deadline)?;
        }
        Ok(())
    }
    fn commit(&mut self, record: &WalRecord, deadline: Instant) -> io::Result<u64> {
        self.commit_prepared_until(record, deadline)
    }
    fn checkpoint_digest(
        &mut self,
        seq: u64,
        state: [u8; 32],
        events: [u8; 32],
        deadline: Instant,
    ) -> io::Result<()> {
        crate::FencedLogWriter::checkpoint_digest(self, seq, state, events, deadline).map(|_| ())
    }
    fn renewal_interval(&self) -> Option<Duration> {
        Some(crate::FencedLogWriter::renewal_interval(self))
    }
    fn renew(&mut self) -> io::Result<()> {
        self.keep_alive()
    }
    fn renew_until(&mut self, deadline: Instant) -> io::Result<()> {
        self.keep_alive_until(deadline)
    }
}

impl ReplicationStream for std::net::TcpStream {
    fn set_io_timeout(&mut self, timeout: Duration) -> io::Result<()> {
        self.set_read_timeout(Some(timeout))?;
        self.set_write_timeout(Some(timeout))
    }
}

/// 交给外围线程顺序处理的写权核验、首次复制、补传和摘要登记请求。
enum Request {
    /// 分片变更在取号前、认证 WAL 记录在本地追加前，通过复制线程核验当前写权。
    Verify {
        /// 待执行变更或待追加记录要求的主节点纪元。
        epoch: u64,
        /// 读取控制存储的截止时间。
        deadline: Instant,
        /// 单次核验的有界回复。
        reply: SyncSender<io::Result<()>>,
    },
    /// 提交一个已在本地同步的有界批次。备节点可只确认其中的连续前缀。
    Batch {
        /// 已在主节点同步的连续 WAL 记录。
        records: Vec<WalRecord>,
        /// 本批次复制及权威提交共用的截止时间。
        deadline: Instant,
        /// 接收本次确认的前缀。可重连会话遇到断线时可返回空值，剩余记录留待补传。
        reply: SyncSender<io::Result<Option<ReplicaDurableAck>>>,
    },
    /// 重连后重传已同步后缀或核对追平后的健康窗口。
    Retry {
        /// 单次尝试使用的截止时间。
        deadline: Instant,
        /// 返回此次补传的持久确认，空值表示尚无新确认。
        reply: SyncSender<io::Result<Option<ReplicaDurableAck>>>,
    },
    /// 在当前提交顺序点登记状态和事件摘要。
    Digest {
        /// 待登记摘要对应的已提交分片序号。
        seq: u64,
        /// 该序号处的业务状态摘要。
        state: [u8; 32],
        /// 从创世起累计到该序号的有序事件摘要。
        events: [u8; 32],
        /// 摘要登记操作的截止时间。
        deadline: Instant,
        /// 接收登记结果的单次回复端。
        reply: SyncSender<io::Result<()>>,
    },
}

/// 每次底层读写都使用剩余总期限，超期后不再启动新操作。
pub(crate) struct DeadlineStream<'a, S> {
    /// 已认证的底层复制流。
    pub(crate) inner: &'a mut S,
    /// 当前操作共用的绝对截止时刻。
    pub(crate) deadline: Instant,
}
fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|value| !value.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "复制批次期限已过"))
}
/// 心跳、恢复健康窗口与写权续租共享调度周期。
fn heartbeat_interval(renewal: Option<Duration>, timeout: Duration) -> Duration {
    renewal
        .unwrap_or(timeout)
        .min(timeout / 2)
        .min(Duration::from_secs(1))
        .max(Duration::from_millis(1))
}

impl<S: ReplicationStream> Read for DeadlineStream<'_, S> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.inner.set_io_timeout(remaining(self.deadline)?)?;
        let count = self.inner.read(bytes)?;
        remaining(self.deadline)?;
        Ok(count)
    }
}
impl<S: ReplicationStream> Write for DeadlineStream<'_, S> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.inner.set_io_timeout(remaining(self.deadline)?)?;
        let count = self.inner.write(bytes)?;
        remaining(self.deadline)?;
        Ok(count)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.set_io_timeout(remaining(self.deadline)?)?;
        self.inner.flush()?;
        remaining(self.deadline)?;
        Ok(())
    }
}

/// 复制提交链的本地健康观测；不证明远端租约必然有效。
#[derive(Clone)]
pub struct ReplicaHealth(Arc<AtomicBool>);
impl ReplicaHealth {
    /// 返回复制线程是否仍处于本地可用状态。
    pub fn ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// 保证复制线程退出或异常展开时发布失效状态。
struct WorkerHealth(Arc<AtomicBool>);
impl Drop for WorkerHealth {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// 分片写者轮询的单次补传回执。
struct PendingRetry {
    /// 接收复制线程返回的前缀、空确认或错误。
    reply: mpsc::Receiver<io::Result<Option<ReplicaDurableAck>>>,
    /// 等待排队及执行的最终截止时刻。
    deadline: Instant,
}

/// 本地同步后由独立线程发送备节点并取得确认的写入器。
///
/// 启用复制前须完成接任恢复和共同基线核验。每次备机确认后由写权事务推进连续前缀。
/// 单次会话遇到传输错误即停止；可重连会话保留已同步记录并在原纪元补传。
/// 权威、数据校验或本地 I/O 错误均停止写入。
pub struct ReplicatedAppender<A> {
    /// 正式分片与入口共享的只读验权凭据。认证追加还用它比对记录的集群、分片和纪元。
    primary_fence: Option<matching_persistence::PrimaryWriteFence>,
    /// 本机独占的 WAL 和清单写入器。
    local: A,
    /// 尚待同步与复制的有界记录。
    pending: Vec<WalRecord>,
    /// 待发送帧的编码总长度，包含固定帧字段和已入批记录。
    pending_bytes: usize,
    /// 单帧允许的最大字节数。
    max_frame: usize,
    /// 一次外围操作的最大执行时长，包含该操作中的读写和权威校验。
    timeout: Duration,
    /// 容量为一的外围复制请求入口。
    sender: Option<SyncSender<Request>>,
    /// 独占网络流的外围线程。
    worker: Option<JoinHandle<()>>,
    /// 本地同步并首次发送后取得的确认，由批处理器取走以推进提交水位。
    ack: Option<ReplicaDurableAck>,
    /// 本地写入、同步或外围请求发生不可恢复错误后置位。
    halted: bool,
    /// 是否支持保留同纪元的已同步尾部进行重连。
    reconnecting: bool,
    /// 唯一在途重连请求；单写者轮询时不等待网络。
    retry: Option<PendingRetry>,
    /// 对外只读的复制链本地健康状态。
    health: ReplicaHealth,
}

impl<A: DurableAppender> ReplicatedAppender<A> {
    /// 使用证书绑定写者和已认证 TLS 流建立固定连接，复制失败时停止写入。
    ///
    /// 调用方仍须先完成接任协调、主节点恢复和备节点恢复确认。
    pub fn new_authenticated(
        local: A,
        stream: crate::TlsReplicaStream,
        mut fence: crate::FencedLogWriter,
        max_frame: usize,
        timeout: Duration,
    ) -> io::Result<Self> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .filter(|_| !timeout.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "复制等待期限无效"))?;
        fence.verify_bound_lease(deadline)?;
        fence.initialize_genesis_if_empty(deadline)?;
        Self::new(local, stream, fence, max_frame, timeout)
    }
    /// 建立支持同纪元重连的认证会话。备节点须先完成恢复，首次心跳再核对当前纪元和权威提交水位。
    /// 拨号函数须遵守总期限；重连必须复用原对端证书、集群、分片、纪元及写权。
    pub fn new_authenticated_reconnecting(
        local: A,
        stream: crate::TlsReplicaStream,
        mut fence: crate::FencedLogWriter,
        max_frame: usize,
        timeout: Duration,
        mut reconnect: impl FnMut(Instant) -> io::Result<crate::TlsReplicaStream> + Send + 'static,
    ) -> io::Result<Self> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .filter(|_| !timeout.is_zero())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "复制期限无效"))?;
        fence.verify_bound_lease(deadline)?;
        fence.initialize_genesis_if_empty(deadline)?;
        let baseline = fence.replication_baseline(deadline)?;
        let peer = stream.peer_certificate().to_vec();
        let identity = fence.replica_identity();
        let mut session = crate::replication_session::Session::new(
            stream,
            identity,
            baseline,
            heartbeat_interval(Some(fence.renewal_interval()), timeout),
            move |deadline| {
                let next = reconnect(deadline)?;
                if next.peer_certificate() != peer {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "重连的备节点证书变化",
                    ));
                }
                Ok(next)
            },
        );
        session.heartbeat(deadline)?;
        if !session.ready() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "启动时未取得备节点健康确认",
            ));
        }
        Self::start(local, None, Some(session), fence, max_frame, timeout)
    }
    /// 创建外围线程；流的身份认证及底层读写超时由调用方事先配置。
    pub fn new<S: ReplicationStream, F: ReplicaCommitFence>(
        local: A,
        stream: S,
        fence: F,
        max_frame: usize,
        timeout: Duration,
    ) -> io::Result<Self> {
        Self::start(local, Some(stream), None, fence, max_frame, timeout)
    }

    fn start<S: ReplicationStream, F: ReplicaCommitFence>(
        local: A,
        mut stream: Option<S>,
        mut session: Option<crate::replication_session::Session<S>>,
        mut fence: F,
        max_frame: usize,
        timeout: Duration,
    ) -> io::Result<Self> {
        let reconnecting = session.is_some();
        validate_limit(max_frame)?;
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "复制等待期限为零",
            ));
        }
        if let Some(stream) = stream.as_mut() {
            stream.set_io_timeout(timeout)?;
        }
        let primary_fence = fence.primary_write_fence(timeout);
        let renewal_interval = fence.renewal_interval();
        if renewal_interval.is_some_and(|interval| interval.is_zero()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "写权续租间隔为零",
            ));
        }
        fence.renew()?;
        let (sender, receiver) = mpsc::sync_channel::<Request>(1);
        let health = ReplicaHealth(Arc::new(AtomicBool::new(true)));
        let worker_health = Arc::clone(&health.0);
        let cadence = heartbeat_interval(renewal_interval, timeout);
        let mut next_heartbeat = Instant::now()
            .checked_add(cadence)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "心跳期限越界"))?;
        let worker = std::thread::Builder::new()
            .name("wal-replication".into())
            .spawn(move || {
                let _worker_health = WorkerHealth(worker_health.clone());
                loop {
                    let request = if let Some(session) = &mut session {
                        // 不论收件箱是否为空，均在两个请求之间检查同一个单调时钟期限。
                        let Some(wait) = next_heartbeat
                            .checked_duration_since(Instant::now())
                            .filter(|d| !d.is_zero())
                        else {
                            let Some(deadline) = Instant::now().checked_add(timeout) else {
                                break;
                            };
                            if fence
                                .renew_until(deadline)
                                .and_then(|()| session.heartbeat(deadline))
                                .is_err()
                            {
                                break;
                            }
                            worker_health.store(session.ready(), Ordering::Release);
                            // 探测耗时超过周期时从完成点重新计时，为已排队请求留出执行机会。
                            let Some(next) = Instant::now().checked_add(cadence) else {
                                break;
                            };
                            next_heartbeat = next;
                            continue;
                        };
                        match receiver.recv_timeout(wait) {
                            Ok(request) => request,
                            Err(mpsc::RecvTimeoutError::Timeout) => continue,
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    } else if let Some(interval) = renewal_interval {
                        match receiver.recv_timeout(interval) {
                            Ok(request) => request,
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                if fence.renew().is_err() {
                                    break;
                                }
                                continue;
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        }
                    } else {
                        match receiver.recv() {
                            Ok(request) => request,
                            Err(_) => break,
                        }
                    };
                    let mut request = request;
                    if reconnecting {
                        let Some(attempt) = Instant::now().checked_add(timeout) else {
                            break;
                        };
                        let deadline = match &mut request {
                            Request::Verify { deadline, .. }
                            | Request::Batch { deadline, .. }
                            | Request::Retry { deadline, .. }
                            | Request::Digest { deadline, .. } => deadline,
                        };
                        *deadline = (*deadline).min(attempt);
                    }
                    let failed = match request {
                        Request::Verify {
                            epoch,
                            deadline,
                            reply,
                        } => {
                            // 连续核验会一直占用收件循环，须在同一期限内续持写权。
                            let result = remaining(deadline)
                                .and_then(|_| fence.verify_control_owner(epoch, deadline))
                                .and_then(|()| fence.renew_until(deadline));
                            let failed = result.is_err();
                            let _ = reply.send(result);
                            failed
                        }
                        Request::Batch {
                            records,
                            deadline,
                            reply,
                        } => {
                            let result = if let Some(session) = &mut session {
                                fence.renew_until(deadline).and_then(|()| {
                                    session.submit(&mut fence, records, max_frame, deadline)
                                })
                            } else {
                                (|| {
                                    fence.prepare(&records, deadline)?;
                                    let mut bounded = DeadlineStream {
                                        inner: stream
                                            .as_mut()
                                            .ok_or_else(|| io::Error::other("复制流缺失"))?,
                                        deadline,
                                    };
                                    let ack =
                                        send_replication_batch(&mut bounded, &records, max_frame)?;
                                    if records.last().map(|r| r.shard_seq) != Some(ack.through_seq)
                                    {
                                        return Err(io::Error::other("单次复制会话未确认完整批次"));
                                    }
                                    for record in &records {
                                        remaining(deadline)?;
                                        if fence.commit(record, deadline)? != record.shard_seq {
                                            return Err(io::Error::other("权威提交水位不一致"));
                                        }
                                    }
                                    remaining(deadline)?;
                                    fence.renew_until(deadline)?;
                                    remaining(deadline)?;
                                    Ok(Some(ack))
                                })()
                            };
                            if let Some(session) = &session {
                                worker_health
                                    .store(result.is_ok() && session.ready(), Ordering::Release);
                            }
                            let failed = result.is_err();
                            let _ = reply.send(result);
                            failed
                        }
                        Request::Retry { deadline, reply } => {
                            let result = if let Some(session) = &mut session {
                                let result = fence
                                    .renew_until(deadline)
                                    .and_then(|()| session.retry(&mut fence, max_frame, deadline));
                                worker_health
                                    .store(result.is_ok() && session.ready(), Ordering::Release);
                                result
                            } else {
                                Err(io::Error::other("单次复制会话不能重连"))
                            };
                            let failed = result.is_err();
                            let _ = reply.send(result);
                            failed
                        }
                        Request::Digest {
                            seq,
                            state,
                            events,
                            deadline,
                            reply,
                        } => {
                            let result = remaining(deadline)
                                .and_then(|_| fence.checkpoint_digest(seq, state, events, deadline))
                                .and_then(|()| remaining(deadline).map(|_| ()));
                            let failed = result.is_err();
                            let _ = reply.send(result);
                            failed
                        }
                    };
                    if failed {
                        break;
                    }
                }
            })?;
        Ok(Self {
            primary_fence,
            local,
            pending: Vec::new(),
            pending_bytes: 16,
            max_frame,
            timeout,
            sender: Some(sender),
            worker: Some(worker),
            ack: None,
            halted: false,
            health,
            reconnecting,
            retry: None,
        })
    }
    /// 可重连会话为在途心跳等前序操作及本次执行合计预留两段时限，出队后再限制本次执行时长。
    fn request_deadline(&self) -> io::Result<Instant> {
        let limit = if self.reconnecting {
            self.timeout.checked_mul(2)
        } else {
            Some(self.timeout)
        };
        limit
            .and_then(|value| Instant::now().checked_add(value))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "复制请求期限越界"))
    }
    /// 获取只读的本地复制健康句柄。
    pub fn health_handle(&self) -> ReplicaHealth {
        self.health.clone()
    }
    fn record_size(record: &WalRecord) -> io::Result<usize> {
        if record.flags != 0 || record.shard_seq == 0 || record.payload.len() > 16 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "复制 WAL 记录无效",
            ));
        }
        68_usize
            .checked_add(record.payload.len())
            .ok_or_else(|| io::Error::other("复制记录长度耗尽"))
    }
}

impl<A: DurableAppender> DurableAppender for ReplicatedAppender<A> {
    fn primary_write_fence(&self) -> Option<matching_persistence::PrimaryWriteFence> {
        self.primary_fence.clone()
    }
    fn verify_control_owner(&mut self, epoch: u64) -> io::Result<()> {
        if self.halted || (!self.reconnecting && !self.health.ready()) {
            return Err(io::Error::other("复制写入器已停止"));
        }
        let deadline = self.request_deadline()?;
        let (reply, receiver) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or_else(|| io::Error::other("复制线程不可用"))?
            .try_send(Request::Verify {
                epoch,
                deadline,
                reply,
            })
            .map_err(|e| match e {
                TrySendError::Full(_) => io::Error::new(io::ErrorKind::WouldBlock, "复制队列已满"),
                TrySendError::Disconnected(_) => io::Error::other("复制线程已停止"),
            })?;
        receiver
            .recv_timeout(remaining(deadline)?)
            .map_err(|e| match e {
                mpsc::RecvTimeoutError::Timeout => {
                    io::Error::new(io::ErrorKind::TimedOut, "写权核验超时")
                }
                mpsc::RecvTimeoutError::Disconnected => io::Error::other("写权核验线程停止"),
            })??;
        remaining(deadline).map(|_| ())
    }
    fn would_rotate(&self, record: &WalRecord) -> io::Result<bool> {
        if self.halted || (!self.reconnecting && !self.health.ready()) {
            return Err(io::Error::other("复制写入器已停止"));
        }
        let size = Self::record_size(record)?;
        let total = self
            .pending_bytes
            .checked_add(size)
            .ok_or_else(|| io::Error::other("复制批次长度耗尽"))?;
        if total > self.max_frame {
            if self.pending.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "单条记录超过复制帧容量",
                ));
            }
            return Ok(true);
        }
        self.local.would_rotate(record)
    }
    fn append(&mut self, record: &WalRecord) -> io::Result<()> {
        if self.halted || (!self.reconnecting && !self.health.ready()) {
            return Err(io::Error::other("复制写入器已停止"));
        }
        let size = Self::record_size(record)?;
        let total = self
            .pending_bytes
            .checked_add(size)
            .ok_or_else(|| io::Error::other("复制批次长度耗尽"))?;
        if total > self.max_frame {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "复制批次超限"));
        }
        let mut payload = Vec::new();
        payload
            .try_reserve_exact(record.payload.len())
            .map_err(|_| io::Error::other("复制载荷内存不足"))?;
        payload.extend_from_slice(&record.payload);
        self.pending
            .try_reserve(1)
            .map_err(|_| io::Error::other("复制批次内存不足"))?;
        let copy = WalRecord {
            cluster_id: record.cluster_id,
            shard_id: record.shard_id,
            flags: record.flags,
            epoch: record.epoch,
            shard_seq: record.shard_seq,
            engine_time: record.engine_time,
            command_id: record.command_id,
            payload,
        };
        if let Some(fence) = &self.primary_fence {
            // 本地追加也核验当前证书绑定，随后登记意图和提交时仍须执行权威事务。
            fence.check_identity(record.cluster_id, record.shard_id, record.epoch)?;
            self.verify_control_owner(record.epoch)?;
        }
        if let Err(error) = self.local.append(record) {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
            return Err(error);
        }
        self.pending.push(copy);
        self.pending_bytes = total;
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        if self.halted
            || (!self.reconnecting && !self.health.ready())
            || self.pending.is_empty()
            || self.ack.is_some()
        {
            return Err(io::Error::other("复制写入器状态无效"));
        }
        if let Err(error) = self.local.sync() {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
            return Err(error);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        let Ok(deadline) = self.request_deadline() else {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "复制截止时间越界",
            ));
        };
        let records = std::mem::take(&mut self.pending);
        self.pending_bytes = 16;
        let request = Request::Batch {
            records,
            reply,
            deadline,
        };
        let Some(sender) = self.sender.as_ref() else {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
            return Err(io::Error::other("复制线程不可用"));
        };
        if let Err(error) = sender.try_send(request) {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
            return Err(match error {
                TrySendError::Full(_) => io::Error::new(io::ErrorKind::WouldBlock, "复制队列已满"),
                TrySendError::Disconnected(_) => io::Error::other("复制线程已停止"),
            });
        }
        let wait = match remaining(deadline) {
            Ok(wait) => wait,
            Err(error) => {
                self.halted = true;
                self.health.0.store(false, Ordering::Release);
                return Err(error);
            }
        };
        match receiver.recv_timeout(wait) {
            Ok(Ok(ack)) => {
                if !self.reconnecting
                    && let Err(error) = remaining(deadline)
                {
                    self.halted = true;
                    self.health.0.store(false, Ordering::Release);
                    return Err(error);
                }
                self.ack = ack;
                Ok(())
            }
            Ok(Err(error)) => {
                self.halted = true;
                self.health.0.store(false, Ordering::Release);
                Err(error)
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.halted = true;
                self.health.0.store(false, Ordering::Release);
                Err(io::Error::new(io::ErrorKind::TimedOut, "复制确认结果未知"))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                self.halted = true;
                self.health.0.store(false, Ordering::Release);
                Err(io::Error::other("复制线程停止，确认结果未知"))
            }
        }
    }
    fn supports_replication_retry(&self) -> bool {
        self.reconnecting
    }
    fn retry_replication(&mut self) -> io::Result<Option<ReplicaDurableAck>> {
        if self.halted {
            return Err(io::Error::other("复制写入器已停止"));
        }
        if !self.reconnecting {
            return if self.health.ready() {
                Ok(None)
            } else {
                Err(io::Error::other("复制线程已停止"))
            };
        }
        if let Some(request) = self.retry.take() {
            return match request.reply.try_recv() {
                Ok(result) => result,
                Err(mpsc::TryRecvError::Empty) if Instant::now() < request.deadline => {
                    self.retry = Some(request);
                    Ok(None)
                }
                Err(_) => Err(io::Error::other("复制重试线程未能确认结果")),
            };
        }
        if self.health.ready() {
            return Ok(None);
        }
        let deadline = self.request_deadline()?;
        let (reply, rx) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or_else(|| io::Error::other("复制线程缺失"))?
            .try_send(Request::Retry { deadline, reply })
            .map_err(|_| io::Error::other("复制重试队列不可用"))?;
        self.retry = Some(PendingRetry {
            reply: rx,
            deadline,
        });
        Ok(None)
    }
    fn take_replica_ack(&mut self) -> Option<ReplicaDurableAck> {
        self.ack.take()
    }
    fn replication_ready(&self) -> Option<bool> {
        Some(self.health.ready() && self.retry.is_none())
    }
    fn digest_checkpoint_required(&self) -> bool {
        true
    }
    fn checkpoint_digest(&mut self, seq: u64, state: [u8; 32], events: [u8; 32]) -> io::Result<()> {
        if self.halted
            || (!self.reconnecting && !self.health.ready())
            || !self.pending.is_empty()
            || self.ack.is_some()
            || seq == 0
        {
            return Err(io::Error::other("复制写入器未处于摘要登记顺序点"));
        }
        let result = (|| {
            let deadline = self.request_deadline()?;
            let (reply, receiver) = mpsc::sync_channel(1);
            let sender = self
                .sender
                .as_ref()
                .ok_or_else(|| io::Error::other("复制线程不可用"))?;
            sender
                .try_send(Request::Digest {
                    seq,
                    state,
                    events,
                    deadline,
                    reply,
                })
                .map_err(|error| match error {
                    TrySendError::Full(_) => {
                        io::Error::new(io::ErrorKind::WouldBlock, "复制队列已满")
                    }
                    TrySendError::Disconnected(_) => io::Error::other("复制线程已停止"),
                })?;
            let result =
                receiver
                    .recv_timeout(remaining(deadline)?)
                    .map_err(|error| match error {
                        mpsc::RecvTimeoutError::Timeout => {
                            io::Error::new(io::ErrorKind::TimedOut, "摘要登记结果未知")
                        }
                        mpsc::RecvTimeoutError::Disconnected => {
                            io::Error::other("复制线程停止，摘要登记结果未知")
                        }
                    })?;
            result?;
            remaining(deadline)?;
            Ok(())
        })();
        if result.is_err() {
            self.halted = true;
            self.health.0.store(false, Ordering::Release);
        }
        result
    }
    fn commit_snapshot(&mut self, snapshot_id: u64, snapshot_seq: u64) -> io::Result<()> {
        if self.halted || !self.pending.is_empty() || self.ack.is_some() {
            return Err(io::Error::other("复制写入器尚未确认前缀"));
        }
        self.local.commit_snapshot(snapshot_id, snapshot_seq)
    }
}

impl<A> Drop for ReplicatedAppender<A> {
    fn drop(&mut self) {
        self.health.0.store(false, Ordering::Release);
        drop(self.sender.take());
        if let Some(worker) = self.worker.take()
            && worker.join().is_err()
        {
            eprintln!("复制线程异常退出");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 不接受业务写入的本地测试存储。
    struct Local;
    impl DurableAppender for Local {
        fn would_rotate(&self, _: &WalRecord) -> io::Result<bool> {
            Ok(false)
        }
        fn append(&mut self, _: &WalRecord) -> io::Result<()> {
            unreachable!()
        }
        fn sync(&mut self) -> io::Result<()> {
            unreachable!()
        }
    }

    /// 模拟认证心跳应答；断线后首次探测会留下观察标记。
    struct Stream {
        /// 保存当前请求的固定长度帧。
        request: Vec<u8>,
        /// 回应包含与请求相同的写者身份和零水位。
        response: io::Cursor<Vec<u8>>,
        /// 测试线程已经断开备节点。
        offline: Arc<AtomicBool>,
        /// 复制线程已经实际探测到断线。
        detected: Arc<AtomicBool>,
    }
    impl Read for Stream {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            self.response.read(output)
        }
    }
    impl Write for Stream {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.offline.load(Ordering::Acquire) {
                self.detected.store(true, Ordering::Release);
                return Err(io::Error::from(io::ErrorKind::ConnectionReset));
            }
            self.request.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            let mut frame = std::mem::take(&mut self.request);
            assert_eq!(frame.len(), 36);
            frame[..4].copy_from_slice(b"RPH2");
            let check = matching_persistence::crc32c(&frame[..32]);
            frame[32..].copy_from_slice(&check.to_be_bytes());
            self.response = io::Cursor::new(frame);
            Ok(())
        }
    }
    impl ReplicationStream for Stream {
        fn set_io_timeout(&mut self, _: Duration) -> io::Result<()> {
            Ok(())
        }
    }

    /// 保持第一次写权核验在途，保证下一次核验在首个心跳期限到达前已排队。
    struct PausedFence {
        /// 第一次核验到达时通知测试线程。
        entered: SyncSender<()>,
        /// 等候测试线程放行第一次核验。
        release: Option<mpsc::Receiver<()>>,
        /// 第二次核验时观察复制线程是否已实际探测断线。
        detected: Arc<AtomicBool>,
    }
    impl ReplicaCommitFence for PausedFence {
        fn verify_control_owner(&mut self, _: u64, _: Instant) -> io::Result<()> {
            if let Some(release) = self.release.take() {
                self.entered.send(()).map_err(io::Error::other)?;
                release
                    .recv_timeout(Duration::from_secs(3))
                    .map_err(io::Error::other)
            } else if self.detected.load(Ordering::Acquire) {
                Ok(())
            } else {
                Err(io::Error::other("队列中的写权核验抢过了到期心跳"))
            }
        }
        fn prepare(&mut self, _: &[WalRecord], _: Instant) -> io::Result<()> {
            unreachable!()
        }
        fn commit(&mut self, _: &WalRecord, _: Instant) -> io::Result<u64> {
            unreachable!()
        }
        fn renewal_interval(&self) -> Option<Duration> {
            Some(Duration::from_millis(30))
        }
    }

    #[test]
    fn queued_owner_verifications_cannot_starve_due_replica_heartbeat() {
        let timeout = Duration::from_secs(3);
        let (entered, entered_rx) = mpsc::sync_channel(1);
        let (release, release_rx) = mpsc::sync_channel(1);
        let offline = Arc::new(AtomicBool::new(false));
        let detected = Arc::new(AtomicBool::new(false));
        let fence = PausedFence {
            entered,
            release: Some(release_rx),
            detected: detected.clone(),
        };
        let identity = crate::ReplicaWriterIdentity {
            cluster_id: 1,
            shard_id: 2,
            epoch: 3,
            lease_id: 5,
        };
        let stream = Stream {
            request: Vec::new(),
            response: io::Cursor::default(),
            offline: offline.clone(),
            detected,
        };
        let interval = heartbeat_interval(fence.renewal_interval(), timeout);
        let session = crate::replication_session::Session::new(
            stream,
            identity,
            0,
            interval,
            |_| unreachable!(),
        );
        let writer =
            ReplicatedAppender::start(Local, None, Some(session), fence, 32 * 1024 * 1024, timeout)
                .unwrap();
        let send_verify = || {
            let (reply, rx) = mpsc::sync_channel(1);
            writer
                .sender
                .as_ref()
                .unwrap()
                .try_send(Request::Verify {
                    epoch: 3,
                    deadline: Instant::now() + timeout,
                    reply,
                })
                .unwrap();
            rx
        };
        let first = send_verify();
        entered_rx.recv_timeout(timeout).unwrap();
        let second = send_verify();
        offline.store(true, Ordering::Release);
        std::thread::sleep(interval);
        release.send(()).unwrap();
        first.recv_timeout(timeout).unwrap().unwrap();
        second.recv_timeout(timeout).unwrap().unwrap();
        assert!(!writer.health_handle().ready());
    }
}
