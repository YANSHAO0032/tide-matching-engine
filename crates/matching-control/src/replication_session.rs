//! 同纪元的复制会话。写权事务始终由同一个外围线程顺序执行。
use super::replicated_appender::{DeadlineStream, ReplicaCommitFence, ReplicationStream};
use crate::{
    ReplicaWriterIdentity,
    replication::{probe_replica, send_replication_batch},
};
use matching_persistence::{ReplicaDurableAck, WalRecord};
use std::{
    io,
    time::{Duration, Instant},
};

/// 记录认证心跳的观测状态。恢复要取得两次零滞后确认，两者至少相隔一个探测周期。
enum HealthWindow {
    /// 已完成前缀协调，启动时等待首个基线心跳。
    Initial,
    /// 会话已通过启动或恢复检查。分片仍按已应用水位控制业务准入。
    Healthy,
    /// 失联或仍有未确认尾部。
    Blocked,
    /// 恢复后的首次零滞后观测时刻。
    Confirming(Instant),
}

impl HealthWindow {
    fn ready(&self) -> bool {
        matches!(self, Self::Healthy)
    }
    fn observe(&mut self, now: Instant, caught_up: bool, interval: Duration) {
        if !caught_up {
            *self = Self::Blocked;
            return;
        }
        match self {
            Self::Initial => *self = Self::Healthy,
            Self::Blocked => *self = Self::Confirming(now),
            Self::Confirming(first)
                if now
                    .checked_duration_since(*first)
                    .is_some_and(|elapsed| elapsed >= interval) =>
            {
                *self = Self::Healthy
            }
            _ => {}
        }
    }
    fn needs_probe(&self, now: Instant, interval: Duration) -> bool {
        match self {
            Self::Confirming(first) => now
                .checked_duration_since(*first)
                .is_some_and(|elapsed| elapsed >= interval),
            Self::Healthy => false,
            _ => true,
        }
    }
}

/// 保留最后一批本地已同步且登记过意图的记录，直到得到连续的持久确认。
pub(crate) struct Session<S> {
    /// 绑定证书和写者纪元的当前连接。
    stream: Option<S>,
    /// 原写者的租约与集群、分片、纪元身份。
    identity: ReplicaWriterIdentity,
    /// 通过相同身份建立新连接，调用方遵守传入的总期限。
    connect: Box<dyn FnMut(Instant) -> io::Result<S> + Send>,
    /// 备节点已确认并经权威提交的连续水位。
    committed: u64,
    /// 已在主机同步并完成意图登记的未确认后缀。
    tail: Vec<WalRecord>,
    /// 最近的健康窗口状态。
    health: HealthWindow,
    /// 两次恢复探测所需的最小间隔。
    interval: Duration,
}

fn unavailable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

impl<S: ReplicationStream> Session<S> {
    pub(crate) fn new(
        stream: S,
        identity: ReplicaWriterIdentity,
        committed: u64,
        interval: Duration,
        connect: impl FnMut(Instant) -> io::Result<S> + Send + 'static,
    ) -> Self {
        Self {
            stream: Some(stream),
            identity,
            connect: Box::new(connect),
            committed,
            tail: Vec::new(),
            health: HealthWindow::Initial,
            interval,
        }
    }
    pub(crate) fn ready(&self) -> bool {
        self.health.ready()
    }
    fn exchange<T>(
        &mut self,
        operation: impl FnOnce(&mut S) -> io::Result<T>,
    ) -> io::Result<Option<T>> {
        let Some(stream) = &mut self.stream else {
            return Ok(None);
        };
        match operation(stream) {
            Ok(result) => Ok(Some(result)),
            Err(error) if unavailable(&error) => {
                self.stream = None;
                self.health = HealthWindow::Blocked;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
    /// 将对端水位与本地已提交、已同步的范围比对。心跳只更新健康状态。
    pub(crate) fn heartbeat(&mut self, deadline: Instant) -> io::Result<()> {
        let identity = self.identity;
        let Some(remote) = self.exchange(|stream| {
            probe_replica(
                &mut DeadlineStream {
                    inner: stream,
                    deadline,
                },
                identity,
            )
        })?
        else {
            return Ok(());
        };
        let local = self.tail.last().map_or(self.committed, |r| r.shard_seq);
        if !(self.committed..=local).contains(&remote) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "备节点持久前缀不在同纪元本地范围内",
            ));
        }
        self.health
            .observe(Instant::now(), self.tail.is_empty(), self.interval);
        Ok(())
    }
    /// 为本地已同步的新批次登记意图。后续重试沿用同一批意图和 WAL 字节。
    pub(crate) fn submit(
        &mut self,
        fence: &mut impl ReplicaCommitFence,
        records: Vec<WalRecord>,
        max_frame: usize,
        deadline: Instant,
    ) -> io::Result<Option<ReplicaDurableAck>> {
        if !self.tail.is_empty()
            || records.first().map(|r| r.shard_seq) != self.committed.checked_add(1)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "待提交批次与已确认前缀不连续",
            ));
        }
        fence.prepare(&records, deadline)?;
        self.tail = records;
        self.send_tail(fence, max_frame, deadline)
    }
    pub(crate) fn retry(
        &mut self,
        fence: &mut impl ReplicaCommitFence,
        max_frame: usize,
        deadline: Instant,
    ) -> io::Result<Option<ReplicaDurableAck>> {
        if self.stream.is_none() {
            match (self.connect)(deadline) {
                Ok(stream) => self.stream = Some(stream),
                Err(error) if unavailable(&error) => return Ok(None),
                Err(error) => return Err(error),
            }
            self.heartbeat(deadline)?;
        }
        if self.tail.is_empty() {
            if self.health.needs_probe(Instant::now(), self.interval) {
                self.heartbeat(deadline)?;
            }
            return Ok(None);
        }
        self.send_tail(fence, max_frame, deadline)
    }
    /// 仅提交备机持久确认覆盖的记录。成功后从内存尾部移除这一段，保留其余记录。
    fn send_tail(
        &mut self,
        fence: &mut impl ReplicaCommitFence,
        max_frame: usize,
        deadline: Instant,
    ) -> io::Result<Option<ReplicaDurableAck>> {
        let Some(stream) = self.stream.as_mut() else {
            return Ok(None);
        };
        let result = send_replication_batch(
            &mut DeadlineStream {
                inner: stream,
                deadline,
            },
            &self.tail,
            max_frame,
        );
        let ack = match result {
            Ok(ack) => ack,
            Err(error) if unavailable(&error) => {
                self.stream = None;
                self.health = HealthWindow::Blocked;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let count = self
            .tail
            .partition_point(|r| r.shard_seq <= ack.through_seq);
        for record in &self.tail[..count] {
            if Instant::now() >= deadline || fence.commit(record, deadline)? != record.shard_seq {
                return Err(io::Error::other("复制提交期限或权威水位不一致"));
            }
        }
        self.tail.drain(..count);
        self.committed = ack.through_seq;
        if !self.tail.is_empty() {
            self.health = HealthWindow::Blocked;
        }
        Ok(Some(ack))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn recovery_requires_two_separated_zero_lag_probes_after_each_interruption() {
        let start = Instant::now();
        let interval = Duration::from_secs(1);
        let mut health = HealthWindow::Initial;
        health.observe(start, true, interval);
        assert!(health.ready());
        health = HealthWindow::Blocked;
        health.observe(start, false, interval);
        health.observe(start, true, interval);
        health.observe(start + interval / 2, true, interval);
        assert!(!health.ready());
        health.observe(start + interval, false, interval);
        health.observe(start + interval, true, interval);
        assert!(!health.ready());
        health.observe(start + interval * 2, true, interval);
        assert!(health.ready());
    }
}
