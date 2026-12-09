//! 从共享持久游标恢复每个必需消费者，按事件日志原序向持久收件箱投递。
use crate::{
    CursorCheckpoint, CursorPosition, CursorStore, PublisherLease, RequiredSinks,
    journal::{EventJournal, JournalEvent},
};
use std::{collections::BTreeMap, io};
#[cfg(test)]
mod tests;

/// 单个消费者在本会话中连续收到的持久确认及最近写回的检查点。
struct Progress {
    /// 最近一次持久确认的事件位置，覆盖该事件及其全部前序事件，可领先共享检查点。
    acked: Option<CursorPosition>,
    /// 启动时读取或本会话成功提交的共享检查点。
    checkpoint: Option<CursorCheckpoint>,
}

/// 绑定当前主写权、发布租约和必需消费者配置版本的单写者发布会话。
pub struct JournalPublisher {
    /// 共享持久游标和接收端收件箱。
    store: CursorStore,
    /// 失去远端租约后不能继续投递或确认。
    lease: PublisherLease,
    /// 本次恢复时必需集合在控制存储中的修改版本。
    revision: u64,
    /// 按身份升序投递的必需消费者集合。
    required: RequiredSinks,
    /// 每个消费者独立的持久与内存进度。
    progress: BTreeMap<u64, Progress>,
}

impl JournalPublisher {
    /// 在主节点完成日志核验后装入每个持久检查点；拒绝日志中无法定位的位置。
    pub(crate) fn recover(
        store: CursorStore,
        mut lease: PublisherLease,
        journal: &EventJournal,
    ) -> io::Result<Self> {
        let recovered = (|| {
            if store.identity != (journal.cluster(), journal.shard()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "游标与事件日志身份不匹配",
                ));
            }
            let (revision, required) = store.required_revision()?;
            let mut progress = BTreeMap::new();
            let token = lease.token();
            for &sink in &required.sinks {
                let checkpoint = store.load(sink)?;
                if checkpoint.is_some_and(|c| c.publisher_epoch > token.epoch()) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "检查点来自较新发布纪元",
                    ));
                }
                let acked = checkpoint.map(|c| c.position);
                journal.next_after(acked)?;
                progress.insert(sink, Progress { acked, checkpoint });
            }
            store.verify_session(&token, revision)?;
            Ok((revision, required, progress))
        })();
        let (revision, required, progress) = match recovered {
            Ok(state) => state,
            Err(error) => {
                lease.revoke()?;
                return Err(error);
            }
        };
        Ok(Self {
            store,
            lease,
            revision,
            required,
            progress,
        })
    }

    /// 返回本会话启动时的必需消费者列表。配置变更后，投递、检查点和回收须由新会话接续。
    pub fn required_sinks(&self) -> &[u64] {
        &self.required.sinks
    }

    /// 线性一致核验发布权、主写权及集合版本。
    pub fn verify(&self) -> io::Result<()> {
        self.store
            .verify_session(&self.lease.token(), self.revision)
    }

    /// 停止本地使用并显式撤销租约。
    pub fn revoke(&mut self) -> io::Result<()> {
        self.lease.revoke()
    }

    /// 只读取该消费者最近确认之后的第一条事件；收件箱持久确认成功才更新会话进度。
    pub(crate) fn publish_next_with(
        &mut self,
        sink: u64,
        next: impl FnOnce(Option<CursorPosition>) -> io::Result<Option<JournalEvent>>,
    ) -> io::Result<Option<CursorPosition>> {
        let state = self
            .progress
            .get_mut(&sink)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "消费者未在本会话中登记"))?;
        let Some(event) = next(state.acked)? else {
            self.verify()?;
            return Ok(None);
        };
        self.store
            .deliver(&self.lease, self.revision, sink, &event)?;
        state.acked = Some(event.position);
        Ok(state.acked)
    }

    /// 将最近一次收件箱持久确认写回共享检查点，允许检查点保守落后。
    pub fn checkpoint(&mut self, sink: u64) -> io::Result<()> {
        let state = self
            .progress
            .get_mut(&sink)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "消费者未在本会话中登记"))?;
        if let Some(position) = state.acked
            && state.checkpoint.map(|c| c.position) != Some(position)
        {
            state.checkpoint = Some(self.store.advance_when(
                &self.lease.token(),
                sink,
                state.checkpoint.map(|c| c.generation),
                position,
                vec![self.store.set_guard(self.revision)],
            )?);
            return Ok(());
        }
        self.verify()
    }

    /// 先在共享权威登记不可倒退的回收水位，再交给已绑定的本地事件日志实施保留期检查。
    pub(crate) fn collect_with(
        &mut self,
        apply: impl FnOnce(CursorPosition) -> io::Result<u64>,
    ) -> io::Result<u64> {
        let floor = self
            .store
            .reserve_gc(&self.lease, self.revision, &self.required)?;
        match floor {
            Some(position) => apply(position),
            None => Ok(0),
        }
    }
}
