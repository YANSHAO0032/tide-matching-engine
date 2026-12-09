//! 发布者事务的接收端、配置版本和不可倒退的回收授权。
use super::*;

/// 单键原始数据预留四字节格式标记和四字节校验值。
const INLINE_LIMIT: usize = crate::etcd::MAX_VALUE - 8;

/// 收件箱校验值绑定实际接收键与原始规范事件。
fn inbox_crc(key: &str, frame: &[u8]) -> u32 {
    matching_persistence::extend_crc32c(matching_persistence::crc32c(key.as_bytes()), frame)
}

/// 读取事件长度、版本和完整身份，防止错位帧被消费者当成目标事件。
fn check_event(
    frame: &[u8],
    identity: (ClusterId, ShardId),
    pos: CursorPosition,
) -> io::Result<()> {
    use matching_domain::snapshot_wire::{SnapshotDecoder, SnapshotWireError};
    fn decode(
        frame: &[u8],
        identity: (ClusterId, ShardId),
        pos: CursorPosition,
    ) -> Result<bool, SnapshotWireError> {
        let mut outer = SnapshotDecoder::new(frame, 256 * 1024 * 1024)?;
        let mut inner = SnapshotDecoder::new(outer.bytes()?, 256 * 1024 * 1024)?;
        outer.finish()?;
        Ok(inner.u8()? == 1
            && inner.u16()? == identity.0.get()
            && inner.u16()? == identity.1.get()
            && inner.u64()? == pos.shard_seq
            && inner.u32()? == pos.event_index)
    }
    if decode(frame, identity, pos) != Ok(true) {
        return Err(invalid("收件帧长度、版本或来源身份错误"));
    }
    Ok(())
}

impl CursorStore {
    /// 在原子校验主写权后取得发布权，后续外发和检查点沿用两道围栏。
    pub(crate) fn acquire_publisher(
        &self,
        ttl: u64,
        primary: Vec<Value>,
    ) -> io::Result<PublisherLease> {
        if primary.is_empty() {
            return Err(invalid("高可用发布者缺少主节点写权"));
        }
        PublisherLease::acquire_in(self.client.clone(), self.namespace.clone(), ttl, primary)
    }

    /// 读取集合与其修改版本，以便逐次发布和回收时拒绝配置竞态。
    pub(crate) fn required_revision(&self) -> io::Result<(u64, RequiredSinks)> {
        let key = format!("{}/required-sinks", self.namespace);
        let (rev, bytes) = self
            .client
            .get(key.as_bytes())?
            .ok_or_else(|| invalid("未配置必需消费者"))?;
        let set = decode_sinks(&bytes)?;
        if set.sinks.is_empty() {
            return Err(invalid("必需消费者集合为空"));
        }
        Ok((rev, set))
    }

    /// 生成当前必需集合的修改版本比较。
    pub(crate) fn set_guard(&self, revision: u64) -> Value {
        version_compare(
            &format!("{}/required-sinks", self.namespace),
            Some(revision),
        )
    }

    /// 返回持久消费收件箱在事件唯一身份上的记录键。
    fn inbox_key(&self, sink: u64, pos: CursorPosition) -> String {
        format!(
            "{}/inbox/{sink:016x}/{:016x}/{:08x}",
            self.namespace, pos.shard_seq, pos.event_index
        )
    }

    /// 按分片内事件唯一身份读取持久收件箱中的完整规范载荷。
    pub fn received(&self, sink: u64, position: CursorPosition) -> io::Result<Option<Vec<u8>>> {
        let key = self.inbox_key(sink, position);
        let Some((_, value)) = self.client.get(key.as_bytes())? else {
            return Ok(None);
        };
        if let Some(inline) = value.strip_prefix(b"INE1") {
            let (crc, frame) = inline
                .split_at_checked(4)
                .ok_or_else(|| invalid("收件箱内联记录截断"))?;
            if inbox_crc(&key, frame).to_be_bytes() != crc {
                return Err(invalid("收件箱内联记录校验失败"));
            }
            check_event(frame, self.identity, position)?;
            return Ok(Some(frame.to_vec()));
        }
        let meta = value
            .strip_prefix(b"INB1")
            .ok_or_else(|| invalid("收件箱记录版本未知"))?;
        let raw: [u8; 8] = meta.try_into().map_err(|_| invalid("收件箱分块清单损坏"))?;
        let len = u32::from_be_bytes(raw[..4].try_into().unwrap()) as usize;
        let crc = u32::from_be_bytes(raw[4..].try_into().unwrap());
        if !(INLINE_LIMIT + 1..=256 * 1024 * 1024).contains(&len) {
            return Err(invalid("收件箱分块总长无效"));
        }
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(len)
            .map_err(|_| io::Error::other("收件箱读取缓冲不足"))?;
        for i in 0..len.div_ceil(crate::etcd::MAX_VALUE) {
            let subkey = format!("{key}/chunk/{i:08x}");
            let (_, chunk) = self
                .client
                .get(subkey.as_bytes())?
                .ok_or_else(|| invalid("已确认收件箱事件缺少分块"))?;
            if chunk.len() != crate::etcd::MAX_VALUE.min(len - bytes.len()) {
                return Err(invalid("收件箱分块长度无效"));
            }
            bytes.extend_from_slice(&chunk);
        }
        if inbox_crc(&key, &bytes) != crc {
            return Err(invalid("收件箱分块校验失败"));
        }
        check_event(&bytes, self.identity, position)?;
        Ok(Some(bytes))
    }

    /// 核对本地令牌、双重所有权和配置；服务端在同一事务中确认或拒绝写入。
    fn transact(
        &self,
        token: &PublisherToken,
        revision: u64,
        mut guards: Vec<Value>,
        writes: Vec<Value>,
    ) -> io::Result<()> {
        if token.is_locally_invalidated() || token.namespace != self.namespace {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "发布者身份已失效",
            ));
        }
        guards.extend(token_compares(token));
        guards.push(self.set_guard(revision));
        if self.client.transaction(guards, writes)?.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "发布者围栏、集合版本或记录版本冲突",
            ));
        }
        Ok(())
    }

    /// 核验证书写权、发布权及本次恢复读取的集合版本。
    pub(crate) fn verify_session(&self, token: &PublisherToken, revision: u64) -> io::Result<()> {
        self.transact(token, revision, vec![], vec![])
    }

    /// 在接收端落盘时执行围栏。相同事件重发仅在字节一致时返回持久确认。
    pub(crate) fn deliver(
        &self,
        lease: &PublisherLease,
        revision: u64,
        sink: u64,
        event: &crate::journal::JournalEvent,
    ) -> io::Result<()> {
        let token = lease.token();
        let key = self.inbox_key(sink, event.position);
        let crc = inbox_crc(&key, &event.bytes).to_be_bytes();
        if event.bytes.len() <= INLINE_LIMIT {
            let mut record = b"INE1".to_vec();
            record.extend_from_slice(&crc);
            record.extend_from_slice(&event.bytes);
            return self.store_once(&token, revision, &key, &record);
        }
        let size = u32::try_from(event.bytes.len()).map_err(|_| invalid("事件总长超限"))?;
        // 每块独立比较原有字节与围栏，完成标记成功前读者看不到半条事件。
        for (index, chunk) in event.bytes.chunks(crate::etcd::MAX_VALUE).enumerate() {
            let subkey = format!("{key}/chunk/{index:08x}");
            self.store_once(&token, revision, &subkey, chunk)?;
        }
        let mut manifest = b"INB1".to_vec();
        manifest.extend_from_slice(&size.to_be_bytes());
        manifest.extend_from_slice(&crc);
        self.store_once(&token, revision, &key, &manifest)
    }

    /// 每个收件箱键只写一次，重发在同一事务中核对原值的读取版本。
    fn store_once(
        &self,
        token: &PublisherToken,
        revision: u64,
        key: &str,
        bytes: &[u8],
    ) -> io::Result<()> {
        let existing = self.client.get(key.as_bytes())?;
        let (seen, writes) = match existing {
            Some((rev, previous)) if previous == bytes => (Some(rev), vec![]),
            Some(_) => return Err(invalid("收件箱中的同一事件身份有不同载荷")),
            None => (None, vec![put(key, bytes, None)]),
        };
        self.transact(token, revision, vec![version_compare(key, seen)], writes)
    }

    /// 每个分片独立持久登记的回收授权上界。
    pub(super) fn gc_key(&self) -> String {
        format!("{}/journal-gc", self.namespace)
    }

    /// 返回已登记水位及其修改版本，缺失表示尚未授权回收。
    pub(super) fn gc_authority(&self) -> io::Result<(Option<u64>, Option<CursorPosition>)> {
        match self.client.get(self.gc_key().as_bytes())? {
            Some((revision, bytes)) => Ok((Some(revision), Some(decode(&bytes)?.position))),
            None => Ok((None, None)),
        }
    }

    /// 用全部必需消费者的最小持久检查点登记回收授权，同时核验配置版本、发布权与旧授权版本。
    /// 任一消费者缺少检查点时返回空，保留原有授权。
    pub(crate) fn reserve_gc(
        &self,
        lease: &PublisherLease,
        revision: u64,
        required: &RequiredSinks,
    ) -> io::Result<Option<CursorPosition>> {
        let token = lease.token();
        let mut minimum = None;
        for &sink in &required.sinks {
            let Some(cursor) = self.load(sink)? else {
                self.verify_session(&token, revision)?;
                return Ok(None);
            };
            minimum =
                Some(minimum.map_or(cursor.position, |p: CursorPosition| p.min(cursor.position)));
        }
        let floor = minimum.ok_or_else(|| invalid("必需集合为空"))?;
        let (seen, current) = self.gc_authority()?;
        if current.is_some_and(|p| p > floor) {
            return Err(invalid("回收授权水位领先必需消费者"));
        }
        let key = self.gc_key();
        let writes = if current == Some(floor) {
            vec![]
        } else {
            let checkpoint = CursorCheckpoint {
                position: floor,
                publisher_epoch: token.epoch,
                generation: required.generation,
            };
            vec![put(&key, &encode(checkpoint), None)]
        };
        self.transact(&token, revision, vec![version_compare(&key, seen)], writes)?;
        Ok(Some(floor))
    }
}
