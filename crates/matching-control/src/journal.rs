//! 按分片提交序号保存事件批；每批先同步内容，再替换连续水位文件。
mod wire;
use crate::CursorPosition;
use matching_domain::{ClusterId, EventEnvelope, ShardId};
use matching_persistence::sync_directory;
use std::{
    cell::RefCell,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use wire::{BatchReader, JournalState};

/// 单个已提交的事件及其在分片中的位置。
#[derive(Debug, PartialEq, Eq)]
pub struct JournalEvent {
    /// 分片内的命令序号及从零开始的事件索引。
    pub position: CursorPosition,
    /// 计算有序事件摘要时输入的完整规范编码，含四字节长度前缀。
    pub bytes: Vec<u8>,
}

/// 独占一个目录，按提交顺序写入、重放及回收单个分片的事件。
pub struct EventJournal {
    /// 专用于本集群、分片的日志目录。
    directory: PathBuf,
    /// 持有期间禁止第二个进程或实例修改同一份日志。
    _lock: File,
    /// 最新已完成目录同步的日志进度与回收前缀。
    state: JournalState,
    /// 发布重放只保留一个文件读取游标和有界的缓冲。
    reader: RefCell<Option<BatchReader>>,
    /// 写入结果未知时只允许丢弃实例并重新打开检查磁盘。
    failed: bool,
}

/// 将损坏、身份冲突或顺序错误作为数据错误返回。
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// 临时文件与目标文件位于同一目录，重命名之前同步内容，之后同步目录项。
fn replace(directory: &Path, destination: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = directory.join("journal.tmp");
    let mut file = File::create(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, destination)?;
    sync_directory(directory)
}

impl EventJournal {
    /// 打开专用目录并逐批核验身份、连续区间、索引与校验和；首次使用时创建目录。
    pub fn open(directory: &Path, cluster: ClusterId, shard: ShardId) -> io::Result<Self> {
        if !directory.try_exists()? {
            fs::create_dir(directory)?;
            let parent = directory
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            sync_directory(parent)?;
        }
        let mut lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("journal.lock"))?;
        lock.try_lock()
            .map_err(|error| io::Error::other(format!("事件日志目录已占用或无法加锁：{error}")))?;
        let state_path = directory.join("journal.state");
        let state = if state_path.try_exists()? {
            JournalState::read(&state_path, cluster, shard)?
        } else {
            if lock.metadata()?.len() != 0 {
                return Err(invalid("事件日志缺失已登记水位"));
            }
            for entry in fs::read_dir(directory)? {
                let name = entry?.file_name();
                if name != "journal.lock" && name != "journal.tmp" {
                    return Err(invalid("已有事件日志缺少水位文件"));
                }
            }
            let state = JournalState::empty(cluster, shard);
            replace(directory, &state_path, &state.encode())?;
            state
        };
        if lock.metadata()?.len() == 0 {
            lock.write_all(b"EJL1")?;
            lock.sync_all()?;
        }
        let this = Self {
            directory: directory.to_owned(),
            _lock: lock,
            state,
            reader: RefCell::new(None),
            failed: false,
        };
        this.recover_files()?;
        Ok(this)
    }

    /// 返回事件身份绑定的集群。
    pub fn cluster(&self) -> ClusterId {
        self.state.cluster
    }

    /// 返回事件身份绑定的分片。
    pub fn shard(&self) -> ShardId {
        self.state.shard
    }

    /// 返回已登记的连续提交序号，包含未产生事件的命令。
    pub fn through(&self) -> u64 {
        self.state.through
    }

    /// 返回已获准物理删除的连续批次末序号。
    pub fn floor(&self) -> u64 {
        self.state.floor
    }

    /// 校验有界批次并登记已提交的事件；仍保留的重复批次必须字节一致。
    /// 对已回收前缀，调用方以可信 WAL 的累计事件摘要核验重放。
    pub fn append(&mut self, seq: u64, events: &[EventEnvelope]) -> io::Result<()> {
        self.healthy()?;
        if seq == 0 || (seq > self.through() && self.through().checked_add(1) != Some(seq)) {
            return Err(invalid("事件日志批次序号不连续"));
        }
        let count = wire::validate(self.cluster(), self.shard(), seq, events)?;
        if seq <= self.floor() {
            // 最后一个已回收事件的精确位置仍是后继读取的合法起点。
            if let Some(last) = self.state.last_removed {
                if (seq == last.shard_seq
                    && events.last().map(|e| e.event_index) != Some(last.event_index))
                    || (seq > last.shard_seq && !events.is_empty())
                {
                    return Err(invalid("重放事件与已回收边界不一致"));
                }
            } else if !events.is_empty() {
                return Err(invalid("重放事件与已回收空前缀不一致"));
            }
            return Ok(());
        }
        if seq <= self.through() {
            return self.read_batch(seq)?.compare(events);
        }
        self.failed = true;
        let tmp = self.directory.join("journal.tmp");
        wire::write_batch(
            File::create(&tmp)?,
            self.cluster(),
            self.shard(),
            seq,
            events,
            count,
            wire::EVENT_LIMIT,
        )?;
        fs::rename(tmp, self.path(seq))?;
        sync_directory(&self.directory)?;
        self.install(JournalState {
            through: seq,
            ..self.state
        })?;
        self.failed = false;
        Ok(())
    }

    /// 返回游标之后的第一条实际事件，跳过空批次。未回收过事件时允许从空游标开始。
    /// 已回收过事件时，游标须指向最后一条已回收事件或保留区内的事件。
    pub fn next_after(&self, position: Option<CursorPosition>) -> io::Result<Option<JournalEvent>> {
        self.healthy()?;
        let mut seq = self.floor();
        if position != self.state.last_removed {
            let pos = position.ok_or_else(|| invalid("消费者缺少已回收前缀的检查点"))?;
            if pos.shard_seq <= self.floor() || pos.shard_seq > self.through() {
                return Err(invalid("消费者游标超出可用事件区间"));
            }
            if let Some(event) = self.successor_in_batch(pos.shard_seq, Some(pos.event_index))? {
                return Ok(Some(event));
            }
            seq = pos.shard_seq;
        }
        while seq < self.through() {
            seq = seq
                .checked_add(1)
                .ok_or_else(|| invalid("事件批次序号耗尽"))?;
            if let Some(event) = self.successor_in_batch(seq, None)? {
                return Ok(Some(event));
            }
        }
        Ok(None)
    }

    /// 稳态按原序推进时每批顺序读取并逐帧校验，返回一条事件后立即释放借用。
    fn successor_in_batch(&self, seq: u64, after: Option<u32>) -> io::Result<Option<JournalEvent>> {
        let mut cache = self.reader.borrow_mut();
        if cache.as_ref().is_none_or(|reader| reader.seq != seq) {
            *cache = None;
            *cache = Some(self.read_batch(seq)?);
        }
        let result = cache.as_mut().expect("已装入当前批次").successor(after);
        if result.is_err() {
            *cache = None;
        }
        result
    }

    /// 按共享持久许可和本机留存时长回收整批；先登记回收前缀，再解除文件链接。
    pub(crate) fn collect(
        &mut self,
        durable: CursorPosition,
        retention: Duration,
    ) -> io::Result<u64> {
        self.healthy()?;
        if self.state.last_removed == Some(durable) {
            return Ok(self.floor());
        }
        self.check_retained(durable)?;
        let now = SystemTime::now();
        let mut next = self.state;
        while next.floor < durable.shard_seq {
            let seq = next
                .floor
                .checked_add(1)
                .ok_or_else(|| invalid("回收序号耗尽"))?;
            let mut batch = self.read_batch(seq)?;
            if !now
                .duration_since(batch.created)
                .is_ok_and(|elapsed| elapsed >= retention)
            {
                break;
            }
            if let Some(index) = batch.count.checked_sub(1) {
                let last = CursorPosition {
                    shard_seq: seq,
                    event_index: u32::try_from(index).map_err(|_| invalid("事件索引耗尽"))?,
                };
                if last > durable {
                    break;
                }
                next.last_removed = Some(last);
            }
            batch.verify()?;
            next.floor = seq;
        }
        if next.floor != self.floor() {
            let old = self.floor();
            self.failed = true;
            self.install(next)?;
            self.reader.get_mut().take();
            for seq in old.checked_add(1).ok_or_else(|| invalid("回收序号耗尽"))?..=next.floor
            {
                fs::remove_file(self.path(seq))?;
            }
            sync_directory(&self.directory)?;
            self.failed = false;
        }
        Ok(self.floor())
    }

    /// 核对游标指向保留区内实际存在的事件。
    fn check_retained(&self, pos: CursorPosition) -> io::Result<()> {
        if pos.shard_seq <= self.floor() || pos.shard_seq > self.through() {
            return Err(invalid("消费者游标超出可用事件区间"));
        }
        let batch = self.read_batch(pos.shard_seq)?;
        if u64::from(pos.event_index) >= batch.count {
            return Err(invalid("消费者游标不指向批内事件"));
        }
        Ok(())
    }

    /// 从水位逐批核验保留区，并清理登记前后崩溃遗留的文件。
    fn recover_files(&self) -> io::Result<()> {
        let mut seq = self.floor();
        while seq < self.through() {
            seq = seq
                .checked_add(1)
                .ok_or_else(|| invalid("事件日志水位溢出"))?;
            self.read_batch(seq)?.verify()?;
        }
        let mut changed = false;
        for entry in fs::read_dir(&self.directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or_else(|| invalid("事件日志文件名无效"))?;
            if matches!(name, "journal.state" | "journal.lock") {
                continue;
            }
            if name != "journal.tmp" {
                let id = name
                    .strip_suffix(".batch")
                    .and_then(|n| u64::from_str_radix(n, 16).ok())
                    .ok_or_else(|| invalid("事件日志含未知文件"))?;
                if id == 0 || self.path(id) != entry.path() {
                    return Err(invalid("事件日志批次文件名无效"));
                }
                if id > self.floor() && id <= self.through() {
                    continue;
                }
                if id > self.through() && self.through().checked_add(1) != Some(id) {
                    return Err(invalid("存在越过连续尾部的事件批次"));
                }
            }
            fs::remove_file(entry.path())?;
            changed = true;
        }
        if changed {
            sync_directory(&self.directory)?;
        }
        Ok(())
    }

    /// 检查先前文件操作是否留下未知结果。
    fn healthy(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("事件日志写入结果未知，必须重新打开"));
        }
        Ok(())
    }

    /// 将新的连续水位及回收边界同步后安装到内存。
    fn install(&mut self, state: JournalState) -> io::Result<()> {
        replace(
            &self.directory,
            &self.directory.join("journal.state"),
            &state.encode(),
        )?;
        self.state = state;
        Ok(())
    }

    /// 按固定宽度十六进制序号定位批次。
    fn path(&self, seq: u64) -> PathBuf {
        self.directory.join(format!("{seq:016x}.batch"))
    }

    /// 按当前分片身份和预期序号核验批头并打开读取游标。
    fn read_batch(&self, seq: u64) -> io::Result<BatchReader> {
        BatchReader::open(&self.path(seq), self.cluster(), self.shard(), seq)
    }
}

#[cfg(test)]
mod tests;
