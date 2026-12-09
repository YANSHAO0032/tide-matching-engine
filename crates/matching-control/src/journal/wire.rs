//! 日志文件的固定宽度头、有界事件编码和 CRC32C 校验。
use super::{JournalEvent, invalid};
use crate::CursorPosition;
use matching_domain::{
    ClusterId, EventEnvelope, ShardId, encode_event_for_hash,
    snapshot_wire::{SnapshotDecoder, SnapshotEncoder, SnapshotWireError},
};
use matching_persistence::{crc32c, extend_crc32c};
use std::{
    fs::File,
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// 与事件摘要编码器一致的单事件字节上限，包含规范长度前缀。
pub(super) const EVENT_LIMIT: usize = 256 * 1024 * 1024;
/// 固定批头包含身份、序号、事件总数与首次物化时刻。
const HEADER: usize = 36;
/// 从零编号的事件使用全部 u32 索引，事件总数由 u64 保存。
const MAX_COUNT: u64 = (u32::MAX as u64) + 1;

/// 水位记录总长，包括末尾的 CRC32C。
const STATE_LEN: usize = 40;

/// 固定编码不合法时返回可传播的数据错误。
fn wire_error(_: SnapshotWireError) -> io::Error {
    invalid("事件日志编码截断或超过容量")
}

/// 本地事件目录绑定的身份、连续已登记批次和获准回收的前缀。
#[derive(Clone, Copy)]
pub(super) struct JournalState {
    /// 集群身份。
    pub cluster: ClusterId,
    /// 集群内的分片身份。
    pub shard: ShardId,
    /// 含空批在内最后一条已物化的提交序号。
    pub through: u64,
    /// 最后一个已登记回收的完整批次，零表示尚未回收。
    pub floor: u64,
    /// 回收前缀的最后一条实际事件；整段无事件时为空。
    pub last_removed: Option<CursorPosition>,
}

impl JournalState {
    /// 新分片从零水位创世。
    pub fn empty(cluster: ClusterId, shard: ShardId) -> Self {
        Self {
            cluster,
            shard,
            through: 0,
            floor: 0,
            last_removed: None,
        }
    }
    /// 按固定宽度大端编码。最后一条已回收事件的位置用分片序号零、批内索引零表示缺失。
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(STATE_LEN);
        bytes.extend_from_slice(b"EJS1");
        bytes.extend_from_slice(&self.cluster.get().to_be_bytes());
        bytes.extend_from_slice(&self.shard.get().to_be_bytes());
        bytes.extend_from_slice(&self.through.to_be_bytes());
        bytes.extend_from_slice(&self.floor.to_be_bytes());
        let last = self.last_removed.unwrap_or(CursorPosition {
            shard_seq: 0,
            event_index: 0,
        });
        bytes.extend_from_slice(&last.shard_seq.to_be_bytes());
        bytes.extend_from_slice(&last.event_index.to_be_bytes());
        bytes.extend_from_slice(&crc32c(&bytes).to_be_bytes());
        bytes
    }
    /// 核对固定身份和保留区间，损坏水位禁止回退。
    pub fn read(path: &Path, cluster: ClusterId, shard: ShardId) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let bytes = fixed::<STATE_LEN>(&mut file)?;
        if &bytes[..4] != b"EJS1"
            || crc32c(&bytes[..STATE_LEN - 4]).to_be_bytes() != bytes[STATE_LEN - 4..]
            || file.read(&mut [0u8; 1])? != 0
        {
            return Err(invalid("事件日志水位格式无效"));
        }
        let mut d =
            SnapshotDecoder::new(&bytes[4..STATE_LEN - 4], STATE_LEN).map_err(wire_error)?;
        if d.u16().map_err(wire_error)? != cluster.get()
            || d.u16().map_err(wire_error)? != shard.get()
        {
            return Err(invalid("事件日志与所需分片身份不符"));
        }
        let through = d.u64().map_err(wire_error)?;
        let floor = d.u64().map_err(wire_error)?;
        let shard_seq = d.u64().map_err(wire_error)?;
        let event_index = d.u32().map_err(wire_error)?;
        if floor > through || shard_seq > floor || (shard_seq == 0 && event_index != 0) {
            return Err(invalid("事件日志回收水位无效"));
        }
        Ok(Self {
            cluster,
            shard,
            through,
            floor,
            last_removed: (shard_seq != 0).then_some(CursorPosition {
                shard_seq,
                event_index,
            }),
        })
    }
}

/// 将单条完整事件编码为带长度前缀的规范字节。
fn encode(event: &EventEnvelope, limit: usize) -> io::Result<Vec<u8>> {
    let mut writer = SnapshotEncoder::new(limit);
    encode_event_for_hash(&mut writer, event).map_err(wire_error)?;
    Ok(writer.finish())
}

/// 写临时文件前核对全批身份、数量与序号，允许空批。
pub(super) fn validate(
    cluster: ClusterId,
    shard: ShardId,
    seq: u64,
    events: &[EventEnvelope],
) -> io::Result<u64> {
    let count = u64::try_from(events.len()).map_err(|_| invalid("事件数量超限"))?;
    if count > MAX_COUNT {
        return Err(invalid("事件索引耗尽"));
    }
    for (index, event) in events.iter().enumerate() {
        if event.cluster_id != cluster
            || event.shard_id != shard
            || event.shard_seq != seq
            || usize::try_from(event.event_index).ok() != Some(index)
        {
            return Err(invalid("事件来源、序号或批内索引不匹配"));
        }
    }
    Ok(count)
}

/// 按命令逐事件写临时文件，批头与每帧分别保护，尾部还保护整批原序字节。
pub(super) fn write_batch(
    file: File,
    cluster: ClusterId,
    shard: ShardId,
    seq: u64,
    events: &[EventEnvelope],
    count: u64,
    limit: usize,
) -> io::Result<()> {
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("本机留存时钟无效"))?;
    let mut h = SnapshotEncoder::new(HEADER);
    h.raw_bytes(b"EJB1").map_err(wire_error)?;
    h.u16(cluster.get()).map_err(wire_error)?;
    h.u16(shard.get()).map_err(wire_error)?;
    h.u64(seq).map_err(wire_error)?;
    h.u64(count).map_err(wire_error)?;
    h.u64(created.as_secs()).map_err(wire_error)?;
    h.u32(created.subsec_nanos()).map_err(wire_error)?;
    let header = h.finish();
    let mut w = BufWriter::new(file);
    let mut crc = write_frame(&mut w, 0, &header)?;
    for event in events {
        crc = write_frame(&mut w, crc, &encode(event, limit)?)?;
    }
    w.write_all(&crc.to_be_bytes())?;
    w.flush()?;
    w.get_ref().sync_all()
}

/// 返回写入数据与帧校验值之后的整批累计校验值。
fn write_frame(w: &mut impl Write, previous: u32, data: &[u8]) -> io::Result<u32> {
    let check = crc32c(data).to_be_bytes();
    w.write_all(data)?;
    w.write_all(&check)?;
    Ok(extend_crc32c(extend_crc32c(previous, data), &check))
}

/// 从持久文件读取定长字段，传播截断及底层 I/O 错误。
fn fixed<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    r.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// 文件游标只缓存小块 I/O 缓冲，每次交付单条有界事件。
pub(super) struct BatchReader {
    /// 当前批次所属集群。
    cluster: ClusterId,
    /// 当前批次所属分片。
    shard: ShardId,
    /// 当前命令的已提交分片序号。
    pub seq: u64,
    /// 已校验批头声明的总事件数，可覆盖完整 u32 索引空间。
    pub count: u64,
    /// 首次物化的本机时刻，只用于保留期计算。
    pub created: SystemTime,
    /// 当前已处理事件的数量，亦是下一条期望索引。
    next_index: u64,
    /// 包含批头及其校验值的累计 CRC，回到批首时从此值开始。
    initial_crc: u32,
    /// 批头及已读事件帧的累计 CRC32C，包含各自的校验值。
    crc: u32,
    /// 批末校验值和文件结尾均已核验。
    finished: bool,
    /// 顺序读取批文件的缓冲读者，回读较早事件时重新定位到批头之后。
    file: BufReader<File>,
}

impl BatchReader {
    /// 打开并核验固定批头，绑定预期集群、分片及命令序号。
    pub fn open(path: &Path, cluster: ClusterId, shard: ShardId, seq: u64) -> io::Result<Self> {
        let mut file = BufReader::new(File::open(path)?);
        let header = fixed::<HEADER>(&mut file)?;
        let check = fixed::<4>(&mut file)?;
        if &header[..4] != b"EJB1" || check != crc32c(&header).to_be_bytes() {
            return Err(invalid("事件批次头部校验失败"));
        }
        let mut h = SnapshotDecoder::new(&header[4..], HEADER).map_err(wire_error)?;
        if h.u16().map_err(wire_error)? != cluster.get()
            || h.u16().map_err(wire_error)? != shard.get()
            || h.u64().map_err(wire_error)? != seq
        {
            return Err(invalid("事件批次身份不匹配"));
        }
        let count = h.u64().map_err(wire_error)?;
        let secs = h.u64().map_err(wire_error)?;
        let nanos = h.u32().map_err(wire_error)?;
        if count > MAX_COUNT || nanos >= 1_000_000_000 {
            return Err(invalid("事件数量或保留时刻无效"));
        }
        let created = UNIX_EPOCH
            .checked_add(Duration::new(secs, nanos))
            .ok_or_else(|| invalid("保留时刻超限"))?;
        let initial_crc = extend_crc32c(crc32c(&header), &check);
        Ok(Self {
            cluster,
            shard,
            seq,
            count,
            created,
            next_index: 0,
            initial_crc,
            crc: initial_crc,
            finished: false,
            file,
        })
    }
    /// 对保留区内的批次逐事件校验，发现损坏时拒绝开放日志。
    pub fn verify(&mut self) -> io::Result<()> {
        while self.next()?.is_some() {}
        Ok(())
    }
    /// 在核验已存事件及整批 CRC 的同时，与可信已提交 WAL 重放逐字节对照。
    pub fn compare(&mut self, events: &[EventEnvelope]) -> io::Result<()> {
        if u64::try_from(events.len()).ok() != Some(self.count) {
            return Err(invalid("重放事件数量与日志不符"));
        }
        for event in events {
            let actual = self.next()?.ok_or_else(|| invalid("重放缺少日志事件"))?;
            if actual.bytes != encode(event, EVENT_LIMIT)? {
                return Err(invalid("同序号重放事件与日志不一致"));
            }
        }
        self.verify()
    }
    /// 定位到持久游标的直接后继；另一消费者从较早位置读取时重新校验该批前缀。
    pub fn successor(&mut self, after: Option<u32>) -> io::Result<Option<JournalEvent>> {
        let target = match after {
            Some(i) if u64::from(i) >= self.count => {
                return Err(invalid("消费者游标不指向批内事件"));
            }
            Some(i) => u64::from(i) + 1,
            None => 0,
        };
        if target < self.next_index {
            self.file.seek(SeekFrom::Start((HEADER + 4) as u64))?;
            self.next_index = 0;
            self.crc = self.initial_crc;
            self.finished = false;
        }
        while self.next_index < target {
            self.next()?;
        }
        self.next()
    }
    /// 严格读取下一帧；交付最后一条事件前先验证整批 CRC 和物理文件结尾。
    fn next(&mut self) -> io::Result<Option<JournalEvent>> {
        if self.finished {
            return Ok(None);
        }
        if self.next_index == self.count {
            self.finish()?;
            return Ok(None);
        }
        let prefix = fixed::<4>(&mut self.file)?;
        let len =
            usize::try_from(u32::from_be_bytes(prefix)).map_err(|_| invalid("事件长度超限"))?;
        let total = len
            .checked_add(4)
            .filter(|&n| n <= EVENT_LIMIT)
            .ok_or_else(|| invalid("事件编码超限"))?;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&prefix);
        (&mut self.file)
            .take(u64::from(u32::from_be_bytes(prefix)))
            .read_to_end(&mut bytes)?;
        if bytes.len() != total {
            return Err(invalid("事件载荷截断"));
        }
        let check = fixed::<4>(&mut self.file)?;
        let index = u32::try_from(self.next_index).map_err(|_| invalid("批内索引耗尽"))?;
        let mut d = SnapshotDecoder::new(&bytes[4..], EVENT_LIMIT).map_err(wire_error)?;
        if check != crc32c(&bytes).to_be_bytes()
            || d.u8().map_err(wire_error)? != 1
            || d.u16().map_err(wire_error)? != self.cluster.get()
            || d.u16().map_err(wire_error)? != self.shard.get()
            || d.u64().map_err(wire_error)? != self.seq
            || d.u32().map_err(wire_error)? != index
        {
            return Err(invalid("事件帧校验、身份或顺序无效"));
        }
        self.crc = extend_crc32c(extend_crc32c(self.crc, &bytes), &check);
        self.next_index = self
            .next_index
            .checked_add(1)
            .ok_or_else(|| invalid("事件数溢出"))?;
        if self.next_index == self.count {
            self.finish()?;
        }
        Ok(Some(JournalEvent {
            position: CursorPosition {
                shard_seq: self.seq,
                event_index: index,
            },
            bytes,
        }))
    }
    /// 检查尾部累计 CRC 及物理文件末端。
    fn finish(&mut self) -> io::Result<()> {
        if fixed::<4>(&mut self.file)? != self.crc.to_be_bytes()
            || self.file.read(&mut [0u8; 1])? != 0
        {
            return Err(invalid("事件整批校验失败或存在尾部垃圾"));
        }
        self.finished = true;
        Ok(())
    }
}
