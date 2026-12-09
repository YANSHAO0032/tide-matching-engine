//! 验证临时批次、已登记水位、物理回收及磁盘损坏的重开边界。
use super::*;
use matching_domain::{CommandId, EngineEvent};

/// 为每个故障场景分配独立目录并建立创世日志。
fn open(label: &str) -> (PathBuf, EventJournal) {
    let path = std::env::temp_dir().join(format!("tide-journal-{}-{label}", std::process::id()));
    let journal = EventJournal::open(&path, ClusterId(4), ShardId(6)).unwrap();
    (path, journal)
}

/// 同一命令内的两个事件使用不同的版本字段，便于比对重放。
fn event(seq: u64, index: u32) -> EventEnvelope {
    EventEnvelope {
        cluster_id: ClusterId(4),
        shard_id: ShardId(6),
        shard_seq: seq,
        event_index: index,
        command_id: CommandId(1),
        engine_time: 0,
        market_id: None,
        payload: EngineEvent::FeeScheduleUpdated {
            version: u64::from(index),
        },
    }
}

#[test]
fn collection_needs_complete_batch_and_age_and_resumes_after_durable_floor() {
    let (dir, mut journal) = open("gc");
    journal.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    journal.append(2, &[]).unwrap();
    journal.append(3, &[event(3, 0)]).unwrap();
    let first = CursorPosition {
        shard_seq: 1,
        event_index: 0,
    };
    let last = CursorPosition {
        shard_seq: 1,
        event_index: 1,
    };
    assert_eq!(journal.collect(last, Duration::MAX).unwrap(), 0);
    assert_eq!(journal.collect(first, Duration::ZERO).unwrap(), 0);
    let first_path = journal.path(1);
    let before = fs::read(&first_path).unwrap();
    assert_eq!(journal.collect(last, Duration::ZERO).unwrap(), 1);
    assert!(!first_path.exists());
    assert!(journal.next_after(Some(first)).is_err());
    assert!(journal.next_after(None).is_err());
    assert_eq!(
        journal
            .next_after(Some(last))
            .unwrap()
            .unwrap()
            .position
            .shard_seq,
        3
    );
    drop(journal);
    // 模拟持久回收水位已安装，而进程尚未删除对应文件。
    fs::write(&first_path, before).unwrap();
    let mut reopened = EventJournal::open(&dir, ClusterId(4), ShardId(6)).unwrap();
    assert!(!first_path.exists());
    assert_eq!(reopened.floor(), 1);
    assert!(reopened.append(1, &[event(1, 0)]).is_err());
    reopened.append(1, &[event(1, 0), event(1, 1)]).unwrap();
    let end = CursorPosition {
        shard_seq: 3,
        event_index: 0,
    };
    assert_eq!(reopened.collect(end, Duration::ZERO).unwrap(), 3);
    assert!(reopened.next_after(Some(end)).unwrap().is_none());
    drop(reopened);
    fs::remove_file(dir.join("journal.state")).unwrap();
    assert!(EventJournal::open(&dir, ClusterId(4), ShardId(6)).is_err());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn orphan_before_progress_registration_is_never_visible_and_can_regenerate() {
    let (dir, mut journal) = open("orphan");
    journal.append(1, &[event(1, 0)]).unwrap();
    let stable = fs::read(dir.join("journal.state")).unwrap();
    journal.append(2, &[event(2, 0)]).unwrap();
    let orphan = journal.path(2);
    drop(journal);
    // 模拟批文件重命名后、水位文件重命名前进程退出。
    fs::write(dir.join("journal.state"), stable).unwrap();
    fs::write(dir.join("journal.tmp"), b"partial").unwrap();
    let mut recovered = EventJournal::open(&dir, ClusterId(4), ShardId(6)).unwrap();
    assert_eq!(recovered.through(), 1);
    assert!(!orphan.exists());
    assert!(!dir.join("journal.tmp").exists());
    recovered.append(2, &[event(2, 0)]).unwrap();
    assert_eq!(
        recovered
            .next_after(Some(CursorPosition {
                shard_seq: 1,
                event_index: 0
            }))
            .unwrap()
            .unwrap()
            .position
            .shard_seq,
        2
    );
    drop(recovered);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn missing_middle_torn_tail_and_flipped_crc_block_the_entire_journal() {
    for case in ["missing", "truncated", "corrupt", "wrong-identity"] {
        let (dir, mut journal) = open(case);
        journal.append(1, &[event(1, 0)]).unwrap();
        journal.append(2, &[event(2, 0)]).unwrap();
        let middle = journal.path(1);
        let tail = journal.path(2);
        drop(journal);
        match case {
            "missing" => fs::remove_file(middle).unwrap(),
            "truncated" => fs::write(tail, b"EJB1").unwrap(),
            "corrupt" => {
                let mut bytes = fs::read(&middle).unwrap();
                bytes[40] ^= 1;
                fs::write(middle, bytes).unwrap();
            }
            _ => {
                fs::copy(middle, tail).unwrap();
            }
        }
        assert!(
            EventJournal::open(&dir, ClusterId(4), ShardId(6)).is_err(),
            "{case}"
        );
        fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn frame_limit_applies_per_event_and_footer_covers_complete_stream() {
    let (dir, journal) = open("stream-limit");
    let path = dir.join("stream-probe");
    let events = [event(1, 0), event(1, 1), event(1, 2)];
    let mut encoder = matching_domain::snapshot_wire::SnapshotEncoder::new(4096);
    matching_domain::encode_event_for_hash(&mut encoder, &events[0]).unwrap();
    let limit = encoder.finish().len();
    let write = |limit| {
        wire::write_batch(
            File::create(&path).unwrap(),
            journal.cluster(),
            journal.shard(),
            1,
            &events,
            3,
            limit,
        )
    };
    assert!(write(limit - 1).is_err());
    write(limit).unwrap();
    let mut reader = BatchReader::open(&path, journal.cluster(), journal.shard(), 1).unwrap();
    reader.compare(&events).unwrap();
    drop(reader);
    let mut bytes = fs::read(&path).unwrap();
    assert!(bytes.len() > 3 * limit);
    let end = bytes.len() - 4;
    assert_eq!(
        &bytes[end..],
        matching_persistence::crc32c(&bytes[..end]).to_be_bytes()
    );
    bytes[end] ^= 1;
    fs::write(&path, bytes).unwrap();
    let mut reader = BatchReader::open(&path, journal.cluster(), journal.shard(), 1).unwrap();
    assert!(reader.verify().is_err());
    drop(reader);
    drop(journal);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn retry_cannot_skip_a_corrupted_footer_even_when_valid_bytes_follow_it() {
    let (dir, mut journal) = open("bad-footer");
    journal.append(1, &[event(1, 0)]).unwrap();
    let path = journal.path(1);
    let mut bytes = fs::read(&path).unwrap();
    let end = bytes.len() - 4;
    let good: [u8; 4] = bytes[end..].try_into().unwrap();
    bytes[end] ^= 1;
    bytes.extend_from_slice(&good);
    fs::write(&path, bytes).unwrap();
    for _ in 0..2 {
        assert!(journal.next_after(None).is_err());
        assert!(
            journal
                .next_after(Some(CursorPosition {
                    shard_seq: 1,
                    event_index: 0
                }))
                .is_err()
        );
    }
    drop(journal);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn mixed_batches_keep_the_reference_suffix_after_repeated_collection_and_reopen() {
    // 参考序列只保存事件位置，直接从输入展开。它与文件格式、读取器和回收代码独立。
    let sizes = [0u32, 3, 1, 0, 0, 2, 4, 0, 1, 2];
    let (dir, mut journal) = open("reference-suffix");
    let mut reference = Vec::new();
    for (batch, count) in sizes.iter().enumerate() {
        let seq = u64::try_from(batch).unwrap().checked_add(1).unwrap();
        let mut events = Vec::new();
        for index in 0..*count {
            reference.push(CursorPosition {
                shard_seq: seq,
                event_index: index,
            });
            events.push(event(seq, index));
        }
        journal.append(seq, &events).unwrap();
    }
    for (offset, &acked) in reference.iter().enumerate() {
        // 部分确认保留本命令整个批次，完整确认才可回收到本命令。
        let count = sizes[usize::try_from(acked.shard_seq.checked_sub(1).unwrap()).unwrap()];
        let expected_floor = if acked.event_index.checked_add(1) == Some(count) {
            acked.shard_seq
        } else {
            acked.shard_seq.checked_sub(1).unwrap()
        };
        assert_eq!(
            journal.collect(acked, Duration::ZERO).unwrap(),
            expected_floor
        );
        drop(journal);
        journal = EventJournal::open(&dir, ClusterId(4), ShardId(6)).unwrap();
        let mut cursor = Some(acked);
        for expected in reference.iter().skip(offset.checked_add(1).unwrap()) {
            let delivered = journal.next_after(cursor).unwrap().unwrap();
            assert_eq!(delivered.position, *expected);
            cursor = Some(delivered.position);
        }
        assert!(journal.next_after(cursor).unwrap().is_none());
    }
    drop(journal);
    fs::remove_dir_all(dir).unwrap();
}
