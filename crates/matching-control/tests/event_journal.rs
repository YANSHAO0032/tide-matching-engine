//! 检查提交序号、事件原序、磁盘损坏以及恢复时的分片边界。
use matching_control::{CursorPosition, journal::EventJournal};
use matching_domain::{ClusterId, CommandId, EngineEvent, EventEnvelope, ShardId};
use std::{fs, path::PathBuf};

/// 每个测试使用进程内独立目录。
fn directory(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("tide-journal-{}-{label}", std::process::id()));
    fs::create_dir(&path).unwrap();
    path
}

/// 构造一条可区分命令和批内原序的事件。
fn event(seq: u64, index: u32) -> EventEnvelope {
    EventEnvelope {
        cluster_id: ClusterId(3),
        shard_id: ShardId(5),
        shard_seq: seq,
        event_index: index,
        command_id: CommandId(u128::from(seq)),
        engine_time: 0,
        market_id: None,
        payload: EngineEvent::FeeScheduleUpdated {
            version: u64::from(index),
        },
    }
}

#[test]
fn retains_empty_sequences_and_recovers_exact_event_successors() {
    let dir = directory("successors");
    let mut journal = EventJournal::open(&dir, ClusterId(3), ShardId(5)).unwrap();
    assert!(EventJournal::open(&dir, ClusterId(3), ShardId(5)).is_err());
    assert!(journal.append(2, &[]).is_err());
    journal.append(1, &[]).unwrap();
    assert!(journal.append(2, &[event(2, 1)]).is_err());
    assert!(journal.append(2, &[event(3, 0)]).is_err());
    journal.append(2, &[event(2, 0), event(2, 1)]).unwrap();
    assert!(journal.append(2, &[event(2, 0)]).is_err());
    journal.append(2, &[event(2, 0), event(2, 1)]).unwrap();
    journal.append(3, &[]).unwrap();
    journal.append(4, &[event(4, 0)]).unwrap();
    drop(journal);
    assert!(EventJournal::open(&dir, ClusterId(4), ShardId(5)).is_err());
    let journal = EventJournal::open(&dir, ClusterId(3), ShardId(5)).unwrap();
    assert_eq!(journal.through(), 4);
    let mut cursor = None;
    for (seq, index) in [(2, 0), (2, 1), (4, 0)] {
        let item = journal.next_after(cursor).unwrap().unwrap();
        assert_eq!(
            item.position,
            CursorPosition {
                shard_seq: seq,
                event_index: index
            }
        );
        let mut encoder = matching_domain::snapshot_wire::SnapshotEncoder::new(4096);
        matching_domain::encode_event_for_hash(&mut encoder, &event(seq, index)).unwrap();
        assert_eq!(item.bytes, encoder.finish());
        cursor = Some(item.position);
    }
    assert!(journal.next_after(cursor).unwrap().is_none());
    for (seq, index) in [(1, 0), (2, 2), (5, 0)] {
        assert!(
            journal
                .next_after(Some(CursorPosition {
                    shard_seq: seq,
                    event_index: index
                }))
                .is_err()
        );
    }
    drop(journal);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn replays_large_batch_from_lagging_checkpoints_in_canonical_order() {
    let dir = directory("large-replay");
    let events: Vec<_> = (0..4096).map(|index| event(1, index)).collect();
    let mut journal = EventJournal::open(&dir, ClusterId(3), ShardId(5)).unwrap();
    journal.append(1, &events).unwrap();
    drop(journal);
    let journal = EventJournal::open(&dir, ClusterId(3), ShardId(5)).unwrap();
    for start in [2048, 1, 0] {
        let mut cursor = u32::try_from(start)
            .unwrap()
            .checked_sub(1)
            .map(|index| CursorPosition {
                shard_seq: 1,
                event_index: index,
            });
        for expected in &events[start..] {
            let next = journal.next_after(cursor).unwrap().unwrap();
            let mut encoder = matching_domain::snapshot_wire::SnapshotEncoder::new(4096);
            matching_domain::encode_event_for_hash(&mut encoder, expected).unwrap();
            assert_eq!(next.position.event_index, expected.event_index);
            assert_eq!(next.bytes, encoder.finish());
            cursor = Some(next.position);
        }
        assert!(journal.next_after(cursor).unwrap().is_none());
    }
    drop(journal);
    fs::remove_dir_all(dir).unwrap();
}
