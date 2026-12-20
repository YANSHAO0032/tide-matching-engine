//! 有界环形队列往返与内存分片查询突发的基准入口。

use crossbeam_queue::ArrayQueue;
use matching_domain::{ClusterId, MarketId, OrderId, ShardId};
use matching_orderbook::{ProductionOrderBook, QueuePriorityPolicy};
use matching_runtime::{MarketRoute, RouteState, RouteTable, Shard, ShardConfig, ShardError};
use std::time::{Duration, Instant};

/// 计入一次填满、一次满队列拒绝和一次完整排空；每个往返是一项。
fn ring(samples: usize) {
    const CAPACITY: usize = 256;
    let queue = ArrayQueue::new(CAPACITY);
    let mut drained = [0; CAPACITY];
    for _ in 0..samples {
        let start = Instant::now();
        for id in 0..CAPACITY {
            queue.push(id).expect("队列尚有容量");
        }
        let overflow = queue.push(CAPACITY);
        for slot in &mut drained {
            *slot = queue.pop().expect("已接收的元素");
        }
        let ns = start.elapsed().as_nanos();
        assert_eq!(overflow, Err(CAPACITY));
        assert!(queue.is_empty() && drained.iter().copied().eq(0..CAPACITY));
        println!("{ns},{CAPACITY}");
    }
}

/// 每批提交 64 次空簿查询，容量 8；繁忙时让出 CPU，接收全部回复后结算。
fn pressure(samples: usize) {
    const BURST: usize = 64;
    const LIMIT: Duration = Duration::from_secs(10);
    let market = MarketId(1);
    let id = ShardId(1);
    let route = MarketRoute {
        market_id: market,
        shard_id: id,
        route_epoch: 1,
        state: RouteState::Active,
    };
    let mut shard = Shard::start_with_config(
        id,
        ClusterId(1),
        RouteTable::new([route]).unwrap(),
        vec![(
            market,
            ProductionOrderBook::new(QueuePriorityPolicy::try_new(1024).unwrap()),
        )],
        ShardConfig {
            capacity: 8,
            max_query_inflight: 7,
            max_control_inflight: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut replies = Vec::with_capacity(BURST);
    let mut outcomes = Vec::with_capacity(BURST);
    let mut busy = 0_u64;
    for _ in 0..samples {
        let start = Instant::now();
        while replies.len() < BURST {
            match shard.order(market, OrderId(1)) {
                Ok(rx) => replies.push(rx),
                Err(ShardError::Busy) if start.elapsed() < LIMIT => {
                    busy = busy.checked_add(1).expect("繁忙次数溢出");
                    std::thread::yield_now();
                }
                Err(error) => panic!("分片准入失败 {error:?}"),
            }
        }
        for rx in replies.drain(..) {
            outcomes.push(rx.recv_timeout(LIMIT).expect("查询回复超时"));
        }
        let ns = start.elapsed().as_nanos();
        assert!(outcomes.drain(..).all(|reply| matches!(reply, Ok(None))));
        println!("{ns},{BURST}");
    }
    eprintln!("busy={busy}");
    shard.shutdown(LIMIT).expect("排空分片");
}

fn main() {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 3, "需要场景名和正整数样本数");
    let n: usize = args[2].parse().expect("样本数必须为正整数");
    assert!(n > 0);
    match args[1].as_str() {
        "ring-queue" => ring(n),
        "queue-pressure" => pressure(n),
        name => panic!("未知队列场景 {name}"),
    }
}
