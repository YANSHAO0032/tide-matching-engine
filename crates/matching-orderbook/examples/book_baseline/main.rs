//! 用固定的独立订单簿样本计量生产命令，逐样本输出耗时纳秒和命令数。

mod mixed;

use matching_domain::{
    EngineEvent, IcebergOrder, LimitOrder, MarketMath, OrderId, Price, Qty, RejectReason, Side,
    StpKey, StpMode, TradeId, UserId,
};
use matching_orderbook::{ProductionOrderBook, QueuePriorityPolicy};
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

fn book() -> ProductionOrderBook {
    ProductionOrderBook::new(QueuePriorityPolicy::try_new(1024).unwrap())
}

fn order(id: u64, side: Side, price: i64, quantity: u64) -> LimitOrder {
    LimitOrder {
        order_id: OrderId::new(id.into()),
        user_id: UserId::new(id),
        stp_key: StpKey::new(0),
        stp_mode: StpMode::None,
        side,
        price: Price::try_new(price).unwrap(),
        qty: Qty::try_new(quantity).unwrap(),
    }
}

/// 取得返回值后立即停止计时，校验与事件释放留给调用者。
fn timed<T>(operation: impl FnOnce() -> T) -> (Duration, T) {
    let start = Instant::now();
    let result = operation();
    (start.elapsed(), result)
}

fn empty_insert() -> Duration {
    let mut book = book();
    let maker = order(1, Side::Sell, 100, 2);
    let (duration, result) = timed(|| book.place_limit_gtc_with_events(maker, &[]));
    assert!(result.unwrap().is_empty());
    assert_eq!(book.order(OrderId::new(1)).unwrap().remaining(), 2);
    book.validate_snapshot_invariants().unwrap();
    duration
}

/// 将独立撤单置于同一计时窗口，避免较快机器上的单次读数落在同一时钟刻度。
fn cancel() -> Duration {
    let mut books: [_; 32] = std::array::from_fn(|_| {
        let mut book = book();
        for id in 1..=8 {
            book.rest(order(id, Side::Sell, 100, 1)).unwrap();
        }
        book
    });
    let mut canceled = Vec::with_capacity(books.len());
    let start = Instant::now();
    for book in &mut books {
        canceled.push(book.cancel(OrderId::new(4)).unwrap());
    }
    let duration = start.elapsed();
    for (book, removed) in books.iter().zip(canceled) {
        assert_eq!(removed.original_order().order_id, OrderId::new(4));
        assert_eq!(removed.remaining(), 1);
        assert_eq!(
            book.visible_orders(Side::Sell)
                .iter()
                .map(|node| node.original_order().order_id.get())
                .collect::<Vec<_>>(),
            [1, 2, 3, 5, 6, 7, 8]
        );
        book.validate_snapshot_invariants().unwrap();
    }
    duration
}
/// 每个 maker 挂在一档或同一档；逐笔核对价格、身份、数量和原序。
fn fill(count: u16, same_price: bool, maker_qty: u64, fill_qty: u64) -> Duration {
    let mut book = book();
    let mut makers = Vec::new();
    let mut ids = Vec::new();
    for index in 1..=count {
        let price = if same_price {
            100
        } else {
            99_i64.checked_add(index.into()).unwrap()
        };
        let maker = order(index.into(), Side::Sell, price, maker_qty);
        makers.push((maker.order_id, maker.price));
        ids.push(TradeId::new(index.into()));
        book.rest(maker).unwrap();
    }
    let incoming = order(
        200,
        Side::Buy,
        200,
        u64::from(count).checked_mul(fill_qty).unwrap(),
    );
    let (duration, result) = timed(|| book.place_limit_gtc_with_events(incoming, &ids));
    let events = result.unwrap();
    assert_eq!(events.len(), makers.len());
    for ((event, (id, price)), trade_id) in events.iter().zip(makers).zip(ids) {
        let EngineEvent::Trade(trade) = event else {
            panic!("应收到成交事件")
        };
        assert_eq!(
            (trade.maker_order_id, trade.price, trade.trade_id),
            (id, price, trade_id)
        );
        assert_eq!(
            (trade.taker_order_id, trade.qty.get()),
            (OrderId::new(200), fill_qty)
        );
        if maker_qty == fill_qty {
            assert!(book.order(id).is_none());
        } else {
            assert_eq!(
                book.order(id).unwrap().remaining(),
                maker_qty.checked_sub(fill_qty).unwrap()
            );
        }
    }
    assert!(book.order(OrderId::new(200)).is_none());
    book.validate_snapshot_invariants().unwrap();
    duration
}

fn ioc() -> Duration {
    let mut book = book();
    let math = MarketMath::try_new(0, 0, 0, 1, 1).unwrap();
    book.rest(order(1, Side::Sell, 100, 2)).unwrap();
    let incoming = order(2, Side::Buy, 100, 3);
    let ids = [TradeId::new(1)];
    let (duration, result) = timed(|| book.place_limit_ioc(incoming, &math, &ids));
    let result = result.unwrap();
    assert_eq!(result.canceled_remaining().unwrap().get(), 1);
    assert!(
        matches!(result.events(), [EngineEvent::Trade(t), EngineEvent::OrderCanceled { order_id, reason: matching_domain::CancelReason::IocRemainder, .. }]
        if t.qty.get() == 2 && t.maker_order_id == OrderId::new(1) && *order_id == OrderId::new(2))
    );
    assert_eq!(book.observation_counts(), Some((0, 0)));
    book.validate_snapshot_invariants().unwrap();
    duration
}

fn fok_scan() -> Duration {
    let mut book = book();
    let math = MarketMath::try_new(0, 0, 0, 1, 1).unwrap();
    for index in 1_u16..=100 {
        book.rest(order(
            index.into(),
            Side::Sell,
            99_i64.checked_add(index.into()).unwrap(),
            1,
        ))
        .unwrap();
    }
    let initial = book.clone();
    let incoming = order(200, Side::Buy, 200, 101);
    let (duration, result) = timed(|| book.place_limit_fok(incoming, &math, &[]));
    assert_eq!(result, Err(RejectReason::FokInsufficientLiquidity));
    assert_eq!(book, initial);
    duration
}

fn iceberg() -> Duration {
    let mut book = book();
    let math = MarketMath::try_new(0, 0, 0, 1, 1).unwrap();
    let maker =
        IcebergOrder::try_new(order(1, Side::Sell, 100, 6), Qty::try_new(2).unwrap()).unwrap();
    book.place_iceberg_post_only(maker, &math).unwrap();
    book.rest(order(2, Side::Sell, 100, 1)).unwrap();
    let incoming = order(3, Side::Buy, 100, 3);
    let ids = [TradeId::new(1), TradeId::new(2)];
    let (duration, result) = timed(|| book.place_limit_gtc_with_events(incoming, &ids));
    assert!(matches!(result.unwrap().as_slice(), [
        EngineEvent::Trade(first),
        EngineEvent::OrderPartiallyFilled { order_id, remaining },
        EngineEvent::IcebergRefreshed { order_id: refreshed, visible },
        EngineEvent::Trade(second)
    ] if first.maker_order_id == OrderId::new(1) && first.qty.get() == 2
        && *order_id == OrderId::new(1) && remaining.get() == 4 && *refreshed == *order_id
        && visible.get() == 2 && second.maker_order_id == OrderId::new(2) && second.qty.get() == 1));
    let maker = book.order(OrderId::new(1)).unwrap();
    assert_eq!(
        (maker.visible_remaining(), maker.hidden_remaining()),
        (2, 2)
    );
    assert_eq!(book.observation_counts(), Some((1, 1)));
    book.validate_snapshot_invariants().unwrap();
    duration
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let scenario = args.next().ok_or("缺少场景名")?;
    let samples: NonZeroUsize = args.next().ok_or("缺少样本数")?.parse()?;
    if args.next().is_some() {
        return Err("多余的命令行参数".into());
    }
    let mut output = io::BufWriter::new(io::stdout().lock());
    for _ in 0..samples.get() {
        let (elapsed, units) = match scenario.as_str() {
            "empty-insert" => (empty_insert(), 1),
            "cancel" => (cancel(), 32),
            "fifo" => (fill(8, true, 1, 1), 1),
            "full-match" => (fill(1, true, 2, 2), 1),
            "partial-match" => (fill(1, true, 3, 2), 1),
            "sweep-10" => (fill(10, false, 1, 1), 1),
            "sweep-100" => (fill(100, false, 1, 1), 1),
            "ioc" => (ioc(), 1),
            "fok-scan" => (fok_scan(), 1),
            "iceberg" => (iceberg(), 1),
            "mixed-markets" => (mixed::sample(), 16),
            _ => return Err("未知的订单簿场景".into()),
        };
        writeln!(output, "{},{}", elapsed.as_nanos(), units)?;
    }
    output.flush()?;
    Ok(())
}
