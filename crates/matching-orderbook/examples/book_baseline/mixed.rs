//! 四个绑定独立市场身份的生产簿轮流收单，各命令使用预先构造的载荷。

use super::{book, order};
use matching_domain::{
    AmendOrder, AssetId, AssetReserve, EngineEvent, LimitOrder, LogicalTime, MarketId, OrderId,
    OriginSessionId, Qty, ReservationId, Side, TradeId,
};
use matching_risk::{ReservationState, ReservationStatus};
use std::time::{Duration, Instant};

fn input(market: u32) -> (LimitOrder, ReservationState, AmendOrder) {
    let maker = order(market.into(), Side::Sell, 100, 6);
    let market_id = MarketId::new(market);
    let state = ReservationState {
        reservation_id: ReservationId::new(maker.order_id.get()),
        order_id: maker.order_id,
        user_id: maker.user_id,
        market_id,
        origin_session_id: OriginSessionId::new(1),
        version: 1,
        status: ReservationStatus::Active,
        fee_schedule_version: 1,
        fee_tier_id: 0,
        reserves: vec![AssetReserve {
            asset: AssetId::new(1),
            atoms: 6,
        }],
    };
    let amend = AmendOrder {
        market_id,
        user_id: maker.user_id,
        order_id: maker.order_id,
        new_price: None,
        new_qty: Some(Qty::try_new(4).unwrap()),
        new_quote_budget: None,
        new_visible_qty: None,
        new_stop_price: None,
        new_trigger_reference: None,
        new_trigger_expiry: None,
        new_tif: None,
        new_market_protection: None,
        reservation_adjustment: None,
    };
    (maker, state, amend)
}

/// 每市场先挂单，再同价减量、吃掉两个单位并撤销另外两个单位。
pub(super) fn sample() -> Duration {
    let markets = [1_u32, 2, 3, 4];
    let mut books = markets.map(|market| {
        let mut book = book();
        book.bind_market(MarketId::new(market)).unwrap();
        for level in 1_u16..=8 {
            let id = u64::from(market)
                .checked_mul(1000)
                .unwrap()
                .checked_add(level.into())
                .unwrap();
            book.rest(order(
                id,
                Side::Sell,
                100_i64.checked_add(level.into()).unwrap(),
                1,
            ))
            .unwrap();
        }
        book
    });
    let mut makers = Vec::with_capacity(markets.len());
    let mut amends = Vec::with_capacity(markets.len());
    for market in markets {
        let (maker, state, change) = input(market);
        makers.push((maker, state));
        amends.push(change);
    }
    let takers = markets.map(|m| order(u64::from(m).checked_add(100).unwrap(), Side::Buy, 100, 2));
    let trade_ids = markets.map(|m| [TradeId::new(m.into())]);
    let maker_ids = markets.map(|m| OrderId::new(m.into()));
    let mut placed = Vec::with_capacity(markets.len());
    let mut amended = Vec::with_capacity(markets.len());
    let mut matched = Vec::with_capacity(markets.len());
    let mut canceled = Vec::with_capacity(markets.len());
    let start = Instant::now();
    for (book, (maker, state)) in books.iter_mut().zip(makers) {
        placed.push(
            book.place_limit_gtc_with_reservation(maker, state, &[])
                .unwrap(),
        );
    }
    for (book, change) in books.iter_mut().zip(&amends) {
        amended.push(
            book.amend_regular_with_events(change, LogicalTime::new(1), 1, &[])
                .unwrap(),
        );
    }
    for ((book, taker), ids) in books.iter_mut().zip(takers).zip(&trade_ids) {
        matched.push(book.place_limit_gtc_with_events(taker, ids).unwrap());
    }
    for (book, maker_id) in books.iter_mut().zip(maker_ids) {
        canceled.push(book.cancel(maker_id).unwrap());
    }
    let duration = start.elapsed();
    for (i, book) in books.iter().enumerate() {
        assert!(placed[i].is_empty());
        assert!(
            matches!(amended[i].as_slice(), [EngineEvent::OrderAmended { order_id, priority_retained: true, .. }] if *order_id == maker_ids[i])
        );
        assert!(
            matches!(matched[i].as_slice(), [EngineEvent::Trade(t)] if t.trade_id == trade_ids[i][0] && t.maker_order_id == maker_ids[i] && t.qty.get() == 2)
        );
        assert_eq!(canceled[i].original_order().order_id, maker_ids[i]);
        assert_eq!(canceled[i].remaining(), 2);
        assert_eq!(book.observation_counts(), Some((8, 8)));
        assert!(book.reservation_state(maker_ids[i]).is_none());
        book.validate_snapshot_invariants().unwrap();
    }
    duration
}
