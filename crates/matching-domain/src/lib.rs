//! 领域标识符、整数数值、市场金额换算、订单载荷、执行结果与稳定错误码。
//!
//! 当前提供撮合所需的领域子集与命令载荷编码，不包含完整资金账本或 WAL 恢复。

/// 版本化费率配置及其有界快照。
pub mod fee_schedule;
pub use fee_schedule::{FeeAssetPolicy, FeeRounding, FeeSchedule, FeeScheduleBook, FeeTier};

/// 成交结算及双方费用的确定性载荷。
pub mod settlement;
pub use settlement::{FeeDelta, SettlementDelta};

/// 改单绝对目标、显式补丁与纯候选计算。
pub mod amend_order;
/// 撤单替换的独立新订单、资金过渡及拒绝结果。
pub mod cancel_replace;
/// 正式命令及事件的身份、路由和审计信息。
pub mod command_event;
/// 正式命令的持久化编码。
pub mod command_wal_codec;
/// 事件摘要与发布日志共用的规范编码。
mod event_digest;
/// 编码单条业务事件的完整身份与载荷。
pub use event_digest::encode_event_for_hash;
/// 订单、成交、资金和市场状态等业务事件载荷。
pub mod engine_event;
/// 订单到期的稳定业务原因。
pub mod expire_reason;
/// 订单到期的最小业务结果。
pub mod expired_order;
/// 已验证显示量与总量关系的冰山限价订单输入。
pub mod iceberg_order;
/// 具有业务类型隔离的标识符包装。
pub mod ids;
/// IOC/FOK 的终结结果与当前基础订单组合校验。
pub mod limit_execution;
/// 限价身份、价格和数量载荷，执行策略由订单簿入口选择。
pub mod limit_order;
/// 不依赖系统时钟的逻辑时间值。
pub mod logical_time;
/// 市场静态配置和发布前校验。
pub mod market_config;
/// 市场交易状态及交易时段转换。
pub mod market_lifecycle;
/// 市场整数金额换算的已验证配置与内部错误分类。
pub mod market_math;
/// 市价输入、执行结果与固定参考价的保护边界。
pub mod market_order;
pub mod mass_cancel;
/// 价格、数量和金额的整数值对象及带溢出检查的算术。
pub mod numbers;
/// 附加订单约束标志。
pub mod order_flags;
/// 订单生命周期状态标签。
pub mod order_state;
/// 订单类型标签。
pub mod order_type;
/// 市场价格带配置与确定性边界计算。
pub mod price_band;
/// 市场参考价格及其来源序号。
pub mod price_reference;
/// 市场本地先进先出优先级值对象。
pub mod queue_priority;
/// 稳定编号的拒绝原因。
pub mod reject_reason;
/// 资金预留调整令牌与规范签名载荷。
pub mod reservation_adjustment;
/// 订单终结时释放本地预留的稳定业务原因。
pub mod reservation_release_reason;
/// 独立新预留的规范签名授权载荷。
pub mod reservation_token;
/// 买卖方向。
pub mod side;
/// 快照结构使用的有界基础编码。
pub mod snapshot_wire;
/// 未触发 Stop 的输入载荷和触发后 child 的数量模式。
pub mod stop_order;
/// 未触发 Stop 的市场本地触发优先级值。
pub mod stop_priority;
/// 自成交防护身份、吃单方策略和纯决策。
pub mod stp;
/// 有效期策略参数。
pub mod time_in_force;
/// 实际成交的最小载荷。
pub mod trade_event;
/// 根命令内按真实成交顺序生成成交身份。
pub mod trade_id_cursor;
/// 未触发 Stop 独立于 child TIF 的存活期。
pub mod trigger_expiry;

/// 对外公开的集群、分片、市场、用户、订单、命令、成交和预留身份。
pub use ids::{
    AssetId, ClusterId, CommandId, MarketId, OrderId, OriginSessionId, ReservationId, ShardId,
    TradeId, UserId,
};
/// 市场静态配置及其限制。
pub use market_config::{
    ClosePolicy, ExecutionLimits, ManagedMarket, MarketConfig, MarketConfigError,
    MarketConfigUpdateChecks, MarketConfigUpdateError, OrderLimits,
};
/// 市场生命周期及其状态。
pub use market_lifecycle::{
    CircuitBreakerReason, MarketLifecycle, MarketMathUpdateError, MarketState, MarketStateReason,
    validate_market_math_update,
};

/// 改单载荷、数量模式及纯候选计算。
pub use amend_order::{
    AmendOrder, AmendQuantityMode, AmendedQuantity, MarketProtectionPatch, RegularAmendKind,
    TriggerExpiryPatch, classify_regular_amend, remaining_after_target_total,
    validate_amend_quantity_mode,
};
/// 撤单替换的最小稳定领域协议与纯结构校验。
pub use cancel_replace::{
    CancelReplaceOrder, CancelReplaceRejection, ReplacementOrder, ReplacementOrderKind,
    ReservationTransition, UnadoptedReservation, validate_cancel_replace_old_type,
    validate_replacement_combination,
};
/// 正式命令及事件的身份、路由和审计信息。
pub use command_event::{
    ApplyGlobalControlFenceShard, ApplyUserControlFenceShard, CancelOrder, CloseMarket, Command,
    CommandEnvelope, CommandResultSummary, CommandStatus, CreateMarket, EndSession, EventEnvelope,
    KillScope, MarketKillSwitch, OpenMarket, PlaceLimitOrder, ResumeMarket, ShardKillSwitch,
    StartSession, SuspendMarket, TriggerCircuitBreaker, UpdateFeeSchedule, UpdateMarket,
    UpdateReferencePrice, UserFenceAction,
};
/// 正式命令的版本化持久编码与解码。
pub use command_wal_codec::{CommandCodecError, decode_wal_command, encode_wal_command};
/// 业务事件及订单终结余量的计价模式。
pub use engine_event::{EngineEvent, OrderRemaining};
/// 订单到期的稳定业务原因。
pub use expire_reason::ExpireReason;
/// 到期订单的最小业务结果。
pub use expired_order::ExpiredOrder;
/// 包含总量与严格较小显示上限的冰山限价输入。
pub use iceberg_order::IcebergOrder;
/// 限价立即执行结果、稳定取消原因与基础订单组合校验。
pub use limit_execution::{
    CancelReason, LimitImmediateExecution, validate_basic_order_combination,
};
/// 不携带执行策略的最小限价订单载荷。
pub use limit_order::LimitOrder;
/// 确定性逻辑时间值。
pub use logical_time::{LogicalClock, LogicalTime};
pub use mass_cancel::{
    MassCancelShard, ShardCancelScope, ShardMassCancelResult, matches_shard_cancel_scope,
};
/// 整数价格、数量和金额值对象。
pub use numbers::{Price, Qty, QuoteAmount, QuoteBudget, SignedAmount};
/// 订单附加约束标志。
pub use order_flags::OrderFlags;
/// 订单生命周期状态标签。
pub use order_state::OrderState;
/// 订单类型标签。
pub use order_type::OrderType;
/// 价格带配置与双侧边界。
pub use price_band::PriceBandConfig;
pub use price_reference::{PriceReference, PriceReferenceKind, PriceReferenceState};
/// 市场本地先进先出优先级值。
pub use queue_priority::QueuePriority;
/// 稳定编号的业务拒绝原因。
pub use reject_reason::RejectReason;
/// 按资产排序的目标预留与签名授权令牌。
pub use reservation_adjustment::{AssetReserve, ReservationAdjustmentToken};
/// 订单终结时释放本地预留的稳定原因。
pub use reservation_release_reason::ReservationReleaseReason;
/// 独立新资金预留的签名授权。
pub use reservation_token::ReservationToken;
/// 买卖方向。
pub use side::Side;
/// 未触发 Stop 的领域订单和数量模式。
pub use stop_order::{
    StopLimitOrder, StopMarketOrder, StopMarketQuantity, StopOrder, TriggeredOrderKind,
};
/// 未触发 Stop 的市场本地触发优先级。
pub use stop_priority::StopPriority;
/// 自成交防护的纯身份判断与策略结果。
pub use stp::{StpDecision, StpKey, StpMode, decide_stp};
/// 订单有效期策略。
pub use time_in_force::TimeInForce;
/// 一笔实际成交的载荷。
pub use trade_event::TradeEvent;
/// Stop 触发前的存活期。
pub use trigger_expiry::TriggerExpiry;

/// 市场整数金额换算的已验证配置与构造错误分类。
pub use market_math::{MarketMath, MathConfigError, MathError};

/// 市价输入、报价执行结果与保护参数的常用重导出。
pub use market_order::{
    LimitGtcExecution, MarketByBase, MarketByBaseExecution, MarketByQuote, MarketByQuoteExecution,
    MarketProtection, ProtectionSource,
};

/// 根命令内的确定性成交身份游标。
pub use trade_id_cursor::TradeIdCursor;
