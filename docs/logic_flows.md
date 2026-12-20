# 匹配引擎关键逻辑流程图

本文件收录工程质量门、订单簿、分片正式命令和差分验证的关键流程。图中涉及调用方提供 TradeId 切片及容量预检的描述针对既有切片入口。命令游标入口在候选状态按实际成交顺序生成身份。

WAL 记录校验、segment 扫描、本地同步以及主备部分确认和补传的流程见 [WAL 说明](wal.md)。

故障接管时，从备机持久前缀、替换备机核验、影子摘要比对到续发和重新接单的顺序见[主备切换故障演练](ha_drills.md#故障窗口和判定)。

固定负载的预热、正式采样、报告写入及吞吐回退判定见[性能基线采集流程](benchmark.md#复测)。

## 正式命令执行与分片关闭

网关准入在有界队列之前执行。启用跨分片控制的分片会再次检查排队的下单。市场路由、业务控制和撤单分别在下列顺序点生效。控制端建立栅栏、派发和收齐回执的过程见[跨分片撤单与开关](cross_shard_control.md)。

```mermaid
flowchart TD
    A0{是否已观测到复制受阻} -- 是 --> A1[返回 5004 保持业务序号]
    A0 -- 否 --> A2{需要主写权的入口已通过核验}
    A2 -- 否 --> A3[返回 5005 保持业务序号]
    A2 -- 通过或无需核验 --> A[变更进入有界队列]
    A --> B[唯一工作线程按顺序处理]
    B --> B1{复制分片出队后再次核验主写权}
    B1 -- 失权 --> A3
    B1 -- 通过或无需核验 --> C{正式命令类型}
    C -- 限价下单 --> D[复核队列中的全局与用户纪元 检查市场路由]
    C -- 独立分片用户栅栏 --> E[检查预期主节点纪元]
    C -- 单笔或市场范围撤单 --> F[检查市场路由与登记表]
    C -- 协调者子命令 --> U[核对主节点纪元 父子身份和范围]
    U --> V{该范围是否已有相同回执}
    V -- 是 --> H
    V -- 首次有效执行 --> W[在候选状态推进纪元并按策略撤单]
    W --> X[在同一候选中保存栅栏 撤单和首次回执]
    X --> P
    D --> G{命令身份与会话别名检查}
    E --> G
    F --> G
    G -- 命中 --> H[返回原摘要 不重发事件]
    G -- 冲突 --> I[返回协议错误]
    G -- 首次执行 --> J{命令类型}
    J -- 限价下单 --> K0[检查信封用户与载荷用户一致]
    K0 --> K[检查容量并预分配客户端身份候选]
    K --> L[分配序号并在候选状态验签 撮合和生成事件]
    J -- 单笔或市场范围撤单 --> M0[检查撤单范围和用户载荷]
    M0 --> M[分配序号并在候选状态规划撤单]
    J -- 用户栅栏 --> N0[检查用户身份 路由字段和栅栏动作]
    N0 --> N[规划用户下限并分配序号]
    L --> O[在候选状态中确定业务结果和事件顺序]
    M --> O
    N --> N1[在候选状态更新用户下限并封装事件]
    N1 --> P
    O --> P[在候选状态记录有界命令摘要及会话别名]
    P --> P1{当前持久策略}
    P1 -- 进程内 --> P2[安装候选并交付结果]
    P1 -- 本地持久 --> P3[同步本地 WAL 与清单]
    P3 --> P2
    P1 -- 主备持久 --> P4[按备机连续确认范围提交并登记摘要]
    P4 --> P5[只安装并交付确认范围内的结果]
    Q[只读查询] --> R[读取已应用状态]
    Q1[排空屏障] --> R1[等待前序变更完成并返回水位]
    S[关闭准入并排空队列] --> T[终止屏障确认后等待线程退出]
```

查询、屏障和前置拒绝均不占用分片序号。业务执行中的拒绝保留已分配的序号。主备批次即使只确认了一部分，也会按已提交的顺序交还结果。排在未确认变更之后的幂等回复和排空屏障须等待该变更完成。见[单写者分片运行时](runtime.md)。

## 工程基础与本地质量门

```text
Cargo workspace members + fixed Rust toolchain
                    |
                    v
         cargo fmt --check
                    |
                    v
 cargo clippy --workspace --all-targets -- -D warnings
                    |
                    v
          cargo test --workspace
                    |
          +---------+---------+
          |                   |
          v                   v
       pass: evidence      fail: retain error,
       for review          do not claim acceptance
```

工程基础固定 workspace、工具链和 lint 继承；质量门只提供自动化证据，不能替代对确定性、checked arithmetic 和业务不变量的审查。

## 领域值构造与错误边界

```text
external integer input
        |
        v
positive constructor (Price / Qty / QuoteBudget)
        |
   +----+-----------------+
   |                      |
   v                      v
valid canonical value   RejectReason
private representation  (invalid canonical value)
        |
        v
typed order and trade payloads
```

领域模型使用整数原始值表示价格、数量和金额，原始值不是 tick/lot 个数。`Price`、`Qty`、`QuoteBudget` 构造时检查严格正值；`QuoteAmount` 允许零，`SignedAmount` 允许负数。市场 tick/lot 对齐与金额可表示性由数值校验层负责，不能由值对象构造成功推断。

## 数值配置与精确本金

```text
price / quantity / quote scales + tick + lot
  -> reject non-positive tick or lot
  -> signed scale difference; cancel common decimal powers
  -> checked reduced scale factor
  -> exact positive minimum tick-lot notional K
  -> publish immutable MarketMath only if all checks pass

trade_notional(price, qty)
  -> price tick alignment -> quantity lot alignment
  -> checked tick-count * lot-count * K
  -> exact quote amount, or explicit error; never round principal

max_qty_for_quote(remaining quote, price)
  -> price tick alignment
  -> affordable whole lots, capped by representable quantity
  -> zero lots: None; otherwise positive aligned Qty
```

具体换算、表示上限及取整关系见[数值计算公式](numerical_formulas.md)。配置失败不发布半初始化对象；撮合入口将可拒绝的数学错误映射为稳定原因，配置/状态不变量损坏按 fail-closed 处理。

## 参考订单簿的撮合基线

```text
incoming Limit GTC
        |
        v
choose opposite-side maker from Vec + stable sort
        |
        +-- no crossing or incoming exhausted --> stop; do not rest incoming
        |
        v
plan one fill (maker ID, maker price, min remaining qty)
        |
        v
checked deductions for maker and incoming
        |
        +-- maker exhausted --> remove from Vec
        |
        v
emit caller-supplied TradeId as TradeEvent
        |
        v
repeat until stop
```

参考簿保留 `Vec + sort`，提供独立行为基线。此处底层限价撮合不会将 incoming 余量自动挂单；差分测试的 Reference GTC 适配器补上剩余量 rest，再与生产完整 GTC 入口比较。市价与 IOC/FOK 使用各自独立的预检和提交入口。

## 订单簿存储、FIFO 与优先级

```text
owner read-only checks: identity / priority / level aggregate / Arena capacity
    |
    v
prevalidated resting node
    |
    v
OrderArena::insert
    |
    +-- free-list nonempty --> reuse its LIFO tail slot
    |
    +-- otherwise ----------> append a new stable slot
    |
    v
PriceLevel::push_back
    |
    +-- empty level --> head = tail = new slot
    |
    +-- nonempty ----> old tail.next <-> new.prev; tail = new slot
    |
    v
count / total_visible_qty updated with checked arithmetic
    |
    v
QueuePriority advances on successful rest or iceberg refresh
```

同价 FIFO 的权威顺序是 `PriceLevel` 从 head 到 tail 的 intrusive 链，不是 OrderId、Arena 槽位号或 HashMap 遍历顺序。图中 priority 推进属于生产簿 owner 的成功挂单或补量重新排队提交；Arena/PriceLevel 本身不分配 priority。删除时先解除链表引用，释放槽位并在同一独占 mutation 内清理 active ID 映射；映射清理完成前不能复用槽位或对外暴露中间状态。

## 按身份取消与槽位释放

```text
Cancel(OrderId)
  -> HashMap single-key lookup
       absent -> OrderNotFound; state unchanged
       present -> validate Arena identity and owning price level
  -> head: pop_front; middle / tail: unlink
       validate local links and aggregate before writes
       detach node, update level, release Arena slot
  -> remove empty price level if needed
  -> remove OrderId mapping before completing exclusive mutation
  -> return detached node; priority unchanged
```

ID 查找平均 O(1)，已知节点的局部链表删除为 O(1)；定位或删除 BTreeMap 价档仍有 O(log P) 成本，因此不能将整个 Cancel 描述为严格 O(1)。内部索引/链接损坏属于 fail-closed，不伪装成 `OrderNotFound`。

## 生产订单簿的完整 Limit GTC

以下图示既有切片入口；命令游标入口在候选状态按真实成交顺序取号，不要求预置身份数组。

```text
LimitOrder + caller-supplied TradeIds
                 |
                 v
1. reject duplicate active OrderId
                 |
                 v
2. read-only FillPlan
   Buy: asks low -> high; Sell: bids high -> low; FIFO per level
                 |
                 v
3. assert enough TradeIds before the first mutation
                 |
       +---------+---------+
       |                   |
       v                   v
  exact fill          positive residual
       |                   |
       |           4. common rest preflight
       |              duplicate/priority/aggregate/Arena
       |                   |
       +---------+---------+
                 |
                 v
5. commit continuous maker fills in planned order
   partial maker: reduce node + level aggregate
   full maker: pop FIFO head, remove ID index, clear empty level
                 |
       +---------+---------+
       |                   |
       v                   v
  no residual       residual remains
       |                   |
       |           assert book is strictly uncrossed
       |           commit rest at own level tail
       |           write ID index, then advance priority
       +---------+---------+
                 |
                 v
return TradeEvents in actual matching order
```

生产订单簿使用 BTreeMap 决定双侧价格优先，使用 `PriceLevel` 决定同价 FIFO，HashMap 只做单个 OrderId 定位。此 GTC 入口和基础 rest 不接受 MarketMath，调用方须先完成市场数值校验。入口内所有可预期的 `RejectReason` 在第一笔成交前结束；预检与提交发生分歧属于内部不变量损坏，按 fail-closed 处理。

## 市价订单的预检、保护与提交

以下图示既有切片入口；命令游标入口在候选状态按真实成交顺序取号。

```text
MarketByBase / MarketByQuote + caller-supplied TradeIds
                         |
                         v
1. reject duplicate active OrderId before reading liquidity
                         |
                         v
2. protected entry only: read caller-frozen command-start context,
   validate user protection, derive effective boundary and source
                         |
                         v
3. read-only maker plan in price priority and FIFO order
   Buy: asks low -> high; Sell: bids high -> low
   before each fill: protected boundary check
       out of bound -> stop before that maker; record terminal trigger
                         |
       +-----------------+-------------------+
       |                                     |
       v                                     v
  MarketByBase                         MarketByQuote
  consume positive qty                 checked max_qty_for_quote
                                       -> floor to whole lot
                                       -> dust stops the command
       |                                     |
       +-----------------+-------------------+
                         |
                         v
4. check every planned fill's exact notional and deductions;
   full quantity / zero budget / no maker also stop normally
                         |
                         v
5. verify TradeId supply; Quote additionally checks budget conservation
   before the first maker mutation
                         |
                         v
6. commit only the plan in price/FIFO order
   partial maker: reduce remaining and aggregate
   full maker: remove head, ID index and empty level
                         |
                         v
emit Trades in plan order, then optional protection trigger
                         |
                         v
end remaining market quantity or quote budget; never rest taker
incoming gets no QueuePriority; maker refresh can allocate
```

普通市价入口依据已配置价格带和用户保护确定命令开始时的边界；显式保护入口使用调用方提供的命令开始 context，并按市场价格带取更严格边界。既有切片入口预检 TradeId 数量；游标入口在候选状态只对实际成交取号，溢出时不安装候选状态。每个候选先检查保护边界，再执行 Quote 预算反推；边界内但不足一个合法 lot 是正常 dust 终止，不产生零数量 Trade 或保护触发。保护触发只表示首个越界 maker 终结命令，不消耗 TradeId，也不把未用预算当作成交。当前结果不代表完整资金释放或生命周期 envelope 已实现。

## 限价立即执行与只挂单

IOC 和 FOK 共享业务规则，但 Reference 的 Vec 扫描与 Production 的价格索引/FIFO 扫描分别实现。数量、价格和本金全部在只读阶段校验；拒绝不能消耗优先级或改变 maker。

```text
Limit IOC / FOK
  -> 检查重复身份
  -> 校验输入 tick / lot 与精确本金
  -> 只读按价格/FIFO 扫描限价内 maker
       预检每笔与累计本金、扣减、最终余量
  -> FOK 仍有余量？ -- 是 --> 拒绝，零成交、原簿不变
       |
       否（或 IOC）
       v
     检查 TradeId 足量
  -> 按计划提交 maker 成交与移除
  -> 若 IOC 仍有正余量，追加唯一余量取消事件；否则无取消事件
  -> 返回原序事件；incoming 永不 rest；maker 补量会取得新 priority
```

```text
Limit GTC + PostOnly
  -> 检查重复身份
  -> 最优对手价格可成交（含等价）？
       | 是                     | 否
       v                        v
     拒绝，原簿不变            预检 rest 与 priority
                                |
                                v
                              挂到本方价格档尾部
                              此时才分配 priority
```

只挂单入口沿用基础限价载荷，调用方须先完成市场 tick/lot 校验；拒绝交叉后才检查 priority、档位聚合与容量。成功挂单后允许被后续订单作为 maker 成交。IOC/FOK 的输入及逐笔本金全部预检；既有切片入口的 TradeId 不足在 mutation 前 panic，游标入口使用候选状态并显式报告编号溢出。完整入口和取消载荷说明见 [限价订单执行约束](limit_execution.md)。

## 冰山可见片成交与补量

```text
Iceberg input: positive total and peak, peak < total
                         |
                         v
duplicate / total and peak math / optional PostOnly crossing checks
                         |
                         v
independent read-only virtual execution plan
  |
  +--> choose best price, then current FIFO head
  +--> apply price protection before budget / lot calculation
  +--> fill only visible quantity; deduct total by the same amount
  +--> visible exhausted and hidden remains?
  |       yes: check fresh priority and visible aggregate
  |            replenish min(peak, hidden), move same-price tail
  |            retain refresh even when incoming just completed
  +--> repeat selection; FOK includes executable refreshed slices
  |
  +--> input remainder rests? check capacity, aggregate and priority
  +--> verify required TradeIds and all numeric constraints
                         |
             reject <----+----> commit validated plan
          live state unchanged          |
                                       v
                Trade -> iceberg maker total remaining / filled
                      -> optional IcebergRefreshed
                                       |
                                       v
                 publish visible depth; retain hidden privately
```

新冰山输入以总量作为限价 taker；余量才分片挂簿。补量只转移 visible/hidden，不改变 total；部分成交事件必须报告 total。Cancel 移除全部余量，公开深度只扣除可见量。预检覆盖整条命令中的每次补量，不能只检查第一片或首次 priority。详细接口与事件边界见 [冰山订单](iceberg.md)。

## Reference / Production 差分验证

```text
fixed seed + explicit ChaCha + bounded command domain
                         |
                         v
          generate reproducible bounded command sequence
                         |
                         v
       check command domain (whole tape or each streamed command)
                         |
                         v
fresh ReferenceBook + fresh ProductionBook + TradeIdSource
                         |
                         v
for each command, in original tape order
  |
  +--> observe both books; require equal semantic projection
  |
  +--> snapshot Production failure-sensitive state
  |
  +--> Reference: GTC adapter fills -> residual rest;
  |              other policies use independent execution entry points
  |
  +--> Production: dispatch the same GTC / Cancel / Market /
  |               IOC / FOK / PostOnly / Iceberg operation
  |
  +--> compare outcome and Trade / cancel / protection / iceberg events in order
  |
  +--> on controlled rejection, require complete state unchanged
  |
  +--> validate Production internals and compare open orders (visible/hidden/total/peak), depth and FIFO
  |
  +--> assert current regular-book invariants and next priority
  |
  +--> stream or retain the already-validated StepRecord
                         |
                         v
100k path: stream records only; no final-state-only shortcut
```

Reference 的 `Vec + sort` 模型与 Production 的 BTreeMap/HashMap/Arena/PriceLevel 路径保持独立，避免用生产实现生成期望结果。固定 seed、生成器版本和命令索引用于重建失败输入；长 tape 逐条校验与比较，不要求保留所有历史快照。图中概括多个测试套件：基础 GTC/Cancel、Market 数量/预算/保护，以及包含冰山、GTC/Cancel/IOC/FOK/PostOnly 和受保护市价单的混合命令；不声称单条 tape 同时包含所有类型。重复 tape 比较逐命令原序结果和状态，不只比较终态。命令游标按 cluster、shard、shard_seq 和 trade_index 编码；本地持久入口可以通过可信快照及已提交 WAL 恢复序号和状态摘要，具体恢复边界见[快照说明](snapshot.md)。认证复制接任及其验证范围见[控制存储说明](control_store.md)。

## 未触发止损订单与触发前到期

未触发止损订单进入独立 StopBook。先检查常规簿与 StopBook 的 OrderId，随后验证触发前生命周期：GTC 不登记，DAY 必须属于当前交易时段，GTD 必须晚于当前 LogicalTime。全部检查成功后才分配 StopPriority、在同价位尾部登记订单和到期引用。GTD 到时或 DAY 时段结束会同步删除订单与引用。买方读取为低触发价到高触发价，卖方为高触发价到低触发价；同价位保持 StopPriority 先进先出。

未触发订单只持有 StopPriority，不预占常规 QueuePriority。每种可触发的参考来源保存最近价格与严格递增的来源序号；首次更新只建立基线。价格上升时只收集跨越区间内的买方止损，价格下降时只收集跨越区间内的卖方止损。静态开市参考不能驱动止损，重复或倒退的来源序号被拒绝且不改变容器。

```mermaid
flowchart TD
    A[接受价格参考更新] --> B{来源有效且序号递增}
    B -- 否 --> C[拒绝且保持止损容器不变]
    B -- 是 --> D[保存新参考价格]
    D --> E{价格跨越止损价}
    E -- 否 --> F[结束]
    E -- 是 --> G[按方向和 StopPriority 收集订单]
    G --> H[从止损容器和到期索引移除]
    H --> I[写入 StopTriggered 并进入内部先进先出队列]
    I --> J[执行本地 Trigger-R1]
    J -- 拒绝 --> K[写入 TriggeredOrderRejected]
    K --> P{预留入口}
    P -- 带登记表 --> Q[终结归属迁入 PendingR2]
    P -- 旧入口 --> R[保留历史 ReservationReleased 事件]
    J -- 通过 --> L[按 child 规则撮合]
    L --> M{产生成交}
    M -- 是 --> N[更新最近成交价并收集新的止损]
    N --> I
    M -- 否 --> O[处理下一内部 child]
```

Trigger-R1 是同步、本地且可重放的预检边界。它在进入普通撮合入口前检查 child 有效期、预留、冻结费率和保护条件；失败不会产生 Trade 或新的 CommandRejected。带登记表入口只迁移终结订单的预留归属，不伪造资金释放；旧入口保留历史释放事件。当前订单簿以调用方提供的本地验证器承载预留、费率和保护状态，不访问网络或时钟。child 只有确实将正余量挂入常规簿时才取得 QueuePriority。

触发收集仅处理相同参考来源的档位。`trigger_stops` 显式接收逻辑时间与当前 session，合法 DAY/GTD 限价 child 的余量使用普通定时挂单路径；成功挂单才接续移出的 shadow reservation 与已接受的绝对总目标。root 参考价更新开始时，以更新后新价格一次冻结用户保护上下文，所有 child 及后代共用；成交持续更新 LastTrade 和触发检测，但不重算本 root 的保护参考。价格带配置来源与更新来源相同时使用新价格，否则使用配置来源原有的价格；PreOpen 同源更新先重校验普通挂单，再处理触发。

## 挂单修改的只读计划与原子提交

```mermaid
flowchart TD
    A[接收绝对目标与显式逻辑时间] --> B[从自身容器读取不可变候选]
    B --> C[核对身份 数量模式 严格正余量 时效与字段组合]
    C --> D[使用固定市场规则核对步长与 checked 本金]
    D --> E[根据调用者候选资金需求检查覆盖或真实验签]
    E --> F[在可丢弃副本中计算目标预留与新版本]
    F --> G[独立预检成交 补量 目标档 到期引用与优先级]
    G --> H{全部预检通过}
    H -- 否 --> I[丢弃计划 保持全部业务状态]
    H -- 是 --> J[提交自身容器与到期索引]
    J --> K{目标仍活动}
    K -- 是 --> L[安装预检后的预留状态]
    K -- 否 --> M[保持终结清理结果]
    L --> N[返回改单事件及原序成交与生命周期事件]
    M --> N
```

两模型分别构造与提交计划，资金检查不访问网络。完整上下文入口先验证实际 tick/lot 与本金，再准备预留副本；所有后续业务失败都不能修改原单或 reservation version。既有切片入口在写屏障之前检查 TradeId 容量；游标入口在候选计划中分配成交身份，溢出不提交候选。低层改单入口以调用方已完成数值和资金校验为前提，不能代替图中的完整入口。

## 挂单修改的优先级选择

```mermaid
flowchart TD
    A[候选订单校验通过] --> B{当前容器}
    B -- 普通限价 --> C{价格改变}
    C -- 是 --> D[按候选全部余量重新撮合]
    C -- 否 --> E{数量增加}
    E -- 否 --> F[原位保留先进先出与优先级]
    E -- 是 --> G[新优先级挂入同价尾部]
    B -- 冰山 --> H{价格改变}
    H -- 是 --> D
    H -- 否 --> I{总量或峰值增加}
    I -- 是 --> G
    I -- 否 --> J[裁剪旧可见片 保留原位置与优先级]
    D --> K{存在正余量}
    K -- 是 --> L[分配新优先级并挂单]
    K -- 否 --> M[终结 不分配目标挂单优先级]
    B -- 未触发止损 --> N{触发价或来源改变}
    N -- 是 --> O[新止损优先级迁入目标来源价档尾部]
    N -- 否 --> P[更新子单或到期模板 保留止损优先级]
```

普通有效期变化本身保优先级，成功时同步迁移真实到期引用。Stop 的 child 有效期与触发前有效期分别校验；未触发改单不取得常规优先级。`OrderAmended` 使用重新撮合前候选数量，并保持基础余量/报价预算的类型。详细输入、资金信任边界与验证范围见[挂单修改与本地预留授权](amend.md)。

## 撤单替换的只读计划与提交屏障

```mermaid
flowchart TD
    A[接收独立新单与资金过渡] --> B[定位旧活动身份 核对所有权与登记表]
    B --> C[构造排除整张旧单的只读视图]
    C --> D[预检结构 时间 数值 成交 补量 挂单与优先级]
    D --> E[验证真实签名与可信资金需求]
    E --> F[在候选登记表组合金融过渡和终结归属批次]
    F --> G{全部条件通过}
    G -- 否 --> H[返回拒绝与未接管清理身份 保持全部状态]
    G -- 是 --> I[冻结本模型独立计划]
    I --> J{真实簿和登记表前态仍匹配}
    J -- 否 --> K[按不变量错误停止 不写入]
    J -- 是 --> L[提交旧单删除 到期清理 预留后态与预定成交挂单]
    L --> M[返回旧单取消 再接正常下单原序事件]
```

Reference 在自身可丢弃 Vec 副本预演正常下单；Production 固定真实索引与 FIFO 生成的片计划及 Arena 槽位。旧冰山可见、隐藏与未来补量均不参与新单流动性；Stop 旧单不进入普通流动性。首次真实写入后不再出现正常业务拒绝，不回插旧单。新身份只有实际挂单时分配新的普通优先级。

## 分片本地批量撤单的计划与提交屏障

```mermaid
flowchart TD
    A[接收本地撤单范围] --> B[只读扫描 Regular 冰山与未触发 Stop]
    B --> C[仅按用户 市场 与来源会话筛选]
    C --> D[按 OrderId 升序排序]
    D --> E[预检容器 到期引用与活动预留归属]
    E --> F{所有目标均有效}
    F -- 否 --> G[拒绝计划 保持订单簿与登记表不变]
    F -- 是 --> H[冻结本模型独立计划与后态]
    H --> I{订单簿和登记表前态仍匹配}
    I -- 否 --> J[按状态漂移停止 不写入]
    I -- 是 --> K[一次安装删除后态与 PendingR2 归属]
    K --> L[按已冻结原序输出 OrderCanceled]
```

批量撤单只作用于当前执行单元的活动订单。范围匹配使用下单时持久化的 `origin_session_id`，不从 DAY/GTD 的交易时段推导；候选排序固定为 `OrderId` 升序，避免 HashMap、Arena、价格档位、FIFO 或 StopPriority 影响事件顺序。计划阶段不写入，提交阶段不再产生普通业务拒绝：前态漂移属于 fail-closed 状态错误。Regular、冰山和未触发 Stop 的既有删除路径同步清理其到期引用；不会执行撮合、触发 child、冰山补量或优先级分配。订单终结只把活动预留归属迁移到 `PendingR2`，不代表资金剩余量或真实释放。基础数量订单的撤单事件携带基础余量；未触发的报价预算 StopMarket 携带当时有效的报价预算。跨分片协调、控制围栏和真实 R2 不在此流程内。

## 市场价格带与用户保护

```mermaid
flowchart TD
    A[接收订单或参考价更新] --> B[核验配置和参考来源]
    B --> C{参考价更新属于配置来源}
    C -- 是 --> D[使用更新后参考冻结双侧边界]
    C -- 否 --> E[使用命令开始时配置来源冻结双侧边界]
    D --> F{订单计量方式}
    E --> F
    F -- 限价 --> G{限价位于包含端点的价格带内}
    G -- 否 --> H[拒绝候选或触发子单拒绝]
    G -- 是 --> I[继续执行订单规则]
    F -- 市价 --> J[合并用户保护和方向对应的市场边界]
    J --> K{候选挂单越过有效边界}
    K -- 是 --> L[发出保护事件并终结余量]
    K -- 否 --> M[检查自成交防护并执行真实成交]
    M --> K
```

参考价和价格带在同一根命令内保持冻结。停止触发子单使用根命令固定的边界；连续交易期间未成交越界挂单保持原样。PreOpen 的同源参考价更新会先按卖盘升价、买盘降价及同价 FIFO 撤销越界普通挂单；启用费率簿时同一候选释放真实剩余预留，兼容路径只迁入 PendingR2。开市前检查现存订单与预留绑定及价格边界。

## 自成交防护与候选提交

```mermaid
flowchart TD
    A[读取主动订单身份和模式] --> B[按价格和队列选择可执行挂单]
    B --> C{价格及保护边界允许}
    C -- 否 --> D[终结或处理主动单余量]
    C -- 是 --> L{报价预算足以成交一手}
    L -- 否 --> D
    L -- 是或非报价预算订单 --> E{同用户或相同非零身份键}
    E -- 否或模式关闭 --> F[执行真实成交并继续]
    E -- 是 --> G{主动订单模式}
    G -- 撤挂单 --> H[移除挂单全部余量并继续扫描]
    G -- 撤主动单 --> I[输出主动单撤单并终结]
    G -- 双方撤单 --> J[先输出挂单撤单 再输出主动单撤单]
    F --> B
    H --> B
    D --> K[核验候选订单簿和预留归属后提交]
    I --> K
    J --> K
```

FOK 在提交前模拟整个队列和冰山补量，流动性不足时保持原状态；主动单被防护终结时不提交此前模拟成交。止损子单继承身份，改单重新撮合及撤单替换也使用同一防护语义。真实终结订单的预留归属转入 PendingR2，金融释放由后续资金流程处理。

## 活动预留与待后置资金处理的归属

```mermaid
flowchart TD
    A[金融活动预留与活动订单绑定] --> B{资金过渡选择}
    B -- 延续旧身份 --> C[核验覆盖或真实调整授权 重绑新身份并递增版本]
    B -- 使用独立新身份 --> D[旧金融快照完整保留 归属转 PendingR2]
    D --> E[真实新授权接管为活动预留]
    C --> F{新订单实际挂单}
    E --> F
    F -- 是 --> G[保持 ActiveOrder 归属]
    F -- 否 --> H[转 PendingR2 金融状态仍活动]
    I[本次全成的挂单] --> H
```

图中所有归属迁移先在候选登记表预检，再随订单簿提交。PendingR2 不修改资金 status、覆盖量、费率或版本；延续旧身份的版本变化属于独立验证的金融过渡。此流程不执行后置资金扣减或释放，不发 ReservationReleased。未来真实 R2 决定 release 时，事件必须位于新单正常 Place 链之后。详细支持矩阵及旧窄入口的调用者边界见[原子撤单替换与预留归属](cancel_replace.md)。

## 逻辑时间、常规到期与交易时段终结

业务时间只由显式 `AdvanceTime` 推进的 LogicalClock 决定，不读取系统时钟。GTD 必须严格晚于当前逻辑时间；DAY 必须绑定当前 session。常规订单和未触发 Stop 分别维护自己的到期状态，但公开结果使用固定顺序：GTD 按 `(expire_at, order_id)`，DAY 按 `order_id`。

```mermaid
flowchart TD
    A[接收 AdvanceTime 或 EndSession] --> B{命令参数有效}
    B -- 否 --> C[拒绝且保持时钟和订单簿不变]
    B -- AdvanceTime --> D[LogicalClock 单调推进]
    D --> E[收集到期常规 GTD 与 Stop-GTD]
    E --> F[按到期时间和订单标识排序并移除]
    B -- EndSession --> G[校验目标等于当前 session]
    G -- 否 --> C
    G -- 是 --> H[收集当前 session 的常规 DAY 与 Stop-DAY]
    H --> I[按订单标识排序并移除]
    F --> J[返回确定性的 ExpiredOrder 序列]
    I --> J
```

生产簿的有序二级索引只决定常规订单收集顺序；参考簿通过 Vec 扫描和显式排序取得同一外部结果。取消与完全成交先删除到期引用，因此后续 AdvanceTime 或 EndSession 不会产生陈旧输出。
