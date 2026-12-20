# 撮合、持久写入与分片队列的性能剖析

2026-12-16 在同一台 i7-13700K 上执行了两次独立剖析。百档普通单扫单最值得先查的是冰山检测。在生产 GTC 调用树里，检查对侧冰山的函数两次都占 **52.81% 的动态指令**。十档时该比例为 14.48%。这一差异提示应在多档普通挂单路径先验证重复扫描的代价。

## 复测条件

本次使用 Rust 1.98.0、锁定依赖、仓库的 SHA-256 后端选项和 release 优化，并设置 `CARGO_PROFILE_RELEASE_DEBUG=1` 保留符号。在 Windows 交叉编译 `x86_64-unknown-linux-gnu`，用 Zig 0.14.1 的 `cc -target x86_64-linux-gnu.2.28` 链接。运行环境为 WSL2 6.18.33.2、Debian 12、glibc 2.36、Valgrind 3.19.0 和 strace 6.1，进程及其线程共享逻辑 CPU 0、1。临时 WAL 位于发行版的 Linux 文件系统。原生 Windows 耗时基线使用单独构建的 MSVC 程序。[基线采集方法](benchmark.md)

在装有 Valgrind（含 `callgrind_annotate`）、glibc 调试符号、strace 和 taskset 的 x86-64 Linux 上，从仓库根目录执行以下命令。选择本机允许的两个逻辑 CPU 并记录编号。脚本写出二进制摘要、工具版本、逐样本输出，以及可重新分析的调用图、分配栈和系统调用记录。

```sh
CARGO_PROFILE_RELEASE_DEBUG=1 cargo build --release --locked --example book_baseline --example io_baseline --example queue_baseline
taskset -c 0,1 bash scripts/profile_baseline.sh target/release/examples target/profile/first
taskset -c 0,1 bash scripts/profile_baseline.sh target/release/examples target/profile/repeat
```

每轮 Callgrind 在进程启动时关闭计数，仅在 `place_limit_gtc_with_events` 及其被调用函数中累计事件。建簿和校验仍执行、影响缓存初态。每次进入该函数时盘口已经就绪。硬件 PMU 在本轮没有实测值，Windows 的 WPR 启动检查返回 `0xc5585011`。下表使用动态指令轨迹与 Callgrind 的缓存、分支预测模型。I1 为 32 KiB 八路、D1 为 48 KiB 十二路、末级为 30 MiB 十五路，缓存行均为 64 B。两次剖析均保留每条订单的业务断言。

## 百档扫单

下表是首次剖析的累计数。每组 64 笔买入 GTC，每档一个普通卖单。模型的 D1 未命中包含读和写，条件分支误判只计 `Bcm`。函数自身的计数合并其在不同源文件中内联的指令。

| GTC 调用树内的事件 | 十档 | 百档 |
|---|---:|---:|
| 动态指令 | 1,992,367 | 33,191,017 |
| D1 数据未命中 | 386 | 105,631 |
| 末级数据未命中 | 384 | 1,884 |
| 条件分支误判 | 8,122 | 103,806 |
| `has_iceberg_maker` 自身指令 | 288,576 | 17,528,256 |
| `has_iceberg_maker` 自身条件分支误判 | 1,008 | 47,759 |

`has_iceberg_maker` 遍历对侧价档和档内 FIFO；在本次全为普通单的输入上会扫描到末端。扫描期间还检查前驱链接与档内节点计数。百档下它贡献了 46.01% 的条件分支误判。订单槽数组克隆本身出现了 9,606 次 D1 读未命中和 14,338 次 D1 写未命中。相同镜像复测得到 33,192,231 条动态指令、105,606 次 D1 数据未命中，冰山检测仍是最大的指令开销。[冰山检测与 GTC 入口](../crates/matching-orderbook/src/production_orderbook/iceberg.rs)

DHAT 覆盖整个进程。64 笔百档扫单及其夹具累计分配 11,165,401 B、5,071 块。按分配栈包含 `place_limit_gtc_with_events` 过滤，两轮均为 **6,050,304 B、2,240 块**。其中带 `ProductionOrderBook::clone` 的栈为 1,707,520 B、1,216 块，包含 Arena 订单槽数组的 921,600 B。另有 `execute_fill_trades` 为成交结果预留的 512,000 B、64 块。这些数表示累计堆分配，峰值驻留内存见原生基线。可用 Valgrind 的 `dh_view.html` 打开 `heap.json` 查看逐栈统计。[限价成交及预检](../crates/matching-orderbook/src/production_orderbook/limit_execution.rs)

## 组提交和队列压力

strace 记录 `group-fsync` 的完整进程，每组写 32 条正式 WAL 并提交一次，共八组。第一次记录中，WAL 文件共 256 次 `write`，累计 8.012 ms，八次 WAL 文件 `fsync` 累计 55.168 ms，另有八次 WAL 目录 `fsync`。按描述符路径还观测到 24 次清单临时文件和 24 次清单目录 `fsync`，其中每组前两次清单发布在首条 WAL 写入前。组提交路径在 WAL 同步后发布最后一次清单。系统调用持续时间含跟踪开销，计时窗外的初始化清单也出现在记录里。[WAL 写入与持久登记](../crates/matching-persistence/src/durability.rs)

在容量 8、最多 7 条排队查询的分片中，64 个突发批次各完成 64 次查询。首次记录有 595 次繁忙重试，所有线程合计 1,607 次 `sched_yield` 和 149 次 `futex`。其中 `sched_yield` 占这两类系统调用累计耗时的 88.82%，复测为 89.07%。生产者收到 `Busy` 后主动让出 CPU，进程级系统调用统计另含工作线程与关闭路径，不能直接折算成每次重试的等待时长。[分片压力入口](../crates/matching-runtime/examples/queue_baseline.rs)

## 候选的对照与正确性门槛

下表的 before 取自 2026-12-16 原生 Windows 三轮吞吐中位数。评估候选时用相同主机和配置重新采集成对的 before/after。每项都须通过独立 Reference 差分、状态性质及 WAL 重放的状态摘要和有序事件哈希检查，另按表中业务边界做定向回归。核心吞吐下降超过 10% 时保留复测结果并解释。

| 候选改动 | before 场景与吞吐（约） | 需要维持的业务边界 |
|---|---|---|
| 减少普通扫单中的重复冰山遍历 | 十档 349,895 单/秒，百档 22,998 单/秒 | 普通/冰山混合成交、补量后的 FIFO、取消后隐藏量、FOK 不足时零修改 |
| 减少候选簿与成交结果的临时分配 | 百档 22,998 单/秒，并对照 GTC 栈的 2,240 个分配块 | 失败原子性、原序事件及成交身份、队列优先级、快照恢复 |
| 调整批内 WAL 写入方式 | 现有 32 条一组为 3,562 条记录/秒 | 只确认持久前缀，保留文件和清单的同步顺序，执行截断、损坏与崩溃恢复测试 |
| 调整繁忙重试的等待方式 | 压力入口 1,350,325 次查询/秒 | 有界队列、繁忙拒绝、已入队回复、排空关机与无 durable 序号的查询 |
