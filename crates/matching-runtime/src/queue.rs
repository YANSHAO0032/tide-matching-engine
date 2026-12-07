//! 有界队列、准入配额与关闭屏障的单消费者封装。

use crossbeam_queue::ArrayQueue;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// 外部入口消息的配额类别。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IngressClass {
    /// 业务状态变更，可使用全部空闲容量。
    Mutation,
    /// 查询消息，受查询配额和变更预留空间限制。
    Query,
    /// 控制消息，受控制配额和变更预留空间限制。
    Control,
    /// 已关闭外部入口后的内部屏障，不计入外部配额。
    Internal,
}

/// 有界容量及外部查询、控制准入配额。
#[derive(Clone, Copy, Debug)]
pub(crate) struct IngressLimits {
    /// 所有通道合计最多容纳的排队消息数。
    pub(crate) capacity: usize,
    /// 查询和控制不能占用的变更预留容量。
    pub(crate) mutation_reserved_slots: usize,
    /// 排队查询数量上限。
    pub(crate) max_query_inflight: usize,
    /// 排队控制数量上限。
    pub(crate) max_control_inflight: usize,
}

/// 入队失败时保留未接收消息。
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PushError<T> {
    /// 容量、类别配额已满，或准入锁正被其他线程使用。
    Full(
        /// 未能入队、归还调用方的消息。
        T,
    ),
    /// 外部入口已经关闭。
    Closed(
        /// 入口关闭后归还调用方的消息。
        T,
    ),
}

/// 复制分片按入队顺序登记的消息类别，用来选择下一条可执行的消息。
#[derive(Clone, Copy, PartialEq, Eq)]
enum QueueEntry {
    /// 只有复制健康时可出队。
    Mutation,
    /// 排在所有既有变更之后，且在途批次已应用后才能执行。
    OrderedControl,
    /// 复制阻塞期间允许从只读通道取出。
    Read,
}

/// 入队、出队配额和关闭共享同一短临界区，不持有业务状态。
struct Admission {
    /// 两通道消息的入队顺序及阻塞期间可执行的类别。
    order: VecDeque<QueueEntry>,
    /// 是否已关闭外部入口。
    closed: bool,
    /// 尚在队列内的查询数量。
    query: usize,
    /// 尚在队列内的控制消息数量。
    control: usize,
    /// 创建队列时固定的容量与配额。
    limits: IngressLimits,
}

/// 生产者和唯一消费者共同持有的队列元数据。
struct Shared<T> {
    /// 未启用复制时承载全部消息；启用复制时承载变更和按序控制。
    queue: ArrayQueue<(IngressClass, T, Instant)>,
    /// 复制分片可从已应用前缀处理的查询、普通快照及快照登记，与主通道共用总容量。
    reads: Option<ArrayQueue<(IngressClass, T, Instant)>>,
    /// 入队、出队和关闭共用的元数据边界。
    admission: Mutex<Admission>,
    /// 在关闭完成后无锁识别已关闭入口。
    closed: AtomicBool,
    /// 控制权失效后永久禁止执行尚未处理的变更。
    route_fenced: AtomicBool,
    /// 已出队消息的等待时延互斥桶。
    wait_buckets: [AtomicU64; 7],
    /// 已出队消息的等待微秒数总和。
    wait_sum_us: AtomicU64,
    /// 时延计数溢出标志。
    wait_overflow: AtomicBool,
}

/// 可克隆的有界生产者入口。
pub(crate) struct Producer<T> {
    /// 所有入口共用的有界队列及准入状态。
    shared: Arc<Shared<T>>,
}
impl<T> Shared<T> {
    /// 入队和出队按相同的通道标记访问消息；非复制分片只分配主队列。
    fn lane(&self, readable: bool) -> &ArrayQueue<(IngressClass, T, Instant)> {
        if readable {
            self.reads.as_ref().expect("已启用只读通道")
        } else {
            &self.queue
        }
    }
    /// 在短准入锁内为精确长度；无锁采样允许两个通道来自不同瞬间。
    fn depth(&self) -> usize {
        self.queue
            .len()
            .checked_add(self.reads.as_ref().map_or(0, ArrayQueue::len))
            .expect("队列长度溢出")
            .min(self.queue.capacity())
    }
}
impl<T> Clone for Producer<T> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}
impl<T> Producer<T> {
    #[cfg(test)]
    pub(crate) fn routes_are_fenced(&self) -> bool {
        self.shared.route_fenced.load(Ordering::Acquire)
    }
    /// 标记控制权已失效；与正常关闭排空分开。
    pub(crate) fn fence_routes(&self) {
        self.shared.route_fenced.store(true, Ordering::Release);
    }
    /// 读取队列等待的瞬时时延观测。
    pub(crate) fn wait_observation(&self) -> matching_persistence::LatencySnapshot {
        matching_persistence::LatencySnapshot {
            buckets: std::array::from_fn(|i| self.shared.wait_buckets[i].load(Ordering::Relaxed)),
            sum_us: self.shared.wait_sum_us.load(Ordering::Relaxed),
            overflow: self.shared.wait_overflow.load(Ordering::Relaxed),
        }
    }
    /// 无锁读取队列的瞬时长度、容量和入口状态；三项不构成原子快照。
    pub(crate) fn observation(&self) -> (usize, usize, bool) {
        (
            self.shared.depth(),
            self.shared.queue.capacity(),
            !self.shared.closed.load(Ordering::Acquire),
        )
    }

    /// 测试通过主通道尝试一次入队，使用与正式入口相同的类别配额。
    #[cfg(test)]
    pub(crate) fn try_push_classified(
        &self,
        message: T,
        class: IngressClass,
    ) -> Result<(), PushError<T>> {
        self.push_to_lane(message, class, false)
    }

    /// 两通道共用同一准入锁、长度限制和关闭顺序点。
    pub(crate) fn push_to_lane(
        &self,
        message: T,
        class: IngressClass,
        readable: bool,
    ) -> Result<(), PushError<T>> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(PushError::Closed(message));
        }
        let mut state = match self.shared.admission.try_lock() {
            Ok(state) => state,
            // 准入锁竞争也返回繁忙；此时队列不一定已满。
            Err(std::sync::TryLockError::WouldBlock) => {
                return if self.shared.closed.load(Ordering::Acquire) {
                    Err(PushError::Closed(message))
                } else {
                    Err(PushError::Full(message))
                };
            }
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("准入状态锁已损坏"),
        };
        if state.closed {
            return Err(PushError::Closed(message));
        }
        assert!(
            class != IngressClass::Internal,
            "internal message requires shutdown path"
        );
        let non_mutation = state.query + state.control;
        let maximum = state.limits.capacity - state.limits.mutation_reserved_slots;
        let quota_full = match class {
            IngressClass::Query => {
                state.query >= state.limits.max_query_inflight || non_mutation >= maximum
            }
            IngressClass::Control => {
                state.control >= state.limits.max_control_inflight || non_mutation >= maximum
            }
            IngressClass::Mutation => false,
            IngressClass::Internal => unreachable!(),
        };
        if quota_full {
            return Err(PushError::Full(message));
        }
        if self.shared.depth() == self.shared.queue.capacity() {
            return Err(PushError::Full(message));
        }
        let lane = self.shared.lane(readable);
        lane.push((class, message, Instant::now()))
            .map_err(|(_, m, _)| PushError::Full(m))?;
        if self.shared.reads.is_some() {
            state.order.push_back(if readable {
                QueueEntry::Read
            } else if class == IngressClass::Mutation {
                QueueEntry::Mutation
            } else {
                QueueEntry::OrderedControl
            });
        }
        match class {
            IngressClass::Query => state.query += 1,
            IngressClass::Control => state.control += 1,
            _ => {}
        }
        Ok(())
    }

    /// 关闭外部准入。此前成功入队的消息按工作线程的排空和复制规则处理。
    pub(crate) fn close_ingress(&self) {
        let mut state = self
            .shared
            .admission
            .lock()
            .expect("admission mutex poisoned");
        state.closed = true;
        self.shared.closed.store(true, Ordering::Release);
    }

    /// 在截止时间前关闭外部入口；超时不声称入口已经关闭。
    pub(crate) fn close_ingress_until(&self, deadline: Instant) -> bool {
        loop {
            if Instant::now() >= deadline {
                return false;
            }
            match self.shared.admission.try_lock() {
                Ok(mut state) => {
                    if Instant::now() >= deadline {
                        return false;
                    }
                    state.closed = true;
                    self.shared.closed.store(true, Ordering::Release);
                    return true;
                }
                Err(std::sync::TryLockError::WouldBlock) => std::thread::yield_now(),
                Err(std::sync::TryLockError::Poisoned(_)) => panic!("准入状态锁已损坏"),
            }
        }
    }

    /// 关闭后在截止时间前将内部屏障入队；超时归还消息。
    pub(crate) fn push_internal_until(&self, message: T, deadline: Instant) -> Result<(), T> {
        loop {
            {
                let mut state = match self.shared.admission.try_lock() {
                    Ok(state) => state,
                    Err(std::sync::TryLockError::WouldBlock) => {
                        if Instant::now() >= deadline {
                            return Err(message);
                        }
                        std::thread::yield_now();
                        continue;
                    }
                    Err(std::sync::TryLockError::Poisoned(_)) => panic!("准入状态锁已损坏"),
                };
                assert!(state.closed, "internal barrier requires closed ingress");
                if Instant::now() >= deadline {
                    return Err(message);
                }
                if self.shared.depth() < self.shared.queue.capacity() {
                    assert!(
                        self.shared
                            .queue
                            .push((IngressClass::Internal, message, Instant::now()))
                            .is_ok(),
                        "关闭屏障的预留容量无效"
                    );
                    if self.shared.reads.is_some() {
                        state.order.push_back(QueueEntry::OrderedControl);
                    }
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(message);
            }
            std::thread::yield_now();
        }
    }

    /// 简单有界变更入口；失败归还消息。
    #[cfg(test)]
    pub(crate) fn try_push(&self, message: T) -> Result<(), T> {
        self.try_push_classified(message, IngressClass::Mutation)
            .map_err(|error| match error {
                PushError::Full(message) | PushError::Closed(message) => message,
            })
    }
}

/// 不可克隆的唯一工作线程出队端。
pub(crate) struct Consumer<T> {
    /// 唯一消费者访问的有界队列及准入状态。
    shared: Arc<Shared<T>>,
}
impl<T> Consumer<T> {
    /// 检查控制权是否已被标记失效。
    pub(crate) fn routes_fenced(&self) -> bool {
        self.shared.route_fenced.load(Ordering::Acquire)
    }
    /// 在准入锁下共同观察关闭状态和队列空状态。
    pub(crate) fn is_closed_and_empty(&self) -> bool {
        let state = self.shared.admission.lock().expect("准入状态锁已损坏");
        state.closed && self.shared.depth() == 0
    }

    /// 按入队顺序取出消息并释放对应排队配额。
    pub(crate) fn pop(&mut self) -> Option<T> {
        self.pop_from_lanes(None)
    }

    /// 正常时按入队顺序取消息。复制受阻时优先处理可读取已应用前缀的消息；
    /// 在途批次和延后的消息排空后，也可取队首的按序控制消息。
    pub(crate) fn pop_from_lanes(&mut self, drained_while_blocked: Option<bool>) -> Option<T> {
        let mut state = self
            .shared
            .admission
            .lock()
            .expect("admission mutex poisoned");
        let readable = if self.shared.reads.is_none() {
            false
        } else {
            let head = *state.order.front()?;
            let index = match drained_while_blocked {
                None => 0,
                Some(true) if head == QueueEntry::OrderedControl => 0,
                Some(_) => {
                    if self.shared.lane(true).is_empty() {
                        return None;
                    }
                    state
                        .order
                        .iter()
                        .position(|&kind| kind == QueueEntry::Read)?
                }
            };
            state.order.remove(index)? == QueueEntry::Read
        };
        let lane = self.shared.lane(readable);
        let (class, message, entered) = lane.pop()?;
        match class {
            IngressClass::Query => state.query -= 1,
            IngressClass::Control => state.control -= 1,
            _ => {}
        }
        drop(state);
        let elapsed = entered.elapsed().as_micros();
        if let Ok(micros) = u64::try_from(elapsed) {
            let bucket = matching_persistence::LATENCY_BOUNDS_US
                .iter()
                .position(|limit| micros <= *limit)
                .unwrap_or(6);
            for (counter, amount) in [
                (&self.shared.wait_buckets[bucket], 1),
                (&self.shared.wait_sum_us, micros),
            ] {
                if counter
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                        old.checked_add(amount)
                    })
                    .is_err()
                {
                    self.shared.wait_overflow.store(true, Ordering::Relaxed);
                }
            }
        } else {
            self.shared.wait_overflow.store(true, Ordering::Relaxed);
        }
        Some(message)
    }
}

/// 构造配额受限的队列；错误配置不构造入口。
pub(crate) fn bounded_queue_with_read_lane<T>(
    limits: IngressLimits,
    read_lane: bool,
) -> Result<(Producer<T>, Consumer<T>), ()> {
    if limits.capacity == 0
        || limits.mutation_reserved_slots == 0
        || limits.mutation_reserved_slots > limits.capacity
    {
        return Err(());
    }
    let shared = Arc::new(Shared {
        queue: ArrayQueue::new(limits.capacity),
        reads: read_lane.then(|| ArrayQueue::new(limits.capacity)),
        closed: AtomicBool::new(false),
        route_fenced: AtomicBool::new(false),
        wait_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        wait_sum_us: AtomicU64::new(0),
        wait_overflow: AtomicBool::new(false),
        admission: Mutex::new(Admission {
            closed: false,
            order: VecDeque::with_capacity(if read_lane { limits.capacity } else { 0 }),
            query: 0,
            control: 0,
            limits,
        }),
    });
    Ok((
        Producer {
            shared: Arc::clone(&shared),
        },
        Consumer { shared },
    ))
}

/// 按单队列配置测试入口，包含生产使用的准入配额。
#[cfg(test)]
pub(crate) fn bounded_queue_with_limits<T>(
    limits: IngressLimits,
) -> Result<(Producer<T>, Consumer<T>), ()> {
    bounded_queue_with_read_lane(limits, false)
}

/// 构造仅用于变更消息的固定容量队列。
#[cfg(test)]
pub(crate) fn bounded_queue<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    bounded_queue_with_limits(IngressLimits {
        capacity,
        mutation_reserved_slots: capacity,
        max_query_inflight: 0,
        max_control_inflight: 0,
    })
    .expect("queue capacity must be positive")
}

#[cfg(test)]
mod tests {
    use super::{IngressClass, IngressLimits, bounded_queue, bounded_queue_with_read_lane};

    #[test]
    fn blocked_reader_keeps_mutations_queued_and_preserves_their_fifo() {
        let (tx, mut rx) = bounded_queue_with_read_lane(
            IngressLimits {
                capacity: 4,
                mutation_reserved_slots: 1,
                max_query_inflight: 1,
                max_control_inflight: 1,
            },
            true,
        )
        .unwrap();
        tx.try_push(10).unwrap();
        tx.push_to_lane(20, IngressClass::Query, true).unwrap();
        tx.try_push(30).unwrap();
        assert_eq!(rx.pop_from_lanes(Some(false)), Some(20));
        assert_eq!(rx.pop_from_lanes(Some(false)), None);
        assert_eq!(tx.observation().0, 2);
        assert_eq!(rx.pop(), Some(10));
        assert_eq!(rx.pop(), Some(30));
    }
    #[test]
    fn full_queue_returns_original_message_and_keeps_fifo() {
        let (producer, mut consumer) = bounded_queue(2);
        assert_eq!(producer.try_push(1), Ok(()));
        assert_eq!(producer.clone().try_push(2), Ok(()));
        assert_eq!(producer.try_push(3), Err(3));
        assert_eq!(consumer.pop(), Some(1));
        assert_eq!(consumer.pop(), Some(2));
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn wait_samples_only_messages_actually_dequeued() {
        let (producer, mut consumer) = bounded_queue(2);
        assert_eq!(producer.try_push(1), Ok(()));
        assert_eq!(producer.try_push(2), Ok(()));
        assert_eq!(producer.try_push(3), Err(3));
        assert_eq!(producer.observation().0, 2);
        assert_eq!(producer.wait_observation().buckets.iter().sum::<u64>(), 0);
        assert_eq!(consumer.pop(), Some(1));
        assert_eq!(producer.observation().0, 1);
        assert_eq!(producer.wait_observation().buckets.iter().sum::<u64>(), 1);
        assert_eq!(consumer.pop(), Some(2));
        assert_eq!(producer.wait_observation().buckets.iter().sum::<u64>(), 2);
    }
}

#[cfg(test)]
mod admission_tests {
    use super::{IngressClass, IngressLimits, PushError, bounded_queue_with_limits};
    use std::time::{Duration, Instant};

    #[test]
    fn reserves_capacity_and_releases_quotas_on_pop() {
        let (p, mut c) = bounded_queue_with_limits(IngressLimits {
            capacity: 3,
            mutation_reserved_slots: 1,
            max_query_inflight: 2,
            max_control_inflight: 1,
        })
        .unwrap();
        assert!(p.try_push_classified(1, IngressClass::Query).is_ok());
        assert!(p.try_push_classified(2, IngressClass::Control).is_ok());
        assert!(matches!(
            p.try_push_classified(3, IngressClass::Query),
            Err(PushError::Full(3))
        ));
        assert!(p.try_push_classified(4, IngressClass::Mutation).is_ok());
        assert_eq!(c.pop(), Some(1));
        assert!(p.try_push_classified(5, IngressClass::Query).is_ok());
    }

    #[test]
    fn closed_ingress_rejects_external_and_internal_barrier_obeys_deadline() {
        let (p, mut c) = bounded_queue_with_limits(IngressLimits {
            capacity: 1,
            mutation_reserved_slots: 1,
            max_query_inflight: 0,
            max_control_inflight: 0,
        })
        .unwrap();
        assert!(p.try_push_classified(1, IngressClass::Mutation).is_ok());
        p.close_ingress();
        assert!(matches!(
            p.try_push_classified(2, IngressClass::Mutation),
            Err(PushError::Closed(2))
        ));
        assert_eq!(
            p.push_internal_until(3, Instant::now() + Duration::from_millis(5)),
            Err(3)
        );
        assert_eq!(c.pop(), Some(1));
        assert_eq!(
            p.push_internal_until(4, Instant::now() + Duration::from_secs(1)),
            Ok(())
        );
        assert_eq!(c.pop(), Some(4));
    }
    #[test]
    fn closed_ingress_is_reported_even_during_lock_contention() {
        let (producer, _consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 2,
            mutation_reserved_slots: 1,
            max_query_inflight: 1,
            max_control_inflight: 0,
        })
        .unwrap();
        producer.close_ingress();
        let _held = producer.shared.admission.lock().unwrap();
        assert_eq!(
            producer.try_push_classified(9, IngressClass::Mutation),
            Err(PushError::Closed(9))
        );
    }

    #[test]
    fn producer_returns_busy_without_waiting_for_admission_lock() {
        let (producer, _consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 2,
            mutation_reserved_slots: 1,
            max_query_inflight: 1,
            max_control_inflight: 0,
        })
        .unwrap();
        let held = producer.shared.admission.lock().unwrap();
        let copy = producer.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || {
            tx.send(copy.try_push_classified(9, IngressClass::Mutation))
                .unwrap();
        });
        let result = rx.recv_timeout(Duration::from_millis(100));
        drop(held);
        worker.join().unwrap();
        assert_eq!(result.unwrap(), Err(PushError::Full(9)));
    }

    #[test]
    fn ingress_close_times_out_if_admission_lock_is_held() {
        let (producer, _consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 1,
            mutation_reserved_slots: 1,
            max_query_inflight: 0,
            max_control_inflight: 0,
        })
        .unwrap();
        let guard = producer.shared.admission.lock().unwrap();
        assert!(!producer.close_ingress_until(Instant::now() + Duration::from_millis(5)));
        drop(guard);
        assert!(producer.close_ingress_until(Instant::now() + Duration::from_secs(1)));
        assert!(matches!(
            producer.try_push_classified(1, IngressClass::Mutation),
            Err(PushError::Closed(1))
        ));
    }

    #[test]
    fn internal_barrier_timeout_includes_wait_for_admission_lock() {
        let (producer, _consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 1,
            mutation_reserved_slots: 1,
            max_query_inflight: 0,
            max_control_inflight: 0,
        })
        .unwrap();
        producer.close_ingress();
        let held = producer.shared.admission.lock().unwrap();
        let copy = producer.clone();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || {
            tx.send(copy.push_internal_until(9, Instant::now() + Duration::from_millis(5)))
                .unwrap();
        });
        let result = rx.recv_timeout(Duration::from_millis(100));
        drop(held);
        worker.join().unwrap();
        assert_eq!(result.unwrap(), Err(9));
    }

    #[test]
    fn expired_internal_deadline_does_not_accept_even_when_queue_has_room() {
        let (producer, mut consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 1,
            mutation_reserved_slots: 1,
            max_query_inflight: 0,
            max_control_inflight: 0,
        })
        .unwrap();
        producer.close_ingress();
        let expired = Instant::now() - Duration::from_secs(1);
        assert_eq!(producer.push_internal_until(7, expired), Err(7));
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn concurrent_close_keeps_every_accepted_message_before_barrier() {
        let (producer, mut consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 101,
            mutation_reserved_slots: 1,
            max_query_inflight: 100,
            max_control_inflight: 0,
        })
        .unwrap();
        let start = std::sync::Arc::new(std::sync::Barrier::new(101));
        let mut workers = Vec::new();
        for id in 0..100 {
            let p = producer.clone();
            let start = std::sync::Arc::clone(&start);
            workers.push(std::thread::spawn(move || {
                start.wait();
                p.try_push_classified(id, IngressClass::Query).is_ok()
            }));
        }
        start.wait();
        producer.close_ingress();
        let accepted = workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .filter(|accepted| *accepted)
            .count();
        producer
            .push_internal_until(100, Instant::now() + Duration::from_secs(1))
            .unwrap();
        for _ in 0..accepted {
            assert!(consumer.pop().unwrap() < 100);
        }
        assert_eq!(consumer.pop(), Some(100));
        assert_eq!(consumer.pop(), None);
    }

    #[test]
    fn query_and_control_quotas_are_independent_and_release_on_pop() {
        let (producer, mut consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 5,
            mutation_reserved_slots: 1,
            max_query_inflight: 1,
            max_control_inflight: 1,
        })
        .unwrap();
        assert!(producer.try_push_classified(1, IngressClass::Query).is_ok());
        assert_eq!(
            producer.try_push_classified(2, IngressClass::Query),
            Err(PushError::Full(2))
        );
        assert!(
            producer
                .try_push_classified(3, IngressClass::Control)
                .is_ok()
        );
        assert_eq!(
            producer.try_push_classified(4, IngressClass::Control),
            Err(PushError::Full(4))
        );
        assert_eq!(consumer.pop(), Some(1));
        assert!(producer.try_push_classified(5, IngressClass::Query).is_ok());
        assert_eq!(consumer.pop(), Some(3));
        assert!(
            producer
                .try_push_classified(6, IngressClass::Control)
                .is_ok()
        );
        assert_eq!(consumer.pop(), Some(5));
        assert_eq!(consumer.pop(), Some(6));
    }

    #[test]
    fn failed_admission_does_not_consume_quota_and_close_rejects_all_classes() {
        let (producer, mut consumer) = bounded_queue_with_limits(IngressLimits {
            capacity: 2,
            mutation_reserved_slots: 1,
            max_query_inflight: 1,
            max_control_inflight: 1,
        })
        .unwrap();
        assert!(producer.try_push_classified(1, IngressClass::Query).is_ok());
        assert_eq!(
            producer.try_push_classified(2, IngressClass::Control),
            Err(PushError::Full(2))
        );
        assert_eq!(consumer.pop(), Some(1));
        assert!(
            producer
                .try_push_classified(3, IngressClass::Control)
                .is_ok()
        );
        producer.close_ingress();
        for class in [
            IngressClass::Query,
            IngressClass::Control,
            IngressClass::Mutation,
        ] {
            assert_eq!(
                producer.try_push_classified(4, class),
                Err(PushError::Closed(4))
            );
        }
        assert_eq!(consumer.pop(), Some(3));
        assert_eq!(consumer.pop(), None);
    }
}
