//! 单核无锁 `!Send` 本地异步执行器。
//!
//! 关键性能与正确性设计：
//! 1. 全部任务存放在预分配的连续 32B 半缓存行对齐 `TaskSlot` 数组中（0% 跨缓存行），使用 64 位
//!    `(exec_slot: 6bit | exec_epoch: 10bit | generation: 24bit | index: 24bit)` 作为 `TaskId`；
//! 2. 同线程唤醒走零锁 TLS `VecDeque<u32>` + 位图 O(1) 去重，支持批量入队/出队与合并 TLS 上下文，
//!    入队前严格校验 `exec_epoch` 与 `live_gens[index]`；
//! 3. 跨线程 `Waker::wake` 自动校验执行器代数并路由至安全远程收件箱，仅在空转非空时唤醒 `mio::Poll`；
//! 4. 支持通过 `extract_native_task_id` 识别原生零分配 `Waker` 与子 Future 组合子自定义 `Waker`；
//! 5. 内置任务槽位原生 Bot 诊断上下文与逐任务精准慢 `poll` 监控（默认 5ms 阈值，可通过 `MIDGE_SLOW_POLL_WARN_MS=0` 关闭实现零额外读时钟）。

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use crate::time::Clock;

const _: () = assert!(
    std::mem::size_of::<usize>() >= 8,
    "midge 零分配 RawWaker 要求 64 位目标架构"
);

/// 无效任务 ID 哨兵值（合法 generation 与 exec_epoch 始终 >= 1，因此 0 永不冲突）。
pub const NO_TASK: u64 = 0;

const MAX_EXECUTOR_SLOTS: usize = 64;
const EXEC_EPOCH_MASK: u16 = (1u16 << 10) - 1; // 10 bit (1..=1023)
const TASK_GEN_MASK: u32 = (1u32 << 24) - 1; // 24 bit (1..=16_777_215)
const TASK_INDEX_MASK: u32 = (1u32 << 24) - 1; // 24 bit (最多 1677 万并发任务)
const NO_EXEC_SLOT: u8 = u8::MAX;
const REMOTE_INBOX_CAP: usize = 65_536;

/// 当前正在执行 Bot 的轻量诊断上下文（供 panic hook 与慢 poll 告警读取）。
#[derive(Debug, Clone, Copy)]
pub struct BotDiag {
    pub bot_id: u64,
    pub bot_index: u32,
    pub stage: &'static str,
}

impl BotDiag {
    pub const NONE: Self = Self {
        bot_id: 0,
        bot_index: 0,
        stage: "-",
    };
}

struct RemoteSlot {
    claimed: AtomicBool,
    epoch: AtomicU16,
    has_pending: AtomicBool,
    /// 跨线程收件箱满载溢出标志：主线程排空时补唤醒全部存活任务，绝不静默丢唤醒。
    overflowed: AtomicBool,
    inbox: Mutex<Vec<u64>>,
    poll_waker: Mutex<Option<Arc<mio::Waker>>>,
}

impl RemoteSlot {
    fn new() -> Self {
        Self {
            claimed: AtomicBool::new(false),
            epoch: AtomicU16::new(0),
            has_pending: AtomicBool::new(false),
            overflowed: AtomicBool::new(false),
            inbox: Mutex::new(Vec::new()),
            poll_waker: Mutex::new(None),
        }
    }
}

static REMOTE_SLOTS: OnceLock<Vec<RemoteSlot>> = OnceLock::new();

fn remote_slots() -> &'static [RemoteSlot] {
    REMOTE_SLOTS.get_or_init(|| (0..MAX_EXECUTOR_SLOTS).map(|_| RemoteSlot::new()).collect())
}

fn claim_exec_slot() -> (u8, u16) {
    for (idx, slot) in remote_slots().iter().enumerate() {
        if slot
            .claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let prev_epoch = slot.epoch.load(Ordering::Relaxed);
            let next_epoch = ((prev_epoch.wrapping_add(1)) & EXEC_EPOCH_MASK).max(1);
            slot.epoch.store(next_epoch, Ordering::Release);
            slot.has_pending.store(false, Ordering::Release);
            slot.overflowed.store(false, Ordering::Release);
            if let Ok(mut q) = slot.inbox.lock() {
                q.clear();
            }
            if let Ok(mut w) = slot.poll_waker.lock() {
                *w = None;
            }
            return (idx as u8, next_epoch);
        }
    }
    panic!("同时存活的 LocalExecutor 超过上限 {MAX_EXECUTOR_SLOTS}");
}

fn release_exec_slot(slot_idx: u8) {
    if let Some(slot) = remote_slots().get(slot_idx as usize) {
        if let Ok(mut w) = slot.poll_waker.lock() {
            *w = None;
        }
        if let Ok(mut q) = slot.inbox.lock() {
            q.clear();
        }
        slot.has_pending.store(false, Ordering::Release);
        slot.overflowed.store(false, Ordering::Release);
        // 释放前递进 epoch（但保持 claimed=false 释放同步语义），确保残留跨线程 Waker 永不误唤醒后续复用实例。
        let prev_epoch = slot.epoch.load(Ordering::Relaxed);
        let next_epoch = ((prev_epoch.wrapping_add(1)) & EXEC_EPOCH_MASK).max(1);
        slot.epoch.store(next_epoch, Ordering::Release);
        slot.claimed.store(false, Ordering::Release);
    }
}

pub(crate) struct LocalReadyQueue {
    /// 就绪任务下标 FIFO 队列（仅存 4B `index`，带宽减半且彻底杜绝旧代项阻止新代唤醒）。
    queue: VecDeque<u32>,
    /// 按 `index` 的 O(1) 去重位图：置 1 表示该 `index` 当前一定位于 `queue` 中。
    queued_bits: Vec<u64>,
    /// 各槽位当前存活代数（0 表示空闲/已结束），入队前即刻过滤过期 `Waker`。
    live_gens: Vec<u32>,
}

impl LocalReadyQueue {
    const fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            queued_bits: Vec::new(),
            live_gens: Vec::new(),
        }
    }

    fn reset(&mut self, capacity: usize) {
        self.queue.clear();
        if self.queue.capacity() < capacity {
            self.queue.reserve(capacity - self.queue.capacity());
        }
        let words = capacity.div_ceil(64).max(1);
        self.queued_bits.clear();
        self.queued_bits.resize(words, 0);
        self.live_gens.clear();
        self.live_gens.resize(capacity, 0);
    }

    #[inline]
    fn set_live_gen(&mut self, index: u32, generation: u32) {
        let idx = index as usize;
        if idx >= self.live_gens.len() {
            self.live_gens.resize(idx + 1, 0);
        }
        self.live_gens[idx] = generation;
    }

    #[inline]
    fn push_if_live(&mut self, index: u32, generation: u32) {
        let idx = index as usize;
        if generation == 0 || self.live_gens.get(idx).copied().unwrap_or(0) != generation {
            return;
        }
        self.push_index_dedup(index);
    }

    /// 在批量持有 `READY_INBOX` 借用期间快速唤醒指定 `task_id`（零额外 TLS 查找）。
    #[inline]
    pub(crate) fn wake_id(&mut self, local_slot: u8, local_epoch: u16, task_id: u64) {
        if task_id == NO_TASK {
            return;
        }
        let (target_slot, target_epoch, target_gen, index) = unpack_task_id(task_id);
        if target_slot == local_slot {
            if target_epoch == local_epoch {
                self.push_if_live(index, target_gen);
            }
        } else {
            wake_task_remote(target_slot, target_epoch, task_id);
        }
    }

    #[inline]
    fn push_index_dedup(&mut self, index: u32) {
        let idx = index as usize;
        let word = idx >> 6;
        let bit = 1u64 << (idx & 63);
        if word >= self.queued_bits.len() {
            self.queued_bits.resize(word + 1, 0);
        }
        if (self.queued_bits[word] & bit) != 0 {
            return;
        }
        self.queued_bits[word] |= bit;
        self.queue.push_back(index);
    }

    /// 弹出单个就绪任务并立即清除其去重位，允许任务在自身 `poll` 内自唤醒重新入队。
    #[inline]
    fn pop_front(&mut self) -> Option<u32> {
        let index = self.queue.pop_front()?;
        let idx = index as usize;
        let word = idx >> 6;
        if word < self.queued_bits.len() {
            self.queued_bits[word] &= !(1u64 << (idx & 63));
        }
        Some(index)
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

/// 合并为单一 `const` TLS 槽位，避免在 macOS/Linux 上每次 `poll` 触发多次 `tlv_get_addr` 查找。
#[derive(Clone, Copy)]
struct ExecTls {
    exec_slot: u8,
    exec_epoch: u16,
    bot_diag: BotDiag,
}

impl ExecTls {
    const EMPTY: Self = Self {
        exec_slot: NO_EXEC_SLOT,
        exec_epoch: 0,
        bot_diag: BotDiag::NONE,
    };
}

thread_local! {
    /// 当前 OS 线程绑定的执行器标识（槽位/代数）与 Bot 诊断上下文（单一 TLS 槽位）。
    static EXEC_TLS: Cell<ExecTls> = const { Cell::new(ExecTls::EMPTY) };
    /// 当前线程待调度就绪任务 FIFO 队列（内置代数验证 + O(1) 位图去重，严格有界）。
    static READY_INBOX: RefCell<LocalReadyQueue> = const { RefCell::new(LocalReadyQueue::new()) };
}

/// 设置当前正在执行的 Bot 诊断上下文。
#[inline]
pub fn set_current_bot_diag(diag: BotDiag) {
    EXEC_TLS.with(|c| {
        let mut tls = c.get();
        tls.bot_diag = diag;
        c.set(tls);
    });
}

/// 读取当前正在执行的 Bot 诊断上下文（可在 panic hook 内零锁读取）。
#[inline]
pub fn current_bot_diag() -> BotDiag {
    EXEC_TLS.with(|c| c.get().bot_diag)
}

/// 在单次 TLS + `RefCell` 借用内批量唤醒多个本地任务（供 `MioReactor::poll_io` 使用）。
#[inline]
pub(crate) fn with_local_wake_batch<R>(f: impl FnOnce(u8, u16, &mut LocalReadyQueue) -> R) -> R {
    let tls = EXEC_TLS.with(Cell::get);
    READY_INBOX.with(|inbox| {
        let mut q = inbox.borrow_mut();
        f(tls.exec_slot, tls.exec_epoch, &mut q)
    })
}

/// 判断给定 `Waker` 是否为本执行器的零分配原生 `Waker`；若是则返回其 `TaskId`。
#[inline]
pub fn extract_native_task_id(waker: &Waker) -> Option<u64> {
    if std::ptr::eq(waker.vtable(), &TASK_WAKER_VTABLE) {
        let id = waker.data() as usize as u64;
        if id != NO_TASK {
            return Some(id);
        }
    }
    None
}

/// 将指定 `task_id` 压入其所属执行器的就绪队列：
/// - 同线程快路径：单次 TLS 验执行器代数 + 存活代数后 O(1) 位图去重入队，零锁零原子开销；
/// - 跨线程慢路径：验代后安全投递到目标执行器的远程队列，仅空转非空时唤醒 `mio::Poll`。
#[inline]
pub fn wake_task(task_id: u64) {
    if task_id == NO_TASK {
        return;
    }
    let (target_slot, target_epoch, target_gen, index) = unpack_task_id(task_id);
    let tls = EXEC_TLS.with(Cell::get);
    if tls.exec_slot == target_slot {
        if tls.exec_epoch != target_epoch {
            return;
        }
        READY_INBOX.with(|inbox| {
            inbox.borrow_mut().push_if_live(index, target_gen);
        });
    } else {
        wake_task_remote(target_slot, target_epoch, task_id);
    }
}

#[cold]
fn wake_task_remote(target_slot: u8, target_epoch: u16, task_id: u64) {
    let Some(slot) = remote_slots().get(target_slot as usize) else {
        return;
    };
    if !slot.claimed.load(Ordering::Acquire) || slot.epoch.load(Ordering::Acquire) != target_epoch {
        return;
    }
    let mut should_notify = false;
    if let Ok(mut q) = slot.inbox.lock() {
        // 持锁二次确认，防止执行器刚好释放或换代。
        if !slot.claimed.load(Ordering::Acquire)
            || slot.epoch.load(Ordering::Acquire) != target_epoch
        {
            return;
        }
        if q.last().copied() != Some(task_id) {
            if q.len() < REMOTE_INBOX_CAP {
                should_notify = q.is_empty();
                q.push(task_id);
                slot.has_pending.store(true, Ordering::Release);
            } else {
                // 收件箱已达上限：置溢出标志并在主线程排空时补唤醒全部存活任务，绝不静默丢唤醒。
                should_notify = !slot.overflowed.swap(true, Ordering::AcqRel);
                slot.has_pending.store(true, Ordering::Release);
            }
        }
    }
    if should_notify
        && let Ok(guard) = slot.poll_waker.lock()
        && let Some(waker) = guard.as_ref()
    {
        let _ = waker.wake();
    }
}

/// 构造指向指定 `task_id` 的零分配 `Waker`。
#[inline]
fn waker_for_task(task_id: u64) -> Waker {
    // SAFETY: vtable 中的 clone/wake/wake_by_ref/drop 均不解引用 data 指针，
    // 仅把 data 按整型值还原为 `task_id: u64` 投递到所属执行器的就绪队列。
    unsafe { Waker::from_raw(raw_waker_for_task(task_id)) }
}

#[inline]
fn raw_waker_for_task(task_id: u64) -> RawWaker {
    RawWaker::new(task_id as usize as *const (), &TASK_WAKER_VTABLE)
}

unsafe fn waker_clone(data: *const ()) -> RawWaker {
    RawWaker::new(data, &TASK_WAKER_VTABLE)
}

unsafe fn waker_wake(data: *const ()) {
    wake_task(data as usize as u64);
}

unsafe fn waker_wake_by_ref(data: *const ()) {
    wake_task(data as usize as u64);
}

unsafe fn waker_drop(_data: *const ()) {}

static TASK_WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(waker_clone, waker_wake, waker_wake_by_ref, waker_drop);

#[inline]
fn pack_task_id(exec_slot: u8, exec_epoch: u16, index: u32, generation: u32) -> u64 {
    debug_assert!(index <= TASK_INDEX_MASK);
    debug_assert!(generation != 0 && generation <= TASK_GEN_MASK);
    debug_assert!(exec_epoch != 0 && exec_epoch <= EXEC_EPOCH_MASK);
    (u64::from(exec_slot & 0x3F) << 58)
        | (u64::from(exec_epoch & EXEC_EPOCH_MASK) << 48)
        | (u64::from(generation & TASK_GEN_MASK) << 24)
        | u64::from(index & TASK_INDEX_MASK)
}

#[inline]
fn unpack_task_id(task_id: u64) -> (u8, u16, u32, u32) {
    let exec_slot = ((task_id >> 58) & 0x3F) as u8;
    let exec_epoch = ((task_id >> 48) & u64::from(EXEC_EPOCH_MASK)) as u16;
    let generation = ((task_id >> 24) as u32) & TASK_GEN_MASK;
    let index = (task_id as u32) & TASK_INDEX_MASK;
    (exec_slot, exec_epoch, generation, index)
}

type LocalFuture = Pin<Box<dyn Future<Output = ()>>>;

/// 任务槽位（严格 32B 半缓存行对齐，2 槽位 / 64B L1 Cache Line，0% 跨行，原生内嵌 Bot 诊断句柄）。
#[repr(align(32))]
struct TaskSlot {
    future: Option<LocalFuture>,
    diag: Option<Rc<Cell<BotDiag>>>,
    generation: u32,
}

const _: () = assert!(
    std::mem::size_of::<TaskSlot>() == 32,
    "TaskSlot 体积偏离 32 字节半缓存行对齐预算"
);

/// 单次 `poll` 超过阈值时上报的慢任务详情。
#[derive(Debug, Clone, Copy)]
pub struct SlowPollEvent {
    pub diag: BotDiag,
    pub elapsed_ns: u64,
}

/// 固定槽位单线程本地异步执行器。
pub struct LocalExecutor {
    exec_slot: u8,
    exec_epoch: u16,
    prev_tls: ExecTls,
    slots: Vec<TaskSlot>,
    free_list: Vec<u32>,
    active_count: usize,
    remote_scratch: Vec<u64>,
}

impl LocalExecutor {
    /// 创建执行器并预分配任务槽位与去重就绪队列容量。
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(16);
        let (exec_slot, exec_epoch) = claim_exec_slot();
        let prev_tls = EXEC_TLS.with(|c| {
            c.replace(ExecTls {
                exec_slot,
                exec_epoch,
                bot_diag: BotDiag::NONE,
            })
        });
        READY_INBOX.with(|inbox| {
            inbox.borrow_mut().reset(cap);
        });
        Self {
            exec_slot,
            exec_epoch,
            prev_tls,
            slots: Vec::with_capacity(cap),
            free_list: Vec::with_capacity(cap),
            active_count: 0,
            remote_scratch: Vec::new(),
        }
    }

    /// 绑定 `mio::Waker`，使跨线程 `Waker::wake` 能立刻唤醒正在 `epoll_wait`/`kevent` 睡眠的主核。
    pub fn attach_poll_waker(&self, waker: Arc<mio::Waker>) {
        if let Some(slot) = remote_slots().get(self.exec_slot as usize)
            && let Ok(mut guard) = slot.poll_waker.lock()
        {
            *guard = Some(waker);
        }
    }

    /// 当前存活的异步任务总数。
    #[inline]
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// 放入一个新的 `!Send` 异步任务并立即加入本轮就绪队列（供单元测试直接调用）。
    #[cfg(test)]
    pub fn spawn(&mut self, fut: LocalFuture) -> u64 {
        self.spawn_inner(fut, None)
    }

    /// 放入一个附带持久化 Bot 诊断槽位的 `!Send` 任务：每次 `poll` 自动通过单次 TLS 写入恢复
    /// `bot_id`/`bot_index`/`stage`，无需外层 `DiagFuture` 包装与 `unsafe Pin` 投影。
    pub fn spawn_with_diag(&mut self, fut: LocalFuture, diag: Rc<Cell<BotDiag>>) -> u64 {
        self.spawn_inner(fut, Some(diag))
    }

    fn spawn_inner(&mut self, fut: LocalFuture, diag: Option<Rc<Cell<BotDiag>>>) -> u64 {
        let (index, generation) = if let Some(idx) = self.free_list.pop() {
            let slot = &mut self.slots[idx as usize];
            let next_gen = slot.generation.wrapping_add(1) & TASK_GEN_MASK;
            slot.generation = next_gen.max(1);
            slot.future = Some(fut);
            slot.diag = diag;
            (idx, slot.generation)
        } else {
            let idx = self.slots.len() as u32;
            assert!(
                idx <= TASK_INDEX_MASK,
                "单核 LocalExecutor 任务数超出 24 位上限"
            );
            self.slots.push(TaskSlot {
                future: Some(fut),
                diag,
                generation: 1,
            });
            (idx, 1)
        };
        self.active_count += 1;
        READY_INBOX.with(|inbox| {
            let mut q = inbox.borrow_mut();
            q.set_live_gen(index, generation);
            q.push_index_dedup(index);
        });
        pack_task_id(self.exec_slot, self.exec_epoch, index, generation)
    }

    /// 主动取消并销毁指定任务。
    #[cfg(test)]
    pub fn cancel(&mut self, task_id: u64) -> bool {
        if task_id == NO_TASK {
            return false;
        }
        let (exec_slot, exec_epoch, generation, idx) = unpack_task_id(task_id);
        if exec_slot != self.exec_slot || exec_epoch != self.exec_epoch {
            return false;
        }
        let Some(slot) = self.slots.get_mut(idx as usize) else {
            return false;
        };
        if slot.generation != generation || slot.future.is_none() {
            return false;
        }
        slot.future = None;
        slot.diag = None;
        let next_gen = slot.generation.wrapping_add(1) & TASK_GEN_MASK;
        slot.generation = next_gen.max(1);
        READY_INBOX.with(|inbox| inbox.borrow_mut().set_live_gen(idx, 0));
        self.free_list.push(idx);
        self.active_count -= 1;
        true
    }

    /// 批量唤醒一组来自时间轮的原生 `task_id`（整批只做 1 次 TLS + `RefCell` 借用）。
    #[inline]
    pub fn wake_local_batch(&self, task_ids: &[u64]) {
        if task_ids.is_empty() {
            return;
        }
        let my_slot = self.exec_slot;
        let my_epoch = self.exec_epoch;
        READY_INBOX.with(|inbox| {
            let mut q = inbox.borrow_mut();
            for &task_id in task_ids {
                q.wake_id(my_slot, my_epoch, task_id);
            }
        });
    }

    /// 唤醒所有当前存活任务（用于优雅停止信号广播）。
    pub fn wake_all(&self) {
        READY_INBOX.with(|inbox| {
            let mut q = inbox.borrow_mut();
            for (idx, slot) in self.slots.iter().enumerate() {
                if slot.future.is_some() {
                    q.push_index_dedup(idx as u32);
                }
            }
        });
    }

    /// 将跨线程投递到本执行器的唤醒排空到本地 FIFO 队列（严格过滤过期代数，溢出时补唤醒全部存活任务）。
    #[inline]
    fn drain_remote_wakes(&mut self) {
        let Some(slot) = remote_slots().get(self.exec_slot as usize) else {
            return;
        };
        if !slot.has_pending.load(Ordering::Acquire) {
            return;
        }
        self.remote_scratch.clear();
        let mut overflowed = false;
        if let Ok(mut q) = slot.inbox.lock() {
            std::mem::swap(&mut *q, &mut self.remote_scratch);
            overflowed = slot.overflowed.swap(false, Ordering::AcqRel);
            slot.has_pending.store(false, Ordering::Release);
        }
        if overflowed {
            self.remote_scratch.clear();
            self.wake_all();
            return;
        }
        if !self.remote_scratch.is_empty() {
            let my_slot = self.exec_slot;
            let my_epoch = self.exec_epoch;
            READY_INBOX.with(|inbox| {
                let mut local = inbox.borrow_mut();
                for &task_id in &self.remote_scratch {
                    let (t_slot, t_epoch, t_gen, idx) = unpack_task_id(task_id);
                    if t_slot == my_slot && t_epoch == my_epoch {
                        local.push_if_live(idx, t_gen);
                    }
                }
            });
            self.remote_scratch.clear();
        }
    }

    /// 检查就绪队列（含跨线程收件箱）中是否仍有待调度任务。
    #[inline]
    pub fn has_ready(&self) -> bool {
        if let Some(slot) = remote_slots().get(self.exec_slot as usize)
            && slot.has_pending.load(Ordering::Acquire)
        {
            return true;
        }
        READY_INBOX.with(|inbox| !inbox.borrow().is_empty())
    }

    /// 清空全部残留任务（压测完全结束后释放资源）。
    pub fn clear_all(&mut self) {
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if slot.future.take().is_some() {
                slot.diag = None;
                let next_gen = slot.generation.wrapping_add(1) & TASK_GEN_MASK;
                slot.generation = next_gen.max(1);
                self.free_list.push(idx as u32);
            }
        }
        self.active_count = 0;
        READY_INBOX.with(|inbox| inbox.borrow_mut().reset(16));
    }

    /// 执行一轮批量 FIFO `poll`（不带慢 poll 监测，供单元测试直接调用）。
    #[cfg(test)]
    pub fn poll_ready(&mut self, max_polls: usize) -> usize {
        self.poll_ready_monitored(max_polls, 0, None, 0, |_| {}).0
    }

    /// 执行一轮批量 FIFO `poll` 并返回 `(实际 poll 次数, 批次结束单调纳秒时刻)`。
    ///
    /// - 当 `slow_threshold_ns > 0` 时，单次任务耗时取自该次 `Future::poll` 前后的单调时钟读数并精准归属到对应 Bot；
    ///   批次结束（含慢 `poll` 回调与已完成任务槽回收）后统一取批次结束时刻返给主循环复用；
    /// - 当 `slow_threshold_ns == 0` 时全程零时钟读取（直接回传 `batch_start_ns`）。
    pub fn poll_ready_monitored<F>(
        &mut self,
        max_polls: usize,
        batch_start_ns: u64,
        clock: Option<&Clock>,
        slow_threshold_ns: u64,
        mut on_slow_poll: F,
    ) -> (usize, u64)
    where
        F: FnMut(SlowPollEvent),
    {
        self.drain_remote_wakes();

        let initial_len = READY_INBOX.with(|inbox| inbox.borrow().queue.len());
        let budget = max_polls.min(initial_len);
        if budget == 0 {
            return (0, batch_start_ns);
        }

        let monitor_slow = clock.is_some() && slow_threshold_ns > 0;
        let base_tls = ExecTls {
            exec_slot: self.exec_slot,
            exec_epoch: self.exec_epoch,
            bot_diag: BotDiag::NONE,
        };

        // 链式单读计时：批初取一次基线，此后每次 poll 仅在返回后读 1 次时钟（较双读减半），
        // 避免首任务把前序集群/时间轮工作算成自身慢 poll。
        let mut polled = 0usize;
        let mut prev_ns = if monitor_slow && let Some(clk) = clock {
            clk.now_ns()
        } else {
            batch_start_ns
        };

        while polled < budget {
            let Some(idx) = READY_INBOX.with(|inbox| inbox.borrow_mut().pop_front()) else {
                break;
            };
            let Some(slot) = self.slots.get_mut(idx as usize) else {
                continue;
            };
            let Some(mut fut) = slot.future.take() else {
                continue;
            };
            let generation = slot.generation;
            let init_diag = slot.diag.as_ref().map_or(BotDiag::NONE, |d| d.get());
            let task_id = pack_task_id(self.exec_slot, self.exec_epoch, idx, generation);

            let waker = waker_for_task(task_id);
            let mut cx = Context::from_waker(&waker);
            EXEC_TLS.with(|c| {
                c.set(ExecTls {
                    exec_slot: self.exec_slot,
                    exec_epoch: self.exec_epoch,
                    bot_diag: init_diag,
                });
            });
            let res = {
                let _coop_guard = crate::runtime::coop::enter_executor_poll();
                fut.as_mut().poll(&mut cx)
            };
            let diag = EXEC_TLS.with(|c| c.replace(base_tls).bot_diag);
            polled += 1;

            if monitor_slow && let Some(clk) = clock {
                let poll_end_ns = clk.now_ns();
                let elapsed = poll_end_ns.saturating_sub(prev_ns);
                prev_ns = poll_end_ns;
                if elapsed >= slow_threshold_ns {
                    on_slow_poll(SlowPollEvent {
                        diag,
                        elapsed_ns: elapsed,
                    });
                }
            }

            match res {
                Poll::Ready(()) => {
                    let slot = &mut self.slots[idx as usize];
                    slot.diag = None;
                    let next_gen = slot.generation.wrapping_add(1) & TASK_GEN_MASK;
                    slot.generation = next_gen.max(1);
                    READY_INBOX.with(|inbox| inbox.borrow_mut().set_live_gen(idx, 0));
                    self.free_list.push(idx);
                    self.active_count -= 1;
                }
                Poll::Pending => {
                    let slot = &mut self.slots[idx as usize];
                    if slot.generation == generation {
                        slot.future = Some(fut);
                    }
                }
            }
        }

        (polled, prev_ns)
    }
}

impl Drop for LocalExecutor {
    fn drop(&mut self) {
        self.clear_all();
        EXEC_TLS.with(|c| c.set(self.prev_tls));
        release_exec_slot(self.exec_slot);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn executor_runs_local_nonsend_futures_with_zero_alloc_waker() {
        let mut exec = LocalExecutor::with_capacity(16);
        let counter = Rc::new(Cell::new(0u32));
        let c1 = Rc::clone(&counter);

        exec.spawn(Box::pin(async move {
            c1.set(c1.get() + 1);
            let mut yielded = false;
            std::future::poll_fn(|cx| {
                assert!(extract_native_task_id(cx.waker()).is_some());
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    // 重复唤醒多次应被位图 O(1) 去重，仅重新入队 1 次。
                    cx.waker().wake_by_ref();
                    cx.waker().wake_by_ref();
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
            c1.set(c1.get() + 10);
        }));

        assert_eq!(exec.active_count(), 1);
        assert_eq!(exec.poll_ready(16), 1);
        assert_eq!(counter.get(), 1);
        assert_eq!(exec.poll_ready(16), 1);
        assert_eq!(counter.get(), 11);
        assert_eq!(exec.active_count(), 0);

        let tid = exec.spawn(Box::pin(std::future::pending::<()>()));
        assert_eq!(exec.active_count(), 1);
        assert!(exec.cancel(tid));
        assert!(!exec.cancel(tid));
        assert_eq!(exec.active_count(), 0);
    }

    #[test]
    fn executor_slot_reuse_and_stale_waker_never_drop_new_generation_wake() {
        let mut exec = LocalExecutor::with_capacity(8);
        let stale_waker_slot = Rc::new(RefCell::new(None::<Waker>));
        let sw = Rc::clone(&stale_waker_slot);

        // 1. gen=1 在返回 Ready 前自我唤醒并泄露旧 Waker。
        exec.spawn(Box::pin(std::future::poll_fn(move |cx| {
            *sw.borrow_mut() = Some(cx.waker().clone());
            cx.waker().wake_by_ref();
            Poll::Ready(())
        })));
        assert_eq!(exec.poll_ready(8), 1);
        assert_eq!(exec.active_count(), 0);

        // 2. 在旧队列项尚未出队前立刻复用同槽创建 gen=2，并用旧 Waker 反复干扰。
        let ran = Rc::new(Cell::new(false));
        let ran_c = Rc::clone(&ran);
        exec.spawn(Box::pin(async move {
            ran_c.set(true);
        }));
        if let Some(old_w) = stale_waker_slot.borrow().as_ref() {
            old_w.wake_by_ref();
        }

        // gen=2 必须正常执行完毕，绝不能被旧代位图吞掉唤醒。
        exec.poll_ready(8);
        assert!(ran.get());
        assert_eq!(exec.active_count(), 0);

        // 3. 跨线程旧 Waker + 新代唤醒同批到达时，旧 Waker 不得吞掉新代唤醒。
        let gen3_waker_cell = Rc::new(RefCell::new(None::<Waker>));
        let gw = Rc::clone(&gen3_waker_cell);
        let gen3_done = Rc::new(Cell::new(false));
        let gd = Rc::clone(&gen3_done);
        exec.spawn(Box::pin(std::future::poll_fn(move |cx| {
            if gw.borrow().is_none() {
                *gw.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            } else {
                gd.set(true);
                Poll::Ready(())
            }
        })));
        assert_eq!(exec.poll_ready(8), 1);
        assert!(!gen3_done.get());

        let old_w = stale_waker_slot.borrow().clone().unwrap();
        let new_w = gen3_waker_cell.borrow().clone().unwrap();
        thread::spawn(move || {
            old_w.wake();
            new_w.wake();
        })
        .join()
        .unwrap();

        exec.poll_ready(8);
        assert!(gen3_done.get());
        assert_eq!(exec.active_count(), 0);
    }

    #[test]
    fn executor_routes_cross_thread_waker_safely_and_isolates_dropped_epoch() {
        let leaked_old_waker: Waker;
        {
            let mut exec = LocalExecutor::with_capacity(8);
            let done = Rc::new(Cell::new(false));
            let done_c = Rc::clone(&done);
            let (tx, rx) = mpsc::channel::<Waker>();

            exec.spawn(Box::pin(async move {
                let mut sent = false;
                std::future::poll_fn(|cx| {
                    if !sent {
                        sent = true;
                        tx.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                done_c.set(true);
            }));

            exec.poll_ready(8);
            assert!(!done.get());

            let waker = rx.recv().unwrap();
            leaked_old_waker = waker.clone();
            thread::spawn(move || {
                waker.wake();
            })
            .join()
            .unwrap();

            assert!(exec.has_ready());
            exec.poll_ready(8);
            assert!(done.get());
            assert_eq!(exec.active_count(), 0);
        }

        // 新建执行器复用同槽位，旧执行器泄露的 Waker 不得唤醒新实例中的任务。
        let mut exec2 = LocalExecutor::with_capacity(8);
        let polls = Rc::new(Cell::new(0u32));
        let p2 = Rc::clone(&polls);
        exec2.spawn(Box::pin(std::future::poll_fn(move |_| {
            p2.set(p2.get() + 1);
            Poll::Pending
        })));
        exec2.poll_ready(8);
        assert_eq!(polls.get(), 1);

        leaked_old_waker.wake_by_ref();
        assert!(!exec2.has_ready());
        exec2.poll_ready(8);
        assert_eq!(polls.get(), 1);
    }
}
