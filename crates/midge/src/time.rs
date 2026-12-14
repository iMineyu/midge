//! 高性能单调时钟、两级分层时间轮、相位打散调度器与核内无锁限速器。
//!
//! 所有结构均面向单核无锁执行环境设计，热路径零堆分配。

use std::task::Waker;
use std::time::{Duration, Instant};

const NANOS_PER_MS: u64 = 1_000_000;
const WHEEL_L0_BITS: u32 = 10; // 1024 槽 * 1ms = 1024ms
const WHEEL_L0_SIZE: usize = 1 << WHEEL_L0_BITS;
const WHEEL_L0_MASK: u64 = (WHEEL_L0_SIZE as u64) - 1;
const WHEEL_L0_WORDS: usize = WHEEL_L0_SIZE / 64;

const WHEEL_L1_BITS: u32 = 8; // 256 槽 * 1024ms ≈ 262s
const WHEEL_L1_SIZE: usize = 1 << WHEEL_L1_BITS;
const WHEEL_L1_MASK: u64 = (WHEEL_L1_SIZE as u64) - 1;
const WHEEL_L1_WORDS: usize = WHEEL_L1_SIZE / 64;

const NONE_IDX: u32 = u32::MAX;

/// 相对引擎启动时刻的单调时钟（纳秒精度）。
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    origin: Instant,
}

impl Clock {
    /// 以当前时刻为起点创建单调时钟。
    #[inline]
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    /// 获取自时钟创建以来的单调纳秒数。
    #[inline]
    pub fn now_ns(&self) -> u64 {
        let elapsed = self.origin.elapsed();
        elapsed
            .as_secs()
            .saturating_mul(1_000_000_000)
            .saturating_add(u64::from(elapsed.subsec_nanos()))
    }
}

impl Default for Clock {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

/// 紧凑 8 字节定时器句柄（4 字节槽位索引 + 4 字节代数，防取消错位）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimerHandle {
    pub(crate) index: u32,
    pub(crate) generation: u32,
}

/// 时间轮内部节点（严格 32 字节，每条 64B 缓存行精确装 2 个节点，零跨行、零指针散列分配）。
#[derive(Debug)]
#[repr(align(32))]
struct TimerNode {
    deadline_ms: u64,
    task_id: u64,
    generation: u32,
    prev: u32,
    next: u32,
    bucket_idx: u16,
    bucket_kind: u8, // 0 = L0, 1 = L1, 2 = overflow
    active: bool,
}

// 静态门禁断言：确保 `TimerNode` 严格保持 32 字节（2 节点 / 64B L1 Cache Line）。
const _: () = assert!(
    std::mem::size_of::<TimerNode>() == 32,
    "TimerNode 体积偏离 32 字节缓存行对齐预算，请检查字段"
);

/// 核内无锁两级分层时间轮（毫秒级精度，64 位占位位图 O(1) 探槽与空槽跳转，零堆分配）。
pub struct TimingWheel {
    current_ms: u64,
    /// `current_ms` 所在毫秒窗口的结束纳秒边界，供同毫秒快路径零除法直接跳过。
    current_ms_end_ns: u64,
    /// L0 1024 槽的 128B 占位位图（常驻 2 条 L1 Cache Line）。
    l0_occ: [u64; WHEEL_L0_WORDS],
    /// L1 256 槽的 32B 占位位图。
    l1_occ: [u64; WHEEL_L1_WORDS],
    l0: [u32; WHEEL_L0_SIZE],
    l1: [u32; WHEEL_L1_SIZE],
    overflow_head: u32,
    nodes: Vec<TimerNode>,
    /// 仅在子 Future 组合子（如 `FuturesUnordered`）传入自定义 `Waker` 时按需使用的旁路槽，
    /// 常规原生任务路径全程零访问、零分配。
    ext_wakers: Vec<Option<Waker>>,
    free_head: u32,
    active_count: usize,
}

impl TimingWheel {
    /// 创建时间轮并预分配指定数量的定时器槽位。
    pub fn with_capacity(start_ns: u64, prealloc: usize) -> Self {
        let current_ms = start_ns / NANOS_PER_MS;
        Self {
            current_ms,
            current_ms_end_ns: current_ms.saturating_add(1).saturating_mul(NANOS_PER_MS),
            l0_occ: [0u64; WHEEL_L0_WORDS],
            l1_occ: [0u64; WHEEL_L1_WORDS],
            l0: [NONE_IDX; WHEEL_L0_SIZE],
            l1: [NONE_IDX; WHEEL_L1_SIZE],
            overflow_head: NONE_IDX,
            nodes: Vec::with_capacity(prealloc),
            ext_wakers: Vec::new(),
            free_head: NONE_IDX,
            active_count: 0,
        }
    }

    #[inline]
    fn set_l0_occ(&mut self, slot: usize) {
        self.l0_occ[slot >> 6] |= 1u64 << (slot & 63);
    }

    #[inline]
    fn clear_l0_occ(&mut self, slot: usize) {
        self.l0_occ[slot >> 6] &= !(1u64 << (slot & 63));
    }

    #[inline]
    fn is_l0_occ(&self, slot: usize) -> bool {
        (self.l0_occ[slot >> 6] & (1u64 << (slot & 63))) != 0
    }

    #[inline]
    fn set_l1_occ(&mut self, slot: usize) {
        self.l1_occ[slot >> 6] |= 1u64 << (slot & 63);
    }

    #[inline]
    fn clear_l1_occ(&mut self, slot: usize) {
        self.l1_occ[slot >> 6] &= !(1u64 << (slot & 63));
    }

    /// 通过 64 位位图在 `start_slot` 起 `0..=max_delta` 范围内 O(1) 查找最近非空 L0 槽偏移。
    #[inline]
    fn next_occupied_l0_delta(&self, start_slot: usize, max_delta: u64) -> Option<u64> {
        let limit = max_delta.min((WHEEL_L0_SIZE - 1) as u64);
        let mut checked = 0u64;
        let mut slot = start_slot & (WHEEL_L0_SIZE - 1);
        while checked <= limit {
            let word_idx = slot >> 6;
            let bit_off = slot & 63;
            let word = self.l0_occ[word_idx] >> bit_off;
            if word != 0 {
                let delta = checked + u64::from(word.trailing_zeros());
                return if delta <= limit { Some(delta) } else { None };
            }
            let bits_in_word = (64 - bit_off) as u64;
            checked += bits_in_word;
            slot = (slot + bits_in_word as usize) & (WHEEL_L0_SIZE - 1);
        }
        None
    }

    #[inline]
    fn drain_l0_slot(
        &mut self,
        slot_idx: usize,
        expired_tasks: &mut Vec<u64>,
        expired_wakers: &mut Vec<Waker>,
    ) {
        let mut cur = self.l0[slot_idx];
        self.l0[slot_idx] = NONE_IDX;
        self.clear_l0_occ(slot_idx);

        while cur != NONE_IDX {
            let next = self.nodes[cur as usize].next;
            let task_id = self.nodes[cur as usize].task_id;
            if task_id != 0 {
                expired_tasks.push(task_id);
            } else if (cur as usize) < self.ext_wakers.len()
                && let Some(waker) = self.ext_wakers[cur as usize].take()
            {
                expired_wakers.push(waker);
            }
            self.free_node(cur);
            self.active_count -= 1;
            cur = next;
        }
    }

    /// 当前活跃定时器数量。
    #[inline]
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// 注册一个在 `deadline_ns` 到期的定时器，到期后产出关联的原生 `task_id`（零分配快路径）。
    pub fn schedule(&mut self, deadline_ns: u64, task_id: u64) -> TimerHandle {
        let deadline_ms = deadline_ns.div_ceil(NANOS_PER_MS);
        let idx = self.alloc_node(deadline_ms, task_id);
        if (idx as usize) < self.ext_wakers.len() {
            self.ext_wakers[idx as usize] = None;
        }
        let generation = self.nodes[idx as usize].generation;
        self.insert_node(idx, deadline_ms);
        self.active_count += 1;
        TimerHandle {
            index: idx,
            generation,
        }
    }

    /// 注册一个使用外部自定义 `Waker` 的定时器（供 `FuturesUnordered` 等组合子兼容）。
    pub fn schedule_waker(&mut self, deadline_ns: u64, waker: Waker) -> TimerHandle {
        let deadline_ms = deadline_ns.div_ceil(NANOS_PER_MS);
        let idx = self.alloc_node(deadline_ms, 0);
        let pos = idx as usize;
        if self.ext_wakers.len() <= pos {
            self.ext_wakers.resize_with(pos + 1, || None);
        }
        self.ext_wakers[pos] = Some(waker);
        let generation = self.nodes[pos].generation;
        self.insert_node(idx, deadline_ms);
        self.active_count += 1;
        TimerHandle {
            index: idx,
            generation,
        }
    }

    /// O(1) 取消指定定时器（句柄过期或已触发时安全忽略）。
    pub fn cancel(&mut self, handle: TimerHandle) -> bool {
        let idx = handle.index as usize;
        if idx >= self.nodes.len() {
            return false;
        }
        let node = &self.nodes[idx];
        if !node.active || node.generation != handle.generation {
            return false;
        }
        if idx < self.ext_wakers.len() {
            self.ext_wakers[idx] = None;
        }
        self.unlink_node(handle.index);
        self.free_node(handle.index);
        self.active_count -= 1;
        true
    }

    /// 将时间轮推进到 `now_ns`，把所有到期定时器的原生 `task_id` 与外部 `Waker` 分别写出。
    ///
    /// - 同毫秒无到期快路径：1 次比较 + 1 次位测试，零除法、零 4 KiB L0 数组访问；
    /// - 跨毫秒推进：利用 64 位占位位图按空槽直接跳转，同时精准停靠每个 L0→L1 级联边界。
    #[inline]
    pub fn advance(
        &mut self,
        now_ns: u64,
        expired_tasks: &mut Vec<u64>,
        expired_wakers: &mut Vec<Waker>,
    ) {
        if now_ns < self.current_ms_end_ns {
            let slot_idx = (self.current_ms & WHEEL_L0_MASK) as usize;
            if self.is_l0_occ(slot_idx) {
                self.drain_l0_slot(slot_idx, expired_tasks, expired_wakers);
            }
            return;
        }
        self.advance_slow(now_ns, expired_tasks, expired_wakers);
    }

    fn advance_slow(
        &mut self,
        now_ns: u64,
        expired_tasks: &mut Vec<u64>,
        expired_wakers: &mut Vec<Waker>,
    ) {
        let target_ms = now_ns / NANOS_PER_MS;
        loop {
            let slot_idx = (self.current_ms & WHEEL_L0_MASK) as usize;
            if self.is_l0_occ(slot_idx) {
                self.drain_l0_slot(slot_idx, expired_tasks, expired_wakers);
            }

            if self.current_ms >= target_ms {
                break;
            }

            let start = self.current_ms + 1;
            let start_slot = (start & WHEEL_L0_MASK) as usize;
            if start_slot == 0 {
                // 刚好抵达 L0→L1 级联边界，先下放 L1（必要时下放 overflow）再继续处理当前槽。
                self.current_ms = start;
                let l1_slot = ((self.current_ms >> WHEEL_L0_BITS) & WHEEL_L1_MASK) as usize;
                self.cascade_l1(l1_slot);
                if l1_slot == 0 {
                    self.cascade_overflow();
                }
                continue;
            }

            let slots_to_boundary = (WHEEL_L0_SIZE - start_slot) as u64;
            let rem = target_ms - start;
            if rem < slots_to_boundary {
                if let Some(d) = self.next_occupied_l0_delta(start_slot, rem) {
                    self.current_ms = start + d;
                } else {
                    self.current_ms = target_ms;
                    break;
                }
            } else if let Some(d) = self.next_occupied_l0_delta(start_slot, slots_to_boundary - 1) {
                self.current_ms = start + d;
            } else {
                // 跳过本周期尾部空槽，精准落到下一个 L0→L1 级联边界。
                self.current_ms = start + slots_to_boundary;
                let l1_slot = ((self.current_ms >> WHEEL_L0_BITS) & WHEEL_L1_MASK) as usize;
                self.cascade_l1(l1_slot);
                if l1_slot == 0 {
                    self.cascade_overflow();
                }
            }
        }
        self.current_ms_end_ns = self
            .current_ms
            .saturating_add(1)
            .saturating_mul(NANOS_PER_MS);
    }

    /// 通过 4 字 L1 占位位图在 `start_l1` 起 `0..=max_steps` 范围内 O(1) 查找最近非空 L1 槽偏移。
    #[inline]
    fn next_occupied_l1_step(&self, start_l1: usize, max_steps: u64) -> Option<u64> {
        let limit = max_steps.min((WHEEL_L1_SIZE - 1) as u64);
        let mut checked = 0u64;
        let mut slot = start_l1 & (WHEEL_L1_SIZE - 1);
        while checked <= limit {
            let word_idx = slot >> 6;
            let bit_off = slot & 63;
            let word = self.l1_occ[word_idx] >> bit_off;
            if word != 0 {
                let step = checked + u64::from(word.trailing_zeros());
                return if step <= limit { Some(step) } else { None };
            }
            let bits_in_word = (64 - bit_off) as u64;
            checked += bits_in_word;
            slot = (slot + bits_in_word as usize) & (WHEEL_L1_SIZE - 1);
        }
        None
    }

    /// 估算距离下一次最近定时器的毫秒级建议 `poll` 超时上限（O(1) 位图探槽）。
    #[inline]
    pub fn next_poll_timeout(&self, max_timeout: Duration) -> Duration {
        self.next_poll_timeout_ns(self.current_ms.saturating_mul(NANOS_PER_MS), max_timeout)
    }

    /// 结合当前精确纳秒时刻 `now_ns` 计算距离下一次最近定时器的精确亚毫秒级 `poll` 超时上限
    ///（按绝对截止终点 `now_ns + max_timeout` 搜索全部 L0 与多级 L1/overflow 级联边界，绝不睡过头）。
    #[inline]
    pub fn next_poll_timeout_ns(&self, now_ns: u64, max_timeout: Duration) -> Duration {
        if self.active_count == 0 || max_timeout.is_zero() {
            return max_timeout;
        }
        let max_ns = max_timeout.as_nanos().min(u128::from(u64::MAX)) as u64;
        let end_ns = now_ns.saturating_add(max_ns);
        let end_ms = end_ns / NANOS_PER_MS;
        let total_ms_span = end_ms.saturating_sub(self.current_ms);

        let cur_slot = (self.current_ms & WHEEL_L0_MASK) as usize;
        // 1. 搜索整个 L0 覆盖范围（0..=min(total_ms_span, 1023)，支持跨 1024 环绕槽位）。
        let l0_delta = self.next_occupied_l0_delta(cur_slot, total_ms_span);

        // 2. 搜索所有落入 [current_ms + 1, end_ms] 内的 L0→L1（及 overflow）级联边界。
        let first_boundary_delta = (WHEEL_L0_SIZE - cur_slot) as u64;
        let l1_delta = if first_boundary_delta <= total_ms_span {
            let first_boundary_ms = self.current_ms.saturating_add(first_boundary_delta);
            let l1_start = ((first_boundary_ms >> WHEEL_L0_BITS) & WHEEL_L1_MASK) as usize;
            let max_l1_steps = (total_ms_span - first_boundary_delta) >> WHEEL_L0_BITS;

            let occ_step = self.next_occupied_l1_step(l1_start, max_l1_steps);
            let overflow_step = if self.overflow_head != NONE_IDX {
                let to_zero = if l1_start == 0 {
                    0u64
                } else {
                    (WHEEL_L1_SIZE - l1_start) as u64
                };
                if to_zero <= max_l1_steps {
                    Some(to_zero)
                } else {
                    None
                }
            } else {
                None
            };

            let best_step = match (occ_step, overflow_step) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            best_step.map(|step| first_boundary_delta.saturating_add(step << WHEEL_L0_BITS))
        } else {
            None
        };

        let best_delta = match (l0_delta, l1_delta) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };

        match best_delta {
            Some(delta) => {
                let target_ns = self
                    .current_ms
                    .saturating_add(delta)
                    .saturating_mul(NANOS_PER_MS);
                Duration::from_nanos(target_ns.saturating_sub(now_ns)).min(max_timeout)
            }
            None => max_timeout,
        }
    }

    fn alloc_node(&mut self, deadline_ms: u64, task_id: u64) -> u32 {
        if self.free_head != NONE_IDX {
            let idx = self.free_head;
            let node = &mut self.nodes[idx as usize];
            self.free_head = node.next;
            node.generation = node.generation.wrapping_add(1).max(1);
            node.active = true;
            node.deadline_ms = deadline_ms;
            node.task_id = task_id;
            node.prev = NONE_IDX;
            node.next = NONE_IDX;
            idx
        } else {
            let idx = self.nodes.len() as u32;
            self.nodes.push(TimerNode {
                deadline_ms,
                task_id,
                generation: 1,
                prev: NONE_IDX,
                next: NONE_IDX,
                bucket_idx: 0,
                bucket_kind: 0,
                active: true,
            });
            idx
        }
    }

    fn free_node(&mut self, idx: u32) {
        let node = &mut self.nodes[idx as usize];
        node.active = false;
        node.prev = NONE_IDX;
        node.next = self.free_head;
        self.free_head = idx;
    }

    fn insert_node(&mut self, idx: u32, deadline_ms: u64) {
        let effective_ms = deadline_ms.max(self.current_ms);
        let delta = effective_ms - self.current_ms;
        if delta < WHEEL_L0_SIZE as u64 {
            let slot = (effective_ms & WHEEL_L0_MASK) as usize;
            self.link_into_head(idx, 0, slot as u16);
        } else if delta < (WHEEL_L0_SIZE * WHEEL_L1_SIZE) as u64 {
            let slot = ((effective_ms >> WHEEL_L0_BITS) & WHEEL_L1_MASK) as usize;
            self.link_into_head(idx, 1, slot as u16);
        } else {
            self.link_into_head(idx, 2, 0);
        }
    }

    fn link_into_head(&mut self, idx: u32, bucket_kind: u8, bucket_idx: u16) {
        let old_head = match bucket_kind {
            0 => self.l0[bucket_idx as usize],
            1 => self.l1[bucket_idx as usize],
            _ => self.overflow_head,
        };

        {
            let node = &mut self.nodes[idx as usize];
            node.bucket_kind = bucket_kind;
            node.bucket_idx = bucket_idx;
            node.prev = NONE_IDX;
            node.next = old_head;
        }
        if old_head != NONE_IDX {
            self.nodes[old_head as usize].prev = idx;
        }
        match bucket_kind {
            0 => {
                let b = bucket_idx as usize;
                self.l0[b] = idx;
                self.set_l0_occ(b);
            }
            1 => {
                let b = bucket_idx as usize;
                self.l1[b] = idx;
                self.set_l1_occ(b);
            }
            _ => self.overflow_head = idx,
        }
    }

    fn unlink_node(&mut self, idx: u32) {
        let (kind, bucket_idx, prev, next) = {
            let node = &self.nodes[idx as usize];
            (node.bucket_kind, node.bucket_idx, node.prev, node.next)
        };
        if prev != NONE_IDX {
            self.nodes[prev as usize].next = next;
        } else {
            match kind {
                0 => {
                    let b = bucket_idx as usize;
                    self.l0[b] = next;
                    if next == NONE_IDX {
                        self.clear_l0_occ(b);
                    }
                }
                1 => {
                    let b = bucket_idx as usize;
                    self.l1[b] = next;
                    if next == NONE_IDX {
                        self.clear_l1_occ(b);
                    }
                }
                _ => self.overflow_head = next,
            }
        }
        if next != NONE_IDX {
            self.nodes[next as usize].prev = prev;
        }
    }

    fn cascade_l1(&mut self, slot: usize) {
        let mut cur = self.l1[slot];
        if cur == NONE_IDX {
            return;
        }
        self.l1[slot] = NONE_IDX;
        self.clear_l1_occ(slot);
        while cur != NONE_IDX {
            let next = self.nodes[cur as usize].next;
            let deadline_ms = self.nodes[cur as usize].deadline_ms;
            self.insert_node(cur, deadline_ms);
            cur = next;
        }
    }

    fn cascade_overflow(&mut self) {
        let mut cur = self.overflow_head;
        self.overflow_head = NONE_IDX;
        while cur != NONE_IDX {
            let next = self.nodes[cur as usize].next;
            let deadline_ms = self.nodes[cur as usize].deadline_ms;
            self.insert_node(cur, deadline_ms);
            cur = next;
        }
    }
}

/// 轻量确定性伪随机数（XorShift64），用于相位微抖动与防重连风暴退避，零全局锁。
#[derive(Debug, Clone, Copy)]
pub struct FastRng {
    state: u64,
}

impl FastRng {
    /// 根据种子构造随机数生成器（自动避开 0 状态）。
    #[inline]
    pub const fn from_seed(seed: u64) -> Self {
        let mixed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xBF58_476D_1CE4_E5B9;
        Self {
            state: if mixed == 0 {
                0xCAFE_BABE_DEAD_BEEF
            } else {
                mixed
            },
        }
    }

    /// 生成下一个 `u64` 随机数。
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    /// 生成 `[0, bound)` 范围内的随机数。
    #[inline]
    pub fn next_bounded(&mut self, bound: u64) -> u64 {
        if bound <= 1 {
            return 0;
        }
        self.next_u64() % bound
    }
}

/// 消除周期性发包相位波动的确定性错峰调度器。
///
/// 原理：
/// 1. 各 Bot 的相位严格锚定在全局单调时钟网格 `k * interval + phase(bot_index)` 上，
///    彻底解耦于 `MIDGE_SPAWN_RATE` 与登录耗时，杜绝周期共振波峰；
/// 2. 后续每次触发沿理论槽位推进，消除业务处理耗时累积造成的相位漂移；
/// 3. 支持 `peek_deadline_ns` + `commit_tick` 两阶段提交，在 `select!` 取消时绝不跳拍。
#[derive(Debug, Clone, Copy)]
pub struct StaggeredSchedule {
    interval_ns: u64,
    jitter_ns: u64,
    next_base_ns: u64,
    pending_deadline_ns: Option<u64>,
    rng: FastRng,
}

impl StaggeredSchedule {
    /// 创建锚定到全局单调时钟零点的确定性错峰调度器。
    pub fn new(
        now_ns: u64,
        bot_index: u32,
        total_bots: u32,
        interval: Duration,
        jitter: Duration,
    ) -> Self {
        let interval_ns = (interval.as_nanos().min(u128::from(u64::MAX)) as u64).max(1);
        let jitter_ns = (jitter.as_nanos().min(u128::from(u64::MAX)) as u64).min(interval_ns / 2);
        let denom = u128::from(total_bots.max(1));
        let phase_ns = ((u128::from(interval_ns) * u128::from(bot_index)) / denom) as u64;

        // 锚定到全局时钟网格：`k * interval_ns + phase_ns >= now_ns`。
        let rem = now_ns % interval_ns;
        let epoch_base = now_ns - rem;
        let first_base_ns = if phase_ns >= rem {
            epoch_base.saturating_add(phase_ns)
        } else {
            epoch_base
                .saturating_add(interval_ns)
                .saturating_add(phase_ns)
        };

        Self {
            interval_ns,
            jitter_ns,
            next_base_ns: first_base_ns,
            pending_deadline_ns: None,
            rng: FastRng::from_seed(u64::from(bot_index).wrapping_add(1)),
        }
    }

    /// 查看当前未提交的下一拍绝对截止时间（幂等，若在 `select!` 中被取消不会跳过本拍）。
    pub fn peek_deadline_ns(&mut self, now_ns: u64) -> u64 {
        if let Some(pending) = self.pending_deadline_ns {
            return pending;
        }
        // 若因短暂卡顿落后超过多个周期，直接跳到最近的未来理论槽位，避免追帧突发洪峰。
        if self.next_base_ns < now_ns {
            let behind = now_ns - self.next_base_ns;
            let missed_steps = behind / self.interval_ns + 1;
            self.next_base_ns = self
                .next_base_ns
                .saturating_add(missed_steps.saturating_mul(self.interval_ns));
        }

        let base = self.next_base_ns;
        let deadline = if self.jitter_ns == 0 {
            base
        } else {
            let span = self.jitter_ns.saturating_mul(2).saturating_add(1);
            let offset = self.rng.next_bounded(span);
            base.saturating_add(offset).saturating_sub(self.jitter_ns)
        };
        self.pending_deadline_ns = Some(deadline);
        deadline
    }

    /// 在当前拍真正等到完成后提交推进到下一理论槽位。
    #[inline]
    pub fn commit_tick(&mut self) {
        if self.pending_deadline_ns.take().is_some() {
            self.next_base_ns = self.next_base_ns.saturating_add(self.interval_ns);
        }
    }

    /// 计算并立即提交下一次触发时间戳（适用于确定消费该拍的非取消场景）。
    #[inline]
    pub fn next_deadline_ns(&mut self, now_ns: u64) -> u64 {
        let deadline = self.peek_deadline_ns(now_ns);
        self.commit_tick();
        deadline
    }
}

/// 核内无锁 GCRA（通用信元速率算法）平滑限速器。
///
/// 相比粗粒度每秒清零计数器，GCRA 能把请求严格均匀平滑到微秒级，防止整秒边界突发。
#[derive(Debug, Clone, Copy)]
pub struct RateLimiter {
    emission_interval_ns: u64,
    burst_tolerance_ns: u64,
    burst: u32,
    tat_ns: u64,
}

impl RateLimiter {
    /// 创建每秒允许 `rate_per_sec` 次操作的平滑限速器，`burst` 指定允许的瞬时突发令牌数（最小为 1）。
    pub fn new(rate_per_sec: f64, burst: u32) -> Self {
        let rate = rate_per_sec.max(0.001);
        let emission_interval_ns = ((1_000_000_000.0 / rate).round() as u64).max(1);
        let burst = burst.max(1);
        // 标准 GCRA 容差：`emission * (burst - 1)`，确保 burst=1 时 t=0 仅放行 1 次而非 2 次。
        let burst_tolerance_ns = emission_interval_ns.saturating_mul(u64::from(burst - 1));
        Self {
            emission_interval_ns,
            burst_tolerance_ns,
            burst,
            tat_ns: 0,
        }
    }

    /// 动态调整限速速率（供集群控制指令 `UpdateRate` 热更新）。
    pub fn update_rate(&mut self, rate_per_sec: f64) {
        let rate = rate_per_sec.max(0.001);
        self.emission_interval_ns = ((1_000_000_000.0 / rate).round() as u64).max(1);
        self.burst_tolerance_ns = self
            .emission_interval_ns
            .saturating_mul(u64::from(self.burst - 1));
    }

    /// 尝试立即获取一个许可；若超速则返回需等待的纳秒数。
    #[inline]
    pub fn try_acquire(&mut self, now_ns: u64) -> Result<(), u64> {
        let tat = self.tat_ns.max(now_ns);
        let allow_at = tat.saturating_sub(self.burst_tolerance_ns);
        if now_ns < allow_at {
            return Err(allow_at - now_ns);
        }
        self.tat_ns = tat.saturating_add(self.emission_interval_ns);
        Ok(())
    }

    /// 预约下一个许可并直接返回允许执行的绝对时间（O(1) FIFO 排队，彻底消除惊群效应）。
    #[inline]
    pub fn reserve(&mut self, now_ns: u64) -> u64 {
        let tat = self.tat_ns.max(now_ns);
        let allow_at = tat.saturating_sub(self.burst_tolerance_ns);
        self.tat_ns = tat.saturating_add(self.emission_interval_ns);
        allow_at.max(now_ns)
    }
}

/// 带随机抖动的指数退避（防止服务端瞬时抖动触发万人同步重连风暴）。
#[derive(Debug, Clone, Copy)]
pub struct JitteredBackoff {
    base_ms: u64,
    max_ms: u64,
    attempt: u32,
    rng: FastRng,
}

impl JitteredBackoff {
    /// 按 Bot ID 初始化抖动退避状态（自动防御 `0ms` 退避导致主循环死转）。
    pub const fn new(bot_id: u64, base_ms: u64, max_ms: u64) -> Self {
        let base = if base_ms == 0 { 100 } else { base_ms };
        let max = if max_ms < base { base } else { max_ms };
        Self {
            base_ms: base,
            max_ms: max,
            attempt: 0,
            rng: FastRng::from_seed(bot_id.wrapping_add(17)),
        }
    }

    /// 计算下一次重连等待时长（Full Jitter 策略，均匀分布于 `[exp/2, exp]`，保证永不为 0）。
    pub fn next_delay(&mut self) -> Duration {
        let shift = self.attempt.min(16);
        let exp = self.base_ms.saturating_mul(1u64 << shift).min(self.max_ms);
        self.attempt = self.attempt.saturating_add(1);
        let floor = (exp / 2).max(1);
        let jitter = self
            .rng
            .next_bounded(exp.saturating_sub(floor).saturating_add(1));
        Duration::from_millis(floor.saturating_add(jitter))
    }

    /// Bot 恢复稳定运行后重置退避计数。
    #[inline]
    pub fn reset(&mut self) {
        self.attempt = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timing_wheel_handles_l0_l1_overflow_and_cancel() {
        let mut wheel = TimingWheel::with_capacity(0, 64);
        let h_cancel = wheel.schedule(50 * NANOS_PER_MS, 100);
        let _h_l0 = wheel.schedule(10 * NANOS_PER_MS, 1);
        let _h_l1 = wheel.schedule(1500 * NANOS_PER_MS, 2);
        let _h_over = wheel.schedule(300_000 * NANOS_PER_MS, 3);

        assert_eq!(wheel.active_count(), 4);
        assert!(wheel.cancel(h_cancel));
        assert!(!wheel.cancel(h_cancel));
        assert_eq!(wheel.active_count(), 3);

        let mut fired = Vec::new();
        let mut wakers = Vec::new();
        wheel.advance(10 * NANOS_PER_MS, &mut fired, &mut wakers);
        assert_eq!(fired, vec![1]);

        // 验证跨越 L0->L1 边界时 next_poll_timeout 不会多睡 10ms 抖动。
        fired.clear();
        wheel.advance(1022 * NANOS_PER_MS, &mut fired, &mut wakers);
        assert!(fired.is_empty());
        assert_eq!(
            wheel.next_poll_timeout(Duration::from_millis(10)),
            Duration::from_millis(2)
        );

        wheel.advance(1500 * NANOS_PER_MS, &mut fired, &mut wakers);
        assert_eq!(fired, vec![2]);

        fired.clear();
        wheel.advance(300_000 * NANOS_PER_MS, &mut fired, &mut wakers);
        assert_eq!(fired, vec![3]);
        assert_eq!(wheel.active_count(), 0);
    }

    #[test]
    fn staggered_schedule_anchors_globally_and_survives_cancel() {
        let interval = Duration::from_millis(100);
        // 即使两个 Bot 创建时间受登录耗时影响相差 43ms，相位差依然严格锚定全局网格。
        let mut s0 = StaggeredSchedule::new(10 * NANOS_PER_MS, 0, 4, interval, Duration::ZERO);
        let mut s1 = StaggeredSchedule::new(53 * NANOS_PER_MS, 1, 4, interval, Duration::ZERO);
        let mut s2 = StaggeredSchedule::new(90 * NANOS_PER_MS, 2, 4, interval, Duration::ZERO);
        let mut s3 = StaggeredSchedule::new(15 * NANOS_PER_MS, 3, 4, interval, Duration::ZERO);

        assert_eq!(
            s0.next_deadline_ns(10 * NANOS_PER_MS) % (100 * NANOS_PER_MS),
            0
        );
        assert_eq!(
            s1.next_deadline_ns(53 * NANOS_PER_MS) % (100 * NANOS_PER_MS),
            25 * NANOS_PER_MS
        );
        assert_eq!(
            s2.next_deadline_ns(90 * NANOS_PER_MS) % (100 * NANOS_PER_MS),
            50 * NANOS_PER_MS
        );
        assert_eq!(
            s3.next_deadline_ns(15 * NANOS_PER_MS) % (100 * NANOS_PER_MS),
            75 * NANOS_PER_MS
        );

        // 验证取消不丢拍：未 commit_tick 时重复 peek 返回同一截止时间。
        let d_a = s0.peek_deadline_ns(105 * NANOS_PER_MS);
        let d_b = s0.peek_deadline_ns(110 * NANOS_PER_MS);
        assert_eq!(d_a, d_b);
        s0.commit_tick();
        let d_next = s0.peek_deadline_ns(200 * NANOS_PER_MS);
        assert_eq!(d_next, d_a + 100 * NANOS_PER_MS);
    }

    #[test]
    fn rate_limiter_gcra_burst_exact_and_reserve_fifo() {
        let mut rl = RateLimiter::new(10.0, 1); // 每 100ms 放行 1 次，burst=1
        assert_eq!(rl.try_acquire(0), Ok(()));
        // burst=1 时 t=0 第二次必须被限速（修复差一缺陷）。
        assert_eq!(rl.try_acquire(0), Err(100 * NANOS_PER_MS));
        assert_eq!(rl.try_acquire(100 * NANOS_PER_MS), Ok(()));

        // 验证 reserve 按 FIFO 为并发竞争者分派互不冲突的未来时间槽（无惊群）。
        let mut rl_fifo = RateLimiter::new(10.0, 1);
        assert_eq!(rl_fifo.reserve(0), 0);
        assert_eq!(rl_fifo.reserve(0), 100 * NANOS_PER_MS);
        assert_eq!(rl_fifo.reserve(0), 200 * NANOS_PER_MS);
    }

    #[test]
    fn zero_backoff_config_never_spins_at_zero_ms() {
        let mut b = JitteredBackoff::new(42, 0, 0);
        let d = b.next_delay();
        assert!(d >= Duration::from_millis(50) && d <= Duration::from_millis(100));
    }

    #[test]
    fn timing_wheel_bitmap_stays_consistent_across_cancel_wrap_and_subms_timeout() {
        let mut wheel = TimingWheel::with_capacity(1020 * NANOS_PER_MS, 64);
        let h_early = wheel.schedule(1022 * NANOS_PER_MS, 10);
        let _h_wrap = wheel.schedule(1027 * NANOS_PER_MS, 20);
        let h_cancel = wheel.schedule(1022 * NANOS_PER_MS, 30);

        // 在 1020.7ms 处查询，距离 1022.0ms 应精确返回 1.3ms，不向上取整为 2ms。
        assert_eq!(
            wheel.next_poll_timeout_ns(1020 * NANOS_PER_MS + 700_000, Duration::from_millis(10)),
            Duration::from_micros(1300)
        );

        // 取消同一槽中的两个定时器，L0 占位位图必须清除并跳转到跨 L0 边界的 1027ms。
        assert!(wheel.cancel(h_cancel));
        assert_eq!(
            wheel.next_poll_timeout(Duration::from_millis(10)),
            Duration::from_millis(2)
        );
        assert!(wheel.cancel(h_early));
        assert!(!wheel.is_l0_occ(1022));
        assert_eq!(
            wheel.next_poll_timeout(Duration::from_millis(10)),
            Duration::from_millis(7)
        );

        // 同毫秒快路径不触发、跨 1024 边界正确触发 1027ms 定时器。
        let mut fired = Vec::new();
        let mut wakers = Vec::new();
        wheel.advance(1020 * NANOS_PER_MS + 900_000, &mut fired, &mut wakers);
        assert!(fired.is_empty());
        wheel.advance(1028 * NANOS_PER_MS, &mut fired, &mut wakers);
        assert_eq!(fired, vec![20]);
        assert_eq!(wheel.active_count(), 0);
        assert_eq!(wheel.l0_occ, [0u64; WHEEL_L0_WORDS]);
        assert_eq!(wheel.l1_occ, [0u64; WHEEL_L1_WORDS]);

        // 回归验证 1：工作结束时刻 now_ns 领先于旧游标 current_ms，绝不睡过最近截止时间。
        let mut w_lag = TimingWheel::with_capacity(100 * NANOS_PER_MS, 16);
        w_lag.schedule(112 * NANOS_PER_MS, 1);
        assert_eq!(
            w_lag.next_poll_timeout_ns(108 * NANOS_PER_MS, Duration::from_millis(10)),
            Duration::from_millis(4)
        );

        // 回归验证 2：跨越多个 L1 边界（游标 0、唯一定时器在 2048ms、上限 3s）必须停靠在 2048ms 而非睡满 3s。
        let mut w_multi_l1 = TimingWheel::with_capacity(0, 16);
        w_multi_l1.schedule(2048 * NANOS_PER_MS, 2);
        assert_eq!(
            w_multi_l1.next_poll_timeout_ns(0, Duration::from_secs(3)),
            Duration::from_millis(2048)
        );
    }
}
