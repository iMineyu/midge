//! 执行器级协作式单核公平让出预算（仿 Tokio coop，单核零原子、零堆分配）。
//!
//! 每次 `LocalExecutor` 轮询单个任务前重置一次本轮操作点数与字节配额；
//! TCP / UDP / HTTP / TLS / WS / Duplex 统一扣点与扣字节，耗尽后 `yield_once().await` 让出调度权，
//! 彻底取代跨层手动透传的多套 `Poll*Budget` / `PollEpochFuture`。

use std::cell::Cell;

/// 单次 task `poll` 内默认操作点数预算（覆盖读、跳包、控制帧、HTTP chunk、duplex 迭代）。
pub(crate) const COOP_OPS_PER_POLL: usize = 64;
/// 单次 task `poll` 内默认字节吞吐预算（256 KiB，覆盖读写、流式跳包与流式掩码）。
pub(crate) const COOP_BYTES_PER_POLL: usize = 256 * 1024;

#[derive(Clone, Copy, Debug)]
struct CoopBudget {
    ops_rem: usize,
    bytes_rem: usize,
    in_executor: bool,
}

impl CoopBudget {
    const FULL: Self = Self {
        ops_rem: COOP_OPS_PER_POLL,
        bytes_rem: COOP_BYTES_PER_POLL,
        in_executor: false,
    };
}

thread_local! {
    static COOP: Cell<CoopBudget> = const { Cell::new(CoopBudget::FULL) };
}

/// 执行器单次 `poll` 作用域守卫：进入时重置协作预算并标记处于执行器轮询内，退出时恢复。
pub(crate) struct ExecutorPollGuard {
    prev_in_executor: bool,
}

impl Drop for ExecutorPollGuard {
    #[inline]
    fn drop(&mut self) {
        COOP.with(|c| {
            let mut b = c.get();
            b.in_executor = self.prev_in_executor;
            c.set(b);
        });
    }
}

/// 在每次 `LocalExecutor` 轮询单个任务前重置本轮协作式预算。
#[inline]
pub(crate) fn enter_executor_poll() -> ExecutorPollGuard {
    let prev_in_executor = COOP.with(|c| {
        let prev = c.get().in_executor;
        c.set(CoopBudget {
            ops_rem: COOP_OPS_PER_POLL,
            bytes_rem: COOP_BYTES_PER_POLL,
            in_executor: true,
        });
        prev
    });
    ExecutorPollGuard { prev_in_executor }
}

/// 供 `YieldOnceFuture` / 预算让出点在下次 `poll` 恢复时调用：
/// 执行器内已由 `enter_executor_poll()` 重置，此处无操作；执行器外（单测手动 poll）自动补齐重置，避免死循环。
#[inline]
pub(crate) fn on_yield_resume() {
    COOP.with(|c| {
        let b = c.get();
        if !b.in_executor {
            c.set(CoopBudget::FULL);
        }
    });
}

/// 手动重置当前轮次协作式预算（单测或外部驱动使用）。
#[cfg(test)]
#[allow(dead_code)]
#[inline]
pub(crate) fn reset_for_poll() {
    COOP.with(|c| {
        let in_executor = c.get().in_executor;
        c.set(CoopBudget {
            ops_rem: COOP_OPS_PER_POLL,
            bytes_rem: COOP_BYTES_PER_POLL,
            in_executor,
        });
    });
}

/// 返回本轮剩余字节预算。
#[inline]
pub(crate) fn bytes_remaining() -> usize {
    COOP.with(|c| c.get().bytes_rem)
}

/// 本轮操作点数或字节配额是否已耗尽。
#[inline]
pub(crate) fn is_exhausted() -> bool {
    COOP.with(|c| {
        let b = c.get();
        b.ops_rem == 0 || b.bytes_rem == 0
    })
}

/// 扣减本轮操作点数与字节预算（饱和减法，永不下溢）。
#[inline]
pub(crate) fn consume(ops: usize, bytes: usize) {
    COOP.with(|c| {
        let mut b = c.get();
        b.ops_rem = b.ops_rem.saturating_sub(ops);
        b.bytes_rem = b.bytes_rem.saturating_sub(bytes);
        c.set(b);
    });
}

/// 仅扣减操作点数。
#[inline]
pub(crate) fn consume_ops(ops: usize) {
    consume(ops, 0);
}

/// 仅扣减字节配额。
#[inline]
pub(crate) fn consume_bytes(bytes: usize) {
    consume(0, bytes);
}

/// 单测辅助：直接设置当前轮次剩余预算，用于确定性验证让出边界。
#[cfg(test)]
#[allow(dead_code)]
#[inline]
pub(crate) fn set_remaining_for_test(ops_rem: usize, bytes_rem: usize) {
    COOP.with(|c| {
        let in_executor = c.get().in_executor;
        c.set(CoopBudget {
            ops_rem,
            bytes_rem,
            in_executor,
        });
    });
}
