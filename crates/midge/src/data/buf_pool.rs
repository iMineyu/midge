//! 单核分级复用缓冲池（仿 `gnet` 思路：空闲连接 0 缓冲占用，仅半包/写背压按需借用，用完即还）。
//!
//! 分档策略：
//! - 小块档（<= 8 KiB）：最多缓存 `MAX_SMALL_POOLED` 个，高频半包/背压零分配复用；
//! - 大块档（> 8 KiB，上限 `max_buf_cap`）：最多缓存 `MAX_LARGE_POOLED` 个，超出直接归还 OS，
//!   避免偶发全量快照大包（如玩家家具/背包）把大块内存永久滞留在池内。

use crate::data::ReusableBuf;

const SMALL_TIER_BYTES: usize = 8 * 1024;
const MAX_SMALL_POOLED: usize = 256;
const MAX_LARGE_POOLED: usize = 8;

/// 单核无锁分级缓冲池。
#[derive(Debug)]
pub struct BufPool {
    max_buf_cap: usize,
    small_cap: usize,
    small_pool: Vec<ReusableBuf>,
    large_pool: Vec<ReusableBuf>,
    in_use_count: usize,
}

impl BufPool {
    /// 创建分级缓冲池，`max_buf_cap` 为单连接允许的硬容量上限。
    pub fn new(max_buf_cap: usize) -> Self {
        let cap = max_buf_cap.max(4096);
        let small_cap = cap.min(SMALL_TIER_BYTES);
        Self {
            max_buf_cap: cap,
            small_cap,
            small_pool: Vec::with_capacity(32),
            large_pool: Vec::with_capacity(MAX_LARGE_POOLED),
            in_use_count: 0,
        }
    }

    /// 借出一块至少容纳 `min_needed` 字节（不超过 `max_buf_cap`）的干净 `ReusableBuf`。
    #[inline]
    pub fn checkout(&mut self, min_needed: usize) -> ReusableBuf {
        self.in_use_count += 1;
        if min_needed <= self.small_cap {
            if let Some(mut buf) = self.small_pool.pop() {
                buf.clear();
                return buf;
            }
            return ReusableBuf::with_capacity(self.small_cap);
        }

        let target_cap = min_needed.min(self.max_buf_cap);
        if let Some(pos) = self
            .large_pool
            .iter()
            .position(|b| b.max_cap() >= target_cap)
        {
            let mut buf = self.large_pool.swap_remove(pos);
            buf.clear();
            return buf;
        }
        // 大块直接按 max_buf_cap 分配，避免同一连接半包反复跨档搬移。
        ReusableBuf::with_capacity(self.max_buf_cap)
    }

    /// 当连接已有小块缓冲但需要容纳超过 `small_cap` 的大包（仍 <= `max_buf_cap`）时，原地升档。
    pub fn upgrade_to_large(&mut self, mut small: ReusableBuf) -> ReusableBuf {
        if small.max_cap() >= self.max_buf_cap {
            return small;
        }
        let mut large = if let Some(mut b) = self.large_pool.pop() {
            b.clear();
            b
        } else {
            ReusableBuf::with_capacity(self.max_buf_cap)
        };
        let _ = large.try_extend_from_slice(small.as_slice());
        // 归还旧小块（不改 in_use_count，因为是一借一换）。
        small.clear();
        if small.max_cap() == self.small_cap && self.small_pool.len() < MAX_SMALL_POOLED {
            self.small_pool.push(small);
        }
        large
    }

    /// 归还不再需要的缓冲（如半包已消费完或写缓冲已刷空）。
    #[inline]
    pub fn checkin(&mut self, mut buf: ReusableBuf) {
        self.in_use_count = self.in_use_count.saturating_sub(1);
        buf.clear();
        let cap = buf.max_cap();
        if cap == 0 {
            return;
        }
        if cap <= self.small_cap {
            if self.small_pool.len() < MAX_SMALL_POOLED {
                self.small_pool.push(buf);
            }
        } else if self.large_pool.len() < MAX_LARGE_POOLED {
            self.large_pool.push(buf);
        }
        // 超出池上限的大块直接 Drop 归还操作系统。
    }

    /// 当前外借中的溢出缓冲块数（空闲稳态下应趋近于 0）。
    #[inline]
    pub fn in_use_count(&self) -> usize {
        self.in_use_count
    }

    /// 当前池内缓存的可复用块总数。
    #[inline]
    pub fn pooled_count(&self) -> usize {
        self.small_pool.len() + self.large_pool.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buf_pool_reuses_small_and_caps_large_retention() {
        let mut pool = BufPool::new(64 * 1024);
        let mut b1 = pool.checkout(512);
        assert_eq!(b1.max_cap(), 8 * 1024);
        b1.try_extend_from_slice(b"abc").unwrap();
        assert_eq!(pool.in_use_count(), 1);
        pool.checkin(b1);
        assert_eq!(pool.in_use_count(), 0);
        assert_eq!(pool.pooled_count(), 1);

        let b2 = pool.checkout(100);
        assert!(b2.is_empty());
        assert_eq!(pool.pooled_count(), 0);

        // 验证升档保留既有半包内容。
        let mut small = b2;
        small.try_extend_from_slice(b"partial-hdr").unwrap();
        let large = pool.upgrade_to_large(small);
        assert_eq!(large.max_cap(), 64 * 1024);
        assert_eq!(large.as_slice(), b"partial-hdr");
        assert_eq!(pool.in_use_count(), 1);
        pool.checkin(large);
        assert_eq!(pool.in_use_count(), 0);

        // 验证大块池上限，避免突发大包永久驻留大量内存。
        let mut many_large = Vec::new();
        for _ in 0..16 {
            many_large.push(pool.checkout(32 * 1024));
        }
        for b in many_large {
            pool.checkin(b);
        }
        assert!(pool.large_pool.len() <= MAX_LARGE_POOLED);
    }
}
