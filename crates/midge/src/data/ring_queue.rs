//! 固定容量环形队列。
//!
//! 启动时一次性分配槽位数组，运行期零堆分配。
//! 既可用于执行器就绪队列（严格有界），也可用于缓存最近 N 条服务端推送（满时覆盖最老条目）。

use crate::error::{MidgeError, Result};

/// 固定容量的连续内存环形队列。
#[derive(Debug)]
pub struct RingQueue<T> {
    slots: Vec<Option<T>>,
    head: usize,
    tail: usize,
    len: usize,
    overwrites: u64,
}

impl<T> RingQueue<T> {
    /// 创建指定容量的环形队列（容量最小为 1）。
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let mut slots = Vec::with_capacity(cap);
        slots.resize_with(cap, || None);
        Self {
            slots,
            head: 0,
            tail: 0,
            len: 0,
            overwrites: 0,
        }
    }

    /// 队列容量上限。
    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// 当前元素数量。
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// 当前是否为空。
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// 当前是否已满。
    #[inline]
    pub fn is_full(&self) -> bool {
        self.len == self.slots.len()
    }

    /// 累计因队满覆盖最老元素的次数（用于监控业务推送积压）。
    #[inline]
    pub fn overwrites(&self) -> u64 {
        self.overwrites
    }

    /// 严格入队：队满时直接返回 `Err(TableFull)` 并退回原值，绝不扩容。
    #[inline]
    pub fn try_push(&mut self, value: T) -> Result<()> {
        if self.len == self.slots.len() {
            return Err(MidgeError::TableFull {
                capacity: self.slots.len(),
            });
        }
        self.slots[self.tail] = Some(value);
        self.tail = (self.tail + 1) % self.slots.len();
        self.len += 1;
        Ok(())
    }

    /// 覆盖式入队：若队列已满则淘汰最老元素并写入新元素，返回被淘汰的旧元素。
    #[inline]
    pub fn push_overwrite(&mut self, value: T) -> Option<T> {
        let evicted = if self.len == self.slots.len() {
            let old = self.slots[self.head].take();
            self.head = (self.head + 1) % self.slots.len();
            self.len -= 1;
            self.overwrites += 1;
            old
        } else {
            None
        };
        self.slots[self.tail] = Some(value);
        self.tail = (self.tail + 1) % self.slots.len();
        self.len += 1;
        evicted
    }

    /// 弹出队首元素。
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        if self.len == 0 {
            return None;
        }
        let item = self.slots[self.head].take();
        self.head = (self.head + 1) % self.slots.len();
        self.len -= 1;
        item
    }

    /// 原地清空所有元素，保留底层槽位数组供复用。
    pub fn reset(&mut self) {
        while self.pop().is_some() {}
        self.head = 0;
        self.tail = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_queue_strict_and_overwrite_modes() {
        let mut q = RingQueue::with_capacity(3);
        q.try_push(10).unwrap();
        q.try_push(20).unwrap();
        q.try_push(30).unwrap();
        assert!(matches!(
            q.try_push(40),
            Err(MidgeError::TableFull { capacity: 3 })
        ));

        // 覆盖模式淘汰最老元素 10。
        assert_eq!(q.push_overwrite(40), Some(10));
        assert_eq!(q.overwrites(), 1);
        assert_eq!(q.pop(), Some(20));
        assert_eq!(q.pop(), Some(30));
        assert_eq!(q.pop(), Some(40));
        assert_eq!(q.pop(), None);

        q.try_push(99).unwrap();
        q.reset();
        assert!(q.is_empty());
        assert_eq!(q.pop(), None);
    }
}
