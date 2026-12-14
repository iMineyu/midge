//! 紧凑有界数据管理模块（DOP 风格，严防长跑内存泄漏）。
//!
//! 压测热路径与 Bot 状态应优先使用本模块提供的固定上限容器，
//! 避免无界 `Vec` / `HashMap` 在长时间压测中持续膨胀导致 OOM。

mod bounded_ttl_map;
mod buf_pool;
mod reusable_buf;
mod ring_queue;

pub use bounded_ttl_map::BoundedTtlMap;
pub use buf_pool::BufPool;
pub use reusable_buf::ReusableBuf;
pub use ring_queue::RingQueue;

/// 可原地重置的状态契约：Bot 出错重启或重连前必须清空自身有界缓冲与在途状态，严防内存泄漏。
pub trait Resettable {
    /// 原地清空所有运行期临时状态与有界缓冲（禁止重新分配新堆对象）。
    fn reset(&mut self);
}

impl Resettable for () {
    #[inline]
    fn reset(&mut self) {}
}

impl Resettable for ReusableBuf {
    #[inline]
    fn reset(&mut self) {
        self.clear();
    }
}

impl<T> Resettable for RingQueue<T> {
    #[inline]
    fn reset(&mut self) {
        RingQueue::reset(self);
    }
}

impl<K: Eq, V> Resettable for BoundedTtlMap<K, V> {
    #[inline]
    fn reset(&mut self) {
        BoundedTtlMap::reset(self);
    }
}
