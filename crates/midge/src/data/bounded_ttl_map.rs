//! 预分配固定槽位 + TTL 过期淘汰表。
//!
//! 典型场景：业务侧需要跟踪在途请求（如按临时序号或协议类型记录发送时间戳），
//! 但服务端在成功或异常时可能**不回包**。普通 `HashMap` 在这种场景下会持续增长直至 OOM；
//! 本容器通过硬容量上限 + TTL 惰性/主动回收，彻底消除此类内存泄漏。

use crate::error::{MidgeError, Result};

/// 单个连续槽位。
#[derive(Debug)]
struct EntrySlot<K, V> {
    occupied: bool,
    expire_at_ns: u64,
    key: Option<K>,
    value: Option<V>,
}

/// 紧凑固定容量 + TTL 自动淘汰映射表。
///
/// 针对每个 Bot 几十到数百条在途记录的典型规模，采用紧凑连续数组（无指针跳跃、
/// 对 CPU Cache 友好），全生命周期零二次堆分配。
#[derive(Debug)]
pub struct BoundedTtlMap<K, V> {
    slots: Vec<EntrySlot<K, V>>,
    len: usize,
    evicted_total: u64,
}

impl<K: Eq, V> BoundedTtlMap<K, V> {
    /// 创建固定容量上限的 TTL 映射表（一次性预分配所有槽位）。
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let mut slots = Vec::with_capacity(cap);
        for _ in 0..cap {
            slots.push(EntrySlot {
                occupied: false,
                expire_at_ns: 0,
                key: None,
                value: None,
            });
        }
        Self {
            slots,
            len: 0,
            evicted_total: 0,
        }
    }

    /// 槽位容量上限。
    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// 当前占用槽位数（可能含尚未清扫的已过期项）。
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// 当前是否为空。
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// 累计因 TTL 到期被淘汰回收的条目总数（可用于告警观测无回包比例）。
    #[inline]
    pub fn evicted_total(&self) -> u64 {
        self.evicted_total
    }

    /// 插入或覆盖键值对，并绑定 TTL（纳秒）。
    ///
    /// 若表满会先原地回收已过期条目；若仍无空槽则返回 `TableFull`，绝不扩容。
    pub fn insert(&mut self, key: K, value: V, now_ns: u64, ttl_ns: u64) -> Result<Option<V>> {
        let expire_at = now_ns.saturating_add(ttl_ns);
        let mut free_idx: Option<usize> = None;

        for (idx, slot) in self.slots.iter_mut().enumerate() {
            if !slot.occupied {
                if free_idx.is_none() {
                    free_idx = Some(idx);
                }
                continue;
            }
            // 顺手清理已过期的槽位，保持摊还零额外遍历开销。
            if slot.expire_at_ns <= now_ns {
                slot.occupied = false;
                slot.key = None;
                slot.value = None;
                self.len -= 1;
                self.evicted_total += 1;
                if free_idx.is_none() {
                    free_idx = Some(idx);
                }
                continue;
            }
            if slot.key.as_ref() == Some(&key) {
                let prev = slot.value.replace(value);
                slot.expire_at_ns = expire_at;
                return Ok(prev);
            }
        }

        if let Some(idx) = free_idx {
            let slot = &mut self.slots[idx];
            slot.occupied = true;
            slot.expire_at_ns = expire_at;
            slot.key = Some(key);
            slot.value = Some(value);
            self.len += 1;
            Ok(None)
        } else {
            Err(MidgeError::TableFull {
                capacity: self.slots.len(),
            })
        }
    }

    /// 取出并删除未过期条目；若已过期则顺带回收并返回 `None`。
    pub fn remove(&mut self, key: &K, now_ns: u64) -> Option<V> {
        for slot in &mut self.slots {
            if !slot.occupied {
                continue;
            }
            if slot.expire_at_ns <= now_ns {
                slot.occupied = false;
                slot.key = None;
                slot.value = None;
                self.len -= 1;
                self.evicted_total += 1;
                continue;
            }
            if slot.key.as_ref() == Some(key) {
                slot.occupied = false;
                slot.key = None;
                self.len -= 1;
                return slot.value.take();
            }
        }
        None
    }

    /// 查询未过期条目的只读引用。
    pub fn get(&self, key: &K, now_ns: u64) -> Option<&V> {
        for slot in &self.slots {
            if slot.occupied && slot.expire_at_ns > now_ns && slot.key.as_ref() == Some(key) {
                return slot.value.as_ref();
            }
        }
        None
    }

    /// 非淘汰只读窥视条目值（不检查或修改 TTL，供调用方在选定统一评估时间戳前获取提交时刻）。
    pub fn peek_value(&self, key: &K) -> Option<&V> {
        for slot in &self.slots {
            if slot.occupied && slot.key.as_ref() == Some(key) {
                return slot.value.as_ref();
            }
        }
        None
    }

    /// 主动清扫全部已过期条目，返回本次回收数量。
    pub fn evict_expired(&mut self, now_ns: u64) -> u64 {
        let mut evicted = 0u64;
        for slot in &mut self.slots {
            if slot.occupied && slot.expire_at_ns <= now_ns {
                slot.occupied = false;
                slot.key = None;
                slot.value = None;
                self.len -= 1;
                evicted += 1;
            }
        }
        self.evicted_total += evicted;
        evicted
    }

    /// 原地清空所有槽位（Bot 重启时调用，保留内存零重新分配）。
    pub fn reset(&mut self) {
        for slot in &mut self.slots {
            if slot.occupied {
                slot.occupied = false;
                slot.expire_at_ns = 0;
                slot.key = None;
                slot.value = None;
            }
        }
        self.len = 0;
    }

    /// 查询当前全部占用槽位中最早的过期时间（供 `RpcTracker::deadline` 调度唤醒）。
    #[inline]
    pub(crate) fn earliest_expire_at_ns(&self) -> Option<u64> {
        if self.len == 0 {
            return None;
        }
        let mut earliest: Option<u64> = None;
        for slot in &self.slots {
            if slot.occupied {
                earliest = Some(match earliest {
                    Some(cur) => cur.min(slot.expire_at_ns),
                    None => slot.expire_at_ns,
                });
            }
        }
        earliest
    }

    /// 检查经过 `evict_expired` 清扫后指定键是否仍处于存活占用态。
    #[inline]
    pub(crate) fn contains_key_live(&self, key: &K) -> bool {
        if self.len == 0 {
            return false;
        }
        self.slots
            .iter()
            .any(|slot| slot.occupied && slot.key.as_ref() == Some(key))
    }

    /// 查找首个空闲槽位下标（供 `RpcTracker` 预规划无失败提交）。
    #[inline]
    pub(crate) fn find_free_slot(&self) -> Option<usize> {
        if self.len >= self.slots.len() {
            return None;
        }
        self.slots.iter().position(|slot| !slot.occupied)
    }

    /// 确定性写入预留的空闲槽位（由调用方先通过 `find_free_slot` 预留，保证发送成功后不会失败）。
    #[inline]
    pub(crate) fn insert_at_free_slot(&mut self, idx: usize, key: K, value: V, expire_at_ns: u64) {
        let slot = &mut self.slots[idx];
        debug_assert!(!slot.occupied, "reserved TTL map slot must be empty");
        slot.occupied = true;
        slot.expire_at_ns = expire_at_ns;
        slot.key = Some(key);
        slot.value = Some(value);
        self.len += 1;
    }

    /// 按精确键移除存活条目（调用前须先执行 `evict_expired`，不做二次时间判断）。
    #[inline]
    pub(crate) fn remove_exact(&mut self, key: &K) -> Option<V> {
        if self.len == 0 {
            return None;
        }
        for slot in &mut self.slots {
            if slot.occupied && slot.key.as_ref() == Some(key) {
                slot.occupied = false;
                slot.expire_at_ns = 0;
                slot.key = None;
                self.len -= 1;
                return slot.value.take();
            }
        }
        None
    }

    /// 原地清空所有剩余存活条目并返回被清空数量（供 `RpcTracker` 结算重连/停机中断数）。
    #[inline]
    pub(crate) fn clear_and_count(&mut self) -> u64 {
        let remaining = self.len as u64;
        if remaining > 0 {
            self.reset();
        }
        remaining
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_ttl_map_reclaims_expired_and_prevents_unbounded_growth() {
        let mut map = BoundedTtlMap::with_capacity(2);
        map.insert(1u32, 100u64, 10, 50).unwrap(); // 60 过期
        map.insert(2u32, 200u64, 10, 100).unwrap(); // 110 过期

        // 未过期时容量已满，直接报错而不扩容。
        assert!(matches!(
            map.insert(3u32, 300u64, 20, 50),
            Err(MidgeError::TableFull { capacity: 2 })
        ));

        // 到了 65ns，key=1 自动过期回收，key=3 可复用该槽位。
        assert_eq!(map.insert(3u32, 300u64, 65, 50).unwrap(), None);
        assert_eq!(map.evicted_total(), 1);
        assert_eq!(map.get(&1, 65), None);
        assert_eq!(map.get(&2, 65), Some(&200));
        assert_eq!(map.remove(&3, 70), Some(300));
        assert_eq!(map.len(), 1);

        // 重置归零，保留底层槽位。
        map.reset();
        assert!(map.is_empty());
        assert_eq!(map.capacity(), 2);
    }
}
