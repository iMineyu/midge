//! 固定上限的可复用字节缓冲（零热路径 `memset`、零扩容、头尾双游标免冗余 `memmove`）。
//!
//! 启动或初始化时按上限一次性预分配并初始化底层切片，运行期通过 `head`/`tail` 游标原地推进；
//! 消费完毕时直接归零游标（O(1)），仅在尾部写满且头部有空洞时触发紧凑搬移。
//! 当有效数据超过上限时直接报错，绝不静默无限扩容。

use crate::error::{MidgeError, Result};

/// 固定最大容量的字节缓冲，适用于协议编码暂存与连接读写缓冲复用。
#[derive(Debug, Clone)]
pub struct ReusableBuf {
    buf: Vec<u8>,
    head: usize,
    tail: usize,
    max_cap: usize,
}

impl ReusableBuf {
    /// 创建一个固定上限的复用缓冲，一次性预分配并初始化全部底层内存，彻底避免热路径扩容与 `memset`。
    pub fn with_capacity(max_cap: usize) -> Self {
        Self {
            buf: vec![0u8; max_cap],
            head: 0,
            tail: 0,
            max_cap,
        }
    }

    /// 创建一个空壳占位缓冲（用于零分配 `mem::take` 临时移出再归还）。
    #[inline]
    pub const fn empty() -> Self {
        Self {
            buf: Vec::new(),
            head: 0,
            tail: 0,
            max_cap: 0,
        }
    }

    /// 当前已写入的有效字节数。
    #[inline]
    pub fn len(&self) -> usize {
        self.tail - self.head
    }

    /// 当前是否为空。
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    /// 缓冲最大允许容量（硬上限）。
    #[inline]
    pub fn max_cap(&self) -> usize {
        self.max_cap
    }

    /// 剩余可写入字节数（包含头部已消费可紧凑回收的空间）。
    #[inline]
    pub fn remaining(&self) -> usize {
        self.max_cap.saturating_sub(self.len())
    }

    /// 只读切片视图。
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[self.head..self.tail]
    }

    /// 可变切片视图。
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.buf[self.head..self.tail]
    }

    /// 原地清空有效数据（O(1) 重置游标，保留底层内存零分配）。
    #[inline]
    pub fn clear(&mut self) {
        self.head = 0;
        self.tail = 0;
    }

    /// 将有效长度原地截断到 `new_len`（绝不释放底层容量，零分配）。
    #[inline]
    pub fn truncate(&mut self, new_len: usize) {
        if new_len < self.len() {
            self.tail = self.head + new_len;
            if self.head == self.tail {
                self.head = 0;
                self.tail = 0;
            }
        }
    }

    /// 从头部消费 `n` 个字节（O(1) 推进游标；消费空时直接归零，免去每次 `memmove`）。
    #[inline]
    pub fn consume(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        let cur_len = self.len();
        if n >= cur_len {
            self.head = 0;
            self.tail = 0;
        } else {
            self.head += n;
        }
    }

    /// 仅当尾部连续空闲空间不足 `needed` 字节且头部存在空洞时，将有效数据紧凑移回索引 0。
    #[inline]
    fn ensure_tail_space(&mut self, needed: usize) {
        if self.max_cap - self.tail < needed && self.head > 0 {
            let cur_len = self.len();
            self.buf.copy_within(self.head..self.tail, 0);
            self.head = 0;
            self.tail = cur_len;
        }
    }

    /// 追加字节切片；超限时返回 `MidgeError::BufOverflow`，不改变原有内容。
    #[inline]
    pub fn try_extend_from_slice(&mut self, data: &[u8]) -> Result<()> {
        let attempted = self.len().saturating_add(data.len());
        if attempted > self.max_cap {
            return Err(MidgeError::BufOverflow {
                max_cap: self.max_cap,
                attempted,
            });
        }
        if data.is_empty() {
            return Ok(());
        }
        self.ensure_tail_space(data.len());
        let end = self.tail + data.len();
        self.buf[self.tail..end].copy_from_slice(data);
        self.tail = end;
        Ok(())
    }

    /// 追加单个字节；超限时返回 `MidgeError::BufOverflow`。
    #[inline]
    pub fn try_push(&mut self, byte: u8) -> Result<()> {
        let attempted = self.len().saturating_add(1);
        if attempted > self.max_cap {
            return Err(MidgeError::BufOverflow {
                max_cap: self.max_cap,
                attempted,
            });
        }
        self.ensure_tail_space(1);
        self.buf[self.tail] = byte;
        self.tail += 1;
        Ok(())
    }

    /// 以大端序写入 `u16`。
    #[inline]
    pub fn try_put_u16_be(&mut self, v: u16) -> Result<()> {
        self.try_extend_from_slice(&v.to_be_bytes())
    }

    /// 以大端序写入 `u32`。
    #[inline]
    pub fn try_put_u32_be(&mut self, v: u32) -> Result<()> {
        self.try_extend_from_slice(&v.to_be_bytes())
    }

    /// 以大端序写入 `u64`。
    #[inline]
    pub fn try_put_u64_be(&mut self, v: u64) -> Result<()> {
        self.try_extend_from_slice(&v.to_be_bytes())
    }

    /// 从标准 `Read` 源（如非阻塞 socket）直接读入尾部空闲切片，零 `memset`、零中间拷贝。
    ///
    /// 返回本次实际读入的字节数；若缓冲已满返回 `BufOverflow`。
    #[inline]
    pub fn read_from<R: std::io::Read>(&mut self, reader: &mut R) -> Result<usize> {
        let cap = self.remaining();
        self.read_from_capped(reader, cap)
    }

    /// 从标准 `Read` 源最多读入 `max_bytes` 字节到尾部空闲切片，零 `memset`、零中间拷贝。
    #[inline]
    pub fn read_from_capped<R: std::io::Read>(
        &mut self,
        reader: &mut R,
        max_bytes: usize,
    ) -> Result<usize> {
        if self.remaining() == 0 {
            return Err(MidgeError::BufOverflow {
                max_cap: self.max_cap,
                attempted: self.max_cap + 1,
            });
        }
        if max_bytes == 0 {
            return Ok(0);
        }
        // 仅当尾部已顶到 max_cap 且头部有空洞时紧凑归零，避免每次读都做无谓 memmove。
        if self.tail == self.max_cap && self.head > 0 {
            let cur_len = self.len();
            self.buf.copy_within(self.head..self.tail, 0);
            self.head = 0;
            self.tail = cur_len;
        }
        let end = (self.tail + max_bytes).min(self.max_cap);
        match reader.read(&mut self.buf[self.tail..end]) {
            Ok(n) => {
                self.tail += n;
                Ok(n)
            }
            Err(err) => Err(MidgeError::Io(err)),
        }
    }

    /// 借出尾部连续可写空闲切片（最多 `max_len` 字节），供底层 `recv` / 流式丢弃直接写入。
    /// 写入后需配合 [`Self::advance_written`] 推进 `tail` 游标。
    #[inline]
    pub(crate) fn spare_slice_mut(&mut self, max_len: usize) -> &mut [u8] {
        if self.head > 0 && self.max_cap - self.tail < max_len.min(self.remaining()) {
            let cur_len = self.len();
            self.buf.copy_within(self.head..self.tail, 0);
            self.head = 0;
            self.tail = cur_len;
        }
        let end = (self.tail + max_len).min(self.max_cap);
        &mut self.buf[self.tail..end]
    }

    /// 在通过 [`Self::spare_slice_mut`] 直接写入 `n` 字节后推进尾部游标。
    #[inline]
    pub(crate) fn advance_written(&mut self, n: usize) {
        self.tail = (self.tail + n).min(self.max_cap);
    }

    /// 使用格式化参数直接写入缓冲（不产生临时 `String`），超限时回滚并返回错误。
    pub fn try_write_fmt(&mut self, args: std::fmt::Arguments<'_>) -> Result<()> {
        struct BoundedFmtWriter<'a> {
            buf: &'a mut ReusableBuf,
            overflow: Option<usize>,
        }

        impl std::fmt::Write for BoundedFmtWriter<'_> {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                if self.overflow.is_some() {
                    return Err(std::fmt::Error);
                }
                match self.buf.try_extend_from_slice(s.as_bytes()) {
                    Ok(()) => Ok(()),
                    Err(MidgeError::BufOverflow { attempted, .. }) => {
                        self.overflow = Some(attempted);
                        Err(std::fmt::Error)
                    }
                    Err(_) => Err(std::fmt::Error),
                }
            }
        }

        let old_len = self.len();
        let max_cap = self.max_cap;
        let mut writer = BoundedFmtWriter {
            buf: self,
            overflow: None,
        };
        if std::fmt::Write::write_fmt(&mut writer, args).is_err() {
            let attempted = writer.overflow.unwrap_or(max_cap + 1);
            self.truncate(old_len);
            return Err(MidgeError::BufOverflow { max_cap, attempted });
        }
        Ok(())
    }
}

impl Default for ReusableBuf {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reusable_buf_enforces_hard_cap_and_reuses_memory() {
        let mut buf = ReusableBuf::with_capacity(8);
        let base_ptr = buf.buf.as_ptr();
        buf.try_extend_from_slice(b"hello").unwrap();
        assert_eq!(buf.as_slice(), b"hello");
        assert_eq!(buf.remaining(), 3);

        // 超过 8 字节必须报错且原内容不被破坏。
        let err = buf.try_extend_from_slice(b"world").unwrap_err();
        assert!(matches!(
            err,
            MidgeError::BufOverflow {
                max_cap: 8,
                attempted: 10
            }
        ));
        assert_eq!(buf.as_slice(), b"hello");

        buf.consume(2);
        assert_eq!(buf.as_slice(), b"llo");
        buf.try_extend_from_slice(b"12345").unwrap();
        assert_eq!(buf.as_slice(), b"llo12345");

        buf.clear();
        buf.try_extend_from_slice(b"abcd").unwrap();
        // 复用同一块底层内存，零重新分配。
        assert_eq!(buf.buf.as_ptr(), base_ptr);
        assert_eq!(buf.as_slice(), b"abcd");

        // 验证 read_from 在尾部紧凑回收后依然正常工作。
        buf.consume(2); // 剩 "cd", head=2, tail=4
        let mut src: &[u8] = b"123456";
        let n = buf.read_from(&mut src).unwrap();
        assert_eq!(n, 4); // 首次直接读满尾部 4 字节，无需搬移
        let n2 = buf.read_from(&mut src).unwrap();
        assert_eq!(n2, 2); // 尾部满后自动紧凑头部 2 字节空洞继续读入
        assert_eq!(buf.as_slice(), b"cd123456");
    }
}
