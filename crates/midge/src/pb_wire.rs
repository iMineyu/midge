//! 零分配 Protobuf Wire-Format 局部编解码工具（`pb_wire`）。
//!
//! 设计目的：
//! 面向高频游戏/IM 压测响应（如包含大量无关列表或嵌套结构的 Protobuf 大包），
//! 允许业务代码直接在 `&[u8]` 上按字段编号（field number）只提取关心的少数关键字段，
//! 并通过 [`PbCursor::skip_field`] 零拷贝跳过其余字段，彻底避免 `prost::Message::decode`
//! 在热路径上分配大量无关 `String` / `Vec`。

use crate::data::ReusableBuf;
use crate::error::{MidgeError, Result};

/// Protobuf 规范允许的最大合法字段号（29 位上限：`2^29 - 1 = 536_870_911`）。
pub const MAX_FIELD_NUMBER: u32 = 0x1fff_ffff;

/// Protobuf 标准 Wire Type 枚举（Proto2 / Proto3）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireType {
    /// Varint（`int32`/`int64`/`uint32`/`uint64`/`sint32`/`sint64`/`bool`/`enum`）。
    Varint = 0,
    /// 固定 64 位（`fixed64`/`sfixed64`/`double`）。
    Fixed64 = 1,
    /// 长度前缀（`string`/`bytes`/嵌套消息/`packed repeated`）。
    LengthDelimited = 2,
    /// 固定 32 位（`fixed32`/`sfixed32`/`float`）。
    Fixed32 = 5,
}

impl WireType {
    /// 将 3 位 wire type 数值转为强类型枚举。
    #[inline]
    pub fn from_u8(raw: u8) -> Result<Self> {
        match raw {
            0 => Ok(Self::Varint),
            1 => Ok(Self::Fixed64),
            2 => Ok(Self::LengthDelimited),
            5 => Ok(Self::Fixed32),
            _ => Err(MidgeError::protocol_static(
                "不支持或非法的 Protobuf wire type",
            )),
        }
    }
}

/// 零拷贝 Protobuf 二进制游标（全程仅持借用切片，热路径零堆分配）。
#[derive(Debug, Clone, Copy)]
pub struct PbCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> PbCursor<'a> {
    /// 基于完整 Protobuf 消息字节切片创建游标。
    #[inline]
    pub const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    /// 是否已读到切片末尾。
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    /// 剩余未读字节数。
    #[inline]
    pub const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    /// 当前已读取偏移量。
    #[inline]
    pub const fn position(&self) -> usize {
        self.pos
    }

    /// 读取下一个字段的 `(field_number, wire_type)`；到达末尾返回 `Ok(None)`。
    #[inline]
    pub fn next_field(&mut self) -> Result<Option<(u32, WireType)>> {
        if self.pos >= self.buf.len() {
            return Ok(None);
        }
        let tag = self.read_varint()?;
        let field_number = tag >> 3;
        if field_number == 0 || field_number > u64::from(MAX_FIELD_NUMBER) {
            return Err(MidgeError::protocol_static(
                "非法 Protobuf field number（允许范围 1..=536870911）",
            ));
        }
        let wire_type = WireType::from_u8((tag & 0x07) as u8)?;
        Ok(Some((field_number as u32, wire_type)))
    }

    /// 读取标准 1~10 字节无符号 Varint（兼容负数 10 字节补码编码）。
    #[inline]
    pub fn read_varint(&mut self) -> Result<u64> {
        let mut val = 0u64;
        let mut shift = 0u32;
        for step in 0..10u32 {
            let b = *self
                .buf
                .get(self.pos)
                .ok_or_else(|| MidgeError::protocol_static("Protobuf varint 被截断"))?;
            self.pos += 1;
            if step == 9 && b > 0x01 {
                return Err(MidgeError::protocol_static(
                    "Protobuf varint 溢出 64 位上限",
                ));
            }
            val |= u64::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(val);
            }
            shift += 7;
        }
        Err(MidgeError::protocol_static("Protobuf varint 超过 10 字节"))
    }

    /// 读取 `uint64` 字段值。
    #[inline]
    pub fn read_u64(&mut self) -> Result<u64> {
        self.read_varint()
    }

    /// 读取 `uint32` 字段值。
    #[inline]
    pub fn read_u32(&mut self) -> Result<u32> {
        Ok(self.read_varint()? as u32)
    }

    /// 读取 `int64` 字段值（支持 Protobuf 标准 10 字节负数补码）。
    #[inline]
    pub fn read_i64(&mut self) -> Result<i64> {
        Ok(self.read_varint()? as i64)
    }

    /// 读取 `int32` 字段值（支持 Protobuf 标准 10 字节负数补码）。
    #[inline]
    pub fn read_i32(&mut self) -> Result<i32> {
        Ok(self.read_varint()? as i64 as i32)
    }

    /// 读取 ZigZag 编码的 `sint32` 字段值。
    #[inline]
    pub fn read_sint32(&mut self) -> Result<i32> {
        let raw = self.read_varint()? as u32;
        Ok(((raw >> 1) as i32) ^ -((raw & 1) as i32))
    }

    /// 读取 ZigZag 编码的 `sint64` 字段值。
    #[inline]
    pub fn read_sint64(&mut self) -> Result<i64> {
        let raw = self.read_varint()?;
        Ok(((raw >> 1) as i64) ^ -((raw & 1) as i64))
    }

    /// 读取 `bool` 字段值。
    #[inline]
    pub fn read_bool(&mut self) -> Result<bool> {
        Ok(self.read_varint()? != 0)
    }

    /// 读取小端 `fixed32` 字段值。
    #[inline]
    pub fn read_fixed32(&mut self) -> Result<u32> {
        let end = self
            .pos
            .checked_add(4)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf fixed32 长度溢出"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf fixed32 被截断"))?;
        self.pos = end;
        Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    /// 读取小端 `fixed64` 字段值。
    #[inline]
    pub fn read_fixed64(&mut self) -> Result<u64> {
        let end = self
            .pos
            .checked_add(8)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf fixed64 长度溢出"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf fixed64 被截断"))?;
        self.pos = end;
        Ok(u64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    /// 读取 `float` 字段值。
    #[inline]
    pub fn read_f32(&mut self) -> Result<f32> {
        Ok(f32::from_bits(self.read_fixed32()?))
    }

    /// 读取 `double` 字段值。
    #[inline]
    pub fn read_f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.read_fixed64()?))
    }

    /// 读取长度前缀字段（`bytes` / `string` / 嵌套子消息 / `packed repeated`），返回零拷贝切片。
    #[inline]
    pub fn read_bytes(&mut self) -> Result<&'a [u8]> {
        let len_u64 = self.read_varint()?;
        let len = usize::try_from(len_u64)
            .map_err(|_| MidgeError::protocol_static("Protobuf 长度前缀超出平台上限"))?;
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf 长度前缀溢出"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| MidgeError::protocol_static("Protobuf 长度前缀字段被截断"))?;
        self.pos = end;
        Ok(slice)
    }

    /// 读取并校验 UTF-8 `string` 字段，返回零拷贝 `&str`。
    #[inline]
    pub fn read_str(&mut self) -> Result<&'a str> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes)
            .map_err(|_| MidgeError::protocol_static("Protobuf string 字段含非法 UTF-8"))
    }

    /// 读取嵌套子消息并直接返回子游标（零堆分配）。
    #[inline]
    pub fn read_submessage(&mut self) -> Result<PbCursor<'a>> {
        Ok(PbCursor::new(self.read_bytes()?))
    }

    /// 零拷贝跳过当前不关心的字段（支持任意未知字段、超大嵌套列表与 `packed repeated`）。
    #[inline]
    pub fn skip_field(&mut self, wire_type: WireType) -> Result<()> {
        match wire_type {
            WireType::Varint => {
                let _ = self.read_varint()?;
                Ok(())
            }
            WireType::Fixed64 => {
                let _ = self.read_fixed64()?;
                Ok(())
            }
            WireType::LengthDelimited => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            WireType::Fixed32 => {
                let _ = self.read_fixed32()?;
                Ok(())
            }
        }
    }
}

/// 将无符号 Varint 零分配写入 `ReusableBuf`。
#[inline]
pub fn write_varint(out: &mut ReusableBuf, mut val: u64) -> Result<()> {
    let mut tmp = [0u8; 10];
    let mut idx = 0usize;
    while val >= 0x80 {
        tmp[idx] = ((val as u8) & 0x7F) | 0x80;
        idx += 1;
        val >>= 7;
    }
    tmp[idx] = val as u8;
    idx += 1;
    out.try_extend_from_slice(&tmp[..idx])
}

/// 将字段 `(field_number, wire_type)` tag 写入 `ReusableBuf`。
#[inline]
pub fn write_tag(out: &mut ReusableBuf, field_number: u32, wire_type: WireType) -> Result<()> {
    if field_number == 0 || field_number > MAX_FIELD_NUMBER {
        return Err(MidgeError::protocol_static(
            "非法 Protobuf field number（允许范围 1..=536870911）",
        ));
    }
    let tag = (u64::from(field_number) << 3) | u64::from(wire_type as u8);
    write_varint(out, tag)
}

/// 写入 `uint64` 字段（Proto3 语义：值为 0 时省略）。
#[inline]
pub fn write_u64_field(out: &mut ReusableBuf, field_number: u32, val: u64) -> Result<()> {
    if val != 0 {
        write_tag(out, field_number, WireType::Varint)?;
        write_varint(out, val)?;
    }
    Ok(())
}

/// 写入 `uint32` 字段（Proto3 语义：值为 0 时省略）。
#[inline]
pub fn write_u32_field(out: &mut ReusableBuf, field_number: u32, val: u32) -> Result<()> {
    write_u64_field(out, field_number, u64::from(val))
}

/// 写入 `bool` 字段（Proto3 语义：为 `false` 时省略）。
#[inline]
pub fn write_bool_field(out: &mut ReusableBuf, field_number: u32, val: bool) -> Result<()> {
    if val {
        write_tag(out, field_number, WireType::Varint)?;
        out.try_push(1)?;
    }
    Ok(())
}

/// 写入长度前缀 `bytes` 字段（Proto3 语义：空切片省略）。
#[inline]
pub fn write_bytes_field(out: &mut ReusableBuf, field_number: u32, data: &[u8]) -> Result<()> {
    if !data.is_empty() {
        write_tag(out, field_number, WireType::LengthDelimited)?;
        write_varint(out, data.len() as u64)?;
        out.try_extend_from_slice(data)?;
    }
    Ok(())
}

/// 写入 `string` 字段（Proto3 语义：空串省略）。
#[inline]
pub fn write_str_field(out: &mut ReusableBuf, field_number: u32, s: &str) -> Result<()> {
    write_bytes_field(out, field_number, s.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_decode_skips_unknown_and_reads_nested_out_of_order() {
        // 构造一条包含大 payload 噪音、负数 int32、fixed64、重复字段和嵌套子消息的 Protobuf 字节流。
        let mut sub = ReusableBuf::with_capacity(64);
        write_u32_field(&mut sub, 1, 777).unwrap();
        write_str_field(&mut sub, 2, "zone-a").unwrap();

        let mut msg = ReusableBuf::with_capacity(512);
        // 字段 99：大块不关心的 bytes（模拟家具/背包快照）
        let noise = [0xABu8; 200];
        write_bytes_field(&mut msg, 99, &noise).unwrap();
        // 字段 5：负数 int32（10 字节补码 varint）
        write_tag(&mut msg, 5, WireType::Varint).unwrap();
        write_varint(&mut msg, (-42i64) as u64).unwrap();
        // 字段 7：fixed64（不关心，直接跳过）
        write_tag(&mut msg, 7, WireType::Fixed64).unwrap();
        msg.try_extend_from_slice(&0x1122_3344_5566_7788u64.to_le_bytes())
            .unwrap();
        // 字段 3：重复 u64（验证按 Protobuf 规范保留最后一个）
        write_u64_field(&mut msg, 3, 100).unwrap();
        write_u64_field(&mut msg, 3, 200).unwrap();
        // 字段 10：嵌套子消息
        write_bytes_field(&mut msg, 10, sub.as_slice()).unwrap();

        let mut cur = PbCursor::new(msg.as_slice());
        let mut got_seq = 0u64;
        let mut got_err_code = 0i32;
        let mut got_zone_id = 0u32;
        let mut got_zone_name = "";

        while let Some((field, wt)) = cur.next_field().unwrap() {
            match (field, wt) {
                (3, WireType::Varint) => got_seq = cur.read_u64().unwrap(),
                (5, WireType::Varint) => got_err_code = cur.read_i32().unwrap(),
                (10, WireType::LengthDelimited) => {
                    let mut sub_cur = cur.read_submessage().unwrap();
                    while let Some((sf, swt)) = sub_cur.next_field().unwrap() {
                        match (sf, swt) {
                            (1, WireType::Varint) => got_zone_id = sub_cur.read_u32().unwrap(),
                            (2, WireType::LengthDelimited) => {
                                got_zone_name = sub_cur.read_str().unwrap()
                            }
                            _ => sub_cur.skip_field(swt).unwrap(),
                        }
                    }
                }
                _ => cur.skip_field(wt).unwrap(),
            }
        }

        assert_eq!(got_seq, 200);
        assert_eq!(got_err_code, -42);
        assert_eq!(got_zone_id, 777);
        assert_eq!(got_zone_name, "zone-a");
        assert!(cur.is_empty());
    }

    #[test]
    fn rejects_truncated_and_malformed_wire_inputs() {
        // 截断 length-delimited
        let mut c1 = PbCursor::new(&[0x12, 0x10, 0x01, 0x02]);
        let (f, wt) = c1.next_field().unwrap().unwrap();
        assert_eq!((f, wt), (2, WireType::LengthDelimited));
        assert!(c1.read_bytes().is_err());

        // 超过 10 字节的 varint
        let mut c2 = PbCursor::new(&[0x80; 11]);
        assert!(c2.read_varint().is_err());

        // field number == 0
        let mut c3 = PbCursor::new(&[0x00]);
        assert!(c3.next_field().is_err());

        // field number 超过 29 位上限（0x2000_0000 << 3 = 0x1_0000_0000）必须拒绝。
        let mut over_buf = ReusableBuf::with_capacity(16);
        write_varint(&mut over_buf, (u64::from(MAX_FIELD_NUMBER) + 1) << 3).unwrap();
        let mut c4 = PbCursor::new(over_buf.as_slice());
        assert!(c4.next_field().is_err());

        // 29 位上限边界值 0x1fff_ffff 合法。
        let mut max_buf = ReusableBuf::with_capacity(16);
        write_tag(&mut max_buf, MAX_FIELD_NUMBER, WireType::Varint).unwrap();
        let mut c5 = PbCursor::new(max_buf.as_slice());
        assert_eq!(
            c5.next_field().unwrap(),
            Some((MAX_FIELD_NUMBER, WireType::Varint))
        );

        // write_tag 拒绝 0 与越界字段号。
        let mut tmp = ReusableBuf::with_capacity(16);
        assert!(write_tag(&mut tmp, 0, WireType::Varint).is_err());
        assert!(write_tag(&mut tmp, MAX_FIELD_NUMBER + 1, WireType::Varint).is_err());

        // 第 10 字节超过 0x01 的 64 位溢出 varint 必须拒绝。
        let overflow_varint = [0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        let mut c6 = PbCursor::new(&overflow_varint);
        assert!(c6.read_varint().is_err());
    }
}
