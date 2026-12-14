//! 业务侧示例协议编解码（不属于 `midge` 框架层）。
//!
//! 帧格式（8 字节大端头 + 变长包体）：
//! - `[0..4]` `body_len: u32`
//! - `[4..6]` `opcode: u16`
//! - `[6..8]` `flags: u16`
//! - `[8..8+body_len]` `body`
//!
//! 规范示范：编码直接写入复用的 `ReusableBuf`，解码直接借用连接读缓冲切片，热路径零堆分配。

use midge::data::ReusableBuf;
use midge::{MidgeError, Result};

pub const HEADER_LEN: usize = 8;
pub const OP_LOGIN_REQ: u16 = 1;
pub const OP_LOGIN_RESP: u16 = 2;
pub const OP_ECHO_REQ: u16 = 10;
pub const OP_ECHO_RESP: u16 = 11;
/// 单向无回包业务协议（用于验证框架兼容“无包 ID / 成功后无回包”场景）。
pub const OP_FIRE_AND_FORGET: u16 = 20;
/// 心跳请求 / 响应。
pub const OP_HEARTBEAT_REQ: u16 = 30;
pub const OP_HEARTBEAT_RESP: u16 = 31;
/// Protobuf RPC 请求 / 响应（演示局部字段解码）。
pub const OP_PB_RPC_REQ: u16 = 40;
pub const OP_PB_RPC_RESP: u16 = 41;
/// 优雅登出请求 / 响应。
pub const OP_LOGOUT_REQ: u16 = 50;
pub const OP_LOGOUT_RESP: u16 = 51;
/// 超大不关心广播快照推送（用于演示 `ParseDecision::SkipStreaming` 零分配跳过）。
pub const OP_BIG_SNAPSHOT_PUSH: u16 = 99;

/// 仅探测 8 字节包头（不等待完整包体），用于在超大包到达前立即决策 `ParseDecision::SkipStreaming`。
#[inline]
pub fn peek_frame_header(slice: &[u8]) -> Option<(usize, u16, u16)> {
    if slice.len() < HEADER_LEN {
        return None;
    }
    let body_len = u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
    let opcode = u16::from_be_bytes([slice[4], slice[5]]);
    let flags = u16::from_be_bytes([slice[6], slice[7]]);
    Some((body_len, opcode, flags))
}

/// 零拷贝解码后的包头摘要（仅保存必要标量，不复制包体字节）。
#[derive(Debug, Clone, Copy)]
pub struct DecodedHeader {
    pub opcode: u16,
    pub flags: u16,
    pub body_len: usize,
    pub token_u64: u64,
}

/// 将协议帧直接编码到复用的写缓冲（零临时 `Vec` 分配）。
#[inline]
pub fn encode_frame(buf: &mut ReusableBuf, opcode: u16, flags: u16, body: &[u8]) -> Result<()> {
    buf.try_put_u32_be(body.len() as u32)?;
    buf.try_put_u16_be(opcode)?;
    buf.try_put_u16_be(flags)?;
    buf.try_extend_from_slice(body)?;
    Ok(())
}

/// 从连接内部读缓冲切片原地尝试拆出一个完整帧。
///
/// 返回 `Ok(None)` 表示半包，继续等待更多字节；
/// 返回 `Ok(Some((consumed_bytes, DecodedHeader)))` 表示已拆出完整帧。
#[inline]
pub fn try_decode_frame(slice: &[u8]) -> Result<Option<(usize, DecodedHeader)>> {
    if slice.len() < HEADER_LEN {
        return Ok(None);
    }
    let body_len = u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize;
    if body_len > 60 * 1024 {
        return Err(MidgeError::custom_static("收到非法超大业务帧，拒绝解析"));
    }
    let frame_len = HEADER_LEN + body_len;
    if slice.len() < frame_len {
        return Ok(None);
    }
    let opcode = u16::from_be_bytes([slice[4], slice[5]]);
    let flags = u16::from_be_bytes([slice[6], slice[7]]);
    let token_u64 = if body_len >= 8 {
        u64::from_be_bytes([
            slice[8], slice[9], slice[10], slice[11], slice[12], slice[13], slice[14], slice[15],
        ])
    } else {
        0
    };

    Ok(Some((
        frame_len,
        DecodedHeader {
            opcode,
            flags,
            body_len,
            token_u64,
        },
    )))
}
