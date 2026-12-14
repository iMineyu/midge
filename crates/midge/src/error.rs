//! 框架统一错误定义与分类统计。
//!
//! 热路径错误尽量避免动态字符串分配，优先使用静态变体或错误码。

use std::borrow::Cow;
use std::fmt;
use std::io;

/// 错误大类（供 Prometheus 分类指标与退出诊断汇总使用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    Connect,
    Timeout,
    Io,
    Protocol,
    BufOverflow,
    Cancelled,
    Other,
}

impl ErrorKind {
    /// 导出到 Prometheus 标签或日志的稳定小写名。
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::Io => "io",
            Self::Protocol => "protocol",
            Self::BufOverflow => "buf_overflow",
            Self::Cancelled => "cancelled",
            Self::Other => "other",
        }
    }
}

/// midge 框架统一错误类型。
#[derive(Debug)]
pub enum MidgeError {
    /// 建连阶段失败（TCP/UDP/TLS 握手建连）。
    Connect(io::Error),
    /// 底层网络或系统 I/O 错误。
    Io(io::Error),
    /// 有界缓冲区溢出（拒绝静默无限扩容，防止内存泄漏）。
    BufOverflow { max_cap: usize, attempted: usize },
    /// 发送缓冲背压已满（非协议溢出，提示调用方等待可写或改用异步发送）。
    Backpressure,
    /// 有界容器已满（无可用槽位且无可淘汰过期项）。
    TableFull { capacity: usize },
    /// 连接已关闭或对端断开。
    Closed,
    /// 操作超时。
    Timeout,
    /// 使用了已释放或过期的资源句柄。
    InvalidHandle,
    /// 环境变量缺失、类型错误或命名不符合规范。
    InvalidEnv(String),
    /// HTTP/1.1 或上层协议解析失败。
    HttpParse(Cow<'static, str>),
    /// 协议校验或解包失败（如长度非法、TLS 解密错误、业务帧校验失败）。
    Protocol(Cow<'static, str>),
    /// 命令行指定的用例未注册。
    CaseNotFound(String),
    /// 收到压测停止信号，当前操作被主动取消。
    Cancelled,
    /// 业务自定义错误（仅用于低频异常路径）。
    Custom(Cow<'static, str>),
}

/// 框架统一返回类型别名。
pub type Result<T> = std::result::Result<T, MidgeError>;

impl MidgeError {
    /// 构造静态消息的自定义错误（零分配）。
    #[inline]
    pub const fn custom_static(msg: &'static str) -> Self {
        Self::Custom(Cow::Borrowed(msg))
    }

    /// 构造动态消息的自定义错误（仅用于低频失败路径）。
    #[inline]
    pub fn custom(msg: impl Into<String>) -> Self {
        Self::Custom(Cow::Owned(msg.into()))
    }

    /// 构造静态消息的协议错误（零分配）。
    #[inline]
    pub const fn protocol_static(msg: &'static str) -> Self {
        Self::Protocol(Cow::Borrowed(msg))
    }

    /// 构造动态消息的协议错误（仅用于低频失败路径）。
    #[inline]
    pub fn protocol(msg: impl Into<String>) -> Self {
        Self::Protocol(Cow::Owned(msg.into()))
    }

    /// 获取该错误所属的监控大类。
    #[inline]
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::Connect(_) => ErrorKind::Connect,
            Self::Timeout => ErrorKind::Timeout,
            Self::Io(_) | Self::Closed => ErrorKind::Io,
            Self::HttpParse(_) | Self::Protocol(_) => ErrorKind::Protocol,
            Self::BufOverflow { .. } | Self::Backpressure | Self::TableFull { .. } => {
                ErrorKind::BufOverflow
            }
            Self::Cancelled => ErrorKind::Cancelled,
            Self::InvalidHandle | Self::InvalidEnv(_) | Self::CaseNotFound(_) | Self::Custom(_) => {
                ErrorKind::Other
            }
        }
    }

    /// 是否属于通常可在业务层尝试退避重连的瞬时网络/断连/超时错误。
    ///
    /// 返回 `false` 表示协议破坏、缓冲溢出、配置错误、主动取消或业务自定义错误，
    /// 业务脚本通常应直接向上返回让当前 Bot 终止并暴露故障。
    #[inline]
    pub const fn is_transient_network(&self) -> bool {
        matches!(
            self,
            Self::Connect(_) | Self::Io(_) | Self::Closed | Self::Timeout
        )
    }

    /// 是否因框架停机/进入收尾阶段被主动取消（多连接场景便于拦截次级连接取消并继续完成主连接优雅登出）。
    #[inline]
    pub const fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

impl fmt::Display for MidgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connect(err) => write!(f, "建连失败: {err}"),
            Self::Io(err) => write!(f, "I/O 错误: {err}"),
            Self::BufOverflow { max_cap, attempted } => {
                write!(
                    f,
                    "有界缓冲溢出: 上限 {max_cap} 字节，尝试写入 {attempted} 字节"
                )
            }
            Self::Backpressure => write!(f, "发送队列背压已满，请等待可写或改用异步发送"),
            Self::TableFull { capacity } => {
                write!(f, "有界容器已满: 容量上限 {capacity}")
            }
            Self::Closed => write!(f, "连接已关闭"),
            Self::Timeout => write!(f, "操作超时"),
            Self::InvalidHandle => write!(f, "无效或已失效的资源句柄"),
            Self::InvalidEnv(msg) => write!(f, "环境变量配置错误: {msg}"),
            Self::HttpParse(msg) => write!(f, "HTTP 解析失败: {msg}"),
            Self::Protocol(msg) => write!(f, "协议解析失败: {msg}"),
            Self::CaseNotFound(name) => write!(f, "未找到已注册的用例: {name}"),
            Self::Cancelled => write!(f, "压测任务已取消"),
            Self::Custom(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for MidgeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connect(err) | Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for MidgeError {
    #[inline]
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
