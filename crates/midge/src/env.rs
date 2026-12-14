//! 环境变量命名规范、强类型校验与自描述清单模块。
//!
//! 规范要点（详见仓库根目录 `AGENTS.md`）：
//! 1. 框架参数统一使用 `MIDGE_*` 前缀；
//! 2. 业务用例参数强制使用 `<CASE_NAME>_<PARAM>[_<UNIT>]` 前缀，不加 `MIDGE_`；
//! 3. 每个参数必须声明清晰中文说明，支持 `--describe-env` 一键导出。

use std::borrow::Cow;
use std::collections::HashMap;
use std::net::SocketAddr;

use crate::error::{MidgeError, Result};

/// 环境变量读取源抽象（运行时读真实 OS 环境，单测注入内存表避免污染进程环境）。
pub trait EnvSource {
    fn get(&self, key: &str) -> Option<String>;
}

/// 进程真实操作系统环境变量读取源。
#[derive(Debug, Clone, Copy, Default)]
pub struct OsEnv;

impl EnvSource for OsEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

/// 用于测试和外部嵌入的内存环境变量表。
#[derive(Debug, Default, Clone)]
pub struct MapEnv {
    vars: HashMap<String, String>,
}

impl MapEnv {
    /// 创建空内存环境变量表。
    pub fn new() -> Self {
        Self::default()
    }

    /// 写入一条环境变量。
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) -> &mut Self {
        self.vars.insert(key.into(), value.into());
        self
    }
}

impl EnvSource for MapEnv {
    fn get(&self, key: &str) -> Option<String> {
        self.vars.get(key).cloned()
    }
}

/// 环境变量值类型声明。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvValueType {
    String,
    U32,
    U64,
    F64,
    Bool,
    SocketAddr,
}

impl EnvValueType {
    /// 用于 `--describe-env` 展示的类型名。
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::U32 => "u32",
            Self::U64 => "u64",
            Self::F64 => "f64",
            Self::Bool => "bool",
            Self::SocketAddr => "socket_addr",
        }
    }
}

/// 单条业务用例环境变量规范声明。
#[derive(Debug, Clone)]
pub struct EnvVarSpec {
    pub name: Cow<'static, str>,
    pub value_type: EnvValueType,
    pub required: bool,
    pub default: Option<Cow<'static, str>>,
    pub description: Cow<'static, str>,
}

/// 单个压测用例完整的环境变量 Schema。
#[derive(Debug, Clone)]
pub struct EnvSchema {
    case_name: &'static str,
    required_prefix: String,
    vars: Vec<EnvVarSpec>,
}

impl EnvSchema {
    /// 根据用例名构造环境变量 Schema（自动生成 `<CASE_NAME>_` 强制前缀）。
    pub fn for_case(case_name: &'static str) -> Self {
        let mut prefix = String::with_capacity(case_name.len() + 1);
        for ch in case_name.chars() {
            if ch == '-' || ch == ' ' {
                prefix.push('_');
            } else {
                prefix.push(ch.to_ascii_uppercase());
            }
        }
        prefix.push('_');
        Self {
            case_name,
            required_prefix: prefix,
            vars: Vec::new(),
        }
    }

    /// 获取本用例要求的前缀（例如 `TCP_ECHO_`）。
    pub fn required_prefix(&self) -> &str {
        &self.required_prefix
    }

    /// 声明一条必填环境变量。
    pub fn required(
        mut self,
        name: &'static str,
        value_type: EnvValueType,
        description: &'static str,
    ) -> Self {
        self.vars.push(EnvVarSpec {
            name: Cow::Borrowed(name),
            value_type,
            required: true,
            default: None,
            description: Cow::Borrowed(description),
        });
        self
    }

    /// 声明一条带默认值的可选环境变量。
    pub fn optional(
        mut self,
        name: &'static str,
        value_type: EnvValueType,
        default: &'static str,
        description: &'static str,
    ) -> Self {
        self.vars.push(EnvVarSpec {
            name: Cow::Borrowed(name),
            value_type,
            required: false,
            default: Some(Cow::Borrowed(default)),
            description: Cow::Borrowed(description),
        });
        self
    }

    /// 追加一条动态前缀或自定义 `EnvVarSpec`（供 `case_spec!` / `env_group!` 无泄漏拼装使用）。
    pub fn push_var(&mut self, spec: EnvVarSpec) {
        self.vars.push(spec);
    }

    /// 合并公共子流程（`flows/`）导出的环境变量片段。
    pub fn merge_specs(mut self, specs: &[EnvVarSpec]) -> Self {
        self.vars.extend_from_slice(specs);
        self
    }

    /// 获取已声明的全部变量清单。
    pub fn vars(&self) -> &[EnvVarSpec] {
        &self.vars
    }

    /// 校验 Schema 自身是否严格遵守 `AGENTS.md` 环境变量命名、唯一性与注释规范。
    pub fn validate_schema(&self) -> Result<()> {
        for (idx, spec) in self.vars.iter().enumerate() {
            if self.vars[..idx].iter().any(|prev| prev.name == spec.name) {
                return Err(MidgeError::InvalidEnv(format!(
                    "用例 `{}` 重复声明了环境变量 `{}`",
                    self.case_name, spec.name
                )));
            }
            if spec.name.starts_with("MIDGE_") {
                return Err(MidgeError::InvalidEnv(format!(
                    "用例 `{}` 的变量 `{}` 不得使用保留框架前缀 `MIDGE_`，请改为 `{}` 开头",
                    self.case_name, spec.name, self.required_prefix
                )));
            }
            if !spec.name.starts_with(&self.required_prefix) {
                return Err(MidgeError::InvalidEnv(format!(
                    "用例 `{}` 的变量 `{}` 必须以 `{}` 开头",
                    self.case_name, spec.name, self.required_prefix
                )));
            }
            if !spec
                .name
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(MidgeError::InvalidEnv(format!(
                    "环境变量 `{}` 必须为全大写 UPPER_SNAKE_CASE（仅允许 A-Z、0-9 和 _）",
                    spec.name
                )));
            }
            if spec.description.trim().is_empty()
                || !spec.description.chars().any(char::is_alphanumeric)
            {
                return Err(MidgeError::InvalidEnv(format!(
                    "env var `{}` must provide a non-empty description",
                    spec.name
                )));
            }
        }
        Ok(())
    }

    /// 校验 Schema 并从指定读取源解析出强类型 `ValidatedEnv`。
    pub fn load_from(&self, source: &dyn EnvSource) -> Result<ValidatedEnv> {
        self.validate_schema()?;
        let mut resolved = HashMap::with_capacity(self.vars.len());

        for spec in &self.vars {
            let raw = match source.get(spec.name.as_ref()) {
                Some(v) if !v.trim().is_empty() => v,
                _ => {
                    if let Some(ref def) = spec.default {
                        def.to_string()
                    } else if spec.required {
                        return Err(MidgeError::InvalidEnv(format!(
                            "missing required env var `{}` ({})",
                            spec.name, spec.description
                        )));
                    } else {
                        continue;
                    }
                }
            };

            let parsed = parse_value(spec.name.as_ref(), spec.value_type, &raw)?;
            resolved.insert(spec.name.to_string(), parsed);
        }

        Ok(ValidatedEnv { values: resolved })
    }

    /// 渲染供 `--describe-env` 输出的参数说明清单（框架标签用英文，业务描述按原样透出）。
    pub fn render_description(&self, case_desc: &str) -> String {
        let mut out = String::new();
        out.push_str(&format!("Case: {}\n", self.case_name));
        out.push_str(&format!("Description: {case_desc}\n"));
        out.push_str(&format!("Env prefix: {}\n\n", self.required_prefix));
        if self.vars.is_empty() {
            out.push_str("(No case-specific environment variables)\n");
            return out;
        }
        out.push_str("Environment variables:\n");
        for spec in &self.vars {
            let req = if spec.required {
                "required"
            } else {
                "optional"
            };
            let def = spec.default.as_deref().unwrap_or("-");
            out.push_str(&format!(
                "  - {} [{} | {} | default: {}]\n    {}\n",
                spec.name,
                spec.value_type.as_str(),
                req,
                def,
                spec.description
            ));
        }
        out
    }
}

#[derive(Debug, Clone)]
enum ParsedEnvValue {
    String(String),
    U32(u32),
    U64(u64),
    F64(f64),
    Bool(bool),
    SocketAddr(SocketAddr),
}

fn parse_value(name: &str, ty: EnvValueType, raw: &str) -> Result<ParsedEnvValue> {
    let trimmed = raw.trim();
    match ty {
        EnvValueType::String => Ok(ParsedEnvValue::String(trimmed.to_string())),
        EnvValueType::U32 => trimmed
            .parse::<u32>()
            .map(ParsedEnvValue::U32)
            .map_err(|_| {
                MidgeError::InvalidEnv(format!("`{name}` 需要 u32 整数，收到 `{trimmed}`"))
            }),
        EnvValueType::U64 => trimmed
            .parse::<u64>()
            .map(ParsedEnvValue::U64)
            .map_err(|_| {
                MidgeError::InvalidEnv(format!("`{name}` 需要 u64 整数，收到 `{trimmed}`"))
            }),
        EnvValueType::F64 => trimmed
            .parse::<f64>()
            .map(ParsedEnvValue::F64)
            .map_err(|_| MidgeError::InvalidEnv(format!("`{name}` 需要浮点数，收到 `{trimmed}`"))),
        EnvValueType::Bool => match trimmed.to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(ParsedEnvValue::Bool(true)),
            "0" | "false" | "no" | "off" => Ok(ParsedEnvValue::Bool(false)),
            _ => Err(MidgeError::InvalidEnv(format!(
                "`{name}` 需要布尔值（true/false/1/0），收到 `{trimmed}`"
            ))),
        },
        EnvValueType::SocketAddr => resolve_socket_addr(trimmed)
            .map(ParsedEnvValue::SocketAddr)
            .map_err(|_| {
                MidgeError::InvalidEnv(format!(
                    "`{name}` 需要合法 IP:PORT 或可解析的 HOST:PORT 地址（如 127.0.0.1:9000），收到 `{trimmed}`"
                ))
            }),
    }
}

/// 启动期解析 `IP:PORT` 或 `HOST:PORT`（仅在启动配置期调用一次，避免压测热路径阻塞 DNS 查询）。
pub fn resolve_socket_addr(host_port: &str) -> Result<SocketAddr> {
    let trimmed = host_port.trim();
    if let Ok(addr) = trimmed.parse::<SocketAddr>() {
        return Ok(addr);
    }
    use std::net::ToSocketAddrs;
    let mut iter = trimmed
        .to_socket_addrs()
        .map_err(|err| MidgeError::InvalidEnv(format!("无法解析目标地址 `{trimmed}`: {err}")))?;
    // 优先选择 IPv4 地址以兼容大多数内网压测监听配置，否则取首个解析结果。
    let mut first: Option<SocketAddr> = None;
    for addr in &mut iter {
        if addr.is_ipv4() {
            return Ok(addr);
        }
        if first.is_none() {
            first = Some(addr);
        }
    }
    first.ok_or_else(|| MidgeError::InvalidEnv(format!("地址 `{trimmed}` 未解析出任何 IP")))
}

/// 启动期校验通过后的强类型环境变量集合。
#[derive(Debug, Clone)]
pub struct ValidatedEnv {
    values: HashMap<String, ParsedEnvValue>,
}

impl ValidatedEnv {
    /// 获取字符串参数。
    pub fn get_str(&self, name: &str) -> Result<&str> {
        match self.values.get(name) {
            Some(ParsedEnvValue::String(s)) => Ok(s.as_str()),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到字符串环境变量 `{name}`"
            ))),
        }
    }

    /// 获取 `u32` 参数。
    pub fn get_u32(&self, name: &str) -> Result<u32> {
        match self.values.get(name) {
            Some(ParsedEnvValue::U32(v)) => Ok(*v),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到 u32 环境变量 `{name}`"
            ))),
        }
    }

    /// 获取 `u64` 参数。
    pub fn get_u64(&self, name: &str) -> Result<u64> {
        match self.values.get(name) {
            Some(ParsedEnvValue::U64(v)) => Ok(*v),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到 u64 环境变量 `{name}`"
            ))),
        }
    }

    /// 获取 `f64` 参数。
    pub fn get_f64(&self, name: &str) -> Result<f64> {
        match self.values.get(name) {
            Some(ParsedEnvValue::F64(v)) => Ok(*v),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到 f64 环境变量 `{name}`"
            ))),
        }
    }

    /// 获取布尔参数。
    pub fn get_bool(&self, name: &str) -> Result<bool> {
        match self.values.get(name) {
            Some(ParsedEnvValue::Bool(v)) => Ok(*v),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到 bool 环境变量 `{name}`"
            ))),
        }
    }

    /// 获取 `SocketAddr` 参数。
    pub fn get_addr(&self, name: &str) -> Result<SocketAddr> {
        match self.values.get(name) {
            Some(ParsedEnvValue::SocketAddr(v)) => Ok(*v),
            _ => Err(MidgeError::InvalidEnv(format!(
                "未找到 SocketAddr 环境变量 `{name}`"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_rejects_midge_prefix_and_missing_case_prefix() {
        let bad_midge = EnvSchema::for_case("login").required(
            "MIDGE_LOGIN_ADDR",
            EnvValueType::SocketAddr,
            "目标地址",
        );
        assert!(bad_midge.validate_schema().is_err());

        let bad_unprefixed = EnvSchema::for_case("login").required(
            "TARGET_ADDR",
            EnvValueType::SocketAddr,
            "目标地址",
        );
        assert!(bad_unprefixed.validate_schema().is_err());

        let bad_desc = EnvSchema::for_case("login").required(
            "LOGIN_TARGET_ADDR",
            EnvValueType::SocketAddr,
            "   ",
        );
        assert!(bad_desc.validate_schema().is_err());
    }

    #[test]
    fn schema_parses_typed_env_and_defaults() {
        let schema = EnvSchema::for_case("tcp_echo")
            .required(
                "TCP_ECHO_TARGET_ADDR",
                EnvValueType::SocketAddr,
                "目标 TCP 地址",
            )
            .optional(
                "TCP_ECHO_INTERVAL_MS",
                EnvValueType::U64,
                "200",
                "单 Bot 发包间隔（毫秒）",
            );

        let mut env_map = MapEnv::new();
        env_map.insert("TCP_ECHO_TARGET_ADDR", "127.0.0.1:9001");
        let parsed = schema.load_from(&env_map).unwrap();
        assert_eq!(
            parsed.get_addr("TCP_ECHO_TARGET_ADDR").unwrap(),
            "127.0.0.1:9001".parse().unwrap()
        );
        assert_eq!(parsed.get_u64("TCP_ECHO_INTERVAL_MS").unwrap(), 200);
    }
}
