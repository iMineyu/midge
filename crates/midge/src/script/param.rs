//! Strongly-typed case parameters, compile-time unit suffix checks, and shared rate limiters.

use std::borrow::Cow;
use std::net::SocketAddr;
use std::time::Duration;

use crate::env::{EnvValueType, ValidatedEnv};
use crate::error::{MidgeError, Result};

/// Semantic category of a case parameter used for compile-time unit suffix verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamKind {
    /// UTF-8 string value.
    String,
    /// Unsigned 32-bit integer.
    U32,
    /// Unsigned 64-bit integer.
    U64,
    /// 64-bit floating-point number.
    F64,
    /// Boolean flag (`true`/`false`/`1`/`0`).
    Bool,
    /// Network socket address (`IP:PORT` or `HOST:PORT`, resolved once at startup).
    SocketAddr,
    /// Time duration (field name must end with `_ms` or `_sec`).
    Duration,
    /// Per-process shared rate limit in operations per second (field name must end with `_rate`).
    Rate,
}

/// Checks whether a `snake_case` Rust field name satisfies unit suffix rules for `kind`.
pub const fn is_valid_param_field(kind: ParamKind, field: &str) -> bool {
    match kind {
        ParamKind::Duration => duration_unit_code(field) != 0,
        ParamKind::SocketAddr => ends_with_ascii(field.as_bytes(), b"_addr"),
        ParamKind::Rate => ends_with_ascii(field.as_bytes(), b"_rate"),
        ParamKind::String | ParamKind::U32 | ParamKind::U64 | ParamKind::F64 | ParamKind::Bool => {
            true
        }
    }
}

/// Returns `1` for `_ms`, `2` for `_sec`, or `0` for an invalid duration field suffix.
pub const fn duration_unit_code(field: &str) -> u8 {
    let bytes = field.as_bytes();
    if ends_with_ascii(bytes, b"_ms") {
        1
    } else if ends_with_ascii(bytes, b"_sec") {
        2
    } else {
        0
    }
}

const fn ends_with_ascii(haystack: &[u8], suffix: &[u8]) -> bool {
    if haystack.len() < suffix.len() {
        return false;
    }
    let start = haystack.len() - suffix.len();
    let mut i = 0;
    while i < suffix.len() {
        if haystack[start + i] != suffix[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// Builds an uppercase `<PREFIX><FIELD>` environment variable name once during startup.
pub fn build_env_var_name(prefix: &str, field: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + field.len());
    out.push_str(prefix);
    for ch in field.chars() {
        out.push(ch.to_ascii_uppercase());
    }
    out
}

/// Joins doc-comment lines captured by `macro_rules!` into a single trimmed description string.
pub fn join_doc_lines(lines: &[&str]) -> Cow<'static, str> {
    let mut out = String::new();
    for line in lines {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(trimmed);
    }
    Cow::Owned(out)
}

/// Trims leading and trailing ASCII whitespace in a `const` context (used for case doc comments).
pub const fn trim_ascii_const(s: &'static str) -> &'static str {
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut end = bytes.len();
    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    let (_, rest) = bytes.split_at(start);
    let (trimmed, _) = rest.split_at(end - start);
    match std::str::from_utf8(trimmed) {
        Ok(valid) => valid,
        Err(_) => s,
    }
}

/// Shared single-process rate-limiter configuration parsed from an env var (`*_rate`).
///
/// The `BURST` const generic fixes the GCRA burst capacity at compile time, and the
/// framework automatically registers the limiter during case startup.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SharedRate<const BURST: u32 = 16> {
    limiter_name: &'static str,
    rate_per_sec: f64,
}

impl<const BURST: u32> SharedRate<BURST> {
    /// Returns the registered limiter name (use with `ctx.limiter_slot(rate.name())`).
    #[inline]
    pub const fn name(&self) -> &'static str {
        self.limiter_name
    }

    /// Returns the parsed rate limit in operations per second.
    #[inline]
    pub const fn rate_per_sec(&self) -> f64 {
        self.rate_per_sec
    }

    /// Returns the configured GCRA burst capacity.
    #[inline]
    pub const fn burst(&self) -> u32 {
        BURST
    }
}

/// Typed conversion for default values written inside `case_spec!` / `env_group!`.
///
/// Allows both native Rust literals (`200`, `500.0`, `true`, `"foo"`) and string literals
/// (`"200"`) while still type-checking invalid defaults at compile time.
pub trait ParamDefault<Target> {
    /// Formats the default value into the string representation consumed by `EnvSchema`.
    fn into_default_string(self) -> Cow<'static, str>;
}

/// Contract for types usable as fields inside `case_spec!` and `env_group!`.
pub trait Param: Sized + 'static {
    /// Underlying `EnvValueType` reported to `EnvSchema` and `--describe-env`.
    const VALUE_TYPE: EnvValueType;

    /// Semantic parameter kind checked against the Rust field suffix at compile time.
    const KIND: ParamKind;

    /// Reads and validates a typed parameter from `ValidatedEnv`.
    fn read(env: &ValidatedEnv, env_name: &str, field_name: &'static str) -> Result<Self>;

    /// Optionally registers a per-process rate limiter associated with this parameter.
    fn register_limiter(&self, _register: &mut dyn FnMut(&str, f64, u32)) {}
}

/// Formats a typed default literal for `T: Param`.
#[inline]
pub fn format_param_default<T: Param, D: ParamDefault<T>>(default: D) -> Cow<'static, str> {
    default.into_default_string()
}

impl ParamDefault<String> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<SocketAddr> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<u32> for u32 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl ParamDefault<u32> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<u64> for u64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl ParamDefault<u64> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<f64> for f64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl ParamDefault<f64> for u64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl ParamDefault<f64> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<bool> for bool {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(if self { "true" } else { "false" })
    }
}

impl ParamDefault<bool> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl ParamDefault<Duration> for u64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl ParamDefault<Duration> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl<const BURST: u32> ParamDefault<SharedRate<BURST>> for f64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl<const BURST: u32> ParamDefault<SharedRate<BURST>> for u64 {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Owned(self.to_string())
    }
}

impl<const BURST: u32> ParamDefault<SharedRate<BURST>> for &'static str {
    #[inline]
    fn into_default_string(self) -> Cow<'static, str> {
        Cow::Borrowed(self)
    }
}

impl Param for String {
    const VALUE_TYPE: EnvValueType = EnvValueType::String;
    const KIND: ParamKind = ParamKind::String;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        Ok(env.get_str(env_name)?.to_string())
    }
}

impl Param for u32 {
    const VALUE_TYPE: EnvValueType = EnvValueType::U32;
    const KIND: ParamKind = ParamKind::U32;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        env.get_u32(env_name)
    }
}

impl Param for u64 {
    const VALUE_TYPE: EnvValueType = EnvValueType::U64;
    const KIND: ParamKind = ParamKind::U64;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        env.get_u64(env_name)
    }
}

impl Param for f64 {
    const VALUE_TYPE: EnvValueType = EnvValueType::F64;
    const KIND: ParamKind = ParamKind::F64;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        env.get_f64(env_name)
    }
}

impl Param for bool {
    const VALUE_TYPE: EnvValueType = EnvValueType::Bool;
    const KIND: ParamKind = ParamKind::Bool;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        env.get_bool(env_name)
    }
}

impl Param for SocketAddr {
    const VALUE_TYPE: EnvValueType = EnvValueType::SocketAddr;
    const KIND: ParamKind = ParamKind::SocketAddr;

    fn read(env: &ValidatedEnv, env_name: &str, _field_name: &'static str) -> Result<Self> {
        env.get_addr(env_name)
    }
}

impl Param for Duration {
    const VALUE_TYPE: EnvValueType = EnvValueType::U64;
    const KIND: ParamKind = ParamKind::Duration;

    fn read(env: &ValidatedEnv, env_name: &str, field_name: &'static str) -> Result<Self> {
        let raw = env.get_u64(env_name)?;
        if raw == 0 {
            return Err(MidgeError::InvalidEnv(format!(
                "`{env_name}` duration must be greater than 0"
            )));
        }
        match duration_unit_code(field_name) {
            1 => Ok(Duration::from_millis(raw)),
            2 => Ok(Duration::from_secs(raw)),
            _ => Err(MidgeError::InvalidEnv(format!(
                "`{env_name}` duration field `{field_name}` must end with `_ms` or `_sec`"
            ))),
        }
    }
}

impl<const BURST: u32> Param for SharedRate<BURST> {
    const VALUE_TYPE: EnvValueType = EnvValueType::F64;
    const KIND: ParamKind = ParamKind::Rate;

    fn read(env: &ValidatedEnv, env_name: &str, field_name: &'static str) -> Result<Self> {
        let rate = env.get_f64(env_name)?;
        if !rate.is_finite() || rate <= 0.0 {
            return Err(MidgeError::InvalidEnv(format!(
                "`{env_name}` rate must be a finite positive number, got {rate}"
            )));
        }
        if BURST == 0 {
            return Err(MidgeError::InvalidEnv(format!(
                "`{env_name}` SharedRate burst capacity must be greater than 0"
            )));
        }
        Ok(Self {
            limiter_name: field_name,
            rate_per_sec: rate,
        })
    }

    fn register_limiter(&self, register: &mut dyn FnMut(&str, f64, u32)) {
        register(self.limiter_name, self.rate_per_sec, BURST);
    }
}
