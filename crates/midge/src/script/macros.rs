//! Declarative macros for single-source-of-truth case configuration and reusable env groups.
//!
//! Deliberately bounded to declarative metadata, typed env binding, metric/stage slots,
//! and startup validation — business flows always remain plain Rust `async fn`.

/// Defines a single-level reusable environment variable group that expands under each
/// enclosing case's `<CASE_NAME>_` prefix.
///
/// # Example
/// ```ignore
/// midge::env_group! {
///     pub GatewayEnv {
///         /// Game gateway TCP address (IP:PORT or HOST:PORT)
///         target_addr: SocketAddr,
///         /// Login zone ID
///         zone_id: u32 = 1,
///         /// Shared login rate per second (burst 16)
///         login_rate: SharedRate<16> = 500.0,
///         /// Heartbeat interval (ms)
///         heartbeat_ms: Duration = 500,
///     }
/// }
/// ```
#[macro_export]
macro_rules! env_group {
    (
        $(#[doc = $group_doc:literal])*
        $vis:vis $group_name:ident {
            $(
                $(#[doc = $field_doc:literal])*
                $field:ident : $ty:ty $(= $default:expr)?
            ),* $(,)?
        }
    ) => {
        $(#[doc = $group_doc])*
        #[derive(Debug, Clone)]
        $vis struct $group_name {
            $(
                $(#[doc = $field_doc])*
                pub $field: $ty,
            )*
        }

        const _: () = {
            $(
                assert!(
                    $crate::script::is_valid_param_field(
                        <$ty as $crate::script::Param>::KIND,
                        stringify!($field),
                    ),
                    concat!(
                        "env_group! field `",
                        stringify!($field),
                        "` has an invalid unit suffix (Duration: _ms/_sec, SocketAddr: _addr, SharedRate: _rate)"
                    ),
                );
            )*
        };

        impl $crate::script::EnvGroup for $group_name {
            fn append_schema(schema: &mut $crate::env::EnvSchema) {
                let prefix = schema.required_prefix().to_string();
                $(
                    let _ = &prefix;
                    let name = $crate::script::build_env_var_name(&prefix, stringify!($field));
                    let desc = $crate::script::join_doc_lines(&[$($field_doc),*]);
                    let default_val: Option<std::borrow::Cow<'static, str>> = {
                        #[allow(unused_mut, unused_assignments)]
                        let mut v: Option<std::borrow::Cow<'static, str>> = None;
                        $(
                            v = Some($crate::script::format_param_default::<$ty, _>($default));
                        )?
                        v
                    };
                    schema.push_var($crate::env::EnvVarSpec {
                        name: std::borrow::Cow::Owned(name),
                        value_type: <$ty as $crate::script::Param>::VALUE_TYPE,
                        required: default_val.is_none(),
                        default: default_val,
                        description: desc,
                    });
                )*
            }

            fn from_env(prefix: &str, env: &$crate::env::ValidatedEnv) -> $crate::Result<Self> {
                let _ = (prefix, env);
                Ok(Self {
                    $(
                        $field: {
                            let name = $crate::script::build_env_var_name(prefix, stringify!($field));
                            <$ty as $crate::script::Param>::read(env, &name, stringify!($field))?
                        },
                    )*
                })
            }

            fn configure_limiters(&self, register: &mut dyn FnMut(&str, f64, u32)) {
                let _ = register;
                $(
                    <$ty as $crate::script::Param>::register_limiter(&self.$field, register);
                )*
            }
        }
    };
    ($($bad:tt)*) => {
        compile_error!(
            "invalid env_group! syntax: expected `[pub] GroupName { /// desc\\n field_name: Type [= default], ... }`"
        );
    };
}

/// Defines a case's `Config` struct, `EnvSchema`, metric/stage slot structs, and `CaseSpec`
/// from a single declaration.
///
/// Block order:
/// - Optional `group name: GroupType;` lines (single-level composition before `env`)
/// - Required `env { ... }` block (may be empty)
/// - Optional `metrics { ... }` and `stages { ... }` blocks (in either order)
/// - Optional `validate check_fn` at the end
///
/// # Example
/// ```ignore
/// midge::case_spec! {
///     /// Measure 4-byte TCP echo RTT and validate ordering.
///     ping_demo as Config {
///         env {
///             /// Target TCP echo address (IP:PORT or HOST:PORT)
///             target_addr: SocketAddr,
///             /// Per-bot send interval (ms)
///             interval_ms: Duration = 1000,
///         }
///         metrics { ping }
///     }
/// }
/// ```
#[macro_export]
macro_rules! case_spec {
    // Reversed order normalization: `stages { ... } metrics { ... }` -> canonical `metrics { ... } stages { ... }`
    (
        $(#[doc = $case_doc:literal])+
        $case_name:ident as $vis:vis $cfg_name:ident {
            $(group $grp_field:ident : $grp_ty:ty ;)*
            env {
                $(
                    $(#[doc = $field_doc:literal])*
                    $field:ident : $ty:ty $(= $default:expr)?
                ),* $(,)?
            } $(,)?
            stages { $($stage:ident),* $(,)? } $(,)?
            metrics { $($metric:ident),* $(,)? } $(,)?
            $(validate $validator:path $(,)?)?
        }
    ) => {
        $crate::case_spec! {
            @emit
            docs: [$($case_doc),+],
            case_name: $case_name,
            vis: $vis,
            cfg_name: $cfg_name,
            groups: [$($grp_field : $grp_ty),*],
            fields: [$(([$($field_doc),*], $field : $ty $(= $default)?)),*],
            metrics: [$($metric),*],
            stages: [$($stage),*],
            validate: [$($validator)?],
        }
    };

    // Canonical order: optional `metrics`, optional `stages`
    (
        $(#[doc = $case_doc:literal])+
        $case_name:ident as $vis:vis $cfg_name:ident {
            $(group $grp_field:ident : $grp_ty:ty ;)*
            env {
                $(
                    $(#[doc = $field_doc:literal])*
                    $field:ident : $ty:ty $(= $default:expr)?
                ),* $(,)?
            } $(,)?
            $(metrics { $($metric:ident),* $(,)? } $(,)?)?
            $(stages { $($stage:ident),* $(,)? } $(,)?)?
            $(validate $validator:path $(,)?)?
        }
    ) => {
        $crate::case_spec! {
            @emit
            docs: [$($case_doc),+],
            case_name: $case_name,
            vis: $vis,
            cfg_name: $cfg_name,
            groups: [$($grp_field : $grp_ty),*],
            fields: [$(([$($field_doc),*], $field : $ty $(= $default)?)),*],
            metrics: [$($($metric),*)?],
            stages: [$($($stage),*)?],
            validate: [$($validator)?],
        }
    };

    (
        @emit
        docs: [$($case_doc:literal),+],
        case_name: $case_name:ident,
        vis: $vis:vis,
        cfg_name: $cfg_name:ident,
        groups: [$($grp_field:ident : $grp_ty:ty),*],
        fields: [$(([$($field_doc:literal),*], $field:ident : $ty:ty $(= $default:expr)?)),*],
        metrics: [$($metric:ident),*],
        stages: [$($stage:ident),*],
        validate: [$($validator:path)?],
    ) => {
        #[doc(hidden)]
        #[allow(non_snake_case)]
        $vis mod $case_name {
            /// Strongly-bound protocol metric slots for this case.
            #[derive(Debug, Clone, Copy)]
            pub struct Metrics {
                $(
                    #[allow(missing_docs)]
                    pub $metric: $crate::metrics::MetricSlot,
                )*
            }

            /// Strongly-bound observability stage slots for this case.
            #[derive(Debug, Clone, Copy)]
            pub struct Stages {
                $(
                    #[allow(missing_docs)]
                    pub $stage: $crate::metrics::StageSlot,
                )*
            }
        }

        $(#[doc = $case_doc])+
        #[derive(Debug, Clone)]
        $vis struct $cfg_name {
            $(
                #[allow(missing_docs)]
                pub $grp_field: $grp_ty,
            )*
            $(
                $(#[doc = $field_doc])*
                pub $field: $ty,
            )*
            /// Pre-bound protocol metric slots.
            #[allow(dead_code)]
            pub metrics: $case_name::Metrics,
            /// Pre-bound observability stage slots.
            #[allow(dead_code)]
            pub stages: $case_name::Stages,
        }

        const _: () = {
            $(
                assert!(
                    $crate::script::is_valid_param_field(
                        <$ty as $crate::script::Param>::KIND,
                        stringify!($field),
                    ),
                    concat!(
                        "case_spec! field `",
                        stringify!($field),
                        "` has an invalid unit suffix (Duration: _ms/_sec, SocketAddr: _addr, SharedRate: _rate)"
                    ),
                );
            )*
        };

        impl $crate::script::CaseSpec for $cfg_name {
            const NAME: &'static str = stringify!($case_name);
            const DESCRIPTION: &'static str =
                $crate::script::trim_ascii_const(concat!($($case_doc),+));
            const METRIC_WHITELIST: &'static [&'static str] = &[$(stringify!($metric)),*];
            const STAGE_NAMES: &'static [&'static str] = &[$(stringify!($stage)),*];

            fn env_schema() -> $crate::env::EnvSchema {
                #[allow(unused_mut)]
                let mut schema = $crate::env::EnvSchema::for_case(Self::NAME);
                $(
                    <$grp_ty as $crate::script::EnvGroup>::append_schema(&mut schema);
                )*
                let prefix = schema.required_prefix().to_string();
                let _ = &prefix;
                $(
                    let name = $crate::script::build_env_var_name(&prefix, stringify!($field));
                    let desc = $crate::script::join_doc_lines(&[$($field_doc),*]);
                    let default_val: Option<std::borrow::Cow<'static, str>> = {
                        #[allow(unused_mut, unused_assignments)]
                        let mut v: Option<std::borrow::Cow<'static, str>> = None;
                        $(
                            v = Some($crate::script::format_param_default::<$ty, _>($default));
                        )?
                        v
                    };
                    schema.push_var($crate::env::EnvVarSpec {
                        name: std::borrow::Cow::Owned(name),
                        value_type: <$ty as $crate::script::Param>::VALUE_TYPE,
                        required: default_val.is_none(),
                        default: default_val,
                        description: desc,
                    });
                )*
                schema
            }

            fn from_env(
                env: &$crate::env::ValidatedEnv,
                metrics: &$crate::metrics::MetricRegistry,
            ) -> $crate::Result<Self> {
                let schema = Self::env_schema();
                let prefix = schema.required_prefix();
                let _ = (prefix, env, metrics);
                let cfg = Self {
                    $(
                        $grp_field: <$grp_ty as $crate::script::EnvGroup>::from_env(prefix, env)?,
                    )*
                    $(
                        $field: {
                            let name = $crate::script::build_env_var_name(prefix, stringify!($field));
                            <$ty as $crate::script::Param>::read(env, &name, stringify!($field))?
                        },
                    )*
                    metrics: $case_name::Metrics {
                        $(
                            $metric: $crate::script::require_metric_slot(
                                metrics,
                                stringify!($metric),
                            )?,
                        )*
                    },
                    stages: $case_name::Stages {
                        $(
                            $stage: $crate::script::require_stage_slot(
                                metrics,
                                stringify!($stage),
                            )?,
                        )*
                    },
                };
                $(
                    $validator(&cfg)?;
                )?
                Ok(cfg)
            }

            fn configure_limiters(&self, register: &mut dyn FnMut(&str, f64, u32)) {
                let _ = register;
                $(
                    <$grp_ty as $crate::script::EnvGroup>::configure_limiters(&self.$grp_field, register);
                )*
                $(
                    <$ty as $crate::script::Param>::register_limiter(&self.$field, register);
                )*
            }
        }
    };

    ($($bad:tt)*) => {
        compile_error!(
            "invalid case_spec! syntax: expected `/// desc\\n case_name as Config { [group name: GroupType;] env { ... } [metrics { ... }] [stages { ... }] [validate fn_name] }` (blocks must not repeat)"
        );
    };
}
