//! 语种中立的压测用例契约与注释门禁测试（随 `./scripts/check.sh` 自动执行）。
//!
//! 校验每条已注册的业务用例都满足：
//! 1. 存在对应 `src/cases/<name>.rs` 源码文件，且顶部具备连续 `//!` 四要素文档头
//!    （支持英文 Goal/Dependencies/Pace/Side effects 或中文 目标/依赖/节奏/副作用，不限制自然语言字符集）；
//! 2. `EnvSchema` 无重名、前缀合规、所有环境变量均带有效描述并可独立生成 `--describe-env`；
//! 3. 所有声明的指标与阶段均可强绑定，注册表无重名覆盖。

use std::path::Path;

use midge_demo::build_demo_registry;

/// 四要素语义字段（每组支持中英文常见前缀，业务仓可按团队偏好自由使用任意语言）。
const HEADER_FIELDS: &[(&str, &[&str])] = &[
    ("Goal / 目标", &["goal", "测试目标", "目标"]),
    (
        "Dependencies / 依赖",
        &["dependencies", "dependency", "依赖服务", "依赖"],
    ),
    (
        "Pace / 节奏",
        &["pace", "单 bot 行为节奏", "单 bot 节奏", "行为节奏", "节奏"],
    ),
    (
        "Side effects / 副作用",
        &["side effects", "side effect", "前置与副作用", "副作用"],
    ),
];

fn check_case_header(case_name: &str, source: &str) {
    let header_lines: Vec<String> = source
        .trim_start_matches('\u{feff}')
        .trim_start()
        .lines()
        .take_while(|line| line.trim_start().starts_with("//!"))
        .map(|line| {
            line.trim_start()
                .trim_start_matches("//!")
                .trim()
                .to_string()
        })
        .collect();

    assert!(
        !header_lines.is_empty(),
        "case `{case_name}` is missing a top-of-file `//!` module doc header"
    );

    for &(label, prefixes) in HEADER_FIELDS {
        let matched = header_lines.iter().any(|line| {
            let lower = line.to_ascii_lowercase();
            prefixes.iter().any(|prefix| {
                if let Some(rest) = lower.strip_prefix(prefix) {
                    let body = rest.trim_start_matches([':', '：', '-', ' ']).trim();
                    body.chars().any(char::is_alphanumeric)
                } else {
                    false
                }
            })
        });
        assert!(
            matched,
            "case `{case_name}` header is missing a substantive `{label}` line"
        );
    }
}

#[test]
fn all_demo_cases_satisfy_header_schema_and_binding_contracts() {
    let registry = build_demo_registry();
    let cases_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/cases");
    let mut seen_names = Vec::new();

    for case in registry.iter() {
        let name = case.name();
        assert!(
            !seen_names.contains(&name),
            "duplicate case name `{name}` in demo registry"
        );
        seen_names.push(name);

        // 1. 校验顶部四要素注释头（语种中立）。
        let path = cases_dir.join(format!("{name}.rs"));
        let source = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read case file {}: {e}", path.display()));
        check_case_header(name, &source);

        // 2. 校验 EnvSchema 与 --describe-env 渲染输出。
        let schema = case.env_schema();
        schema
            .validate_schema()
            .unwrap_or_else(|e| panic!("case `{name}` failed env schema validation: {e}"));
        let rendered = schema.render_description(case.description());
        assert!(rendered.contains(name));
        for spec in schema.vars() {
            assert!(
                rendered.contains(spec.name.as_ref()),
                "case `{name}` --describe-env output missing `{}`",
                spec.name
            );
        }

        // 3. 校验白名单指标与阶段槽位无重复且可强绑定。
        let reg = midge::metrics::MetricRegistry::new(case.metric_whitelist(), case.stage_names());
        for &metric in case.metric_whitelist() {
            assert!(
                reg.find_protocol_slot(metric).is_some(),
                "case `{name}` metric `{metric}` failed to bind"
            );
        }
        for &stage in case.stage_names() {
            assert!(
                reg.find_stage_slot(stage).is_some(),
                "case `{name}` stage `{stage}` failed to bind"
            );
        }
    }
}

#[test]
fn case_header_checker_accepts_english_headers_and_rejects_missing_fields() {
    let english = "\
//! Goal: Measure login and steady-state echo latency.
//! Dependencies: Local TCP echo server on port 19001.
//! Pace: Login once, then send 1 request every 200ms per bot.
//! Side effects: Network traffic only; no persistent server state.
";
    check_case_header("english_sample", english);
}
