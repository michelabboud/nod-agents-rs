//! Phase 6 slice 1 eval corpus tests (Tier 1): every scenario
//! in `evals/fixtures/` replays through the real turn executor
//! against recorded model steps and must pass its recorded
//! expectations. No database, no network, no live model calls:
//! the harness (`nod_server::evals`) cannot construct a
//! provider client by construction.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use nod_server::evals::{
    EXIT_ERROR, EXIT_PASS, exit_code, load_and_run_suite, load_scenarios, suite_report_json,
};

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("evals/fixtures")
}

/// The starter corpus slice 1 must keep green: simple reply,
/// tool loop, approval gate, overflow compaction, steering,
/// and a delegate child turn.
const REQUIRED_SCENARIOS: &[&str] = &[
    "simple-reply",
    "tool-loop-completed",
    "tool-call-approval-gate",
    "overflow-compaction-retry",
    "steer-acknowledgment",
    "delegate-child-turn",
];

#[tokio::test]
async fn fixture_corpus_all_pass() {
    let report = load_and_run_suite(&fixtures_dir())
        .await
        .expect("fixture directory loads and runs");
    let ids: BTreeSet<&str> = report
        .results
        .iter()
        .map(|result| result.id.as_str())
        .collect();
    for required in REQUIRED_SCENARIOS {
        assert!(
            ids.contains(required),
            "missing fixture scenario {required}"
        );
    }
    let failures: Vec<String> = report
        .results
        .iter()
        .filter(|result| !result.passed)
        .flat_map(|result| {
            result
                .checks
                .iter()
                .filter(|check| !check.passed)
                .map(move |check| format!("{} check {}: {}", result.id, check.name, check.detail))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "eval fixture failures:\n{}",
        failures.join("\n")
    );
    assert_eq!(exit_code(&report), EXIT_PASS);
}

#[tokio::test]
async fn fixture_report_is_byte_identical_across_runs() {
    let first = load_and_run_suite(&fixtures_dir())
        .await
        .expect("first run");
    let second = load_and_run_suite(&fixtures_dir())
        .await
        .expect("second run");
    assert_eq!(first, second);
    let json_first = suite_report_json(&first).expect("report serializes");
    let json_second = suite_report_json(&second).expect("report serializes");
    assert_eq!(json_first, json_second);

    let value: serde_json::Value = serde_json::from_str(&json_first).expect("report is JSON");
    assert_eq!(value["failed"], 0);
    assert_eq!(value["passed"], value["total"]);
    assert!(value["total"].as_u64().expect("total is a number") >= 6);
}

#[tokio::test]
async fn missing_fixture_directory_is_an_error_not_a_pass() {
    let missing = fixtures_dir().join("does-not-exist");
    let error = load_scenarios(&missing).expect_err("missing directory must error");
    assert!(error.to_string().contains("does-not-exist"), "{error}");
}

struct EvalDirectory(PathBuf);

impl EvalDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("nod-eval-strict-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for EvalDirectory {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("could not remove eval test directory {:?}: {error}", self.0);
        }
    }
}

fn assert_cli_rejects(dir: &Path, diagnostic: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_nod-evals"))
        .arg("run")
        .arg(dir)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert_eq!(output.status.code(), Some(EXIT_ERROR), "{stderr}");
    assert!(stderr.contains(diagnostic), "{stderr}");
    assert!(output.stdout.is_empty());
}

fn write_fixture(dir: &Path, filename: &str, expect: serde_json::Value) {
    let fixture = serde_json::json!({
        "version": 1,
        "id": "same-id",
        "context": { "user_text": "hi", "owner_message_count": 1 },
        "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
        "expect": expect,
    });
    std::fs::write(dir.join(filename), fixture.to_string()).unwrap();
}

#[test]
fn cli_rejects_empty_fixture_directory() {
    let dir = EvalDirectory::new();
    assert_cli_rejects(&dir.0, "no .json fixtures");
}

#[test]
fn cli_rejects_duplicate_ids() {
    let dir = EvalDirectory::new();
    let expect = serde_json::json!({"settle": "succeeded"});
    write_fixture(&dir.0, "01.json", expect.clone());
    write_fixture(&dir.0, "02.json", expect);
    assert_cli_rejects(&dir.0, "duplicate scenario id");
}

#[test]
fn cli_rejects_unknown_expectation_key() {
    let dir = EvalDirectory::new();
    write_fixture(
        &dir.0,
        "01.json",
        serde_json::json!({"settle": "succeeded", "model_step": 1}),
    );
    assert_cli_rejects(&dir.0, "unknown field `model_step`");
}

#[test]
fn cli_rejects_expectations_without_effective_checks() {
    let dir = EvalDirectory::new();
    for expect in [
        serde_json::json!({}),
        serde_json::json!({"usage": {}}),
        serde_json::json!({"usage": {"input_tokens": null}, "compaction": {}}),
    ] {
        write_fixture(&dir.0, "01.json", expect);
        assert_cli_rejects(&dir.0, "scenario must declare at least one expectation");
    }
    write_fixture(&dir.0, "01.json", serde_json::json!({"assistant_text": {}}));
    assert_cli_rejects(&dir.0, "missing field `mode`");
}

#[test]
fn cli_rejects_empty_substring_expectations_with_or_without_other_checks() {
    use serde_json::json;

    let dir = EvalDirectory::new();
    let mut cases = Vec::new();
    for field in [
        "history_contains",
        "history_not_contains",
        "tool_results_seen",
    ] {
        for needles in [json!([]), json!([""]), json!(["", "x"])] {
            cases.push((field, json!({field: needles})));
        }
    }
    cases.extend([
        (
            "assistant_text.text",
            json!({"assistant_text": {"mode": "contains", "text": ""}}),
        ),
        (
            "assistant_text.pattern",
            json!({"assistant_text": {"mode": "regex", "pattern": ""}}),
        ),
        (
            "compaction.summary_contains",
            json!({"compaction": {"summary_contains": ""}}),
        ),
        ("tool_calls", json!({"tool_calls": ["", "lookup"]})),
        ("steered_seen", json!({"steered_seen": [""]})),
    ]);
    for (field, mut expect) in cases {
        let diagnostic = format!("same-id: {field}");
        write_fixture(&dir.0, "01.json", expect.clone());
        assert_cli_rejects(&dir.0, &diagnostic);
        expect["settle"] = json!("succeeded");
        write_fixture(&dir.0, "01.json", expect);
        assert_cli_rejects(&dir.0, &diagnostic);
    }
}
