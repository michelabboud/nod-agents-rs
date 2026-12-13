//! Phase 6 slice 1 eval corpus tests (Tier 1): every scenario
//! in `evals/fixtures/` replays through the real turn executor
//! against recorded model steps and must pass its recorded
//! expectations. No database, no network, no live model calls:
//! the harness (`nod_server::evals`) cannot construct a
//! provider client by construction.

use std::collections::BTreeSet;
use std::path::PathBuf;

use nod_server::evals::{
    EXIT_PASS, exit_code, load_and_run_suite, load_scenarios, suite_report_json,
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

#[test]
fn empty_fixture_directory_and_duplicate_ids_are_rejected() {
    let base = std::env::temp_dir().join(format!("nod-eval-strict-{}", uuid::Uuid::new_v4()));
    let empty_dir = base.join("empty");
    std::fs::create_dir_all(&empty_dir).unwrap();
    let err = load_scenarios(&empty_dir).expect_err("empty fixture directory must error");
    assert!(err.to_string().contains("no .json fixtures"), "{err}");

    let dup_dir = base.join("dup");
    std::fs::create_dir_all(&dup_dir).unwrap();
    let fixture = r#"{
      "version": 1,
      "id": "same-id",
      "context": { "user_text": "hi", "owner_message_count": 1 },
      "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
      "expect": { "settle": "succeeded" }
    }"#;
    std::fs::write(dup_dir.join("01.json"), fixture).unwrap();
    std::fs::write(dup_dir.join("02.json"), fixture).unwrap();
    let err = load_scenarios(&dup_dir).expect_err("duplicate scenario ids must fail");
    assert!(err.to_string().contains("duplicate scenario id"), "{err}");

    let _ = std::fs::remove_dir_all(&base);
}
