//! Phase 6 slice 1 Part B: corpus + report wiring over the Part A
//! harness (`nod_server::evals`).
//!
//! Part A owns the harness API, scenario schema, scorer, and JSON
//! report; Part B owns the corpus in `crates/nod-server/evals/`
//! (six starter fixtures plus nine Part B scenarios) and this entry
//! point. These tests pin the wiring Part B is responsible for:
//! the full corpus runs green through `load_and_run_suite`, the
//! suite report JSON carries the totals a CLI would print, exit
//! codes map pass/fail correctly, and schema-version rejection
//! names the scenario. Replay semantics themselves are covered by
//! `tests/evals.rs` and the unit tests in `src/evals.rs`.
//!
//! No database, no network, no live model: the harness cannot
//! construct a provider client. The owner-run live-model gate is
//! separate and manual — see `docs/evals.md`. This entry never
//! claims a live result.

use std::collections::BTreeSet;
use std::path::PathBuf;

use nod_server::evals::{
    EXIT_FAIL, EXIT_PASS, SuiteReport, evaluate_scenario, exit_code, load_and_run_suite,
    parse_scenario, suite_report_json,
};

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("evals/fixtures")
}

/// Fixture count floor: 6 Part A starters (01–06) plus 9 Part B
/// scenarios (07–15). Raising the corpus raises this floor.
const MIN_CORPUS_SCENARIOS: usize = 15;

#[tokio::test]
async fn corpus_suite_report_wiring_passes() {
    let report = load_and_run_suite(&fixtures_dir())
        .await
        .expect("corpus loads and runs");
    assert!(
        report.total >= MIN_CORPUS_SCENARIOS,
        "corpus shrank: total {} < {MIN_CORPUS_SCENARIOS}",
        report.total
    );
    assert_eq!(report.failed, 0, "corpus must be fully green: {report:?}");
    assert_eq!(report.passed, report.total);
    assert!(report.all_passed());
    assert_eq!(exit_code(&report), EXIT_PASS);

    let mut ids = BTreeSet::new();
    for result in &report.results {
        assert!(result.passed, "scenario {} failed", result.id);
        assert!(
            ids.insert(result.id.as_str()),
            "duplicate scenario id '{}'",
            result.id
        );
    }

    let json = suite_report_json(&report).expect("report serializes");
    let value: serde_json::Value = serde_json::from_str(&json).expect("report is JSON");
    assert_eq!(value["failed"], 0);
    assert_eq!(value["passed"], value["total"]);
    assert_eq!(
        value["total"].as_u64().expect("total is a number") as usize,
        report.total
    );
    assert_eq!(
        value["results"]
            .as_array()
            .expect("results is an array")
            .len(),
        report.total
    );
}

#[tokio::test]
async fn failing_expectation_maps_to_exit_fail() {
    let probe = r#"{
      "version": 1,
      "id": "wiring-probe",
      "context": { "user_text": "hi", "owner_message_count": 1 },
      "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
      "expect": { "settle": "failed", "model_steps": 1 }
    }"#;
    let scenario = parse_scenario("wiring-probe", probe).expect("probe scenario parses");
    let report = evaluate_scenario(&scenario)
        .await
        .expect("probe scenario evaluates");
    assert!(!report.passed, "wrong settle expectation must fail");
    assert!(
        report.checks.iter().any(|check| !check.passed),
        "at least one named check must fail: {:?}",
        report.checks
    );
    let suite = SuiteReport::new(vec![report]);
    assert_eq!(suite.failed, 1);
    assert_eq!(exit_code(&suite), EXIT_FAIL);
}

#[test]
fn unknown_version_rejected_with_scenario_id() {
    let probe = r#"{
      "version": 2,
      "id": "future-probe",
      "context": { "user_text": "hi", "owner_message_count": 1 },
      "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
      "expect": { "settle": "succeeded" }
    }"#;
    let error =
        parse_scenario("future-probe", probe).expect_err("schema version 2 must be rejected");
    let message = error.to_string();
    assert!(message.contains("future-probe"), "{message}");
    assert!(message.contains("version"), "{message}");
}

#[test]
fn unknown_fields_and_empty_expectations_are_rejected() {
    let unknown_field = r#"{
      "version": 1,
      "id": "unknown-probe",
      "context": { "user_text": "hi", "owner_message_count": 1 },
      "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
      "expect": { "settle": "succeeded", "typo_field": 1 }
    }"#;
    let err = parse_scenario("unknown-probe", unknown_field)
        .expect_err("unknown expectation field must be rejected");
    assert!(err.to_string().contains("unknown field"), "{err}");

    let empty_expect = r#"{
      "version": 1,
      "id": "empty-expect",
      "context": { "user_text": "hi", "owner_message_count": 1 },
      "steps": [{ "outcome": { "kind": "text", "text": "ok" } }],
      "expect": {}
    }"#;
    let err = parse_scenario("empty-expect", empty_expect)
        .expect_err("empty expectation must be rejected");
    assert!(err.to_string().contains("expectation"), "{err}");
}
