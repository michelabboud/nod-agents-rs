# Evals — deterministic recorded harness and the live-model gate

Status: Phase 6 slice 1 is in tree. Part A landed the harness as
`nod_server::evals` (`crates/nod-server/src/evals.rs`): scenario
schema, recorded-agent replay, scorer, suite report, and exit codes.
Part B landed the corpus (`crates/nod-server/evals/fixtures/`, 15
scenarios) and the report-wiring tests. The live-model half is
**not** built and remains an explicit owner-run manual gate (below).
Nothing here claims a live run happened.

Three evidence lines, always reported separately (migration plan
rule): unit fixtures, Tier 2 DB suites, and live evals are never
merged into one number.

| Line | What | Runs |
|---|---|---|
| Tier 1 recorded (this slice) | Recorded fixtures replayed through the real `nod-runtime` executor inside `nod_server::evals`; the harness cannot construct a provider client | Default `cargo test --workspace`; no DB, network, or credentials |
| Tier 2 DB suites | Existing `#[ignore]` suites (`phase4_runtime`, `phase1`, integrations) against a disposable Postgres | Manual only, `-- --ignored` with `TEST_DATABASE_URL` |
| Live-model gate | Real models against real scenarios, upstream-style | Owner-run manual only. Never CI. See the gate section below |

## Running the recorded harness

```bash
# Corpus replay + determinism (Part A entry):
cargo test -p nod-server --test evals

# Corpus + report/exit wiring (Part B entry):
cargo test -p nod-server --test evals_harness

# Per-scenario PASS lines:
cargo test -p nod-server --test evals_harness -- --nocapture
```

No environment variables are needed. A failing scenario prints each
failed named check with expected and actual values. Asking for more
steps than a fixture records fails that scenario
(`fixture_exhausted` check); the recorded agent never falls back to a
canned success.

Suite report (the CLI/report surface): `load_and_run_suite(dir)`
returns a `SuiteReport` — `total`, `passed`, `failed`, and per-scenario
`results` (`id`, `passed`, `checks[]` with `name`/`passed`/`detail`) —
serialized by `suite_report_json` as pretty JSON with stable field
order and no timestamps, so repeated runs are byte-identical. Exit
codes: `EXIT_PASS` (0) when all scenarios pass, `EXIT_FAIL` (1) when
any fail, `EXIT_ERROR` (2) for load/parse errors, which never reach a
report and are mapped by the caller.

Standalone recorded CLI (E7, gap-4): `crates/nod-server/src/bin/nod-evals.rs`
links the harness library only; the server binary stays pure.

```bash
cargo run -p nod-server --bin nod-evals -- run crates/nod-server/evals/fixtures \
  > report.json        # PASS/FAIL lines on stderr; pure JSON report on stdout
cargo run -p nod-server --bin nod-evals -- report report.json --out report.html
cargo run -p nod-server --bin nod-evals -- markdown report.json   # CI summary
```

`report` renders one self-contained HTML file (inline SVG bars, no
external resources); `markdown` is the CI-summary form. Both carry
the recorded-only line: recorded output never implies a live result.
Upstream's live commands (doctor/models/refs/compare/gate/merge/
runs/tiers/judge, LongMemEval/WhisperBench) are E2–E6 SEAM-EXTERNAL
owner-run surface — the CLI refuses them by name and never stub-runs
a live model.

## Corpus format

One JSON file per scenario in `crates/nod-server/evals/fixtures/`,
numbered `NN-<slug>.json`, loaded in sorted-path order. The full
format spec is [`crates/nod-server/evals/README.md`](../crates/nod-server/evals/README.md);
summary:

- `version` must be `1`; `id` non-empty (rejection errors name the id).
- `context`: `history`, `user_text`, `system_prompt`,
  `session_entries`, `context_window`, `owner_message_count`,
  `retry_count`, `fence_token` (0/absent normalizes to 1),
  `delegate_child`. Turn/thread/session ids are fixed constants in
  the runner — fixtures never carry run-specific values.
- `tool_defs`: port `ToolDef` JSON with an object `parameters`
  schema (argument validation runs against it).
- `tools`: scripted registry, one entry per tool name —
  `completed`/`failed` with `text`, `app_confirmation`, `waiting`
  with `reason`, or terminal `final` with `text`. Unscripted tools
  fail closed as unavailable.
- `steps`: recorded outcomes replayed in order — `text`,
  `tool_calls`, `failed` (with classified `failure`), `waiting`,
  `transport_error`, `cancelled`; most kinds may carry `usage`.
- `steer_pushes`: `[{on_step, text}]`, 1-based, pushed during that
  model step and arriving on the next request.
- `summarizer`: optional scripted compaction summarizer
  (`returns`/`fails`); absent disables compaction.
- `expect`: named checks — `settle`, `assistant_text`
  (`exact`/`contains`/`regex`), `failure_kind`, `waiting_reason`,
  `tool_calls` (dispatch order), `model_steps`, `steered_seen`
  (flat, across steps), `usage` (checked fields only),
  `ran_non_read_tool`, `compaction`, `history_contains` /
  `history_not_contains`, `tool_results_seen`, `summarizer_calls`.
  Absent fields are not checked.

Determinism: sorted load order, normalized ids and fence, no
timestamps, 5-second wall-clock bound per scenario. All fixture data
is synthetic and hand-authored — no real names, accounts,
transcripts, secrets, or recorded model output (upstream has no
golden/recorded fixtures either; its deterministic tests use a
scripted model the same way). Do not paste real conversation text
into fixtures, and derive expectations from executor rules (plan
section 2.3, `crates/nod-runtime/src/executor.rs` tests), never by
running a model and copying its answer into `expect`. Each fixture's
`description` names the behavior it pins; new scenarios take the next
`NN-` number.

Corpus (15): Part A starters — `01-simple-reply`,
`02-tool-loop-completed`, `03-tool-call-approval-gate`,
`04-overflow-compaction-retry`, `05-steer-acknowledgment`,
`06-delegate-child-turn`. Part B additions —
`07-tool-loop-write-tool` (write tool, regex text),
`08-transient-failure-retries`, `09-transient-failure-exhausted`,
`10-permanent-failure-fails`, `11-empty-text-fails`,
`12-ask-user-waiting`, `13-final-dispatch-terminal`,
`14-tool-failure-result-recovers`, `15-delegate-cap-exceeded`.

## Owner-run manual live-model gate

Live evals call real models, cost real money (upstream sees roughly
$0.10–0.50 per attempt), and are non-deterministic. Upstream runs its
capability suite nightly in CI but explicitly non-gating, and its
release/live tiers are manual-only ("Run it on your computer before a
release. CI never runs it"). This repo has no live runner yet — the
harness module deliberately cannot construct a provider client — so
the gate today is a recorded owner decision, not a command:

1. **Before running, record the plan**: commit under test, model(s),
   tier/suite, repeats, budget cap, date. Decide what result would
   block a release before you see the number.
2. **Run only with your own credentials**, from your own environment.
   Never production keys, accounts, or recipients. Never paste keys
   into fixtures, reports, or commits. Keep raw reports under
   `.local/` (gitignored) or another private location; commit only
   the summary line below.
3. **Record the result on its own line**: date, commit, model, tier,
   scenarios/attempts, pass rate, spend, and where the report lives.
   This is what fills the `[EVAL LINE]` placeholder in `README.md`.
   Until a real run is recorded there, Phase 4/6 exit is not claimed
   on eval evidence — and the deterministic harness above never
   counts toward that line.
4. **Inconclusive is not pass.** Provider or infra faults are
   excluded and retried per the suite's own policy; a run with no
   scored attempts, or a missing baseline comparison where one was
   required, records as inconclusive.
5. **Never** move any part of this gate into CI, never let the
   recorded harness print or imply a live result, and never backfill
   the EVAL line from memory. A capture/recording mode, when built,
   follows the same rule: explicit owner opt-in only, credentials
   checked before any network call, never in CI.

Upstream surfaces this gate ports from, when the live half is built:
the capability tiers (`pr`/`full`/`release`/`live`/`canary`) with
end-state grading and a judge model, the decision-level trust corpus
(synthetic prompts, fixed expected answers), LongMemEval and
WhisperBench runners, and the Fisher+Holm baseline gate. Each is
separately scoped; none is implied done by this slice.

## Later, separately gated

- DB-level scenarios through `execute_claimed` (`#[ignore]` +
  `TEST_DATABASE_URL`, mirroring `phase4_runtime.rs`): Tier 2 only.
- Capture mode behind a non-default `live` feature: records real
  request/outcome pairs into this schema. Owner-run only (gate above).
- The live port itself (judge, gate statistics, external benchmarks):
  owner-run manual reporting, never a CI gate.
