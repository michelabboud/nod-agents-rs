# Evals — deterministic recorded harness and the live-model gate

The [recorded harness](../crates/nod-server/src/evals.rs) replays 15
scenarios through the Rust turn executor. The [nod-evals command](../crates/nod-server/src/bin/nod-evals.rs)
runs the corpus and renders saved reports. The live-model check is
[owner-run](#owner-run-manual-live-model-gate).

Report recorded fixtures, database tests, and live-model evaluations as
separate results.

| Line | What | Runs |
|---|---|---|
| Tier 1 recorded | Fixtures replay through the real `nod-runtime` executor without network access, a database, or credentials | `cargo test --locked --workspace` and `nod-evals run` in continuous integration (CI) |
| Tier 2 PostgreSQL suites | Tests marked `#[ignore]` run against a disposable PostgreSQL instance | The [CI workflow](../.github/workflows/ci.yml) sets `TEST_DATABASE_URL` and runs them with `-- --ignored`. See [CONTRIBUTING.md](../CONTRIBUTING.md#checks-before-a-commit) to run them locally |
| Live-model gate | Real models run real scenarios | Owner-run only |

## Running the recorded harness

```bash
# Corpus replay + determinism (Part A entry):
cargo test --locked -p nod-server --test evals

# Corpus + report/exit wiring (Part B entry):
cargo test --locked -p nod-server --test evals_harness

# Per-scenario PASS lines:
cargo test --locked -p nod-server --test evals_harness -- --nocapture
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
codes are `EXIT_PASS` (0) when all scenarios pass, `EXIT_FAIL` (1) when
any fail, and `EXIT_ERROR` (2) for usage or input errors. A directory with
no fixtures or a scenario with no steps or expectations is an input error.

The standalone command-line interface (CLI) uses the recorded harness.
It supports these three commands.

```bash
cargo run --locked -p nod-server --bin nod-evals -- run crates/nod-server/evals/fixtures \
  > report.json        # PASS/FAIL lines on stderr; pure JSON report on stdout
cargo run --locked -p nod-server --bin nod-evals -- report report.json --out report.html
cargo run --locked -p nod-server --bin nod-evals -- markdown report.json   # CI summary
```

`report` renders one self-contained HTML file (inline SVG bars, no
external resources); `markdown` is the CI-summary form. Both carry
the recorded-only line: recorded output never implies a live result.
The CLI rejects upstream live commands such as `doctor`, `gate`, and
`judge`. Use the [owner-run gate](#owner-run-manual-live-model-gate) for
results from real models.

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
   Copy the summary into the release record using the
   [sign-off template](release-checklist.md#4-sign-off-template).
4. **Inconclusive is not pass.** Provider or infra faults are
   excluded and retried per the suite's own policy; a run with no
   scored attempts, or a missing baseline comparison where one was
   required, records as inconclusive.
5. **Never** move any part of this gate into CI, never let the
   recorded harness print or imply a live result, and never backfill
   the sign-off from memory. A capture/recording mode, when built,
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
