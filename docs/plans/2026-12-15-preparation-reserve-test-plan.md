# Preparation Reserve Port — Regression Test Plan

Status: design research only. No production code changes in this slice.
Base: `705df8b` on `main` ("Close out Plans 01-06 at 1.36.10").
Scope item: [BACKLOG.md](../../BACKLOG.md) line 9 — "Preparation declines
are never recorded."

## Invariants that bound every test below

From [README.md](README.md) lines 9-12:

- No upstream sharing: analytics, trace sharing, feedback upload, and
  onboarding email stay forced off. A reserve refusal must emit no
  telemetry and write no usage row.
- Fail-closed security: vault, approvals, private-link guards, SSRF
  pins, and atomic writes stay strict. A reserve that cannot prove
  budget headroom must not dispatch.
- No weakened tests: existing assertions stay; new tests only add
  coverage or extend a truth table whose old behavior is unchanged.

## What exists today (verified by reading every cited body)

### Wired and ready

- Ledger read side. `preparation_limit` in
  `crates/nod-server/src/ledger.rs:322` computes `maximum`, `spent`
  (`details->>'preparation'='true'`), `reserved` (open
  `preparation_reservations` headroom), `exhausted`
  (`spent+reserved>=maximum`), and `reached` (`exhausted` OR a
  same-month decline that still does not fit:
  `spent+reserved+declined>maximum`, ledger.rs:333-334). The split is
  documented at ledger.rs:345-348: check-ins pause on `reached`;
  other preparation gates on `exhausted`.
- Decline store. `record_preparation_decline` (ledger.rs:287) upserts
  the greatest refused size per month; `clear_preparation_decline`
  (ledger.rs:313) deletes the row. Table `preparation_declines` is
  created idempotently on the read/write path (ledger.rs:273).
- Reservation schema. `preparation_reservations(owner_id,id,month,
  maximum_usd)` exists in `crates/nod-server/src/db.rs:522`, and the
  `model_usage_preparation_scope` index on `preparationId` exists at
  db.rs:508. Nothing inserts reservation rows today.
- Month arithmetic. `MONTH_START` (ledger.rs:20) truncates in the
  owner's preference time zone, falling back to UTC. Default
  preparation allowance is 5 USD (`DEFAULT_PREPARATION_USD`,
  ledger.rs:16; column default db.rs:521).
- Kind vocabulary. `ModelFailureKind::PreparationLimit` exists in
  `crates/nod-ports/src/agent.rs:766` with wire spelling
  `"preparation_limit"` (agent.rs:784) and parser (agent.rs:803).
  Doc intent (agent.rs:761-765): the request never reached the
  provider; distinct so check-ins stay paused until a request of
  that size fits again.
- No-fallback rule. `fallback_moves_on` returns false for
  `PreparationLimit` at any index before any window check
  (`crates/nod-server/src/thread.rs:3758-3760`), and
  `CandidateFallbackAgent` has two enforcement paths: the `Failed`
  outcome path via `has_fitting_later` (thread.rs:3840-3852) and the
  `Err` path via an explicit `preparation_refusal` match
  (thread.rs:3858-3868).
- No-retry rule (indirect). The executor retries only transient
  kinds (`crates/nod-runtime/src/executor.rs:422`,
  `retry_eligible = failure.is_transient() && ...`), and
  `is_transient` is exactly `rate_limited|timeout|unavailable`
  (agent.rs:810-812). `PreparationLimit` is therefore never retried,
  but no test pins that directly.
- Choice-change clearing. `Models::publish_cached`
  (`crates/nod-server/src/models.rs:1120`) fires the registered hook
  when a post-initialization selection or routes change lands
  (models.rs:1128-1142). Composition registers the hook at
  `crates/nod-server/src/main.rs:644`, which spawns
  `clear_preparation_decline` (main.rs:647-654).
- Check-in consumers of `reached`.
  `ScheduleIdeas::update` returns early when
  `limit_reached` is true (`crates/nod-server/src/schedule_ideas.rs:203`),
  served by `PreparationLimitImpl` reading `reached` from
  `preparation_limit` (main.rs:2040-2053). Bot themes gate the same
  way (`crates/nod-server/src/bot_themes.rs:181`, port at
  bot_themes.rs:322-334). Both ports fail open on DB error today
  (`false` at main.rs:2049 and bot_themes.rs:330); see decision D2.
- Monthly-limit pre-dispatch check. `ResolvingDecisionModel::check`
  (main.rs:2445) already refuses dispatch when monthly spend reaches
  the monthly limit (main.rs:2456-2470) and records settled decision
  usage through the sink at main.rs:2356-2401. This is the natural
  composition seam a reserve callback attaches to.

### Missing (the port)

- No reserve write path: nothing inserts into
  `preparation_reservations` and nothing calls
  `record_preparation_decline` from production code. The only caller
  of either decline function outside its definition is the test at
  ledger.rs:2660 and the choice-change hook at main.rs:649.
- The decision trait cannot carry the reserve callback:
  `DecisionModel::check` returns `Result<Value, String>`
  (`crates/nod-ports/src/decisions.rs:64-68`), and the module docs
  state the budget `reserve` callback cannot cross the trait
  (`crates/nod-providers/src/decisions.rs:14-23`). Failures collapse
  to the string "The decision service could not complete the check."
  (decisions.rs:814), so a typed `PreparationLimit` cannot survive
  the trait today.
- Settlement never tags preparation usage: the usage sink
  (main.rs:2362-2394) writes provider/model/category/operation/
  status/tokens/pricing but never `preparation=true` and never
  `preparationId`. Until the port tags settlements, `preparation_limit`
  always reads `spent=0` and `reserved=0`; only a recorded decline
  can move `reached`.

### Existing tests (what they actually prove)

| Test | Location | Proves | Does not prove |
|---|---|---|---|
| `preparation_decline_persists_until_it_fits` | ledger.rs:2633 (`#[ignore]`, DB) | decline 6.0 at limit 5 -> `reached=true, exhausted=false`; smaller decline 5.5 never shrinks; raise to 7 -> `reached=false`; lower to 5 -> `true`; clear -> `false` | boundary equality; month rollover; spent/reserved terms; reserve seam; dispatch suppression |
| `fallback_moves_on_never_leaves_primary_overflow_and_requires_fit` | thread.rs:19745 | pure predicate: `PreparationLimit` never moves at index 0/1, known or unknown window (lines 19765-19777) | `CandidateFallbackAgent` behavior on either path |
| `candidate_fallback_skips_small_intermediate_to_fitting_later` | thread.rs:20336 | `Failed(RateLimited)` moves on; non-fitting intermediate skipped; call counts via `AtomicUsize` | any `PreparationLimit` candidate behavior |
| `kind_wire_spellings_round_trip` | nod-ports agent.rs:1054 | 12 kinds round-trip | **`PreparationLimit` is omitted from the list** (agent.rs:1055-1068) |
| `transient_kinds_are_exactly_the_retry_eligible_ones` | nod-ports agent.rs:1078 | transient set membership | no assertion about `PreparationLimit` |
| `http_status_truth_table` | nod-providers agent.rs:817 | status/detail -> kind for 17 cases | that no HTTP response can yield `PreparationLimit` (true by inspection of `kind_for_http`, agent.rs:367-406, but unpinned) |
| `provider_errors_map_to_port_failures` | nod-providers agent.rs:859 | Http/Network/Decode mapping | nothing about preparation |
| `tool_step_provider_rejecting_tools_maps_to_tools_unsupported` | nod-providers agent.rs:776 | `serve_once` one-shot TCP server; typed kind survives `run_turn` | refusal-before-dispatch (server hit count) |
| `checked_themes_screen_dedupe_and_cap` etc. | bot_themes.rs:342+ | screening with `FakeLimit` always `false` (bot_themes.rs:415-422) | pause behavior when reached |

## Locked decisions for the implementing slice

- D1 (seam): reserve runs at composition, before dispatch, mirroring
  the monthly-limit check at main.rs:2456-2470. The typed refusal
  must reach the thread fallback layer as
  `ModelFailureKind::PreparationLimit`; a `String` error through
  `DecisionModel::check` loses the kind (decisions.rs:14-23), so the
  port either extends the trait error or synthesizes the typed
  failure at the composition/agent seam. Tests below are written
  against observable behavior (kind, decline row, zero dispatch),
  not against the chosen seam shape.
- D2 (fail-closed): if the reserve read/write fails (DB error), the
  request is refused without dispatch and without recording a
  decline (no proven size). This differs from the check-in ports'
  fail-open `false` (main.rs:2049); do not "fix" those ports in this
  slice — pin current behavior separately (T8c).
- D3 (estimate): the refused size recorded is the reserve estimate
  that did not fit (`maximum_usd` semantics, ledger.rs:284-299).
  Tests inject explicit estimates; no test may depend on a provider
  price lookup succeeding.
- D4 (boundary): fit is strict. From ledger.rs:334, `reached` holds
  when `spent+reserved+declined > maximum`; equality fits.
  `exhausted` uses `>=` (ledger.rs:333). Tests pin both edges.

## Regression tests to add

### T1 — Ports vocabulary pin (extend existing tests, no DB)

File: `crates/nod-ports/src/agent.rs` (tests at line 1049).

- T1a: add `ModelFailureKind::PreparationLimit` to the round-trip
  list in `kind_wire_spellings_round_trip` (agent.rs:1055-1068) and
  assert `from_upstream_str("preparation_limit") == PreparationLimit`.
- T1b: in `transient_kinds_are_exactly_the_retry_eligible_ones`
  (agent.rs:1078) add
  `assert!(!ModelFailureKind::PreparationLimit.is_transient())`.
  This is load-bearing: executor.rs:422 derives retry eligibility
  from `is_transient`, so this one assert pins "no fallback retry"
  at the executor layer.

### T2 — No HTTP status synthesizes PreparationLimit (extend, no DB)

File: `crates/nod-providers/src/agent.rs` (tests at line 816).

- T2a: extend `http_status_truth_table` with an exhaustive pin: for
  every status in the table (plus 402 and 413-adjacent cases),
  `kind_for_http` never returns `PreparationLimit`. Rationale:
  `kind_for_http` (agent.rs:367-406) has no preparation branch; a
  refusal must be synthesized pre-dispatch, never parsed from a
  provider body. Also assert `ProviderError::retryable()`
  (llm.rs:358-365) stays false for the statuses a refusal must not
  be confused with (400/401/403/404).

### T3 — Candidate fallback never retries a refusal (extend, no DB)

File: `crates/nod-server/src/thread.rs` tests, reusing the
`ScriptedCandidate` + `AtomicUsize` pattern at thread.rs:20338-20348
and `cancelled_turn_request()`.

- T3a (Err path, thread.rs:3854-3868): candidate 0 returns
  `Err(AgentError::Provider(ModelFailure::simple(PreparationLimit)))`;
  candidate 1 would succeed. Assert: result is `Err` with kind
  `PreparationLimit`, candidate 0 calls == 1, candidate 1 calls == 0.
- T3b (Failed-outcome path, thread.rs:3836-3852): candidate 0
  returns `Ok(AgentOutcome::failed(PreparationLimit))`; candidate 1
  would succeed. Assert: returned outcome is the failed outcome
  unchanged, candidate 1 calls == 0.
- T3c (contrast): candidate 0 returns `Err(Provider(RateLimited))`;
  candidate 1 succeeds. Assert candidate 1 calls == 1. Guards against
  an over-broad "never fall back" regression.

### T4 — Executor settles refusal as failed, never retry (extend, no DB)

File: `crates/nod-runtime/src/executor.rs` tests, beside the
`classify_failure` callers (executor.rs:416-431).

- T4a: `classify_failure(ModelFailure::simple(PreparationLimit),
  None, ctx_with_owner_message_count_1_and_retry_0, false)` yields
  the failed plan, not retry. (Passes today via T1b semantics; pin
  it so a future `is_transient` change fails here first.)

### T5 — Reserve refusal records decline, suppresses dispatch (new, DB)

File: `crates/nod-server/src/ledger.rs` tests (beside line 2633) or a
new `#[cfg(test)]` module at the chosen seam; `#[ignore]` DB test.
Harness: copy ledger.rs:2638-2649 verbatim — `TEST_DATABASE_URL`
pool, fresh `Uuid` owner, `initialize_database`, `set_limits`.

Counting fake for the provider/decision seam: follow
`FakeDecisions` (trust_jev.rs:2418) / `FakeLimit`
(bot_themes.rs:415) — a struct with an `AtomicUsize` call counter
returning a canned success. Never a stub that hides the DB: the
ledger side is always the real disposable Postgres.

- T5a (refuse + record): limit 5, no spend. Reserve estimate 6.
  Assert: refusal kind is `PreparationLimit`; provider calls == 0;
  `preparation_limit()` -> `reached=true`, `exhausted=false`,
  `reservedUsd=0`; `preparation_declines` row holds 6.0 for the
  current month (query directly, same style as ledger.rs:2650-2655);
  zero rows in `preparation_reservations` for the owner; zero rows
  in `model_usage` for the owner.
- T5b (fits at boundary, D4): limit 5, reserve estimate exactly 5.
  Assert: accepted; provider calls == 1; one
  `preparation_reservations` row with `maximum_usd=5`; `reached`
  still false.
- T5c (smaller second refusal never shrinks): repeat T5a, then
  reserve estimate 5.5 (still refuses). Assert decline row remains
  6.0 (extends ledger.rs:2667-2671 through the seam, not just the
  ledger fn).
- T5d (DB failure fails closed, D2): reserve against a closed/bad
  pool (lazy pool to port 1, pattern at thread.rs:20436 `connect_lazy`).
  Assert: refusal, provider calls == 0, no decline row observable
  after reconnecting a good pool with the same owner id.

### T6 — Exhausted vs reached gate split (new assertions, DB)

File: `crates/nod-server/src/ledger.rs` tests.

- T6a (spent exhausts): seed `model_usage` via `record_usage`
  (ledger.rs:49) with `details={"preparation":true}` and
  `cost_usd=5.0` at limit 5. Assert `exhausted=true`, `reached=true`,
  `spentUsd=5`. This pins the `spent` term (ledger.rs:327) that no
  current test exercises.
- T6b (reserved exhausts): insert a `preparation_reservations` row
  `maximum_usd=6` directly (schema db.rs:522), limit 5, no usage.
  Assert `reservedUsd=6`, `exhausted=true`, `reached=true`.
  Pins the `reserved` term (ledger.rs:328-330).
- T6c (settlement drains reservation): with the T6b row, seed usage
  with `details={"preparationId":"<row id>"}` cost 2. Assert
  `reservedUsd=4` (6-2, the `GREATEST(0, maximum-settled)` term).
- T6d (decline-only split, already partly covered): decline 6 at
  limit 5 with zero spend/reserved -> `reached=true`,
  `exhausted=false`. Keep ledger.rs:2663-2665; add the converse
  consumer assert in T8.
- T6e (month rollover): record decline for month M size 6; record
  decline for month M+1 (first of next month, owner zone) size 1.
  Assert the stored row is replaced (month=M+1, 1.0) and, with
  `now` still in M, a stale-row read cannot leak into M+1 math:
  month-mismatched decline yields `reached=false` when
  spent+reserved fits (ledger.rs:334 `COALESCE(b.month=d.month,false)`).
  Compute months with the same SQL as ledger.rs:2650-2655.

### T7 — Resume paths (new, DB + models hook)

- T7a (request fits again): after T5a decline 6 at limit 5,
  reserve estimate 4 succeeds (provider called) but the decline row
  remains 6.0 and `reached` remains true. Pins that a single fitting
  request does not clear the decline; only fit-at-size, limit raise,
  or choice change resumes check-ins.
- T7b (limit raised): after decline 6 at limit 5, `set_limits`
  preparationUsd=7 (ledger.rs:2673 pattern), then reserve estimate
  6 succeeds and `reached=false`. Extends ledger.rs:2676-2677
  through the seam.
- T7c (model choice changed): seed decline via T5a. Drive the real
  hook: `Models::publish_cached` (models.rs:1120) with a changed
  selection (different `connection_id` or `model_id`) fires the
  main.rs:644 callback, which spawns `clear_preparation_decline`.
  Test lives in `crates/nod-server/src/models.rs` tests (mod at
  models.rs:5726) or main.rs tests; register a counting hook via
  `set_on_choice_changed` (models.rs:622) plus the real ledger
  clear. Because the hook spawns (main.rs:647), poll
  `preparation_limit()` with a bounded timeout loop (e.g. 2 s,
  10 ms step) until `reached=false`; never a fixed sleep assert.
  Negative cases: republish with identical selection/routes does
  not fire (models.rs:1137); publish before initialization
  (generation 0 -> 1) does not fire (models.rs:1128).
- T7d (cleared decline does not resurrect): after T7c clear, lower
  limit back to 5. Assert `reached=false` (contrast ledger.rs:2683
  where an uncleared decline re-blocks).

### T8 — Check-in pause consumers (extend fakes, DB for T8d)

Files: `crates/nod-server/src/schedule_ideas.rs` (no test module
exists today; add one), `crates/nod-server/src/bot_themes.rs`.

- T8a: give `FakeLimit` a bool field (pattern bot_themes.rs:415-422)
  returning true; assert `ScheduleIdeas::update` makes zero curator
  calls (counting curator fake) — pins schedule_ideas.rs:203.
  Mirror for bot themes at bot_themes.rs:181.
- T8b: same fakes returning false; assert the curator is called
  (positive control, so T8a cannot pass vacuously).
- T8c (pin current fail-open): `PreparationLimitImpl` /
  `LimitPort` against a bad pool returns false (main.rs:2047-2050,
  bot_themes.rs:328-331). DB-free via `connect_lazy` port-1 pool.
  Documents D2's asymmetry so the port does not silently change it.
- T8d (end-to-end pause/resume): real pool; seed decline 6 at
  limit 5 via `record_preparation_decline`; assert the real
  `preparation_limitowner` read yields `reached=true` and a
  counting-curator `ScheduleIdeas` wired to a ledger-backed
  `LimitReachedPort` makes zero calls; raise limit to 7; assert
  curator called. This is the regression that fails today if the
  reserve seam ever stops recording declines.

### T9 — Settlement tagging (new, DB; depends on seam choice D1)

- T9a: accepted reserve (T5b) settles with
  `details["preparationId"] == reservation id` and
  `details["preparation"] == true` (or the exact keys the final
  `preparation_limit` SQL reads, ledger.rs:327-330). Assert via
  direct `model_usage` query. Without this, T6c's drain math can
  never fire in production — name this risk in the slice report if
  the seam defers tagging.

## Harness patterns to reuse (do not invent new ones)

- DB tests: `#[ignore = "needs TEST_DATABASE_URL ..."]`, pool from
  env, fresh `Uuid` owner, `initialize_database`, `set_limits`
  json body — ledger.rs:2631-2649. Month start via the SQL at
  ledger.rs:2650-2655.
- Counting candidates/fakes: `ScriptedCandidate` with `AtomicUsize`
  (thread.rs:20338-20348); `FakeLimit` (bot_themes.rs:415);
  `FakeDecisions` (trust_jev.rs:2418).
- One-shot HTTP server: `serve_once` on a real `TcpListener`
  capturing the request body (nod-providers agent.rs:693-742;
  decisions.rs:1031). Use only where dispatch itself is under test;
  refusal tests assert the server was never hit (calls == 0), which
  needs a hit counter, not a canned body.
- Bad-pool construction: `connect_lazy("postgres://...127.0.0.1:1/...")`
  (thread.rs:20436) for fail-closed/fail-open pins without a server.
- Poll-don't-sleep for spawned hooks: bounded retry loop reading
  `preparation_limit` (hook spawns at main.rs:647).

## Verification commands (per implementing slice)

Resource guard before every cargo run (task guard; stricter than
[README.md](README.md) lines 33: load1m < 40 and free disk >= 8 GB
on `/`; sleep-loop rechecking until both hold). Never start or stop
containers; disposable Postgres is already on 54329.

```bash
export CARGO_INCREMENTAL=0
export TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
# per-test feedback while implementing:
cargo test --locked -p nod-ports -- kind transient
cargo test --locked -p nod-providers -- http_status provider_errors tool_step_provider
cargo test --locked -p nod-server -- --ignored preparation_decline_persists_until_it_fits
cargo test --locked -p nod-server fallback_moves_on candidate_fallback
cargo test --locked -p nod-runtime classify_failure
# full gate (README.md:41-46):
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --locked -p nod-server -- --ignored
cargo build --release --locked -p nod-server --bin nod-server
```

Acceptance for the port slice: T1-T9 green, existing ledger test
unchanged and green, full gate green, and the BACKLOG.md line 9
removed only in the close-out that also updates PROGRESS/HANDOFF.

## Verification attempted for this research slice (2026-12-15)

Targeted runs of the existing tests cited above were attempted under
the guard (load1m < 40, free >= 8 GB, `CARGO_INCREMENTAL=0`,
`TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod`).
Free disk on `/` fell 39 GB -> 8 GB -> 33 MB across parallel lanes
during the attempts and the build died with
`couldn't create a temp dir: No space left on device (os error 28)`
in `nod-providers`. No pass/fail claim is made for those tests from
this slice; re-run the commands above once disk is reclaimed. All
behavioral claims in this plan rest on source bodies read in full
at base `705df8b`, cited by file and line.
