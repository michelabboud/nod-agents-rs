<!--
Provenance: produced by hexe dispatch, profile ari-astra (gpt-6.3-astra,
xhigh effort), report-only lane at commit 969f8c8 (VERSION 1.36.6),
2026-12-12. Receipt status 0. Runtime results in this document are
marked UNVERIFIED by the reviewer; no builds or tests were run.
-->

# Quality assurance plan

The [continuous integration (CI) workflow](../.github/workflows/ci.yml)
uses the pinned Rust toolchain and a disposable PostgreSQL service. It runs
formatting, Clippy, workspace tests, the ignored server tests, the recorded
evaluation corpus, and server and desktop builds. Use
[CONTRIBUTING.md](../CONTRIBUTING.md#checks-before-a-commit) for local
commands.

[Docker CI](../.github/workflows/ci-docker.yml) validates the self-host
stack with synthetic web and browser artifacts and checks message
persistence. The [release workflow](../.github/workflows/release.yml)
builds unsigned binaries for Linux, macOS, and Windows. Follow the
[release checklist](release-checklist.md) for evidence from packaged,
windowed desktop use, real external integrations, and owner-run live
evaluations.

## Review baseline and proposed QA gates (1.36.6)

The inventory and proposed gates below came from the 2026-12-12 review of
`969f8c8`. Its counts and source-line references apply to that candidate.
The companion [code review](code-review-1.36.6.md) records findings
F1–F26.

## 1. Existing test inventory

I counted **982 explicit Rust test declarations**, including **108 ignored tests**, from the source tree.

The resulting nominal default count is 874. Conditional compilation, platform restrictions and test discovery can change the actual executed count. Those counts are **UNVERIFIED** until a runner reports them.

| Crate | In-source tests | Integration tests | Ignored | Total |
|---|---:|---:|---:|---:|
| nod-shared | 5 | 0 | 0 | 5 |
| nod-ports | 22 | 0 | 0 | 22 |
| nod-runtime | 121 | 0 | 0 | 121 |
| nod-providers | 273 | 27 | 0 | 300 |
| nod-server | 325 | 125 | 108 | 450 |
| nod-desktop | 84 | 0 | 0 | 84 |
| **Total** | **830** | **152** | **108** | **982** |

The source count comprises 548 `#[test]`, 424 `#[tokio::test]`, and 10 `#[gpui::test]` declarations.

The inventory can be independently reproduced without compiling:

```bash
git grep -nE '#\[(test|tokio::test|gpui::test)\]' \
  969f8c8 -- 'crates/**/*.rs'

git grep -nE '#\[ignore' 969f8c8 -- 'crates/**/*.rs'
```

### Unit and default integration coverage

| Area | Existing coverage | Evidence |
|---|---|---|
| Shared types | Configuration defaults and speech structures | `crates/nod-shared/src/lib.rs:60-80`, `speech.rs:186-249` |
| Ports | Agent requests, outcomes and interface contracts | `crates/nod-ports/src/agent.rs:913-1053` |
| Runtime | Execution, retry decisions, tool dispatch, cancellation, delegate behavior and session repair | `R/executor.rs:2015-2127,2735,2992,3345`, `R/session.rs:739-991`, `R/registry.rs:166-237` |
| Providers | Model parsing, protocol conversion, catalog handling and synthetic transports | `P/llm.rs:3616-3640`, `PT/discovered_remote.rs:378-504`, `PT/speech_remote.rs:399-1560` |
| Server HTTP | Health, default configuration, static assets, SPA fallback and API behavior | `T/health.rs:42-66`, `T/phase1_http.rs:83-180` |
| Server domain logic | Numerous in-source suites, including settings, vault, accounts, runtime and eval logic | `S/account.rs:1065`, `S/vault.rs:2716-2800`, `S/evals.rs:1403-1448` |
| Desktop | State transitions, serialization, process lifecycle and GPUI interactions | `D/state.rs:1801-1913`, `D/client.rs:705-741`, `D/launch.rs:2026-2379`, `D/ui.rs:3579-3929` |

The provider integration tests are particularly useful because they exercise transport behavior against controlled servers. They should remain independent of real credentials and commercial inference.

### Tier 2 — PostgreSQL-backed tests

This is the most important existing suite to move into routine CI.

| Suite | Ignored tests | Principal scope |
|---|---:|---|
| `T/phase4_runtime.rs` | 70 | Turn lifecycle, workers, tools, session behavior, delegation, visual responses and file sharing |
| `T/phase1.rs` | 14 | Account, settings, models, ledger and other database-backed HTTP flows |
| `T/gap_routes.rs` | 8 | Additional API surfaces |
| `T/integrations.rs` | 7 | Integration persistence and execution |
| `T/fresh_boot.rs` | 2 | Fresh schema and binary startup |
| `T/channel_settings.rs` | 1 | Channel configuration |
| `T/feedback.rs` | 1 | Feedback lifecycle |
| `T/integration_identity.rs` | 1 | Integration identity |
| `S/vault.rs` | 4 | Database-backed vault behavior |
| **Total** | **108** | |

Evidence includes `T/phase4_runtime.rs:1-6,155,2015,3070,4908,6439,6986`, `T/phase1.rs:29,310,924,2163,3329,4713`, `T/gap_routes.rs:99-864`, `T/integrations.rs:213-494`, `T/fresh_boot.rs:1-15,162,257`, `T/channel_settings.rs:169-170`, `T/feedback.rs:124`, `T/integration_identity.rs:11-14`, and `S/vault.rs:2716-2800`.

`fresh_boot` deserves separate attention. Its role needs permission to create disposable databases, and it uses the PostgreSQL maintenance database to manage them. A plain application database account may be insufficient. `T/fresh_boot.rs:1-15`.

At the time of the review, these tests were manual. The current
[CI workflow](../.github/workflows/ci.yml) runs the ignored server suite
on disposable PostgreSQL.

## 2. Existing evals corpus

The repository already distinguishes three evidence categories. That distinction should remain mandatory.

| Tier | Present implementation | Recommended status |
|---|---|---|
| Tier 1 recorded | Synthetic fixtures through the actual Rust executor | Required on every commit |
| Tier 2 database | Ignored integration suites against disposable PostgreSQL | Required on every PR and release |
| Live-model evals | Owner-run external gate, no complete local live runner | Manual only, never CI |

Evidence: `docs/evals.md:11-31,123-170`, `S/evals.rs:744-803`.

### Tier 1 recorded scenarios

There are 15 documented scenarios.

| Group | Fixtures |
|---|---|
| Basic execution | 01 simple reply, 02 successful tool loop |
| Approval and delegation | 03 approval gate, 06 delegate child, 15 delegate cap |
| Context management | 04 overflow compaction, 05 steering acknowledgement |
| Tool effects | 07 write tool, 13 terminal dispatch, 14 tool failure recovery |
| Model failures | 08 transient retry, 09 retry exhaustion, 10 permanent failure, 11 empty response |
| Interaction | 12 waiting for user input |

Evidence: `docs/evals.md:102-121`, `crates/nod-server/evals/fixtures/`.

The harness tests enforce a minimum of 15 scenarios, unique identifiers and successful reports. Separate tests exercise deterministic replay and malformed fixtures. `T/evals_harness.rs:31-58,77-115`, `T/evals.rs:19-45,67-91`.

The fixtures are synthetic. They are not measurements of real-model behavior. `docs/evals.md:101-109`.

### Recorded eval commands

```bash
cargo test --locked -p nod-server --test evals
cargo test --locked -p nod-server --test evals_harness

cargo run --locked -p nod-server --bin nod-evals -- \
  run crates/nod-server/evals/fixtures > report.json

cargo run --locked -p nod-server --bin nod-evals -- \
  report report.json --out report.html

cargo run --locked -p nod-server --bin nod-evals -- \
  markdown report.json
```

Expected exit codes are 0 for success, 1 for failed scenarios and 2 for loading or parsing errors. `docs/evals.md:40-65`, `S/bin/nod-evals.rs:66-85`.

The review identified empty or ineffective suites in F21. The current
[harness](../crates/nod-server/src/evals.rs) rejects an empty fixture
directory and a scenario that has no steps or expectations.

## 3. Existing CI and what it misses

### Workflows at the time of the review

| Workflow | Trigger | Existing checks |
|---|---|---|
| `.github/workflows/ci.yml:3-37` | PR and push to main | Ubuntu, formatting, Clippy with warnings denied, workspace tests and release server build |
| `.github/workflows/ci-docker.yml:18-73` | Push to main and manual dispatch | Compose validation, fixture web artifact, Docker build and basic image inspection |

The workflow then installed stable explicitly. Today it uses
[rust-toolchain.toml](../rust-toolchain.toml) and prints the effective
compiler version. The ignored server suite and cross-platform unsigned
release build now have workflow definitions. Measured coverage, upgrade
fixtures, a clean self-host installation, and packaged release smoke
still need their own evidence.

## 4. Recommended gate matrix

### A. Every commit

Run the fast deterministic checks on an appropriately provisioned runner.

```bash
cargo +1.100.0 fmt --all --check

cargo +1.100.0 check --locked --workspace --all-targets

cargo +1.100.0 clippy --locked --workspace \
  --all-targets -- -D warnings

cargo +1.100.0 test --locked --workspace
```

Then execute the recorded CLI and publish its JSON and HTML reports.

Acceptance requirements:

- Zero compiler, formatting or Clippy failures.
- Zero unexpected test failures.
- All expected recorded scenario IDs present.
- Zero failed or assertion-free scenarios.
- Deterministic reports from repeated evaluation.
- No real models, real recipients or production accounts.
- Any change in ignored-test count receives explicit review.

These extend `.github/workflows/ci.yml:30-37`, `rust-toolchain.toml:1-11`, and `docs/05-migration-plan.md:158-169`.

### B. Every PR and merge to main

Provision an isolated PostgreSQL instance for the job, using a synthetic database URL supplied by CI.

```bash
cargo test --locked -p nod-server --lib --tests -- \
  --ignored --test-threads=1
```

Useful focused commands:

```bash
cargo test --locked -p nod-server --test fresh_boot -- \
  --ignored --test-threads=1

cargo test --locked -p nod-server --test phase1 -- \
  --ignored --test-threads=1

cargo test --locked -p nod-server --test phase4_runtime -- \
  --ignored --test-threads=1
```

Require the entire ignored suite to execute. A successful command reporting zero selected tests fails the QA gate.

Use a dedicated ephemeral PostgreSQL instance per job. Initially serialize the database tests, then introduce parallel execution only after proving fixture isolation. The existing disposable-database requirement is documented in `T/fresh_boot.rs:1-15` and `docs/05-migration-plan.md:158-165`.

Also require:

- Linux release builds of server and desktop.
- Windows and macOS native compilation.
- Real HTTP request → PostgreSQL → HTTP response regression tests.
- The recorded eval report.
- Container build and Compose validation when packaging or deployment files change.
- Changed-line coverage reporting.
- Review of intentionally changed public JSON contracts.

```bash
cargo build --locked --release -p nod-server -p nod-desktop
```

### C. Nightly deterministic checks

Nightly jobs should use synthetic data and scripted providers exclusively.

| Job | Required evidence |
|---|---|
| Migration matrix | Fresh database, previous supported release, legacy schema, repeated initialization and interrupted migration |
| Concurrency | Repeated claims, cancellation, competing settings updates, lease expiry and model cache refresh |
| Recovery | Restart between durable state changes, session append recovery, interrupted jobs and incomplete delivery |
| Protocol compatibility | Independently generated TypeScript golden fixtures for supported interfaces |
| Large-state behavior | Long conversations, substantial artifact collections, history pagination and context rebasing |
| Desktop lifecycle | Repeated launch, shutdown, restart, occupied ports, child process failure and profile reopening |
| Self-host | Clean installation, health, persistence across restart and isolated backup/restore verification |

The migration plan explicitly calls for independent TypeScript-generated expectations and production-relevant tests. `docs/05-migration-plan.md:65-74,104-106,158-169`.

### D. Every release candidate

Require a complete run on the exact candidate commit.

1. All commit, PR and nightly gates green.
2. Fresh installation and upgrade from the previous supported release.
3. Linux, macOS and Windows native package smoke.
4. Original production web artifact verified against the pinned build inputs.
5. Self-host installation from clean infrastructure.
6. Backup and restore into a separate disposable target, with data comparisons.
7. Owner-run browser worker and WhatsApp pairing smoke.
8. Owner-recorded live eval decision and applicable baseline comparison.
9. Release version consistency across binaries, packages, documentation and release metadata.
10. Explicit accounting for all external seams and unresolved blockers.

Evidence: `README.md:75-85`, `docs/05-migration-plan.md:142-156`, `crates/nod-desktop/packaging/README.md:3-43`, `deployment/self-host/backup.sh:66-80`, `deployment/self-host/restore.sh:14-29,73-85`.

## 5. Coverage expectations by crate

These are proposed targets. Current measured coverage is **UNVERIFIED**.

| Crate | Initial changed-line target | Required behavioral coverage |
|---|---:|---|
| nod-shared | 95% | Defaults, compatibility, serialization, null and absent fields |
| nod-ports | 90% | Contract round trips, valid and invalid combinations, error classification |
| nod-runtime | 95% | Every terminal state, cancellation, timeout, retry, tool effects, compaction and session recovery |
| nod-providers | 90% | Supported wire formats, malformed responses, truncated streams, cancellation and transport failures |
| nod-server | 90% | Routes, real persistence, migrations, restart recovery, concurrent mutations and delivery |
| nod-desktop | 85% | State transitions, request races, lifecycle, input preservation and platform-specific failures |

I would additionally require:

- A coverage baseline for each crate before enforcing absolute repository-wide percentages.
- No unexplained regression in baseline coverage.
- Explicit tests for every fixed blocker and major defect.
- Decision-path coverage for critical persistence and execution logic.
- Separate coverage reports for default tests and database tests.
- Native smoke evidence for behavior that coverage instrumentation cannot establish.

The behavioral priorities follow `docs/05-migration-plan.md:104-106,127-130,158-169`.

### Existing security regression inventory

The documented requirements should remain release criteria under `docs/06-security-invariants.md:1-64`.

| Area | Existing regression locations |
|---|---|
| Access middleware | `S/access.rs:620-743,821` |
| Public web and remote transport policy | `P/public_web.rs:1269-1320,1373`, `P/discovered/legacy_sse.rs:267,280` |
| Approvals and lifecycle | `T/phase4_runtime.rs:2015,2062,4908-5004` |
| Redaction and vault persistence | `S/redaction.rs:836-945`, `S/vault.rs:2716-2800` |
| Delegate execution | `R/executor.rs:2735,3636`, `T/phase4_runtime.rs:5521` |

Require these existing suites to execute and retain their results as a separate release record. Security-boundary correctness remains **UNVERIFIED** by this review.

## 6. Flake policy

I recommend the following policy for this repository.

- The first failure counts as a failure.
- Permit one diagnostic rerun on the same commit, with the same toolchain and recorded environment.
- A successful rerun classifies the test as potentially flaky. It does not erase the original failure.
- Capture test name, duration, seed, platform, PostgreSQL version, failing assertion and sanitized diagnostic output.
- Replace arbitrary sleeps with explicit synchronization or controlled clocks.
- Treat silent early returns and discarded timeout results as invalid evidence.
- Quarantine requires a named cause, responsible owner, replacement coverage and expiration date.
- Never quarantine a blocker-level regression to obtain a release.

This policy addresses concrete weaknesses in `D/launch.rs:2026-2031,2275-2280`, `T/phase4_runtime.rs:495-505,1460,1502`, and `S/traces.rs:839-884`.

## 7. Live-model eval policy

**No live models in CI, including nightly CI.** Preserve the existing owner-run rule.

For each manual campaign, record before execution:

- Candidate commit and comparison baseline.
- Provider, exact model and relevant configuration.
- Scenario set, repeat count and scoring method.
- Budget and maximum spend.
- Release-blocking thresholds.
- Which provider and infrastructure errors can be excluded.
- Where private raw reports will reside.

Report scored attempts, exclusions, pass rate, spend, baseline comparison and the release decision independently.

Zero scored attempts, an unavailable required baseline or an incomplete campaign must be recorded as inconclusive.

The existing documentation already establishes these rules and identifies the unimplemented live-runner components. `docs/evals.md:123-170`.

The full upstream-style benchmark and statistical gates remain **UNVERIFIED**. A successful run of the 15 recorded scenarios cannot substantiate equivalent live capability.

## 8. Desktop release smoke

The current desktop architecture is GPUI. The earlier Tauri roadmap is historical. `docs/desktop-decision.md:1-19`, `docs/05-migration-plan.md:132-144`.

Run these checks on Linux, macOS and Windows using packaged release candidates.

| Area | Release acceptance |
|---|---|
| Installation | Fresh profile opens, local services become ready, relaunch preserves identity and data |
| Upgrade | Existing profile, messages, settings and models survive |
| Core pages | Chat, tasks, vault, memory and browser at desktop and narrow widths |
| Composer | Enter, multiline input, delayed sends, editing during send, retry and duplicate submission |
| Conversation | History pagination, cancelled turn, visual-only answer, file attachment, reply and refresh |
| Artifacts | Open, save and copy operations against actual persisted files |
| Settings | Session loading, onboarding, model switching, sharing controls and feedback availability |
| Recovery | Server crash, embedded PostgreSQL restart, invalid local state and interrupted startup |
| Operating system | Protocol launch, window focus, notifications, shutdown, process cleanup and second launch |
| Packaging | Executables, web assets, embedded PostgreSQL resources, signatures and uninstall behavior |

Relevant sources include `D/ui.rs:1248-1306,2036-2043,2772-2791,2945-2951`, `D/state.rs:264-353`, `D/launch.rs:1184-1256,1486-1564`, and `crates/nod-desktop/packaging/README.md:3-43`.

Signing, notarization, packaged protocol registration and update behavior require actual release infrastructure. Their results are **UNVERIFIED**.

## 9. Highest-risk QA gaps to close first

| Priority | Gap | Required regression |
|---:|---|---|
| 1 | Existing accounts retaining enabled sharing | Upgrade an old account with both flags true, restart, save unrelated preferences and verify zero delivery |
| 2 | Tool actions repeated following overflow | Script a committed update followed by overflow and successful compaction |
| 3 | Message information lost between HTTP, storage and clients | Complete round trip with attachment, reply, structured answer and presentation |
| 4 | Missing session entries following a crash | Interrupt between turn settlement and session append |
| 5 | Database test coverage was manual at 1.36.6 | The CI workflow now runs the ignored server suite against disposable PostgreSQL |
| 6 | Production model readiness | Configure, select, disconnect and replace a model without restarting |
| 7 | Job ownership and lease transitions | Deterministically overlap claim expiry and completion |
| 8 | Upgrade and interrupted migration | Restore representative earlier schemas and restart initialization |
| 9 | Desktop asynchronous state | Controlled delayed-success and delayed-failure HTTP tests |
| 10 | Ineffective test and eval success | Reject empty suites and assert the real business outcome of every critical test |

The associated source evidence and specific fixes follow.

---

