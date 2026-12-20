# Plan guide and index

[PLAN.md](../../PLAN.md) tracks current work and plan status. Each plan
lists file ownership, decisions, and verification commands. File and line
references in a completed plan refer to its original checkout.

## Execution Rules

1. **Respect slice file ownership.** Only modify files listed under a slice's **Owned files**. Do not refactor or edit unrelated files.
2. **No new crate dependencies** without escalating (`--locked` must continue to pass).
3. **Preserve core invariants:**
   - **No upstream sharing:** analytics, trace sharing, feedback upload, and onboarding email remain forced off regardless of stored DB values.
   - **Fail-closed security:** keep the Vault, approval, private-link, public-network, and atomic-write guarantees in the [security invariants](../06-security-invariants.md).
   - **No weakened tests:** do not delete, skip, or relax existing assertions unless the slice explicitly instructs updating an assertion whose old behavior is intentionally changed.
4. **Escalate immediately if:**
   - A command or test fails twice for the same cause.
   - A referenced file path, symbol, or line block has drifted substantially from what the plan describes.
   - An unexpected test outside your slice fails.
   - A task requires a design choice not already locked in the plan.

## Prerequisites & Resource Guards

Before running heavy Cargo commands or spawning parallel lanes:

1. **Disposable PostgreSQL** (required for ignored DB tests):
   ```bash
   docker compose -f docker-compose.yaml up -d --wait postgres
   ```
   Use `docker-compose.yaml` explicitly to select the development services.
2. **Standard environment variables:**
   ```bash
   export CARGO_INCREMENTAL=0
   export TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
   ```
3. **Host resource guards:** Check `/proc/loadavg` 1m load `< 25` (hard cap `< 50`) and free disk on `/` `>= 20 GB` before building/testing. If disk drops near 20 GB, clean idle dev artifacts (`cargo clean --profile dev`) without deleting `target/release/nod-server`.

## Standard Verification Gate

Run in order on the final code after completing a plan (or slice):

```bash
export CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --locked -p nod-server -- --ignored
cargo run --locked -p nod-server --bin nod-evals -- run crates/nod-server/evals/fixtures
cargo build --release --locked -p nod-server --bin nod-server
cargo build --locked -p nod-desktop
```

The [CI workflow](../../.github/workflows/ci.yml) provisions its own
PostgreSQL service and runs these checks on Ubuntu.

*(For single-slice feedback before the full gate, run the targeted `-p <crate>` / `--test <name>` command listed in that slice.)*

## Close-out

1. Update completed items in [BACKLOG.md](../../BACKLOG.md), add a
   [changelog entry](../../CHANGELOG.md), and update
   [PROGRESS.md](../../PROGRESS.md) and [HANDOFF.md](../../HANDOFF.md).
2. Record the plan's completion date in [PLAN.md](../../PLAN.md).
3. Follow the [contributor versioning instructions](../../CONTRIBUTING.md#conventions)
   for the `checkpoint/<VERSION>` tag. A `v<VERSION>` tag additionally
   requires the [release checklist](../release-checklist.md).

---

## Plans 01–06 (completed 2026-12-15)

The table records the original execution order. The backlog line numbers
refer to the backlog used to write those plans. See
[BACKLOG.md](../../BACKLOG.md) for current items.

| Order | Plan | Scope | Backlog Items | Dependencies / Parallelism |
|---|---|---|---|---|
| 1 | [Plan 01: Model Effort Setting](2026-12-14-plan-01-model-effort-setting.md) | Wire saved effort levels to supported provider request formats | L22 (1 item) | Independent; can run in parallel with Plan 02 |
| 2 | [Plan 02: 1.36.9 Onboarding & Lease Follow-ups](2026-12-14-plan-02-onboarding-and-lease-followups.md) | Onboarding `I1`/`M1`/`M2`/`I5`/`I6` + flaky job-lease test (`1.36.9 gate`) | L14–L19 (6 items) | Independent; can run in parallel with Plan 01 |
| 3 | [Plan 03: Server Ops & Models Hygiene](2026-12-14-plan-03-server-ops-and-models-hygiene.md) | SIGTERM SSE hang, keyless local servers, key removal, OAuth refresh durability, artifact sweep, session archive pruning, `.nod-*.tmp` leak, schedule browser cleanup | L7–L11, L20, L32–L33 (8 items) | Run slices 3A–3E; serialize `models.rs` (3B then 3C) and `main.rs` (3A, 3B, 3D) |
| 4 | [Plan 04: Runtime Safety & Tool UX](2026-12-14-plan-04-runtime-safety-and-tool-ux.md) | Read-only `bash`, DB/service error redaction, speech/browser unknown outcome, dismissed question notice, waiting-turn dedup, late `/clear` notice, cross-origin 307/308 redirect guard, specific tool labels, desktop-approval hint | L23–L31, L34 (10 items) | Run after Plan 03 if sharing `thread.rs` / `main.rs` |
| 5 | [Plan 05: Strict Route Audit, CI & Governance](2026-12-14-plan-05-strict-route-audit-and-ci.md) | Fix `POST /api/messages`, `/api/onboarding/profile`, `/api/phone-offer` + strict fields on all mutating routes; Docker PR trigger + browser smoke; manual QA checklist, pre-`v*` review, security reporting, dev stage | L13, L38–L41, L45–L46 (7 items) | Run Slice 5A after Plans 02–04 (touches `lib.rs` & `account.rs`); Slices 5B–5C are independent |
| 6 | [Plan 06: Upstream Catch-up & Bots](2026-12-14-plan-06-upstream-catchup-bots.md) | Port 45 upstream `n8n-io/nod` commits (`23b3df84..6cd4e579`), including skills management and bots (own chats, memory, workspace UIDs, pass cards) | L21 (1 item, 8 slices) | Run last after Plans 01–05 |
