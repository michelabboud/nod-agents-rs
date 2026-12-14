# Ember Execution Guide & Plan Index

This directory holds self-contained, execution-ready implementation plans designed for narrower execution models ("Ember" lanes). Each plan splits work into small slices with explicit file ownership, verified symbol/line references, locked design decisions, concrete test updates, and exact verification commands.

## Execution Rules

1. **Respect slice file ownership.** Only modify files listed under a slice's **Owned files**. Do not refactor or edit unrelated files.
2. **No new crate dependencies** without escalating (`--locked` must continue to pass).
3. **Preserve core invariants:**
   - **No upstream sharing:** analytics, trace sharing, feedback upload, and onboarding email remain forced off regardless of stored DB values.
   - **Fail-closed security:** vault, approvals, private-link guards, SSRF pins, and atomic writes remain strict.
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
   docker compose -f docker-compose.yaml up -d postgres
   ```
   *(Never omit `-f docker-compose.yaml`, or Compose will start the full self-host stack.)*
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
cargo build --release --locked -p nod-server --bin nod-server
```

*(For single-slice feedback before the full gate, run the targeted `-p <crate>` / `--test <name>` command listed in that slice.)*

## Close-Out Checklist (When Cutting a Release for a Completed Plan)

1. Remove closed items from [../../BACKLOG.md](../../BACKLOG.md).
2. Add an entry in [../../CHANGELOG.md](../../CHANGELOG.md) and update [../../PROGRESS.md](../../PROGRESS.md) and [../../HANDOFF.md](../../HANDOFF.md).
3. Update the plan status row in [../../PLAN.md](../../PLAN.md) (`done YYYY-MM-DD`).
4. Only when cutting a versioned release: bump `VERSION`, `Cargo.toml`, `Cargo.lock`, `docker-compose.yml`, and `README.md`, tag `checkpoint/<version>`, and restart the local `nod-server` if running.

---

## Plan Index & Recommended Execution Order

All **33 open items** in [../../BACKLOG.md](../../BACKLOG.md) (27 defects/limits, 4 verification gaps, 2 ideas) are covered across Plans 01–06 *(the single `accepted` row on line 12 for timestamp-only history requests is intentionally left closed/accepted)*:

| Order | Plan | Scope | Backlog Items | Dependencies / Parallelism |
|---|---|---|---|---|
| 1 | [Plan 01: Model Effort Setting](2026-12-14-plan-01-model-effort-setting.md) | Wire saved effort levels to every provider request format (`next task`) | L22 (1 item) | Independent; can run in parallel with Plan 02 |
| 2 | [Plan 02: 1.36.9 Onboarding & Lease Follow-ups](2026-12-14-plan-02-onboarding-and-lease-followups.md) | Onboarding `I1`/`M1`/`M2`/`I5`/`I6` + flaky job-lease test (`1.36.9 gate`) | L14–L19 (6 items) | Independent; can run in parallel with Plan 01 |
| 3 | [Plan 03: Server Ops & Models Hygiene](2026-12-14-plan-03-server-ops-and-models-hygiene.md) | SIGTERM SSE hang, keyless local servers, key removal, OAuth refresh durability, artifact sweep, session archive pruning, `.nod-*.tmp` leak, schedule browser cleanup | L7–L11, L20, L32–L33 (8 items) | Run slices 3A–3E; serialize `models.rs` (3B then 3C) and `main.rs` (3A, 3B, 3D) |
| 4 | [Plan 04: Runtime Safety & Tool UX](2026-12-14-plan-04-runtime-safety-and-tool-ux.md) | Read-only `bash`, DB/service error redaction, speech/browser unknown outcome, dismissed question notice, waiting-turn dedup, late `/clear` notice, cross-origin 307/308 redirect guard, specific tool labels, desktop-approval hint | L23–L31, L34 (10 items) | Run after Plan 03 if sharing `thread.rs` / `main.rs` |
| 5 | [Plan 05: Strict Route Audit, CI & Governance](2026-12-14-plan-05-strict-route-audit-and-ci.md) | Fix `POST /api/messages`, `/api/onboarding/profile`, `/api/phone-offer` + strict fields on all mutating routes; Docker PR trigger + browser smoke; manual QA checklist, pre-`v*` review, security reporting, dev stage | L13, L38–L41, L45–L46 (7 items) | Run Slice 5A after Plans 02–04 (touches `lib.rs` & `account.rs`); Slices 5B–5C are independent |
| 6 | [Plan 06: Upstream Catch-up & Bots](2026-12-14-plan-06-upstream-catchup-bots.md) | Port 45 upstream `n8n-io/nod` commits (`23b3df84..6cd4e579`), including skills management and bots (own chats, memory, workspace UIDs, pass cards) | L21 (1 item, 8 slices) | Run last after Plans 01–05 |
