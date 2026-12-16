# Handoff — backlog ports paused mid-flight (2026-12-16)

## TL;DR

Plans 01–06 are done and pushed at 1.36.10 (`705df8b`, tag `checkpoint/1.36.10`).
Four max-fan-out Muse workflows then started the remaining code-finishable
backlog ports on base `705df8b`. The user paused all dev; the workflows were
stopped and confirmed cancelled. Their committed slices survive in retained
isolated worktrees under `.muse/worktrees/` and are **not yet merged** (except
`a638b1a`, already on `main`). The session goal is marked **blocked** on the
pause. On resume: verify disk, cherry-pick the integrator chains below onto
`main`, fix defects, run the full gate, close out at 1.36.11.

## Current repository state (verified 2026-12-16)

- `main` = `a638b1a` (`slice prep-test-plan: preparation reserve regression
  test plan`, 382-line doc), ahead 1 vs `origin/main`. `VERSION` = 1.36.10.
- Working tree clean except untracked `.muse/` (workflow scripts + retained
  worktrees; keep until merge is done).
- `target/release/nod-server` intact (built 2026-12-16 00:17). No dev build
  output remains in this lane (`.muse` 268 MB, `target` 5.1 GB release only).
- Disk: root volume was at **7.2 GB free** at handoff time, consumed by other
  projects/sessions (this lane is minimal). **Assess and free space before any
  cargo work; the full gate needs ≥20 GB free.** D: (`/mnt/d`, 454 GB free) is
  off-limits for build targets — do not point `CARGO_TARGET_DIR` there. The
  only D: exception ever granted was removing this session's own finished,
  clean, commit-free registered worktrees via `git worktree remove` (never
  `--force`); this repo has **zero** worktrees registered under `/mnt/d`.
- 56 registered worktrees: main checkout, 29 foreign locked `hexe/*`
  worktrees under `~/.local/share/hexe/` (never touch), and this session's
  `.muse/worktrees/subagent-v2-01a2734d-...` set (retain until merged).

## What the four workflows were (all launched on base `705df8b`)

1. **Preparation reserve port** — port upstream preparation-reserve behavior
   (estimate+reserve callback, decline ledger, reached-vs-exhausted gates).
2. **Verification accept port** — wire the masked verification-code accept leg
   (was a documented 409 no-match branch) including the audio path.
3. **Coverage debts** — 14 test-only slices pinning Wave-2 reviewer areas.
4. **Residuals** — `thinkingLevelMap` source, bot workspace read isolation,
   memory dedup nuance, GPUI bot themes picker (implement only if a minimal
   faithful picker exists; otherwise an honest no-go spec — no fake UI).

Each workflow ran design agents → isolated writers → integrator (cherry-picks
writer commits onto base) → reviewers → synthesis. All four were cancelled
mid-flight by the pause, so **no workflow reached reviewer/synthesis phase**.
Integrator chains below are therefore unverified: treat as candidate patches,
re-test everything after cherry-pick.

## Preserved commits (cherry-pick onto `main`, in this order)

`main` HEAD is already `a638b1a`, which is the base of the integrator chains.

### A. Preparation reserve integrator chain (3 commits)

Worktree `...01a27c74-437c-7b31-8387-85d492556e53`, tip `31714d8`:

    e1b55d8 slice prep-reserve: estimate+reserve callback in provider path
    bfe0192 slice prep-ledger: record preparation declines on reserve refusal
    31714d8 slice prep-gates: reached-vs-exhausted preparation gates + thread prep settlement
            (touches bot_themes.rs, main.rs, schedule_ideas.rs, thread.rs)

Original writer commits (same content, pre-cherry-pick): `bb278b1` (reserve,
wt `01a27c48-48cb`), `45083ff` (ledger, wt `01a27c48-86b5`), `b4ee258`
(gates, wt `01a27c48-cf69`). Cherry-pick only the integrator chain (`e1b55d8
bfe0192 31714d8`), not both sets. Probe first with `git merge-tree`.

### B. Coverage integrator chain (14 commits)

Worktree `...01a27c70-a591-7ab3-aaad-4d7de96962ca`, tip `ed114dc`, oldest→newest:
`647c5b2` integrations-recovery, `52a7433` integrations-backoff, `aa3bcc7`
trust-args-spoof, `8421725` restricted-max-tokens, `65b3c7b` docker-proxy-gate,
`cd2dabb` approvals-bot-scope, `7104401` schedules-bot-scope, `2487bd8`
cancel-scope-bot, `2f9afa7` bots-http-layer, `e68e09f` public-web-import,
`1e73df2` skills-preflight, `6a73739` scope-guard-6b, `ce690ea`
sanitization-sites, `ed114dc` empty-text-filter. All test-only pins.
Original writer commits live one-per-worktree (e.g. `ee30c54`, `37f483d`,
`30aaaeb`, `b3ba8ee`, `3b335dd`, `efbc824`, `9a8bda9`, `405e5f4`, `769db08`,
`a12b0cf`, `e230484`, `cd91d52`, `5328c7c`, `d1a45f1`); pick the integrator
chain only.

### C. Residuals bot isolation (1 commit)

`5bf98e8 slice resid-botisolation: pin bot .home to 700 in prepare`
(wt `01a27c3f-02aa`). No other residuals writer committed: thinkingLevelMap,
memory dedup and GPUI themes produced design results only (lost with the
cancelled workflow except what is in worktree files) — redo those three.

### D. Verification design doc (1 commit)

`289858f slice verif-security-test-design: ...` in worktree
`verif-security-test-design` (439-line design doc). Verification writers
(wts `01a27c5f-984b`, `01a27c5f-cd34`, `01a27c60-0e75`) committed nothing;
the accept implementation still needs writing from that design.

## Resume checklist (in order)

1. `df -h /` — free to ≥20 GB (clean only own idle regenerable dev output;
   verify mounts/paths/active builds first; never blanket-clean, never D:).
2. Probe + cherry-pick A (`e1b55d8 bfe0192 31714d8`), then B (14), then C
   (`5bf98e8`), then D (`289858f`); resolve conflicts preserving both intents.
3. Audit prep reserve end-to-end (decline recording, reserve callback across
   the decisions trait) and add/fix regression tests; do not fake wiring.
4. Implement verification accept per the `289858f` design (security
   properties first: masked compare, no-match path, audio leg), with tests.
5. Redo residuals: thinkingLevelMap source (size/license honestly; models.dev
   carries no maps), memory identical-collision dedup, GPUI picker go/no-go.
6. Full gate (below). Fix every failure; a red touched-area test blocks done.
7. Close-out: update `BACKLOG.md` (drop finished lines; keep owner-gated
   items: manual checks, pre-`v*` deep review, GitHub vuln reporting,
   operator-built production web bundle, accepted history-timestamp item,
   inherent refresh-commit-window residual), `CHANGELOG.md`, `PROGRESS.md`,
   `PLAN.md`, this handoff chain; bump `VERSION` 1.36.10 → 1.36.11 in
   `VERSION`, `Cargo.toml`, `docker-compose.yml` defaults; commit, tag
   `checkpoint/1.36.11`, push; final hygiene (remove merged worktrees via
   `git worktree remove` only after equivalence proof, clean dev targets,
   keep release).

## Verification gate (from `docs/plans/README.md`)

Env: `CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod`
(disposable Postgres container `nod` on 127.0.0.1:54329 is already running —
never start/stop containers).

    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets --locked -- -D warnings
    cargo test --workspace --locked
    cargo test --locked -p nod-server -- --ignored
    cargo build --release --locked -p nod-server --bin nod-server

Last known green on `705df8b`: 1033 workspace tests passed / 0 failed
(217 ignored), ignored suite 217 passed, clippy `-D warnings` clean.

## Constraints that still bind

- Codex Playbook (global rules): standing commit + `checkpoint/<VERSION>`
  tag + push at close-out; solo work on `main`; no history rewrite;
  production-grade only, no fakes/stubs; tests must actually run.
- No upstream sharing (analytics/trace/feedback/onboarding-email forced off);
  fail-closed security stays strict; never weaken test assertions.
- Resource guards: start heavy work only at low load; defer cargo when disk
  free <8 GB (writers) / <20 GB (full gate). Verify active builds before any
  `cargo clean`; clean `--profile dev` only, keep `target/release`.
- Protected: running release server binary, foreign locked worktrees, other
  projects. Pause/hygiene instructions from Michel override goal machinery.
