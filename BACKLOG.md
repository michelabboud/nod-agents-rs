# Backlog

Work that was found or postponed and is not done. One line per item: date, source, status. A line leaves this file only when the work is done or the owner drops it.

## Defects and limits

- 2026-12-15 · plans 01-06 close-out · open — **A crash in the refresh-commit window can still need a new sign-in.** The rotated credential is committed to the vault immediately after the exchange (Plan 03 slice 3C), so the loss window is that one commit; a crash inside it loses the replacement and surfaces as a forced reconnect. Nothing durable can exist before the exchange, so this matches the upstream residual shape.
- 2026-12-13 · round 1 review · accepted — **History requests with only a timestamp** skip messages that share that exact timestamp. Clients that send timestamp and id are not affected.
- 2026-12-15 · plans 01-06 close-out · open — **No built-in source supplies `thinkingLevelMap`.** Definitions built from the models.dev snapshot or live discovery never carry a map, so clamping uses the canonical ladder; the machinery honors maps when a spec carries one (custom connections). Source and wiring plan: `docs/plans/2026-12-17-resid2-thinkingmap-source.md` (models.dev `reasoning_options` derivation behind the wire-API gate; implementation slice still owed).
- 2026-12-17 · 1.36.11 close-out · open — `POST /api/messages/audio` preserves unbound dictation when no request matches and sends matching codes through the shared accept service. It stores the masked verification receipt without the recording and returns `unavailable` when payment entry is unwired. Open from the same port are the `verification_failure` presenter hook and per-request cancellation for text verification.
- 2026-12-15 · plans 01-06 close-out · open — **Bot folder-root, owner-file, team-note, and staged-attachment reads remain shared across bots by design.** Bot `.home` (700, `7760194`), moved-aside `.taken-*` quarantine (700 ancestor), and host `share_file` foreign-`.home` denial shipped (`resid2-botisolation`); what remains is the documented §1 contract in `docs/plans/2026-12-17-bot-workspace-read-isolation.md` (R1–R5). Strict isolation needs an owner contract change (server-mediated sharing or ACLs), not modes.
- 2026-12-17 · fix lane 1 coordinator · open — **`tests/phase1.rs` can deadlock when its DB tests run in parallel.** With `TEST_DATABASE_URL` set and default test threads, a test's migration (`ALTER TABLE turns ADD COLUMN IF NOT EXISTS task_revision …`) holds the schema advisory lock (727272727) while it waits for a relation lock held by another test's idle-in-transaction schedules query, and the other tests queue on the advisory lock; the binary never finishes. Reproduced on `29d91db` (1 hang in 2 runs) and on the fix-lane-1 integration branch (2 in 2); `--test-threads=1` passes (31/31). Fix: make migrations run once before the tests, or stop holding a transaction across awaits in that test.
- 2026-12-17 · B2 fix lane · open — **M1 burst coalescing still does not merge quick messages at claim time.** B2 is fixed (undrained steers requeue as their own turns at settle), but a burst of quick follow-ups runs as separate queued turns instead of one merged turn as upstream does. Requeued turns deliberately carry no `start_after`; port the claim-time merge (`takeQueuedMessages` equivalent) when coalescing parity matters.

## Verification gaps

- 2026-12-15 · plans 01-06 close-out · open — **Production web bundle is operator-built.** Deployment pins `NOD_WEB_ARTIFACT_URL`/`SHA256` (Plan 06 slice 6H); CI builds a synthetic fixture only, so the real bundle rebuild stays an operator release step.
- 2026-12-11 · README · open — **Manual checks only the owner can run:** live model evals, the desktop window, a real WhatsApp pairing, a real browser worker.
- 2026-12-13 · coordinator · open — **Before the first `v*` release, run a high deep review** of everything since the port. `checkpoint/*` tags do not need one.

## Ideas

- 2026-12-15 · plans 01-06 close-out · open — Bot starter-theme picker in the GPUI desktop app (Plan 06 slice 6H marked it optional; server screening and pass cards shipped). No-go staged design: `docs/plans/2026-12-17-gpui-bot-themes-picker-no-go.md` — server never serializes `suggestions` and the desktop has no bot surface; picker is Stage C after serialization (A) and a minimal bot surface (B).
- 2026-12-13 · coordinator · open — Turn on GitHub private vulnerability reporting for this repository. `SECURITY.md` refers to it.
