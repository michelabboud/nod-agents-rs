# Backlog

Work that was found or postponed and is not done. One line per item: date, source, status. A line leaves this file only when the work is done or the owner drops it.

## Defects and limits

- 2026-12-15 · plans 01-06 close-out · open — **A crash in the refresh-commit window can still need a new sign-in.** The rotated credential is committed to the vault immediately after the exchange (Plan 03 slice 3C), so the loss window is that one commit; a crash inside it loses the replacement and surfaces as a forced reconnect. Nothing durable can exist before the exchange, so this matches the upstream residual shape.
- 2026-12-13 · round 1 review · accepted — **History requests with only a timestamp** skip messages that share that exact timestamp. Clients that send timestamp and id are not affected.
- 2026-12-15 · plans 01-06 close-out · open — **No built-in source supplies `thinkingLevelMap`.** Definitions built from the models.dev snapshot or live discovery never carry a map, so clamping uses the canonical ladder; the machinery honors maps when a spec carries one (custom connections). Source and wiring plan: `docs/plans/2026-12-17-resid2-thinkingmap-source.md` (models.dev `reasoning_options` derivation behind the wire-API gate; implementation slice still owed).
- 2026-12-17 · 1.36.11 close-out · open — **Audio-route verification codes are masked, never entered.** `POST /api/messages/audio` diverts code-like transcripts to a masked receipt with `verificationStatus=unavailable`; the upstream `receiptOnly`/`persistVerification` entry attempt is not ported (fail-closed divergence, code never stored). Also open from the same port: no `verification_failure` presenter hook in `AppState`, and accept cancellation uses the shutdown token instead of a per-request signal.
- 2026-12-15 · plans 01-06 close-out · open — **Bot folder-root, owner-file, team-note, and staged-attachment reads remain shared across bots by design.** Bot `.home` (700, `7760194`), moved-aside `.taken-*` quarantine (700 ancestor), and host `share_file` foreign-`.home` denial shipped (`resid2-botisolation`); what remains is the documented §1 contract in `docs/plans/2026-12-17-bot-workspace-read-isolation.md` (R1–R5). Strict isolation needs an owner contract change (server-mediated sharing or ACLs), not modes.

## Verification gaps

- 2026-12-15 · plans 01-06 close-out · open — **Production web bundle is operator-built.** Deployment pins `NOD_WEB_ARTIFACT_URL`/`SHA256` (Plan 06 slice 6H); CI builds a synthetic fixture only, so the real bundle rebuild stays an operator release step.
- 2026-12-11 · README · open — **Manual checks only the owner can run:** live model evals, the desktop window, a real WhatsApp pairing, a real browser worker.
- 2026-12-13 · coordinator · open — **Before the first `v*` release, run a high deep review** of everything since the port. `checkpoint/*` tags do not need one.

## Ideas

- 2026-12-15 · plans 01-06 close-out · open — Bot starter-theme picker in the GPUI desktop app (Plan 06 slice 6H marked it optional; server screening and pass cards shipped). No-go staged design: `docs/plans/2026-12-17-gpui-bot-themes-picker-no-go.md` — server never serializes `suggestions` and the desktop has no bot surface; picker is Stage C after serialization (A) and a minimal bot surface (B).
- 2026-12-13 · coordinator · open — Turn on GitHub private vulnerability reporting for this repository. `SECURITY.md` refers to it.
