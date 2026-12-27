# Handoff

## Current checkpoint, 2026-12-28

1.37.3 implements [hosted parity](docs/adr/0006-hosted-parity.md) for delivery, memory and missing HTTP methods.
The [review record](docs/reviews/2026-12-27-hosted-parity.md) lists checks and limits.
A configured main schedule may now deliver to the latest eligible owner conversation.
Validate with synthetic accounts before any rollout. The installed frontend remains pinned.

1.37.2 includes [startup and scheduling repairs](docs/reviews/2026-12-27-startup-schedules.md).
The [upstream comparison](docs/reports/2026-12-27-nod-upstream.md) covers the pull through e8e32558.
Local checks passed. No production profile, installed bundle or live process was upgraded.
The earlier release notes below describe historical work.

## Historical alpha preparation

The 1.37.0 alpha candidate builds on checkpoint 1.36.44 (`ccb92f0`). Use the [release checklist](docs/release-checklist.md) and verify the exact candidate's GitHub runs before publishing. Earlier review records cover the changes named in each report.

## Previous handoff — paused 2026-12-21 after the 1.37.1 connector fix

Code checkpoint: `ad7500e` (`checkpoint/1.37.1`, pushed to `main`).
Detailed version: [1.37.1 connector fix](docs/handoffs/2026-12-21-1.37.1-connector-fix.md).
Release 1.37.0 remains blocked pending the checklist below; this fix
does not change the release-gate position.

### What was wrong

Managed-app connectors (Gmail, Google Calendar, and the other
Composio toolkits) failed before OAuth started:

1. The hosted sign-in page rejected the JWK shape real browsers
   send. `valid_browser_key` in
   `crates/nod-server/src/integration_browser.rs` demanded exactly
   four fields; Chromium's `exportKey('jwk', publicKey)` adds
   `ext: true` and `key_ops: ["verify"]`.
2. The broker start (`/v2/connect/start`) sent the raw loopback
   host `127.0.0.1` in its `callback`/`uiOrigin` address objects.
   The broker expects upstream `managedAddress` labels —
   `localhost`, `ipv4`, `ipv6` — and refused the raw address
   with HTTP 400.

Either failure deleted the hosted attempt, so the next
setup-status poll abandoned the pending connection. That was
the `app_connection_failed / unavailable / sign_in` line in the
old server log.

### Fix and verification

Accept the upstream browser-key fields and send the upstream
loopback labels (with upstream's managed-address error for
unmappable HTTP addresses). Regression tests cover each key rule
and the label mapping.

Verified by reproduction before the fix and by retest after it:
scratch-instance bridge POSTs for both key shapes, a real
Chromium click through to the Composio sign-in page
(`pairingConfirmed: true`), `cargo fmt --check`, workspace clippy
`-D warnings`, full workspace tests, ignored integrations tests
(7 passed), and evals — all clean.

### Live state at pause

- `nod-server` 1.37.1 runs detached on `http://127.0.0.1:4310`
  (pid 4016102 at handoff time; re-check with `ss -tlnp`).
- Same environment/data root as before the restart:
  database `nod_serve`, data root `/tmp/nod-serve-data`,
  workspace container `nod-workspace-local`.
- Log: `/tmp/nod-server-1.37.1.log`. The access link changed at
  restart; the `#access=` line is in that log. Do not paste the
  token into documents or chat.
- No account has been connected yet. Finishing a Google sign-in
  in the popup is the owner's manual step and closes the last
  unverified piece.

Restart recipe if needed: stop the pid holding port 4310
(verified via `ss -tlnp`), then run `target/release/nod-server`
with the env above, detached (`setsid -f`), output to the same log.

### Hygiene and worktree ownership at pause

Disk was 98% used (28G free); `/dev/shm` 44% full. This session's
scratch was removed. Nothing else qualified: `target/release`
(11G) is the live binary; Docker reports 51G reclaimable images,
41G reclaimable volumes, and 24G build cache (owner decision —
volumes may hold stopped projects' databases); old `/tmp/nod*`
debris (757M) awaits the owner's word.

Update 2026-12-22: only the main checkout remains. The 34 Hexe, 16
Muse and 3 lane worktrees were removed on the owner's word. Uncommitted
or unreachable work was first pushed, unverified, to 27
`rescue/<worktree>-2026-12-22` branches; the partial B2 work is on
`rescue/fix-queued-turns-gemini-2026-12-22`. Git-ignored lane notes are in
`~/.quarantine/inbox/2026-12-22_nod-agents-rs_lane-notes-*`. To reopen one:
`git worktree add ../nod-agents-rs_lanes/<name> <branch>`.

### Open for the owner

- Finish a real connector sign-in in the browser.
- 1.37.0 release gate: unchanged, still blocked per below.
- Docker reclaim and the old `/tmp/nod*` sweep, when wanted.

## Previous checkpoint

Current candidate — [1.36.44 follow-up repairs and verification](docs/handoffs/2026-12-20-1.36.44-candidate.md). Release 1.37.0 remains blocked pending the checklist.

## Historical status before recovery

Previous handoff tape: [2026-12-20, release gate in progress](docs/handoffs/2026-12-20-1.36.42-release-gate-in-progress.md).

- `v1.37.0` is blocked by the release gate review. The re-review of `9bd83fc` found 6 blockers and 2 regressions from the first fix round.
- Fix lane C (hexe #6982, Astra) is fixing those 8. Then: test on the disposable PostgreSQL, release 1.36.43, and run another blind re-review.
- Open for Michel: whether to fix or accept the ~22 other majors, the single-reviewer security coverage, and his hands-on release checks.
