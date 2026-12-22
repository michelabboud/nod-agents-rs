# Handoff

The 1.37.0 alpha candidate builds on checkpoint 1.36.44 (`ccb92f0`). Use the [release checklist](docs/release-checklist.md) and verify the exact candidate's GitHub runs before publishing. Earlier review records cover the changes named in each report.

## Previous checkpoint

Paused 2026-12-21 after [1.37.1 connector fix](docs/handoffs/2026-12-21-1.37.1-connector-fix.md) (`ad7500e`, checkpoint/1.37.1, pushed) and a hygiene pass. The fixed server runs detached on 127.0.0.1:4310; log at `/tmp/nod-server-1.37.1.log`. Current candidate — [1.36.44 follow-up repairs and verification](docs/handoffs/2026-12-20-1.36.44-candidate.md). Release 1.37.0 remains blocked pending the checklist.

## Historical status before recovery

Previous handoff tape: [2026-12-20, release gate in progress](docs/handoffs/2026-12-20-1.36.42-release-gate-in-progress.md).

- `v1.37.0` is blocked by the release gate review. The re-review of `9bd83fc` found 6 blockers and 2 regressions from the first fix round.
- Fix lane C (hexe #6982, Astra) is fixing those 8. Then: test on the disposable PostgreSQL, release 1.36.43, and run another blind re-review.
- Open for Michel: whether to fix or accept the ~22 other majors, the single-reviewer security coverage, and his hands-on release checks.
