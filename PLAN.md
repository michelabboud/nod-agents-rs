# Plan

## 2026-12-27 scheduled delivery, continuity and hosted API

Approved 2026-12-27 and completed 2026-12-28 in 1.37.3 from 1e800cc, dev mode mvp.
[Review and verification](docs/reviews/2026-12-27-hosted-parity.md). One batch.
The coordinator owns schedule routing, history, hosted desktop responses, integration
and Git. Separate workers own memory recall and compaction, and artifact saves.
Use upstream e8e32558 for contracts. Keep the installed bundle unchanged.
Sensitive data includes messages, memory and files. Bind delivery to one owner
and original destination, never retry ambiguous sends, isolate memory by scope,
and preserve originals on invalid or conflicting edits. Exercise synthetic
records only, with no external recipients. Require regressions, workspace and
PostgreSQL tests, formatting, Clippy, evals and independent reviews before push.

## 2026-12-27 startup review and upstream comparison

Dev mode: mvp. Treat local profile data as sensitive. A damaged profile or a
second database schema must never cause replacement of user data or select
the wrong migration. Use synthetic profiles and a disposable database only.

Authorized and completed 2026-12-27. [Review and checks](docs/reviews/2026-12-27-startup-schedules.md). One maintenance batch on main, base
`32be9dc`. Tasks run back to back. The coordinator owns schema detection
(db.rs and fresh_boot.rs), desktop startup (launch.rs), schedule reconnect handling (models.rs), tests and integration.
Three read-only Git comparisons cover server/runtime, providers/tests and
desktop/web, with results returned by agent messages. The coordinator checks
routes and reconciles the [full change index](docs/reports/2026-12-27-nod-upstream.md).
Require failing regressions before repair, then boot, launcher, formatting,
lint and integrated tests. Independent reviewers inspect the pinned fixes.
No live profile migration, feature import or release.

## Earlier plans

Implementation plans and their status are indexed below. The [plan guide](docs/plans/README.md) lists the shared checks.

Development stage is minimum viable product (`mvp`). The owner decides when to promote to `production` using the [release checklist](docs/release-checklist.md).

The [release re-review](docs/reviews/2026-12-20-release-gate-rereview-9bd83fc.md) blocks 1.37.0. Repairs started 2026-12-20.

In MVP mode, protect local files, credentials and conversation state from
untrusted pages, tool output and remote requests. Bind approvals to the exact
action, enforce access rules before I/O and keep cancellation consistent with
committed state. Treat saved settings and provider responses as untrusted.

1. Recover the eight unfinished fixes and match the workspace execution deadline to the approval.
2. Resolve all remaining majors across server, providers, runtime, desktop and artifacts. Track each against the re-review.
3. Run formatting, lint, crate and isolated PostgreSQL tests. Record the candidate and obtain independent reviews and owner checks per the [release checklist](docs/release-checklist.md) before tagging.
4. Address the [Astra](docs/reviews/2026-12-20-release-gate-c437b8f-astra.md) and [Sol](docs/reviews/2026-12-20-release-gate-c437b8f-sol.md) holds on 1.36.43. Apply [ADR 0005](docs/adr/0005-main-chat-clear-and-approval-scope.md) and verify the combined changes.

| Plan | What it does | Status | Written | Approved | Updated |
|---|---|---|---|---|---|
| [PostgreSQL test isolation](docs/plans/2027-01-01-postgres-test-isolation.md) | Stops the ignored database tests from racing on one shared database | proposed | 2027-01-01 | — | 2027-01-01 |
| [Rust artifact tool](docs/plans/2026-12-18-rust-artifact-tool.md) | `nod-artifacts`: Rust-first artifact making from JSON specs, Python as fallback, plus new kinds (diagrams, dashboards, templates, QR, EPUB, maps, email, SQLite and more) | done 2026-12-18 (1.36.32) | 2026-12-18 | 2026-12-18 | 2026-12-18 |
| [Plan 01: Model effort setting](docs/plans/2026-12-14-plan-01-model-effort-setting.md) | Applies saved model effort levels to supported provider request formats | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 02: 1.36.9 onboarding & lease follow-ups](docs/plans/2026-12-14-plan-02-onboarding-and-lease-followups.md) | Closes 1.36.9 review items `I1`/`M1`/`M2`/`I5`/`I6` and flaky job-lease test (`1.36.9 gate`) | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 03: Server ops & models hygiene](docs/plans/2026-12-14-plan-03-server-ops-and-models-hygiene.md) | Bounded SIGTERM shutdown, keyless local servers, key removal, OAuth refresh durability, sweeps/pruning, schedule cleanup | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 04: Runtime safety & tool UX](docs/plans/2026-12-14-plan-04-runtime-safety-and-tool-ux.md) | Read-only `bash`, DB/service error redaction, speech/browser unknown outcome, dismissed question, session dedup, `/clear` notice, 307/308 redirect guard, tool labels, desktop hint | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 05: Strict route audit, CI & governance](docs/plans/2026-12-14-plan-05-strict-route-audit-and-ci.md) | Fixes 3 broken web routes, enforces strict request fields across mutating routes, adds PR Docker CI + browser smoke, owner QA & governance checklists | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 06: Upstream catch-up & bots](docs/plans/2026-12-14-plan-06-upstream-catchup-bots.md) | Ports 45 upstream `n8n-io/nod` commits (`23b3df84..6cd4e579`), including skills management and bots | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Fix rounds 2 and 3 for the 1.36.6 review](docs/plans/2026-12-13-review-fixes-round-2.md) | Finishes findings F1–F26 of the 1.36.6 review | done 2026-12-13 | 2026-12-13 | 2026-12-13 | 2026-12-13 |
| [Migration plan](docs/05-migration-plan.md) | Phased port of Nod from TypeScript to Rust | done 2026-12-11 | 2026-12-10 | 2026-12-10 | 2026-12-11 |
