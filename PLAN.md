# Plan

The plans ready for execution (see [docs/plans/README.md](docs/plans/README.md) for the Ember execution guide, shared gates, and execution order), and the ones completed before them. Details live in `docs/plans/`.

Development stage: mvp (default; the owner decides when to promote to `production` — graduation criteria are in [docs/release-checklist.md](docs/release-checklist.md)).

| Plan | What it does | Status | Written | Approved | Updated |
|---|---|---|---|---|---|
| [Rust artifact tool](docs/plans/2026-12-18-rust-artifact-tool.md) | `nod-artifacts`: Rust-first artifact making from JSON specs, Python as fallback, plus new kinds (diagrams, dashboards, templates, QR, EPUB, maps, email, SQLite and more) | done 2026-12-18 (1.36.32) | 2026-12-18 | 2026-12-18 | 2026-12-18 |
| [Plan 01: Model effort setting](docs/plans/2026-12-14-plan-01-model-effort-setting.md) | Wires saved model effort levels into every provider request format (`next task`) | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 02: 1.36.9 onboarding & lease follow-ups](docs/plans/2026-12-14-plan-02-onboarding-and-lease-followups.md) | Closes 1.36.9 review items `I1`/`M1`/`M2`/`I5`/`I6` and flaky job-lease test (`1.36.9 gate`) | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 03: Server ops & models hygiene](docs/plans/2026-12-14-plan-03-server-ops-and-models-hygiene.md) | Bounded SIGTERM shutdown, keyless local servers, key removal, OAuth refresh durability, sweeps/pruning, schedule cleanup | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 04: Runtime safety & tool UX](docs/plans/2026-12-14-plan-04-runtime-safety-and-tool-ux.md) | Read-only `bash`, DB/service error redaction, speech/browser unknown outcome, dismissed question, session dedup, `/clear` notice, 307/308 redirect guard, tool labels, desktop hint | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 05: Strict route audit, CI & governance](docs/plans/2026-12-14-plan-05-strict-route-audit-and-ci.md) | Fixes 3 broken web routes, enforces strict request fields across mutating routes, adds PR Docker CI + browser smoke, owner QA & governance checklists | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Plan 06: Upstream catch-up & bots](docs/plans/2026-12-14-plan-06-upstream-catchup-bots.md) | Ports 45 upstream `n8n-io/nod` commits (`23b3df84..6cd4e579`), including skills management and bots | done 2026-12-15 | 2026-12-14 | 2026-12-15 | 2026-12-15 |
| [Fix rounds 2 and 3 for the 1.36.6 review](docs/plans/2026-12-13-review-fixes-round-2.md) | Finishes findings F1–F26 of the 1.36.6 review | done 2026-12-13 | 2026-12-13 | 2026-12-13 | 2026-12-13 |
| [Migration plan](docs/05-migration-plan.md) | Phased port of Nod from TypeScript to Rust | done 2026-12-11 | 2026-12-10 | 2026-12-10 | 2026-12-11 |
