# Progress

| Phase | State |
|---|---|
| 2026-12-28 hosted compatibility | [1.37.3 verified locally](docs/reviews/2026-12-27-hosted-parity.md) adds schedule destination selection and delivery results, scoped recall, continuity records and the nine missing API methods. Installed client unchanged. |
| 2026-12-27 startup and schedule review | 1.37.2 verified locally. The checkpoint protects desktop data, scopes two migrations and respects model reconnects. [Upstream comparison](docs/reports/2026-12-27-nod-upstream.md) |
| Port of Nod from TypeScript to Rust | Done 2026-12-11, by the parity standard in [docs/parity-audit.md](docs/parity-audit.md) |
| Full code review of 1.36.6 | Done 2026-12-12: 26 findings, [docs/code-review-1.36.6.md](docs/code-review-1.36.6.md) |
| Fixes for that review, three rounds | Done 2026-12-13 in 1.36.8, see [CHANGELOG.md](CHANGELOG.md) |
| Onboarding finishes into the chat | Done 2026-12-14 in 1.36.9, see [CHANGELOG.md](CHANGELOG.md) |
| Plans 01–06: effort wiring, onboarding follow-ups, server ops, runtime safety, strict routes/CI, upstream catch-up with bots | Done 2026-12-15 in 1.36.10, see [CHANGELOG.md](CHANGELOG.md) |
| Backlog ports: preparation reserve enforcement, verification-code acceptance, coverage debts, bot isolation, memory dedup | Done 2026-12-17 in 1.36.11, see [CHANGELOG.md](CHANGELOG.md) |
| Full code review of 1.36.11 and fix lane 1 (both blockers, verification gate, Gemini accounting) | Done 2026-12-17 in 1.36.12, see [CHANGELOG.md](CHANGELOG.md) |
| Live-testing fix: integration proxy user agent, app catalog 503 → 200 | Done 2026-12-17 in 1.36.13, see [CHANGELOG.md](CHANGELOG.md) |
| Live-testing fix: live event stream wire format, chat replies show without a reload | Done 2026-12-18 in 1.36.14, see [CHANGELOG.md](CHANGELOG.md) |
| Live-testing fix: desktop app start-up crash (tray backend moved off GTK) | Done 2026-12-18 in 1.36.15, see [CHANGELOG.md](CHANGELOG.md) |
| Live-testing fix: desktop local mode starts its server (vault key provided) | Done 2026-12-18 in 1.36.16, see [CHANGELOG.md](CHANGELOG.md) |
| Desktop window and text scale with the screen resolution (auto scale x zoom) | Done 2026-12-18 in 1.36.17, see [CHANGELOG.md](CHANGELOG.md) |
| Desktop window movable, resizable and closable without a system frame; closing quits | Done 2026-12-18 in 1.36.18, see [CHANGELOG.md](CHANGELOG.md) |
| Desktop window body fits the window (sidebar and setup panel scroll, composer stays visible) | Done 2026-12-18 in 1.36.19, see [CHANGELOG.md](CHANGELOG.md) |
| Live-testing fix: agent artifacts work end to end (all five kinds checked, Artifacts page viewer fixed) | Done 2026-12-18 in 1.36.20, see [CHANGELOG.md](CHANGELOG.md) |
| Discovery: Rust crates for a Rust-first artifact tool (Python as fallback), with new artifact kinds | Done 2026-12-18 in 1.36.21, see [the report](docs/reports/2026-12-18-rust-artifact-crates-discovery.md) |
| CI repaired for the Docker manifest and fonts. Release workflow added for Linux, macOS, and Windows | Done 2026-12-19 in 1.36.33, see [CHANGELOG.md](CHANGELOG.md) |
| Windows build fix; release workflow builds all three binaries. Fixed test isolation and ordering failures | Done 2026-12-19 in 1.36.34, see [CHANGELOG.md](CHANGELOG.md) |
| Windows build: the Unix-only Vault key-file code compiled only on Unix | Done 2026-12-19 in 1.36.37, see [CHANGELOG.md](CHANGELOG.md) |
| Release gate review (Astra + Sol via hexe) of `bc04c6a`: blocking, fixes pending | Recorded 2026-12-20 in 1.36.38, see [the review](docs/reviews/2026-12-20-release-gate-review-bc04c6a.md) |
| Rust artifact tool, task 1: `nod-artifacts` crate, spec envelope, path confinement, limits, and the `subtitles` kind | Done 2026-12-18 in 1.36.22, see [CHANGELOG.md](CHANGELOG.md) |
| Rust artifact tool, tasks 3 and 10: shared document model and font locator (1.36.23); `inspect` for PDF, spreadsheets, CSV, Word, PowerPoint, images and text, with PDF page previews | Done 2026-12-18 in 1.36.24, see [CHANGELOG.md](CHANGELOG.md) |
| Rust artifact tool, tasks 2–9: six lanes merged, 23 Rust artifact kinds registered (charts, diagrams, HTML pages, PDF and templates via Typst, Markdown, xlsx, csv, docx, pptx on rpptx, image, QR, GIF, archive, calendar, contact, email, SQLite, maps, EPUB, notebook, feed, subtitles) | Done 2026-12-18 in 1.36.26, see [CHANGELOG.md](CHANGELOG.md) |
| Rust artifact tool: deep-review fixes for `inspect`, task 12 (HTML titles from `<title>`), document-model text-loss fix | Done 2026-12-18 in 1.36.25, see [CHANGELOG.md](CHANGELOG.md) |
| Rust artifact tool, task 11: tool in the workspace image, skill and reference Rust-first, live check of every kind through agent turns and of the Python fallback; batches 1 and 2 ruled | Done 2026-12-18 in 1.36.31, see [the live check](docs/reports/2026-12-18-artifact-tool-live-check.md) |
| Rust artifact tool, task 11 review fixes and plan close-out | Done 2026-12-18 in 1.36.32, see [the plan](docs/plans/2026-12-18-rust-artifact-tool.md) |
| README hero artwork added | Done 2026-12-20 in 1.36.39, see [the artwork record](docs/assets/README.md) |

**1.37.0** — Alpha candidate based on `ccb92f0`. The release workflow marks this tag as a prerelease. See the [release checklist](docs/release-checklist.md) for sign-off requirements.

**1.36.44** — [Candidate follow-up](docs/handoffs/2026-12-20-1.36.44-candidate.md) addresses both 1.36.43 review reports. Owner sign-off and the full release gate remain open.

**1.36.43** — Integrated the repairs from the [release re-review](docs/reviews/2026-12-20-release-gate-rereview-9bd83fc.md). See the [change list](CHANGELOG.md) and [operating constraints](docs/adr/0004-release-boundaries.md). Version 1.37.0 remains blocked pending candidate verification, independent review and owner checks.

**Next** — Verify the fixes against the complete candidate and record both independent reviews before release. The [backlog](BACKLOG.md) lists the model effort-map follow-up and other open work.
