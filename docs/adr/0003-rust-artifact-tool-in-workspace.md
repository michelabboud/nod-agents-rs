# 0003 — Artifacts are made by a Rust tool in the workspace, driven by JSON specs, with Python as the fallback

Status: accepted 2026-12-18

## Context

The agent makes artifacts by writing Python scripts in its workspace container (python-pptx, openpyxl, ReportLab, Matplotlib, Pillow) and running them. Each script and each run is a separate `bash` or `write` step with its own approval, scripts fail half-way, and every artifact reinvents its own styling. The owner asked for Rust-first artifacts with Python kept as the fallback, plus new artifact kinds. The crate survey is `docs/reports/2026-12-18-rust-artifact-crates-discovery.md`.

## Decision

A new crate, `nod-artifacts`, builds one binary shipped in the workspace image. The agent writes a JSON spec and runs `nod-artifacts make spec.json`; the tool validates the spec (unknown fields refused with their path), writes the file atomically inside the working folder, and `nod-artifacts inspect` replaces the Python checks. The binary runs inside the existing container through `bash`, so the approval, the sandbox, the network guard and path confinement are unchanged. The artifacts skill points the agent at the tool first and at Python when a kind or a feature is missing.

## Alternatives rejected

- **A server-side agent tool (in the nod-server process).** No container round trip and no approval, but it would parse model-controlled specs and owner uploads inside the server process, outside the sandbox, and skipping the approval is a trust-boundary change the owner has not made.
- **Agent writes Rust instead of Python.** Needs a compiler in the image and a build per attempt, and models write this kind of Rust less reliably than Python.
- **Replacing Python entirely.** No Rust crate edits owner Office files safely, converts Office to PDF at LibreOffice's fidelity, or matches Matplotlib's breadth; the fallback keeps every artifact the agent could make before.

## Consequences

- One approval per artifact instead of one per script step; fewer failed attempts; one place for fonts and styling.
- The workspace image gains a Rust build stage and one binary; the repository gains a crate with heavy dependencies (Typst, resvg, charts-rs, merman), pinned and gated by `cargo deny`.
- Upstream Nod does not have this tool: the artifacts skill text diverges from upstream from here on.
- The approval stays until the owner decides otherwise (BACKLOG).
