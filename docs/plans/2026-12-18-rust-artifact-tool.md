# Plan: Rust-first artifact tool (`nod-artifacts`), Python as fallback

**Status:** done 2026-12-18 in 1.36.32 — all twelve tasks landed; batches 1 and 2 and task 11 reviewed and ruled ([batch 1](../reviews/2026-12-18-artifacts-batch-1-review.md), [batch 2](../reviews/2026-12-18-artifacts-batch-2-review.md), [focused](../reviews/2026-12-18-artifacts-focused-re-review.md), [task 11](../reviews/2026-12-18-artifacts-task-11-review.md)). Approved 2026-12-18 (owner: "migration approved, please migrate to rust based artifacts keep python as a fallback, also add the new recommended ones"). Tasks run back to back.

**Dev mode:** mvp (PLAN.md). **Source of the crate picks:** `docs/reports/2026-12-18-rust-artifact-crates-discovery.md` (the vetting record for every new dependency; addendum with pinned versions in `docs/reports/2026-12-18-nod-artifacts-dependency-pins.md`).

## Threat sketch

- **Mode:** mvp; real but early users on self-hosted and local installs.
- **Worth stealing or breaking:** the owner's files in the task workspace; the container's network guard; the server process.
- **Entry points:** a JSON spec the agent writes (model output, so attacker-influenced through prompt injection in web pages, mail or uploaded files); owner-uploaded files passed to `inspect`.
- **Trust boundary:** unchanged. The tool is a program inside the existing workspace container and runs only through `bash`, so every run still passes the per-command approval and the container's sandbox, network guard and path confinement. It makes no network calls and reads no files outside the paths the spec names.
- **Who attacks, from where:** text the agent read (a web page, an email, an upload) steering the spec; a crafted upload aimed at a parser.
- **Floor items touched:** injection (paths in specs are confined to the working folder, no `..`, no absolute paths outside `/workspace`; Typst and HTML output escape every spec string; no template or code evaluation from specs); data loss (the tool never overwrites the spec or an input file, writes atomically); dependency vetting (report + pin addendum, `cargo deny` gate).
- **Parser crashes:** `inspect` runs every parse under CPU-time, memory and input-size limits set on its own process; a crash ends one short-lived process, never the server.

## Design

One new crate, `crates/nod-artifacts`, builds one binary, `nod-artifacts`, shipped in the workspace image at `/usr/local/bin/nod-artifacts`.

- `nod-artifacts make SPEC.json` reads a spec envelope `{ "kind": …, "output": "name.ext", … }` and writes the file. Unknown fields are refused with the field's path, so a model's typo gets a precise error.
- `nod-artifacts kinds` lists the kinds; `nod-artifacts schema KIND` prints the JSON Schema of a kind's spec, so the agent can read the exact shape before writing one.
- `nod-artifacts inspect FILE` replaces the checks the skill asks for (PDF info, text and page previews; spreadsheet sheets and rows; DOCX/PPTX text and counts; image size).
- The artifacts skill tells the agent to use `nod-artifacts` first and Python when a kind or a feature is missing, or the tool fails. Python, LibreOffice and the CLIs stay in the image unchanged.
- **Approval:** a `nod-artifacts` run is a `bash` command and keeps its approval. Letting the tool run without one is a trust-boundary change the owner has not decided; it is out of this plan and recorded in BACKLOG.

Fonts come from the container's `/usr/share/fonts` (Noto, Liberation) through `NOD_ARTIFACTS_FONT_DIRS`; the tool also embeds Typst's default fonts so it works anywhere.

## Kinds

| Kind | Output | Engine |
|---|---|---|
| `pdf` | .pdf (document blocks, or Markdown) | Typst (`typst`, `typst-pdf`), comrak for Markdown |
| `template` | .pdf invoice, certificate, letter, business card | Typst |
| `markdown` | .md from blocks | comrak |
| `html` | self-contained .html page or dashboard (inline CSS, inline SVG charts, no scripts, no network) | maud, comrak, charts-rs |
| `xlsx` | .xlsx with formats, formulas, tables, charts | rust_xlsxwriter |
| `csv` | .csv | csv |
| `docx` | .docx | docx-rs |
| `pptx` | .pptx | rpptx (chosen over ppt-rs by the task 8 spike) |
| `chart` | .svg / .png | charts-rs, resvg |
| `diagram` | .svg / .png from Mermaid text | merman, resvg |
| `image` | resize, crop, convert, compose | image, fast_image_resize |
| `qr` | .svg / .png | qrcode |
| `gif` | animated .gif from frames | gif, image |
| `archive` | .zip / .tar.gz from workspace files | zip, tar, flate2 |
| `calendar` | .ics | icalendar |
| `contact` | .vcf | in-house vCard writer (3.0 and 4.0) |
| `email` | .eml draft | mail-builder |
| `geo` | .geojson / .gpx / .kml | geojson, in-house GPX and KML writers |
| `sqlite` | .sqlite | rusqlite (bundled) |
| `epub` | .epub | epub-builder |
| `notebook` | .ipynb | serde_json (nbformat 4.5) |
| `feed` | RSS 2.0 / Atom .xml | in-house writer |
| `subtitles` | .srt / .vtt | in-house writer |

## Tasks

| # | Task | Owner | Depends on | Files | Evidence |
|---|---|---|---|---|---|
| 1 | Crate skeleton: CLI, spec envelope, path confinement, limits, atomic write, `kinds`/`schema`, dependency pins, `cargo deny` config | coordinator | — | `crates/nod-artifacts/**`, root `Cargo.toml`, `deny.toml` | unit tests; `cargo deny check` |
| 2 | `chart` and `diagram`, shared SVG→PNG rasteriser with bundled fonts — **done 1.36.26** | lane A | 1 | `src/kinds/chart.rs`, `diagram.rs`, `src/render.rs` | tests render bar/line/pie and a flowchart to SVG and PNG |
| 3 | `pdf` and `template` via Typst; `markdown` — **done 1.36.26** | lane B | 1 | `src/kinds/pdf.rs`, `template.rs`, `markdown.rs`, `src/typst_world.rs` | tests: PDF text read back with lopdf, CJK + emoji text, page breaks |
| 4 | `html` page and dashboard — **done 1.36.26** | lane A | 2 | `src/kinds/html.rs` | tests: no `<script>`, no external URL, escaped input |
| 5 | `xlsx`, `csv` — **done 1.36.26** | lane C | 1 | `src/kinds/xlsx.rs`, `csv.rs` | tests: read back with calamine |
| 6 | `docx` — **done 1.36.26** | lane C | 1 | `src/kinds/docx.rs` | tests: reopen and text check; LibreOffice conversion in the live check |
| 7 | `image`, `qr`, `gif` — **done 1.36.26** | lane D | 1 | `src/kinds/image.rs`, `qr.rs`, `gif.rs` | tests: dimensions, decode back, frame count |
| 8 | `pptx` spike then kind — **done 1.36.26** | lane B | 1 | `src/kinds/pptx.rs` | spike: decks open and convert cleanly in LibreOffice; failure keeps Python first and is recorded |
| 9 | `archive`, `calendar`, `contact`, `email`, `geo`, `sqlite`, `epub`, `notebook`, `feed`, `subtitles` — **done 1.36.26** | lane D | 1 | `src/kinds/*.rs` | tests: each read back with its parser |
| 10 | `inspect` under resource limits — **done 1.36.24; deep review blockers fixed 1.36.25; focused re-review found no blocker, minors fixed 1.36.26** | coordinator | 3, 5, 6 | `src/inspect.rs` | tests on generated files and a crafted bad file |
| 11 | Workspace image builds the tool; skill text and reference; live check of every kind through an agent turn; Python fallback check — **done 1.36.31** ([live check](../reports/2026-12-18-artifact-tool-live-check.md)) | coordinator | 2–10 | `docker/Dockerfile.workspace`, `assets/builtin_skills/artifacts/**`, `thread.rs` allowlist | live run log, Artifacts page check |
| 12 | HTML artifact titles from `<title>` (lol_html, capped) — **done 1.36.25** | coordinator | 1 | `crates/nod-server/src/artifacts.rs`, `thread.rs` | unit tests incl. huge and malformed input |

Lanes A–D run in parallel worktrees (`<repo>_lanes/<lane>`), sharing one build directory to save disk; each lane owns only its files, and the coordinator merges and wires the registry. Every task closes with fmt, clippy `-D warnings`, its tests, a checkpoint commit, tag and push.

**Batches and review (mvp):** batch 1 = tasks 1–6, batch 2 = tasks 7–12, each with a mechanical and a deep review side by side. Task 1 (path confinement and limits) and task 10 (untrusted input) are security-floor tasks and get a deep review of their own. No release tag is part of this plan; the repo's practice is checkpoint tags.

## Out of scope, recorded in BACKLOG

- Running `nod-artifacts` without a per-command approval (owner decision, trust boundary).
- Editing owner-provided Office files in Rust (no safe crate; Python stays), Office-to-PDF without LibreOffice, AI image generation, audio, video, 3D, Lottie, MIDI, Anki.
