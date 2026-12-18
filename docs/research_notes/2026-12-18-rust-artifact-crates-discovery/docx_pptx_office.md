# Rust crates for DOCX, PPTX, OOXML packaging, and office conversion/rendering (survey, 2026-12-18)

Method note: every version, date, download count and license below was read on 2026-12-18 from the crates.io API (`https://crates.io/api/v1/crates/<name>`), every star/issue/commit count from the GitHub REST API (`https://api.github.com/repos/<owner>/<repo>`), and every advisory from a fresh clone of `github.com/rustsec/advisory-db` the same day. "Recent downloads" is crates.io's rolling 90-day count. "Commits 90d" = commits on the default branch since 2026-09-18 (capped at 100 by the API page size). "Contributors" = GitHub contributors endpoint (capped at 100). No crate was installed or run. Self-descriptions from READMEs are marked as project claims; no independent benchmark of any crate was found.

Ecosystem observation (important context): the crates.io search for docx/pptx/ooxml returned dozens of crates created in 2026, most with one maintainer, a handful of stars and a few hundred downloads (e.g. `pptx-rs2`, `powerpoint-ooxml`, `word-ooxml`, `pptxboss-*`, `deckmint`, `tinyoffice`, `amba-office`, `rust-docx`/`rust-pptx`, `docboss-*`, `zavora-docx`, `oxdoc`, `quildoc`). Many READMEs read as agent-generated. Volume of releases is therefore a weak maturity signal in this niche; stars, contributors, dependents and issue history matter more. — [crates.io search API](https://crates.io/api/v1/crates?q=pptx)

## 1. DOCX write, read and edit

### Takeaway
Three serious candidates: **docx-rs (bokuweb)** is the incumbent and most-depended-on but is a *construction* library that drops unmodelled XML on read-modify-save; **rdocx (tensorbee)** is the most complete python-docx-style facade with explicit byte-for-byte preservation of unmodelled XML plus built-in PDF/PNG rendering, but is 10 months old and pre-1.0; **betteroffice-docx** has the strongest team/visibility and lossless round-trip but is an editor/collaboration engine whose API is edit-oriented rather than authoring-oriented. **ooxmlsdk** is the safe low-level fallback for "edit anything without losing it".

### Cited Findings

**docx-rs (bokuweb) — crate `docx-rs`**
- Latest 0.4.22 published 2026-07-21; crate created 2020-01-24; 41 versions, 6 since 2025-01; MIT; 4,267,682 total downloads, 840,971 in last 90 days — [crates.io](https://crates.io/crates/docx-rs)
- GitHub bokuweb/docx-rs: 560 stars, 85 open issues+PRs, last push 2026-12-06, 43 contributors, 15 commits in last 90 days — [GitHub](https://github.com/bokuweb/docx-rs)
- 78 reverse dependencies on crates.io, including `typlite` (Typst→DOCX in tinymist), `kalosm-language`, `shiva`, `transmutation`, `deepl` — [crates.io reverse deps](https://crates.io/crates/docx-rs/reverse_dependencies)
- Current deps: zip 9.0.5 (≥ the 9.0.x patch line for the 2026 zip advisories) and quick-xml 0.41 (patched for RUSTSEC-2026-0194/0195) — [docx-core/Cargo.toml](https://github.com/bokuweb/docx-rs/blob/main/docx-core/Cargo.toml)
- Read API `read_docx` parses into the same `Docx` model as the writer; model is JSON-serialisable; also ships as WASM/npm `docx-wasm` — [README](https://github.com/bokuweb/docx-rs)
- Tritium (legal editor) blog, 2025-10-06: docx_rs was "an excellent first place" but is "designed for construction, not consumption, of Word files"; unknown tags are "just ignored, and we fail our round-trip test"; "Surprising the user by dropping data on save would be fatal"; they wrote their own module — [tritium.legal/blog/word](https://tritium.legal/blog/word)
- generalbots issue #2042: editing an existing DOCX through docx-rs lost fidelity; workaround was to keep original bytes and patch only text inside the OOXML — [GitHub issue](https://github.com/generalbots/generalbots/issues/2042)
- Open bug #955 (2026-12): `read_docx` hangs at 100% CPU on a truncated `document.xml` (reported on 0.4.22) — a DoS concern for untrusted input — [issue #955](https://github.com/bokuweb/docx-rs/issues/955)
- Other long-open issues: numbering `level_restart` not working (#828), textbox support (#762, #688), empty document produces 4 OOXML validator errors (#724, open since 2024-06) — [issues](https://github.com/bokuweb/docx-rs/issues)
- No GitHub security advisories published for the repo; no RustSec advisory for the crate — [advisory-db](https://github.com/rustsec/advisory-db)

**rdocx (tensorbee) — crate `rdocx` (+ `rdocx-oxml`, `rdocx-layout`, `rdocx-html`, `rdocx-cli`, `oxml-*`)**
- Latest 0.18.0 published 2026-12-16; created 2026-02-22; 24 versions in 10 months; MIT OR Apache-2.0; 88,839 total, 77,384 recent downloads — [crates.io](https://crates.io/crates/rdocx)
- GitHub tensorbee/rdocx: 45 stars, 8 open issues, last push 2026-12-18, 6 contributors, ≥100 commits in last 90 days (page cap) — [GitHub](https://github.com/tensorbee/rdocx)
- Release cadence: v0.16.4 2026-10-28, v0.17.0 2026-11-09, v0.18.0 2026-12-16; 0.15.0 notes say "source-incompatible Rust model changes" (breaking minors are routine) — [releases](https://github.com/tensorbee/rdocx/releases)
- Only 3 reverse deps (`opendocswork-mcp`, `rdocx-cli`, `xdoc-model`) — [crates.io reverse deps](https://crates.io/crates/rdocx/reverse_dependencies)
- Project claims: create/open/edit/validate/save; styles, numbering, fields, forms, equations, drawings; "Retain unknown safe producer XML byte for byte when it is not modelled"; native layout with bundled metric-compatible fonts; PDF, PDF/A, PNG, JPEG, TIFF, SVG; HTML, Markdown, RTF, ODT, EPUB output; python-docx-like API (`Document::open`, `add_paragraph`, `add_run().bold()`, `add_table`, `StyleBuilder`, `replace_all`, `save_pdf`, `render_page_to_png_deterministic`); CLI `rdocx convert report.docx --to pdf` — [README](https://github.com/tensorbee/rdocx)
- Requires Rust 1.93+, edition 2024; packaged archive 6.1 MB compressed (bundled fonts) — [README](https://github.com/tensorbee/rdocx)
- Deps: zip 9.0.3 (workspace), quick-xml 0.41, ttf-parser, scraper, pulldown-cmark, regex; pure Rust, no C deps listed — [crates.io deps 0.18.0](https://crates.io/crates/rdocx/0.18.0/dependencies)
- No independent reviews found; search results were only the project's own pages and forks — [web search, 2026-12-18](https://github.com/tensorbee/rdocx)

**betteroffice-docx (openooxml/betteroffice)**
- Latest 0.7.1 published 2026-12-16; created 2026-07-19; 11 versions; Apache-2.0; 2,248 total downloads (Rust crate; most users consume npm/WASM) — [crates.io](https://crates.io/crates/betteroffice-docx)
- Repo: 428 stars, 143 open issues+PRs, 36 contributors, ≥100 commits in 90 days, last push 2026-12-18; contributions require a CLA — [GitHub](https://github.com/openooxml/betteroffice)
- Claims: "Native OOXML editing preserves untouched file parts losslessly when round-tripping"; agent edits as tracked changes; CRDT (Yrs) collaboration; Rust, Python, npm packages — [README](https://github.com/openooxml/betteroffice)
- Project benchmark vs LibreOffice against Microsoft Office renders, 1,776 DOCX: SSIM 0.8239 vs 0.7762, exact page counts 1537 vs 1353, avg render 248 ms vs 575 ms (project-run, not independent) — [README benchmarks](https://github.com/openooxml/betteroffice)
- Project eval (gpt-6-luna via codex, 96 basic / 33 complex edit tasks): DOCX basic 76/96 with BetterOffice MCP vs 43/96 with python-docx and generic tools; complex 19/33 vs 2/33 — [README evals](https://github.com/openooxml/betteroffice)
- OPC layer `ooxml-opc` describes "zip-bomb and path-traversal guards enforced by construction"; zip 9.0.5 — [crates/ooxml-opc/Cargo.toml](https://github.com/openooxml/betteroffice/blob/main/crates/ooxml-opc/Cargo.toml)
- HN submission got 5 points, no visible discussion — [HN](https://news.ycombinator.com/item?id=50565246)

**docx-rust (cstkingkey fork of PoiScript/docx) — crate `docx-rust`**
- Latest 0.1.11 published 2026-01-22; created 2022-07-08; 12 versions (3 yanked); MIT; 2,400,441 total, 141,007 recent downloads; 12 reverse deps (e.g. `markitdown`, `docx-parser`) — [crates.io](https://crates.io/crates/docx-rust)
- Repo: 35 stars, 11 open, last push 2026-08-27, 0 commits in last 90 days — [GitHub](https://github.com/cstkingkey/docx-rs)
- Supports inline images, headers/footers with PAGE/NUMPAGES fields, SVG with raster fallback — [README](https://github.com/cstkingkey/docx-rs)
- A users.rust-lang.org thread reports parsing failing on a file saved by OnlyOffice — [forum](https://users.rust-lang.org/t/how-do-i-modify-word-documents-using-rust-libraries/129587)

**Others (low maturity / niche)**
- `docx` (PoiScript) 1.1.2, last release 2020-04-27 — abandoned — [crates.io](https://crates.io/crates/docx)
- `rwml` 0.1.5 (2026-10-16), MIT, 2 stars, 2 contributors, claims read/write/edit/render Word — [crates.io](https://crates.io/crates/rwml)
- `linch-docx-rs` 0.1.0 (2026-03-19), 4 stars, 177 downloads, claims round-trip preservation of unknown elements — [crates.io](https://crates.io/crates/linch-docx-rs); [GitHub](https://github.com/laofahai/linch-docx-rs)
- `docxtplrs` 0.3.4 (2026-12-08), python-docx-template port, **LGPL-2.1-or-later** — [crates.io](https://crates.io/crates/docxtplrs)
- `docx-template` 0.2.7 (2025-07-02) and `docx-handlebars` 0.3.3 (2025-11-05, 12 of 17 versions yanked): template fill-in crates — [crates.io docx-template](https://crates.io/crates/docx-template); [crates.io docx-handlebars](https://crates.io/crates/docx-handlebars)
- `zavora-docx` 0.2.0 (2026-12-07), 0 stars — [crates.io](https://crates.io/crates/zavora-docx)
- `office_oxide` 0.1.17 (2026-11-11) lists DOCX write/edit, but its README and API are extraction-focused (plain text, Markdown, IR) — see section 2 — [README](https://github.com/yfedoseev/office_oxide)

### Inferences
- For our hard requirement (edit owner-provided files without corrupting them), docx-rs alone is not safe: its read path is a lossy parse into its own model. It is fine for generate-from-scratch.
- rdocx is the closest functional match to python-docx + LibreOffice-PDF in one crate, but the bus factor (6 contributors, one company), breaking minors every ~3–6 weeks, and zero independent reviews mean we should pin an exact version and wrap it behind our own spec layer.
- Recommended: first choice **rdocx** (authoring + edit + render, one dependency), backup **docx-rs** for generation plus **ooxmlsdk** for lossless edits of owner files. Watch betteroffice-docx; its Rust API is geared to anchored edit batches, which actually suits an agent edit path.
- Feature gap vs python-docx: python-docx itself is weak on round-trip of unknown content too, so rdocx/betteroffice would be an upgrade there; docx-rs lacks textboxes and has numbering bugs.

### Gaps
- Whether rdocx's byte-for-byte preservation holds on real third-party files is UNVERIFIED (no independent test found).
- Use of `unsafe` in rdocx/betteroffice/docx-rs: not verified per crate. GitHub code search for the token "unsafe " returned 13 files in tensorbee/rdocx, 30 in openooxml/betteroffice, 1 in bokuweb/docx-rs; whether these are actual `unsafe` blocks (vs. text/WASM bindings) is UNVERIFIED. None of the three facade `lib.rs` files was found to carry `#![forbid(unsafe_code)]` (grep returned nothing; may reflect file layout).
- Whether betteroffice-docx's Rust API can author a new document from scratch (vs. edit an opened one) is UNVERIFIED.

## 2. PPTX write, read and edit

### Takeaway
The owner's belief is partly right: there is now real PPTX activity in Rust, but no crate has python-pptx's track record. The most capable are **rpptx (tensorbee, same team as rdocx)**, **betteroffice-pptx** (edit/render, lossless), and **ppt-rs** (most downloaded generator, single maintainer, has an open "PowerPoint says corrupt" bug). `pptx` (hidemi-ito) has a clean python-pptx-style API but is a single 0.1.0 release with no activity since.

### Cited Findings

**ppt-rs (yingkitw)**
- Latest 0.2.39 published 2026-12-09; created 2025-11-07; 37 versions in 13 months; Apache-2.0; 116,430 total, 24,032 recent downloads; 1 reverse dep (`intern-core`) — [crates.io](https://crates.io/crates/ppt-rs)
- Repo: 55 stars, 10 open, **1 contributor**, 31 commits in 90 days, last push 2026-12-18 — [GitHub](https://github.com/yingkitw/ppt-rs)
- Claims: Markdown→PPTX and HTML→PPTX, editing imported decks (`PresentationEditor::set_shape_text`), templates (clone masters/layouts/theme from an existing deck, 7 layouts), editable charts with embedded xlsx, tables with style flags and pagination, SVG images, themes, `validate_package_bytes()` "zero-repair gate", PDF/PNG export without LibreOffice (via `pdfrs`), "1300+ automated tests" — [README](https://github.com/yingkitw/ppt-rs)
- Open issue #13 (2026-12-14): "Generated .pptx is rejected by PowerPoint as corrupt: docProps/core.xml contains an invalid date (e.g. month 13)"; #11 does not compile with `default-features = false` since 0.2.23; #10 SVG content-type missing (panics in debug); #5 images rendered as grey placeholders; #12 migrate to zip 9 still open — [issues](https://github.com/yingkitw/ppt-rs/issues)
- Uses `xml-rs` 1 and `zip = "9"` in Cargo.toml (the open #12 suggests some package paths still lag) — [Cargo.toml](https://github.com/yingkitw/ppt-rs/blob/main/Cargo.toml)
- v0.1.0 yanked; crates.io page claims other Rust PPTX crates are "incomplete, broken, or abandoned" (self-promotion) — [lib.rs](https://lib.rs/crates/ppt-rs)

**rpptx (tensorbee/rdocx repo)**
- Latest 0.16.0 published 2026-12-15; created 2026-07-29; 22 versions in ~5 months; MIT OR Apache-2.0; 2,776 total downloads — [crates.io](https://crates.io/crates/rpptx)
- Same repo/team as rdocx (45 stars, 6 contributors) — [GitHub](https://github.com/tensorbee/rdocx)
- Claims: open/create/validate/save PPTX, PPTM, POTX, PPSX; add/remove/move/duplicate slides; text, pictures, shapes, groups, tables (row/col insert with merged cells), charts, comments, SmartArt text, media; resolves master/layout/placeholder/theme inheritance "while preserving unmodelled package content"; PDF, PDF/A, notes, handouts; import HTML, ODP, PDF; read-only validator for stored packages — [rpptx README](https://github.com/tensorbee/rdocx/blob/main/crates/rpptx/README.md)

**betteroffice-pptx (+ `-parse`, `-edit`, `-render`, `-raster`)**
- 0.7.1 published 2026-12-16; Apache-2.0; `betteroffice-pptx` 2,334 downloads, but `betteroffice-pptx-parse` 142,459 total / 102,504 recent — [crates.io pptx](https://crates.io/crates/betteroffice-pptx); [crates.io pptx-parse](https://crates.io/crates/betteroffice-pptx-parse)
- API: `Presentation::open(&bytes)`, `snapshot()`, `move_shape`, `render_slide`, `render_png`, version-checked transactional edit batches (`validate_edits`/`apply_edits`, refusal leaves nothing changed); `save` keeps exact source bytes of untouched parts; "API can change between minor versions" — [crate README](https://github.com/openooxml/betteroffice/blob/main/crates/betteroffice-pptx/README.md)
- Project benchmark, 656 PPTX vs MS Office renders: SSIM 0.9202 vs LibreOffice 0.8958, avg render 233 ms vs 1701 ms; edit eval PPTX basic 92/96 vs 84/96 python-pptx/generic, complex 31/33 vs 21/33 — [README](https://github.com/openooxml/betteroffice)

**pptx (hidemi-ito/rust-pptx)**
- Single version 0.1.0 published 2026-02-25; MIT; 29,729 total / 21,600 recent downloads; 0 reverse deps; repo 6 stars, 1 contributor, no commits since creation day — [crates.io](https://crates.io/crates/pptx); [GitHub](https://github.com/hidemi-ito/rust-pptx)
- Claims: read and write, python-pptx-modelled API, 11 layouts with placeholder inheritance, 180+ preset shapes, charts (`CategoryChartData`, `XlChartType`), notes, sections, comments; 4 runtime deps; `#![forbid(unsafe_code)]` — [README](https://github.com/hidemi-ito/rust-pptx)
- Introduced in a users.rust-lang.org "Sharing" post — [forum](https://users.rust-lang.org/t/sharing-how-to-create-and-manage-powerpoint-pptx-presentations-in-rust/141686)

**office_oxide (yfedoseev)**
- 0.1.17 published 2026-11-11; created 2026-04-28; 18 versions; MIT OR Apache-2.0; **1,800,531 total / 1,159,009 recent downloads**; 26 reverse deps (e.g. `pdf_oxide`, `bobine`, `rhwp`) — [crates.io](https://crates.io/crates/office_oxide)
- Repo 185 stars, 31 open, 7 contributors, 16 commits in 90 days — [GitHub](https://github.com/yfedoseev/office_oxide)
- Format table says DOCX/XLSX/PPTX Read/Write/Edit = Yes, but the documented API and benchmarks are text/Markdown/IR extraction; project benchmark on 1,123 PPTX: 98.1% open rate vs python-pptx 90.0% — [README](https://github.com/yfedoseev/office_oxide)

**Others (immature or narrow)**
- `pptxboss-write`/`-core`/`-check` 2.4.0 (2026-11-23), 3 stars; includes an ECMA-376 verifier crate — [crates.io](https://crates.io/crates/pptxboss-write)
- `deckmint` 0.1.9 (2026-10-24), 1 star, 1 contributor — [crates.io](https://crates.io/crates/deckmint)
- `pptxcraft` 0.1.0 (2026-10-21), **AGPL-3.0-only**, create-only, no read/edit API — [crates.io](https://crates.io/crates/pptxcraft); [docs.rs](https://docs.rs/pptxcraft/latest/pptxcraft/)
- `pptx-rs2` 0.5.0 (2026-07-04), `powerpoint-ooxml` 1.0.0 (2026-07-22, single release), `msoffice_pptx` 0.2.1 (2019, deserializer only, abandoned) — [crates.io pptx-rs2](https://crates.io/crates/pptx-rs2); [crates.io powerpoint-ooxml](https://crates.io/crates/powerpoint-ooxml); [crates.io msoffice_pptx](https://crates.io/crates/msoffice_pptx)
- Extraction-only: `pptx-to-md` 2.0.0, `undoc` 0.31.1, `officemd_pptx` 0.1.8 — [crates.io pptx-to-md](https://crates.io/crates/pptx-to-md); [crates.io undoc](https://crates.io/crates/undoc)
- No Reddit discussion of any Rust PPTX crate found — [web search 2026-12-18](https://lib.rs/crates/ppt-rs)

### Inferences
- Recommended: first choice **rpptx** (same engine family as rdocx, so one dependency tree and one rendering stack for both formats; explicit preservation of unmodelled content, which matters for owner files). Backup **ppt-rs** for pure generation from a spec (largest feature surface for authoring, Markdown path) but only behind a PowerPoint-compat validation step, given open corruption bug #13 and a single maintainer. betteroffice-pptx is the best candidate for *editing* owner decks safely and rendering previews; it is not obviously an authoring API.
- The `pptx` crate's download count (21.6k recent) with zero dependents and no commits after day one suggests automated/mirror downloads; do not read it as adoption.
- Feature gap vs python-pptx: none of these has python-pptx's decade of real-file exposure. Charts and template/layout cloning exist in ppt-rs, rpptx and pptx on paper; verify with our own corpus.

### Gaps
- No independent quality/compat test of rpptx, ppt-rs or pptx found; their chart and layout claims are UNVERIFIED.
- `office_oxide` write/edit depth for PPTX is UNVERIFIED (README examples cover extraction and text replace only).

## 3. Generic OOXML / OPC crates

### Takeaway
**ooxmlsdk** is the only serious generic, schema-generated OOXML SDK (a port of Microsoft's .NET Open XML SDK model): lazy parts, preserves extension/wildcard content, reuses original compressed bytes for untouched parts. It is the right floor for lossless edits but is low-level (no "add a bullet slide" API). The other OPC crates are either embedded in a larger stack (betteroffice `ooxml-opc`, tensorbee `oxml-opc`) or immature.

### Cited Findings
- `ooxmlsdk` 0.16.0 published 2026-12-10; created 2024-09-12; 44 versions (25 since 2025-01); MIT OR Apache-2.0; 60,942 total / 34,042 recent downloads; 2 reverse deps (`jubarte`, `typptx`) — [crates.io](https://crates.io/crates/ooxmlsdk)
- Repo KaiserY/ooxmlsdk: 77 stars, 5 open, 4 contributors, 59 commits in 90 days, last push 2026-12-10 — [GitHub](https://github.com/KaiserY/ooxmlsdk)
- Design: typed parts modelled on .NET Open XML SDK; `WordprocessingDocument`, `SpreadsheetDocument`, `PresentationDocument`; "Schema-defined extension and wildcard content is preserved"; "Saving serializes loaded roots and reuses original compressed data for unloaded payloads"; features `parts`, `flat-opc`, `mce` (AlternateContent), `validators`; MSRV 1.88 (1.92 for `ooxmlsdk-pdf`) — [README](https://github.com/KaiserY/ooxmlsdk)
- Workspace contains `ooxmlsdk-pdf`, `ooxmlsdk-layout`, `ooxmlsdk-fonts`, `ooxmlsdk-formula`, `ooxmlsdk-visio`, but `ooxmlsdk-pdf` is not published on crates.io (API returned no crate) — [GitHub crates dir](https://github.com/KaiserY/ooxmlsdk/tree/main/crates); [crates.io API](https://crates.io/api/v1/crates/ooxmlsdk-pdf)
- Deps: quick-xml 0.41.0, zip 9.2.2 (pure-Rust zlib-rs backend) — [Cargo.toml](https://github.com/KaiserY/ooxmlsdk/blob/main/Cargo.toml)
- `ooxml` (zitsen) 0.2.8, last release 2023-11-07 — stale — [crates.io](https://crates.io/crates/ooxml)
- `ooxml-opc`/`ooxml-wml`/`ooxml-pml` (pterror) 0.1.0 (2026-03), RELAX-NG codegen, 1 contributor, no commits in 90 days — [crates.io](https://crates.io/crates/ooxml-opc)
- `opc-ooxml` 1.0.0 (Fab2bprog, single release 2026-07-22, 3 stars) — [crates.io](https://crates.io/crates/opc-ooxml)
- `ooxml-validator` 0.3.1 (2026-11-18) streaming validator for docx/xlsx/pptx — [crates.io](https://crates.io/crates/ooxml-validator)
- **Security of the building blocks (quick-xml + zip approach):** RustSec advisories against `zip`: RUSTSEC-2025-0168 (path traversal on extract, patched ≥2.3.0), RUSTSEC-2026-0367/0368/0369/0429/0545/0546/0547 (symlink escape, SUID bits, AES MAC not checked, legacy decoder preallocation; patched ≥9.0.0), RUSTSEC-2026-0548 (local-header vs central-directory name mismatch in `ZipStreamReader`, patched ≥9.0.5). Against `quick-xml`: RUSTSEC-2026-0194 (quadratic duplicate-attribute check) and RUSTSEC-2026-0195 (unbounded namespace allocation DoS), both patched ≥0.41.0 — [advisory-db/crates/zip](https://github.com/rustsec/advisory-db/tree/main/crates/zip); [advisory-db/crates/quick-xml](https://github.com/rustsec/advisory-db/tree/main/crates/quick-xml)
- xml-rs "unmaintained" advisory RUSTSEC-2022-0048 was withdrawn 2023-05-04 — [advisory-db](https://github.com/rustsec/advisory-db/blob/main/crates/xml-rs/RUSTSEC-2022-0048.md)
- `office` crate: RUSTSEC-2021-0034 unmaintained (use calamine); `calamine` had RUSTSEC-2026-0436 and RUSTSEC-2026-0628 (DoS on crafted xls/xlsb/ods, patched ≥0.39.0) — relevant if XLSX read is shared — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates/calamine)
- No RustSec advisory names docx-rs, docx-rust, rdocx, rpptx, ooxmlsdk, ppt-rs, office_oxide or betteroffice; no GitHub repository security advisories published for bokuweb/docx-rs, openooxml/betteroffice, yfedoseev/office_oxide, tensorbee/rdocx, KaiserY/ooxmlsdk, yingkitw/ppt-rs (API returned 0) — [advisory-db](https://github.com/rustsec/advisory-db)

### Inferences
- Current versions of docx-rs (zip 9.0.5), betteroffice (9.0.5), ooxmlsdk (9.2.2), office_oxide (9.1), rdocx (9.0.3 — below 9.0.5, but RUSTSEC-2026-0548 affects `ZipStreamReader` only) are all on the patched zip 9 line and quick-xml ≥0.41. Absence of advisories on the office crates themselves mostly reflects their youth, not audited safety; malformed-input DoS (as in docx-rs #955) is the realistic risk class, so the tool should run with time and memory limits inside the container regardless.
- A hand-rolled quick-xml + zip layer is viable but means re-implementing relationship/content-type bookkeeping that ooxmlsdk already does losslessly.

### Gaps
- `cargo-audit`/`cargo-deny` across each candidate's full transitive tree was not run (research-only constraint).

## 4. Office conversion and rendering (DOCX/PPTX/XLSX → PDF/images), ODF

### Takeaway
Pure-Rust rendering now exists in three stacks — **rdocx/rpptx** (PDF/PNG), **betteroffice** (PNG/display lists, PDF crate inside), and **libreoffice-pure** (clark-labs, a `soffice --convert-to`-compatible CLI) — each with only project-run fidelity numbers. None is proven equal to LibreOffice on arbitrary owner files. The LibreOfficeKit Rust bindings are small, single-maintainer, still require a LibreOffice install and inherit LO's crash-on-reinit behaviour. Typst is not a DOCX/PPTX renderer.

### Cited Findings
**Pure-Rust renderers**
- rdocx: `save_pdf`, PDF/A, PNG/JPEG/TIFF/SVG page images, deterministic fonts; project-measured 1,000-page layout at 31,019 pages/s (rdocx 0.14.0, M5 Max) — [README](https://github.com/tensorbee/rdocx)
- rpptx: PDF, PDF/A, notes, handouts — [rpptx README](https://github.com/tensorbee/rdocx/blob/main/crates/rpptx/README.md)
- betteroffice: SSIM vs MS Office renders DOCX 0.8239 (LibreOffice 0.7762), PPTX 0.9202 (LO 0.8958), XLSX 0.8023 (LO 0.6926); avg render DOCX 248 ms vs 575 ms, PPTX 233 ms vs 1701 ms (project-run CI, commit bc445066) — [README](https://github.com/openooxml/betteroffice)
- `libreoffice-pure` (clark-labs-inc/libreoffice-rs) 0.8.1 published 2026-12-05; created 2026-04-06; 40 versions; MIT; 8,690 downloads; repo 41 stars, 2 contributors — [crates.io](https://crates.io/crates/libreoffice-pure); [GitHub](https://github.com/clark-labs-inc/libreoffice-rs)
- It mirrors `soffice --headless --convert-to pdf`, claims DOCX/XLSX/PPTX/ODT/ODS/ODP → PDF/PNG/Markdown with no system deps; states it is "**not** a full replacement for LibreOffice"; project quality run on 13 public fixtures: 99.1% mean PDF text Jaccard on DOCX, page count exact on 9/10 — [README](https://github.com/clark-labs-inc/libreoffice-rs)
- ooxmlsdk has unpublished `ooxmlsdk-pdf`/`ooxmlsdk-layout` crates in-repo — [GitHub](https://github.com/KaiserY/ooxmlsdk/tree/main/crates)
- ppt-rs: PDF/PNG export via `pdfrs` feature, no LibreOffice — [README](https://github.com/yingkitw/ppt-rs)

**LibreOffice bindings (still need LO in the container)**
- `libreofficekit` (jacobtread) 0.5.0 published 2025-06-08; MIT; 20,301 downloads; 27 stars, 2 contributors, no commits since 2025-09-18; reimplements the LOK C++ header in Rust so no C++ toolchain is needed; tested against LO 6.4.7.2 and 24.8.4.2; warns LO segfaults if an instance is created after one was destroyed (keep one instance for program life); no macOS support — [crates.io](https://crates.io/crates/libreofficekit); [README](https://github.com/jacobtread/libreofficekit)
- `office-convert-server` 0.2.2 (2025-06-07) / `office-convert-client` 0.6.0 (2026-01-18): HTTP conversion server built on libreofficekit, 1 contributor — [crates.io](https://crates.io/crates/office-convert-client)
- `libreoffice-rs` (undeflife) 0.3.3, last release 2023-04-14 — stale — [crates.io](https://crates.io/crates/libreoffice-rs)
- `rs-libreoffice-bindings` 0.0.7, last release 2025-04-23 — [crates.io](https://crates.io/crates/rs-libreoffice-bindings)

**Typst**
- `typst`/`typst-pdf` 0.15.1 published 2026-07-17; Apache-2.0; 5.4M total downloads; repo 57,937 stars — [crates.io](https://crates.io/crates/typst); [GitHub](https://github.com/typst/typst)
- Typst does not read DOCX/PPTX; `typlite` 0.15.14 (tinymist, 2026-12-04) converts Typst → DOCX and depends on docx-rs — [crates.io typlite](https://crates.io/crates/typlite); [docx-rs reverse deps](https://crates.io/crates/docx-rs/reverse_dependencies)

**ODF**
- rdocx outputs ODT; rpptx imports ODP — [rdocx README](https://github.com/tensorbee/rdocx); [rpptx README](https://github.com/tensorbee/rdocx/blob/main/crates/rpptx/README.md)
- libreoffice-pure / `lo_*` crates write ODT/ODS/ODP/ODG — [crates.io lo_odf](https://crates.io/crates/lo_odf)
- `ferrodoc` 1.0.1 (pandoc-compatible AST; ODT read/write, DOCX read) 2026-09-02; `weavon-odt` 0.3.1; `odf-crypto` 0.1.2 — [crates.io ferrodoc](https://crates.io/crates/ferrodoc); [crates.io weavon-odt](https://crates.io/crates/weavon-odt)

### Inferences
- Recommended: first choice is the renderer that comes with the chosen authoring stack — **rdocx/rpptx native PDF/PNG** — used for previews and default PDF output; backup is **headless LibreOffice kept in the container** (driven by `soffice` subprocess or `libreofficekit`) for fidelity-critical conversions until our own corpus comparison shows the Rust renderer is good enough. betteroffice's renderer is the strongest published evidence of fidelity and a credible alternative for preview images.
- libreofficekit in-process is a poor fit for a locked-down multi-tenant tool: it's a C++ suite in the process, crashes on reinit, and is barely maintained; a subprocess `soffice` with timeouts is simpler to sandbox.
- Typst is a good *PDF authoring* backend from a declarative spec (separate from Office), not a conversion replacement.

### Gaps
- No independent fidelity comparison of rdocx, betteroffice or libreoffice-pure versus LibreOffice was found; all numbers are project-run.
- Font licensing of bundled metric-compatible fonts in rdocx/betteroffice not checked (UNVERIFIED; relevant for redistribution in the container image).
- Whether libreoffice-pure's DOCX→PDF handles headers/footers, numbering and floating images is UNVERIFIED beyond its 13-fixture claim.
