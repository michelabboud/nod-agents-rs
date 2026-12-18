# Rust crates for spreadsheets and tabular data (replacing openpyxl, pandas, csv) — survey as of 2026-12-18

Method note: version numbers, dates, download counts and licenses below come from the crates.io JSON API (`https://crates.io/api/v1/crates/<name>`) queried on 2026-12-18; GitHub figures (stars, open issues+PRs, contributors, commits) from the GitHub REST API the same day; advisories from the `rustsec/advisory-db` repository (`crates/<name>/` folders) the same day. crates.io "recent downloads" = last 90 days. GitHub `open_issues_count` includes open PRs. "Commits last 6 mo" is capped at 100 by the query (100 means "at least 100"). Nothing was installed or run.

Shared source links used throughout:
- crates.io API: [crates.io](https://crates.io/)
- RustSec database: [rustsec/advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)

---

## 1. XLSX writing — rust_xlsxwriter and alternatives

### Takeaway
`rust_xlsxwriter` is the clear first choice: very active (42 releases in 24 months, 0.106.0 on 2026-12-13), feature-complete for new files (formatting, formulas incl. Excel 365 dynamic functions, charts, tables, conditional formatting, data validation, sparklines, images, autofilter, pivot tables), one runtime dependency (`zip`), no RustSec advisories. Its one real weakness is bus factor (one author wrote ~1,085 of the commits). There is no comparable second writer; the realistic backup is `umya-spreadsheet` (writes too) or IronCalc's xlsx exporter.

### Cited Findings
**rust_xlsxwriter**
- Latest 0.106.0 released 2026-12-13; previous 0.105.0 (2026-11-29), 0.104.0 (2026-11-22), 0.103.0 (2026-11-18), 0.102.0 (2026-10-29), 0.101.0 (2026-10-20), 0.100.0 (2026-10-17); 42 non-yanked releases since 2024-12-18; first published 2022-06-17; license `MIT OR Apache-2.0` — [crates.io](https://crates.io/crates/rust_xlsxwriter)
- Downloads: 9,089,646 total; 4,617,485 in the last 90 days — [crates.io](https://crates.io/crates/rust_xlsxwriter)
- GitHub: 608 stars, 3 open issues+PRs, last push 2026-12-17, ≥100 commits in the last 6 months; 19 contributors, top is jmcnamara with 1,085 commits, next has 6 — effectively a one-person project (jmcnamara is also the #2 contributor to calamine with 118 commits; authorship of Python XlsxWriter/libxlsxwriter by the same person is UNVERIFIED in this session) — [GitHub](https://github.com/jmcnamara/rust_xlsxwriter)
- Features listed: all basic data types, full cell formatting, rich multi-format strings, hyperlinks, merged ranges, notes, textboxes, checkboxes, themes, defined names, outline grouping, page setup, formulas "including new Excel 365 dynamic functions", charts, sparklines, conditional formatting, data validation, autofilters, worksheet tables, pivot tables, PNG/JPEG/GIF/BMP images, macros, custom UI; optional features `constant_memory`, `polars`, `serde`, `wasm` — [GitHub README](https://github.com/jmcnamara/rust_xlsxwriter)
- Explicitly write-only: "cannot be used to modify an existing file" — [GitHub README](https://github.com/jmcnamara/rust_xlsxwriter)
- Default build depends only on `zip`; 0.106.0 requires `zip ^9.0` (all optional deps: chrono, jiff, polars ^0.55, rust_decimal, serde, ssfmt, tempfile, wasm-bindgen, zmij, ryu) — [crates.io dependencies API](https://crates.io/crates/rust_xlsxwriter/0.106.0/dependencies)
- Author claims 1.6x faster than libxlsxwriter (C) and 6.5x faster than Python XlsxWriter; "In most cases the output matches the output from Excel exactly" (author's claims) — [GitHub README](https://github.com/jmcnamara/rust_xlsxwriter)
- No RustSec advisory folder exists for `rust_xlsxwriter`; no GitHub security advisories published on the repo — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates), [GitHub security](https://github.com/jmcnamara/rust_xlsxwriter/security)
- Its `zip ^9.0` requirement means it is above the patched line for all 2026 `zip` advisories (most need ≥ 9.0.0; RUSTSEC-2026-0548 needs ≥ 9.0.5, and concerns `ZipStreamReader` extraction, which a writer does not use) — [RUSTSEC-2026-0548](https://rustsec.org/advisories/RUSTSEC-2026-0548.html)
- GitHub code search found 1 file containing the token "unsafe" (could be a comment; not inspected) — [GitHub code search](https://github.com/jmcnamara/rust_xlsxwriter)
- Ecosystem users: `wasm-xlsxwriter` (WebAssembly wrapper) and `pyaccelsx` (Python bindings) build on it — [wasm-xlsxwriter](https://github.com/estie-inc/wasm-xlsxwriter), [pyaccelsx](https://pypi.org/project/pyaccelsx/0.2.3.dev0)

**xlsxwriter (informationsea/xlsxwriter-rs) — not recommended**
- Latest 0.6.1 on 2024-06-22, no release since; Apache-2.0; 1,192,023 total downloads, 51,337 in 90 days; last push 2024-08-18 — [crates.io](https://crates.io/crates/xlsxwriter), [GitHub](https://github.com/informationsea/xlsxwriter-rs)
- It is a binding to the C library libxlsxwriter (C dependency) — UNVERIFIED from a primary page in this session (from repo name/description; I did not fetch its README).

**simple_excel_writer — not recommended**
- Latest 0.2.0 on 2022-03-11; Apache-2.0; 243,661 total downloads — [crates.io](https://crates.io/crates/simple_excel_writer)

**excelize-rs — not recommended**
- Created 2026-07-16, nine versions in two days, last 0.1.9 on 2026-07-17; 234 total downloads; BSD-3-Clause — [crates.io](https://crates.io/crates/excelize-rs)

### Inferences
- For a JSON-driven writer, rust_xlsxwriter's API maps naturally onto a declarative spec (every feature is a builder object: `Format`, `Chart`, `Table`, `ConditionalFormat*`, `DataValidation`, `Image`). Coverage is a superset of what openpyxl writes for new files; gaps vs openpyxl are reading and editing existing files (by design).
- Bus-factor risk is real but partly mitigated by a very low open-issue count (3) and a steady release cadence.
- Excel compatibility is the design target; LibreOffice and Google Sheets compatibility is not documented by the project — treat as "likely good, verify in our own tests".

### Gaps
- No independent statement found on LibreOffice / Google Sheets rendering of rust_xlsxwriter charts or conditional formats; needs our own golden-file tests.
- No r/rust or Hacker News user-experience threads surfaced in search; user sentiment is inferred from adoption numbers only.
- Whether "pivot tables" in the README means full pivot caches or a subset was not verified.

---

## 2. XLSX/XLS/ODS reading — calamine and alternatives

### Takeaway
`calamine` is the only serious pure-Rust reader for xlsx/xlsm/xlsb/xls/ods (24.1M downloads, 0.40.0 on 2026-12-07, MIT). It has a live crafted-file DoS history: two RustSec advisories in Oct–Nov 2026 for panics and unbounded allocations in the xls/xlsb/ods/CFB parsers, and an open follow-up issue saying panic/abort sites remain. In our sandbox it must run in a separate process with memory/time limits, and we should accept xlsx/ods first and treat xls/xlsb as higher-risk. Backups: `umya-spreadsheet` (xlsx only) or IronCalc/formualizer's own xlsx readers.

### Cited Findings
**calamine**
- Latest 0.40.0 released 2026-12-07; 0.39.0 (2026-11-29), 0.38.0 (2026-11-02), 0.37.0 (2026-10-18), 0.36.1 (2026-07-27), 0.36.0 (2026-07-06), 0.35.0 (2026-05-10), 0.34.0 (2026-03-07); 16 releases since 2024-12-18; first published 2016-11-09; license MIT — [crates.io](https://crates.io/crates/calamine)
- Downloads: 24,152,154 total; 11,095,044 in 90 days — [crates.io](https://crates.io/crates/calamine)
- GitHub: 2,495 stars, 51 open issues+PRs, last push 2026-12-07, ≥100 commits in 6 months, ≥100 contributors; top contributors tafia 520, jmcnamara 118, jqnatividad 74 — multi-maintainer in practice — [GitHub](https://github.com/tafia/calamine)
- Formats: xls, xlsx, xlsm, xlsb, xla, xlam, ods. Reads values (lazy loading, streaming cell reader for xlsx/xlsb), formulas as text, defined names as strings, VBA modules, XLSX cell styles via `worksheet_style()`, pictures behind `picture` feature; serde row deserialization. Cannot write; formatting only for XLSX; does not compute formulas — [GitHub README](https://github.com/tafia/calamine)
- Author benchmark: 186 MB xlsx (~1M rows × 41 cols) in ~25.3 s, 9.43x faster than openpyxl (author's benchmark) — [GitHub README](https://github.com/tafia/calamine)
- 0.40.0 dependencies: quick-xml ^0.42, zip ^9.1, cfb ^0.17, encoding_rs, codepage, byteorder, atoi_simd, fast-float2, serde — [crates.io dependencies API](https://crates.io/crates/calamine/0.40.0/dependencies)
- RustSec advisories (3 total):
  - RUSTSEC-2021-0015 (CVE-2021-26951): `Sectors::get` uninitialized memory via `Vec::set_len`, memory corruption; patched ≥ 0.17.0 — [RustSec](https://rustsec.org/advisories/RUSTSEC-2021-0015.html)
  - RUSTSEC-2026-0436 (2026-10-28): panic and unbounded allocation (OOM) in the CFB/OLE2 parser on malformed `.xls`/`.xlsb` or VBA in `.xlsx`; DoS only; patched ≥ 0.38.0 — [RustSec](https://rustsec.org/advisories/RUSTSEC-2026-0436.html)
  - RUSTSEC-2026-0628 (2026-11-24): crafted `.xls`/`.xlsb`/`.ods` cause panics and unbounded allocations; parsers read offsets/lengths/counts "with no bounds validation"; "The only fuzz target opens input as `.xlsx`, so the `.xls` (BIFF), `.xlsb`, and `.ods` readers are not exercised by fuzzing"; patched ≥ 0.39.0 — [RustSec](https://rustsec.org/advisories/RUSTSEC-2026-0628.html)
- Open issues on 2026-12-18 include "Remaining panic and abort sites in the .xls, .xlsb and .ods readers on 0.39.0 (follow-up to #818)", "Memory while reading styles can grow far beyond the size of the file", "xlsb: panic `no entry found for key` when workbook.bin.rels uses XML namespace prefixes", and "0.39 refuses XLSX files that Excel opens: 'last modified time mismatch' after zip.rs change" — [calamine issues](https://github.com/tafia/calamine/issues)
- GitHub code search found 0 files containing "unsafe" — [GitHub](https://github.com/tafia/calamine) (code search, approximate)
- Real-world use: Nextstrain's augur adopted calamine (via Python bindings) to read xls and xlsx with one library, keeping xlrd+openpyxl as fallback — [nextstrain/augur PR #1550](https://github.com/nextstrain/augur/pull/1550)

**Transitive parser advisories relevant to all readers**
- quick-xml RUSTSEC-2026-0194 (quadratic time on duplicate-attribute check) and RUSTSEC-2026-0195 (unbounded namespace allocation in `NsReader`), both 2026-06-29, patched ≥ 0.41.0 — [RUSTSEC-2026-0194](https://rustsec.org/advisories/RUSTSEC-2026-0194.html), [RUSTSEC-2026-0195](https://rustsec.org/advisories/RUSTSEC-2026-0195.html)
- zip: RUSTSEC-2025-0168 (symlink path traversal on extract, patched ≥ 2.3.0) and eight 2026 advisories (SUID bits, symlink escapes, AES HMAC skip, legacy-decoder preallocation DoS, local-header vs central-directory name differential) patched ≥ 9.0.0 / 9.0.5 — mostly in the `extract()` paths that spreadsheet libraries do not call, except the legacy-decoder allocation (feature `legacy-zip`) — [RUSTSEC-2026-0547](https://rustsec.org/advisories/RUSTSEC-2026-0547.html), [RUSTSEC-2026-0548](https://rustsec.org/advisories/RUSTSEC-2026-0548.html), [RUSTSEC-2026-0367](https://rustsec.org/advisories/RUSTSEC-2026-0367.html)
- calamine 0.40.0 (quick-xml ^0.42, zip ^9.1) is above every patched line — [crates.io dependencies API](https://crates.io/crates/calamine/0.40.0/dependencies)

**spreadsheet-ods (ODS read/write)**
- Latest 1.0.4 on 2026-03-20; 9 releases since 2024-12; MIT/Apache-2.0; 130,130 downloads; 38 stars; 0 commits in last 6 months; one main author (thscharler, 642 commits) — [crates.io](https://crates.io/crates/spreadsheet-ods), [GitHub](https://github.com/thscharler/spreadsheet-ods)
- Depends on quick-xml ^0.38 (below the 0.41 patched line for the 2026 quick-xml DoS advisories) and zip ^6.0 — [crates.io dependencies API](https://crates.io/crates/spreadsheet-ods/1.0.4/dependencies)

### Inferences
- calamine is the right first choice but must be treated as an untrusted-input parser: run it in a child process with rlimits (memory, CPU time), catch panics, cap decompressed size. The October–November advisories show active security attention (good), and the stated fuzzing gap on xls/xlsb/ods (bad).
- `.xlsx` path is the best-tested; `.xls` legacy support is the riskiest and could be routed to LibreOffice conversion instead.
- calamine gives formulas as text but no computed result beyond the cached value — evaluation needs section 4's engines.

### Gaps
- No public fuzzing coverage numbers or OSS-Fuzz enrollment found for calamine.
- Whether 0.40.0 fixed the "last modified time mismatch" regression was not verified.
- No dedicated zip-bomb (decompression ratio) limit in calamine was found documented; UNVERIFIED either way.

---

## 3. Editing an existing XLSX in place — umya-spreadsheet, edit-xlsx, others

### Takeaway
There is no Rust library that round-trips arbitrary owner workbooks losslessly. `umya-spreadsheet` (3.1.1 stable, 4.0.0-beta.1) is the only maintained full read-modify-write library, but it rebuilds the whole file from its own model and documented issues show it drops charts (oneCellAnchor), pivot tables, chart sheets, sparklines, icon sets, and can silently read empty sheets for namespace-prefixed XML. `edit-xlsx` is dormant (last release 2024-11) with vulnerable old dependencies. For "change owner workbooks without losing content" the safe design is a byte-passthrough patcher (edit only the touched XML parts in the zip, copy all other entries byte-for-byte) — the pattern another project adopted on top of umya — or keep LibreOffice/openpyxl as the editor.

### Cited Findings
**umya-spreadsheet**
- Latest stable 3.1.1 on 2026-10-12; 4.0.0-beta.1 on 2026-10-26; 3.1.0 (2026-08-17), 3.0.1 (2026-07-13), 3.0.0 (2026-06-03), 2.3.3 (2025-09-08); 11 releases since 2024-12; MIT — [crates.io](https://crates.io/crates/umya-spreadsheet)
- Downloads: 1,854,572 total; 701,700 in 90 days — [crates.io](https://crates.io/crates/umya-spreadsheet)
- GitHub: 497 stars, 85 open issues+PRs, last push 2026-12-16, ≥100 commits in 6 months; top contributors MathNya 191, c-git 92, mxsrm 77, agentjill 64 (several active contributors) — [GitHub](https://github.com/MathNya/umya-spreadsheet)
- Features: read/write xlsx and xlsm, write CSV, password writing, read/create/copy sheets, cell values and styles, rows/columns, charts and images read/edit, drawings and OLE "still might be inconvenient", `lazy_read`; 4.0 beta changes zip error types — [GitHub README](https://github.com/MathNya/umya-spreadsheet)
- 3.1.1 dependencies: quick-xml ^0.41, zip ^8.6, plus crypto crates (aes, cbc, hmac, sha2, md-5), fancy-regex, html5gum, imagesize, rand; 4.0.0-beta.1 moves to zip ^9.0.5 — [crates.io dependencies API](https://crates.io/crates/umya-spreadsheet/3.1.1/dependencies)
- No RustSec advisory folder exists for umya-spreadsheet — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)
- Round-trip losses reported in its tracker:
  - #364: existing chart (added in LibreOffice Calc) removed when the workbook is saved with umya 3.1 — [issue #364](https://github.com/MathNya/umya-spreadsheet/issues/364)
  - #429: chart in a `oneCellAnchor` (as openpyxl's `add_chart` produces) removed on read+write; `twoCellAnchor` charts survive — [issue #429](https://github.com/MathNya/umya-spreadsheet/issues/429)
  - #352: pivot tables read but not written back; stale calcChain.xml; workbook namespace declarations stripped (v3.0) — [issue #352](https://github.com/MathNya/umya-spreadsheet/issues/352)
  - #366: `reader::xlsx::read()` returns Ok but loses cell values when workbook rels use an explicit namespace prefix (3.1.0) — [issue #366](https://github.com/MathNya/umya-spreadsheet/issues/366)
  - #370: prefixed worksheet elements silently lose cells and header/footer content (3.1.1 master) — [issue #370](https://github.com/MathNya/umya-spreadsheet/issues/370)
- Downstream reports: editing one cell and saving via umya deleted chart sheets, sparklines, row groups and icon sets from the whole workbook; dependent formulas keep stale cached values and `fullCalcOnLoad` is dropped; `writer::xlsx::write` writes in place so a mid-write failure leaves a broken file — [croft #1130](https://github.com/vitali87/croft/issues/1130), [croft #1125](https://github.com/vitali87/croft/issues/1125)
- Workaround in another project: keep the original bytes and pass unmodelled parts through untouched because "The umya-spreadsheet round-trip cannot preserve every part Excel writes (notably pivot tables)" — [generalbots #3192](https://github.com/generalbots/generalbots/issues/3192), [generalbots #2043](https://github.com/generalbots/generalbots/issues/2043)

**edit-xlsx**
- Latest 0.4.6 on 2024-11-02; no release in 2025–2026; MIT on crates.io (GitHub license field null); 25,443 total downloads, 390 in 90 days; 33 stars; 0 commits in 6 months (last push 2026-04-17) — [crates.io](https://crates.io/crates/edit-xlsx), [GitHub](https://github.com/MortalreminderPT/edit-xlsx)
- Features: formula and cell text editing, background colors, images, fonts/alignment, merging, worksheet management, panes; README does not describe how unmodelled content is preserved — [GitHub README](https://github.com/MortalreminderPT/edit-xlsx)
- Depends on quick-xml ^0.31 and zip ^0.6.6 — both below the patched lines of the 2026 quick-xml DoS advisories (≥ 0.41) and the 2025 zip advisory (≥ 2.3.0 for extract) — [crates.io dependencies API](https://crates.io/crates/edit-xlsx/0.4.6/dependencies), [RUSTSEC-2026-0195](https://rustsec.org/advisories/RUSTSEC-2026-0195.html)

### Inferences
- First choice for an editing feature: our own thin "surgical patcher" over `zip` + `quick-xml` (rewrite only `sheetN.xml`/`sharedStrings.xml`/`styles.xml` parts touched, copy everything else byte-for-byte, set `fullCalcOnLoad="1"`, write to a temp file then rename). umya can be used to parse/understand, but not as the writer of record for owner files.
- Backup: umya-spreadsheet for workbooks that only contain features it models (detect unsupported parts such as `xl/pivotTables/`, `xl/chartsheets/`, `xl/slicers/`, `vbaProject.bin`, worksheet `<extLst>` and refuse/fall back to Python or LibreOffice), as croft #1130 proposes.
- edit-xlsx should not be used (dormant, outdated vulnerable deps).

### Gaps
- No primary source compared umya's fidelity against openpyxl's (openpyxl also drops charts/images it does not load); a like-for-like test corpus is needed.
- Whether umya 4.0 fixes #364/#366/#370/#429 was not verified.
- "Unsafe" use: code search showed 2 files containing the token in umya; not inspected (UNVERIFIED whether real `unsafe` blocks).

---

## 4. Formula calculation engines — IronCalc, formualizer, others

### Takeaway
Two credible pure-Rust engines exist. IronCalc (0.9.1, 2026-10-21; NLnet/EU-funded; 4.3k stars; claims "almost 500 functions", dynamic arrays, LAMBDA/LET since v0.8) is the more established project with a team, but its own README still calls itself early-stage and its xlsx import/export is its own model (fidelity limits undocumented). formualizer (0.18.0, 2026-12-17; 400+ functions, dynamic arrays, Arrow-based) is very young (first release 2026-01-30, 8.7k downloads) and essentially one author. Recommendation: IronCalc first (recalculate then copy computed values into the output, rather than using IronCalc as the file writer), formualizer as backup; keep LibreOffice headless as the reference fallback.

### Cited Findings
**IronCalc**
- `ironcalc` latest 0.9.1 on 2026-10-21; 0.9.0 (2026-10-15), 0.8.3 (2026-07-31), 0.8.0–0.8.2 (2026-07-29), 0.7.1 (2026-01-25), 0.7.0 (2026-01-21); 11 releases since 2024-12; `MIT OR Apache-2.0`; 241,090 total / 196,950 90-day downloads; `ironcalc_base` 450,739 total / 364,860 90-day — [crates.io ironcalc](https://crates.io/crates/ironcalc), [crates.io ironcalc_base](https://crates.io/crates/ironcalc_base)
- GitHub: 4,329 stars, 356 open issues+PRs, last push 2026-12-18, ≥100 commits in 6 months; top contributors nhatcher 1,154, dg-ac 738, elsaminsut 199 — a small team, not one person — [GitHub](https://github.com/ironcalc/IronCalc)
- README: "a new, modern spreadsheet engine"; repo holds engine plus xlsx reader/writer; Rust API `Model::new_empty`, `set_user_input`, `evaluate()`, `save_to_xlsx`; bindings for Python, JS/wasm, Node; README says it is at an early stage — [GitHub README](https://github.com/ironcalc/IronCalc)
- Official site: "already supports almost 500 functions, import/export to .xlsx…" and is working toward 1.0; founder's page gives "300+" (likely older) — [ironcalc.com](https://www.ironcalc.com/); conflicting: [dg-ac.com](https://www.dg-ac.com/ironcalc.html)
- Blog: v0.8 (2026-08-01) "biggest release yet": dynamic arrays with spill, LAMBDA and LET, conditional formatting, named styles, theming, "over a hundred new functions"; v0.9 (2026-10-15): dark mode, links, merged cells, fixes; support from NLnet and Horizon Europe credited — [blog.ironcalc.com](https://blog.ironcalc.com/)
- `ironcalc` 0.9.1 depends on quick-xml ^0.42 and zip ^9.0.5 (above patched lines); `ironcalc_base` pulls csv, regex, chrono-tz, statrs, and also `js-sys`/`wasm-bindgen` as non-optional deps — [crates.io dependencies API](https://crates.io/crates/ironcalc/0.9.1/dependencies), [ironcalc_base deps](https://crates.io/crates/ironcalc_base/0.9.1/dependencies)
- No RustSec advisories; code search found 0 files containing "unsafe" — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)

**formualizer**
- Latest 0.18.0 on 2026-12-17; 43 releases since first publish on 2026-01-30 (roughly weekly: 0.17.1 2026-12-10, 0.17.0 2026-12-04, 0.16.0 2026-11-29, 0.15.0 2026-11-21); `MIT OR Apache-2.0`; 8,721 total / 6,190 90-day downloads — [crates.io](https://crates.io/crates/formualizer)
- GitHub: 224 stars, 33 open issues+PRs, last push 2026-12-17; PSU3D0 has 2,381 commits vs next contributor 56 — one-person project — [GitHub](https://github.com/PSU3D0/formualizer)
- Claims: "The fastest embeddable spreadsheet engine", Arrow-based, 400+ functions with edge cases checked against Excel, dynamic arrays (FILTER, UNIQUE, SORT, SORTBY, SEQUENCE, LET, LAMBDA) with spill; XLSX I/O via native reader (default since 0.13) and umya writer; CSV, JSON; bindings for Rust, Python (incl. Pyodide), JS/WASM; compares itself to HyperFormula (AGPL/commercial) — [GitHub README](https://github.com/PSU3D0/formualizer)

### Inferences
- Neither engine replaces LibreOffice as a reference calculator yet; use one for fast in-process recalculation of agent-built workbooks (where we control the formulas and can test them) and keep LibreOffice for owner workbooks with exotic functions.
- formualizer writes xlsx via umya, so it inherits umya's round-trip limits (section 3).
- IronCalc's 0.x API churn (11 releases in 24 months, minor bumps breaking) means pinning exact versions.

### Gaps
- Exact IronCalc function list and unsupported functions not retrieved; "almost 500" vs "300+" conflict unresolved.
- No independent accuracy benchmark comparing IronCalc or formualizer against Excel/LibreOffice found.
- Other engines (e.g., `xlformula_engine`, `excel_lib`) not surveyed for lack of evidence of maintenance — UNVERIFIED.

---

## 5. CSV reading/writing — csv crate and alternatives

### Takeaway
`csv` (BurntSushi) is the obvious first choice: 326M downloads, 1.4.0 on 2025-10-17, `Unlicense/MIT`, no advisories, serde integration. It is mature and slow-moving by design (1 commit in last 6 months), which is fine for a format this stable. `arrow-csv` (Apache, 60.2.0 2026-11-21) is the backup when data flows into Arrow/Polars/DataFusion; `csv-async` only if async I/O is needed.

### Cited Findings
- `csv` latest 1.4.0 on 2025-10-17; previous 1.3.1 (2024-11-09), 1.3.0 (2023-10-03); `Unlicense/MIT`; 326,338,344 total / 78,449,974 90-day downloads — [crates.io](https://crates.io/crates/csv)
- GitHub: 1,972 stars, 116 open issues+PRs, last push 2026-08-04, 1 commit in the last 6 months; BurntSushi 400 commits, next 5 — single maintainer, mature — [GitHub](https://github.com/BurntSushi/rust-csv)
- Dependencies of 1.4.0: csv-core, itoa, ryu, serde_core only — [crates.io dependencies API](https://crates.io/crates/csv/1.4.0/dependencies)
- No RustSec advisory folder for `csv` — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)
- `arrow-csv` latest 60.2.0 on 2026-11-21 with parallel maintenance lines (57.3.3, 58.4.2, 59.3.3 on 2026-11-17); Apache-2.0; 90,145,129 total downloads; Apache Arrow project (3,695 stars, ≥100 contributors) — [crates.io](https://crates.io/crates/arrow-csv), [GitHub](https://github.com/apache/arrow-rs)
- `csv-async` latest 1.3.1 on 2025-05-15; MIT; 8,344,026 total downloads — [crates.io](https://crates.io/crates/csv-async)
- `qsv` (CLI toolkit built on csv) 16.1.0 on 2026-02-15, MIT OR Unlicense — a binary, not a library dependency — [crates.io](https://crates.io/crates/qsv)

### Inferences
- `csv` covers everything Python's csv module does (dialects via delimiter/quote/escape/terminator settings, flexible rows, serde records). Encoding detection (non-UTF-8 input) is outside it — pair with `encoding_rs`.

### Gaps
- BurntSushi's stated maintenance posture for rust-csv in 2026 not found; the 116 open items suggest slow triage.

---

## 6. Data frames / analysis — polars, datafusion, others

### Takeaway
`polars` is the closest pandas replacement (40.8k stars, very large team) but its Rust crate is a second-class citizen to Python: last Rust release 0.55.2 on 2026-08-06 (4+ months ago), recurring MSRV/nightly build issues, and a rougher, less documented Rust API. It is heavy (200+ dependencies; r-polars reports 5–15 min release builds). `datafusion` (56.0.0, 2026-11-24, Apache) is the backup: SQL + DataFrame API, designed for embedding, but also large (one user measured binary growth 68M→92M and compile +80% over six months; an open upstream epic targets binary size). For an agent tool, a DataFrame engine is likely overkill for most artifacts; a lighter path (csv + calamine + our own grouping/aggregation, or SQL via DataFusion) should be weighed. Python/pandas stays the fallback.

### Cited Findings
**polars**
- Rust crate latest 0.55.2 on 2026-08-06; 0.55.0/0.55.1 (2026-08-04), 0.54.2–0.54.4 (2026-06-03/04), 0.53.0 (2026-02-08), 0.52.0 (2025-11-03); 17 releases since 2024-12; MIT; 19,088,768 total / 4,335,359 90-day downloads — [crates.io](https://crates.io/crates/polars)
- GitHub: 40,812 stars, 3,002 open issues+PRs, last push 2026-12-18; ≥100 contributors (ritchie46 6,485, orlp 1,097, alexander-beedie 1,087, nameexhaustion 945) — [GitHub](https://github.com/pola-rs/polars)
- Most functionality is feature-gated "to reduce the compile times"; features include lazy, sql, streaming, temporal, timezones, performant, nightly — [polars Rust docs](https://docs.pola.rs/docs/rust/dev/polars/)
- r-polars builds with `codegen-units = 1`, `lto = "fat"`; reported compile time 5–15 minutes and 200+ dependencies — [DeepWiki r-polars build](https://deepwiki.com/pola-rs/r-polars/2.4-type-system) (secondary source)
- lib.rs lists polars' dependency source at ~23–58 MB, ~1M SLoC (source size, not binary) — [lib.rs](https://lib.rs/crates/polars)
- Build/MSRV complaints: crate declares no MSRV but needs ≥ 1.88 (#24792, labelled P-low); README said ≥ 1.80 but polars-stream needs 1.88 (#24294); 0.45.1 did not compile on stable (#20823) — [#24792](https://github.com/pola-rs/polars/issues/24792), [#24294](https://github.com/pola-rs/polars/issues/24294), [#20823](https://github.com/pola-rs/polars/issues/20823)
- User opinion (HN, April 2023 — old): "the Rust API is still rough… Polars has Python API. It's much nicer than the Rust API. Plus the documentation is more complete." — [Hacker News](https://news.ycombinator.com/item?id=35427588)
- No RustSec advisory folders for polars, polars-io, polars-core — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)
- rust_xlsxwriter has an optional `polars ^0.55` feature — [crates.io dependencies API](https://crates.io/crates/rust_xlsxwriter/0.106.0/dependencies)

**datafusion**
- Latest 56.0.0 on 2026-11-24; 55.3.0 and 54.2.0 (2026-11-17), 55.0.0 (2026-08-18), 54.0.0 (2026-06-08); 31 releases since 2024-12 (major roughly every 2–3 months); Apache-2.0; 37,446,710 total / 10,465,273 90-day downloads — [crates.io](https://crates.io/crates/datafusion)
- GitHub: 9,814 stars, 2,550 open issues+PRs, Apache Software Foundation project, ≥100 contributors — [GitHub](https://github.com/apache/datafusion)
- FAQ: DataFusion "is designed to be embedded"; Polars has fewer extension points — [DataFusion FAQ](https://datafusion.apache.org/user-guide/faq.html)
- Size/compile: a Greptime engineer reported over ~6 months compile time +~80% and binary 68M → 92M (Nov 2025) — [Greptime blog](https://greptime.com/blogs/2025-11-25-datafusion); open epic "Reduce binary size" notes WASM 10MB+ and compile-time concerns — [datafusion #24727](https://github.com/apache/datafusion/issues/24727)
- `arrow` crate has three old advisories (RUSTSEC-2021-0116/0117/0118, 2021), none recent — [advisory-db arrow](https://github.com/rustsec/advisory-db/tree/main/crates/arrow)

**duckdb-rs (alternative, C++ dependency)**
- duckdb-rs: 1,001 stars, last push 2026-12-18, ≥100 commits in 6 months; bundles the DuckDB C++ engine (C/C++ build dependency) — [GitHub](https://github.com/duckdb/duckdb-rs). Version/date not pulled from crates.io in this session — UNVERIFIED.

### Inferences
- Polars covers most pandas operations (groupby, joins, pivots, window functions, IO incl. CSV/Parquet/JSON); its Rust API lags the Python one and the crate release lag (Aug → Dec 2026 without a Rust release while Python keeps shipping) is a maintenance risk for a pinned server dependency.
- For a container-shipped CLI, expect tens of MB added and multi-minute release builds for either polars or datafusion; measure before committing (rule: unmeasured size claims are guesses).
- DataFusion's SQL interface may suit an LLM agent better than a DataFrame builder API (agents write SQL well), and Apache governance reduces bus-factor risk.

### Gaps
- No measured binary size for a minimal polars build (csv+lazy) found; must be measured.
- Polars Rust crate release cadence vs Python not confirmed from an official statement.
- Polars excel reading in Rust (via calamine) vs Python's fastexcel not investigated.

---

### Cross-area summary table — first choice / backup, all areas (inference from the findings above, as of 2026-12-18)

| Area | First choice | Backup | Main risk |
|---|---|---|---|
| XLSX write | rust_xlsxwriter 0.106.0 (2026-12-13, MIT/Apache) — [crates.io](https://crates.io/crates/rust_xlsxwriter) | umya-spreadsheet 3.1.1 writer — [crates.io](https://crates.io/crates/umya-spreadsheet) | single author |
| XLSX/XLS/ODS read | calamine 0.40.0 (2026-12-07, MIT) — [crates.io](https://crates.io/crates/calamine) | umya-spreadsheet (xlsx only); IronCalc reader | crafted-file DoS (2 advisories Oct–Nov 2026, open follow-up) |
| Edit in place | own byte-passthrough patcher on zip+quick-xml (inference) | umya-spreadsheet with unsupported-part detection; Python/LibreOffice fallback | umya drops charts/pivots/sparklines on save |
| Formula calc | IronCalc 0.9.1 (2026-10-21) — [crates.io](https://crates.io/crates/ironcalc) | formualizer 0.18.0 (2026-12-17) — [crates.io](https://crates.io/crates/formualizer) | both pre-1.0; formualizer one-person |
| CSV | csv 1.4.0 (2025-10-17) — [crates.io](https://crates.io/crates/csv) | arrow-csv 60.2.0 — [crates.io](https://crates.io/crates/arrow-csv) | none significant |
| DataFrames | polars 0.55.2 (2026-08-06) — [crates.io](https://crates.io/crates/polars) | datafusion 56.0.0 (2026-11-24) — [crates.io](https://crates.io/crates/datafusion) | binary size, compile time, Rust-API lag |
