# Rust PDF crates: candidates to replace ReportLab, pypdf, poppler-utils (pdfinfo/pdftotext/pdftoppm), qpdf and ghostscript

*Research date: 2026-12-18. Version, date and download numbers come from the crates.io API (`https://crates.io/api/v1/crates/<name>`), queried on 2026-12-18; GitHub numbers from the GitHub REST API the same day; advisories from a fresh clone of `rustsec/advisory-db` (HEAD d1dd20e, 2026-12-18) plus each repo's GitHub security-advisory list. "Recent downloads" = crates.io's 90-day figure. Nothing was installed or run.*

**Primary-source links used throughout** (cited once here, applies to every crates.io / GitHub number below):
crates.io API pages, e.g. [typst](https://crates.io/crates/typst), [typst-pdf](https://crates.io/crates/typst-pdf), [krilla](https://crates.io/crates/krilla), [printpdf](https://crates.io/crates/printpdf), [pdf-writer](https://crates.io/crates/pdf-writer), [oxidize-pdf](https://crates.io/crates/oxidize-pdf), [genpdf](https://crates.io/crates/genpdf), [lopdf](https://crates.io/crates/lopdf), [pdf](https://crates.io/crates/pdf), [pdf-extract](https://crates.io/crates/pdf-extract), [pdfium-render](https://crates.io/crates/pdfium-render), [hayro](https://crates.io/crates/hayro), [hayro-syntax](https://crates.io/crates/hayro-syntax), [hayro-write](https://crates.io/crates/hayro-write), [mupdf](https://crates.io/crates/mupdf), [qpdf](https://crates.io/crates/qpdf), [pdf_oxide](https://crates.io/crates/pdf_oxide), [typst-as-lib](https://crates.io/crates/typst-as-lib), [pdf2](https://lib.rs/crates/pdf2); RustSec DB: [rustsec/advisory-db](https://github.com/rustsec/advisory-db).

---

## Q1. PDF generation / layout (replacing ReportLab)

### Takeaway
**First choice: Typst as a library (`typst` + `typst-pdf` 0.15.1)** — the only Rust option with a real layout engine (paragraph flow, automatic page breaks, tables, headers/footers, bidi/RTL, CJK line breaking, shaping, color emoji via krilla), a data-driven template language that maps naturally onto a JSON spec (`sys.inputs` / `json()`), and a full Apache-2.0, pure-Rust stack with ~58k GitHub stars and a company behind it. **Backup: `krilla` 0.8.2 directly** (Typst's own PDF backend) if we want to own layout ourselves, or **`printpdf` 0.13.x** if we want a lower-dependency drawing API with a nascent HTML layouter. `genpdf` is dead; `oxidize-pdf` is fast-moving and single-author-dominated.

### Cited Findings

**typst / typst-pdf (Typst GmbH)**
- Latest stable `typst` and `typst-pdf` **0.15.1, released 2026-07-17**; 0.15.0 on 2026-06-15; 0.14.0 on 2025-10-24, 0.14.1 2025-12-03, 0.14.2 2025-12-12; 0.13.0 2025-02-19. Cadence: roughly one minor release every 4–8 months plus patch releases. — [crates.io typst](https://crates.io/crates/typst)
- Downloads: `typst` 5.43M total / 2.82M in 90 days; `typst-pdf` 4.93M / 2.61M. License Apache-2.0. — [crates.io typst-pdf](https://crates.io/crates/typst-pdf)
- GitHub typst/typst: 57,937 stars, 1,393 open issues+PRs, last push 2026-12-14, ≥100 contributors, ≥100 commits in the last 6 months; top contributor laurmaedje (2,561 commits), then reknih (215), saecki (208). Not a one-person project, though one lead dominates. — [GitHub typst/typst](https://github.com/typst/typst)
- `typst-pdf` 0.15.1 depends on `krilla` + `krilla-svg` for PDF output; `typst-layout` 0.15.1 depends on `rustybuzz` (shaping), `ttf-parser`, `unicode-bidi` (RTL), `icu_segmenter` (line breaking incl. CJK), `hypher` (hyphenation); `typst-library` pulls `fontdb`, `image`, `usvg`, `hayro-syntax` (PDF-as-image), `csv`, `serde_json`, `serde_yaml`, `toml`, `wasmi` (plugins), `syntect`. All pure Rust. — [crates.io typst-layout deps](https://crates.io/crates/typst-layout/0.15.1/dependencies), [typst-library deps](https://crates.io/crates/typst-library/0.15.1/dependencies)
- Typst 0.15.1 output: PDF, PNG, SVG; PDF export supports PDF/A and PDF/UA-1. — [Wikipedia: Typst](https://en.wikipedia.org/wiki/Typst)
- Embedding: implement the `World` trait (supplies sources, fonts, files), call `typst::compile`, then `typst_pdf::pdf(...)`. The embedder controls all file and font access — useful in a locked-down container. The example is for 0.11 and the API has changed since. — [tfachmann/typst-as-library](https://github.com/tfachmann/typst-as-library)
- Helper crate `typst-as-lib` 0.18.0 (2026-11-17), 2.11M downloads / 1.10M recent, wraps the `World` boilerplate. — [crates.io typst-as-lib](https://crates.io/crates/typst-as-lib)
- API instability: "the Typst API has changed in every release … you may need Rust knowledge to address changes in Typst" (archived typst-lsp README, dated pre-2025). — [nvarner/typst-lsp](https://github.com/nvarner/typst-lsp)
- Data injection: projects pass data to Typst templates through `sys.inputs` (e.g. an R dataframe turned into a Typst table). — [tynding R package](https://cran.nics.utk.edu/cran/web/packages/tynding/readme/README.html)
- Production use: InfoQ Dev Summit Munich 2025 talk "Million PDFs: Building a Modern Document Infrastructure with Rust and Typst" (claims 10x faster than traditional solutions — vendor-style claim, not independently measured). — [InfoQ](https://devsummit.infoq.com/presentation/munich2025/million-pdfs-building-modern-document-infrastructure-rust-and-typst)
- Security: one GitHub advisory, GHSA-rw6x-h3xm-cvq5 (low), path traversal in `typst init` — affects **typst-cli** 0.11.0–0.15.1 only, published 2026-10-22, patched on main. Not the library. No RustSec entry for any typst crate. — [typst security advisories](https://github.com/typst/typst/security/advisories)
- **Transitive advisory flags (informational, "unmaintained")**: RUSTSEC-2026-0206 `rustybuzz` unmaintained (2026-07-11; alternative `harfrust`); RUSTSEC-2026-0192 `ttf-parser` unmaintained (2026-06-28; alternative `skrifa`). Typst 0.15.1 still depends on both, so `cargo deny`/`cargo audit` will warn until Typst migrates. — [advisory-db rustybuzz](https://github.com/rustsec/advisory-db/tree/main/crates/rustybuzz), [advisory-db ttf-parser](https://github.com/rustsec/advisory-db/tree/main/crates/ttf-parser)
- Emoji: typst issue #144 "Emoji do not render in PDFs" closed 2023-03-22; krilla (its backend) lists color-font support. — [typst#144](https://github.com/typst/typst/issues/144), [krilla README](https://github.com/LaurenzV/krilla)

**krilla (Laurenz Stampfl; used by Typst)**
- Latest **0.8.2 (2026-06-04)**; 0.8.0 2026-05-28, 0.7.0 2026-03-31, 0.6.0 2025-12-02, 0.5.0 2025-10-08, 0.4.0 2025-04-02. 5.68M total / 3.58M recent (most of it via Typst). MIT OR Apache-2.0. — [crates.io krilla](https://crates.io/crates/krilla)
- GitHub: 518 stars, 33 open issues+PRs, push 2026-12-17, 34 contributors, LaurenzV 714 commits vs next 35 → effectively one main author, but funded/used by Typst. — [GitHub LaurenzV/krilla](https://github.com/LaurenzV/krilla)
- Features: paths, gradients, masks, blend modes, high-level and glyph-level text APIs, "excellent OpenType font support … including color fonts", CFF/TTF subsetting, outlines, links, tagged PDF, PDF 1.4–2.0, PDF/A-1..4, PDF/UA-1, rayon parallelism, SVG via `krilla-svg`. — [krilla README](https://github.com/LaurenzV/krilla)
- Explicit scope limit: "does not provide functionality like text layouting, creation of tables, page breaking, inserting headers/footers … strictly out of scope"; encryption and digital signatures out of scope. It recommends Typst for high-level documents. — [krilla README](https://github.com/LaurenzV/krilla)
- krilla 0.8.2 already uses `skrifa` (font parsing), `subsetter`; `rustybuzz` is optional. — [krilla deps](https://crates.io/crates/krilla/0.8.2/dependencies)

**printpdf (Felix Schütt)**
- Latest **0.13.4 (2026-12-17)**; 0.13.3 same day, 0.13.2 2026-12-14, 0.13.1 2026-12-03, 0.12.14 2026-11-21, and five 0.12.x releases 2026-11-11..19 → very high churn. 4.81M total / 1.90M recent. License **"MIT AND BSD-3-Clause"** (BSD part = optional Foxit/PDFium base fonts). — [crates.io printpdf](https://crates.io/crates/printpdf)
- GitHub: 1,200 stars, 10 open issues+PRs, push 2026-12-17, 65 contributors, but fschutt has 847 commits vs next 18 → **one-person project**. — [GitHub fschutt/printpdf](https://github.com/fschutt/printpdf)
- Features: pages, bookmarks, links, layers, shapes, SVG (via `svg2pdf`), images, embedded fonts with Unicode and auto-subsetting, PDF/A-1b/2b and PDF/X-1a output, preflight; experimental: PDF→SVG rendering, text extraction, XHTML layout via `azul-layout` "good enough for basic page layouts, book rendering, reports and forms, with automatic page breaks". README note: HTML-to-PDF "works for basic layouts - tables, page breaks, footnotes - but is still evolving." Not supported: tiling/shading patterns, file attachments, JS. — [printpdf README](https://github.com/fschutt/printpdf)
- `ppdf` CLI converts PDF↔JSON (`ppdf json in.pdf | jq … | ppdf pdf -`) — the document model is serde-serialisable, relevant to a declarative JSON driver. — [printpdf README](https://github.com/fschutt/printpdf)
- printpdf 0.13.4 builds on `lopdf ^0.47.0`, `allsorts-azul ^0.17.4` (shaping), `azul-layout ^0.0.24` (pre-release layout engine). — [printpdf deps](https://crates.io/crates/printpdf/0.13.4/dependencies)
- No RustSec or GitHub advisories found for printpdf. — [advisory-db](https://github.com/rustsec/advisory-db); [printpdf security tab](https://github.com/fschutt/printpdf/security)
- krilla's README characterises printpdf as "a similar level of abstraction as krilla, but … based on lopdf and has a greater focus on creating print-friendly PDFs". — [krilla README](https://github.com/LaurenzV/krilla)

**pdf-writer (Typst)**
- Latest **0.16.0 (2026-12-14)**; 0.15.0 2026-05-27, 0.14.0 2025-10-02, 0.13.0 2025-04-02 (≈ 2 releases/year). 11.74M total / 7.55M recent. MIT OR Apache-2.0. — [crates.io pdf-writer](https://crates.io/crates/pdf-writer)
- GitHub: 762 stars, 12 open, 15 contributors (laurmaedje 118, reknih 87). Low-level PDF object writer; krilla's README recommends it only for "very low-level access to the resulting file". — [GitHub typst/pdf-writer](https://github.com/typst/pdf-writer), [krilla README](https://github.com/LaurenzV/krilla)

**oxidize-pdf (bzsanti)**
- Latest **5.8.0 (2026-12-17)**; crate created 2025-07-10 and already at major 5; ten releases between 2026-10-24 and 2026-12-17. 249k total / 151k recent. MIT. — [crates.io oxidize-pdf](https://crates.io/crates/oxidize-pdf)
- GitHub: 199 stars, 9 open, 13 contributors; bzsanti 1,533 commits, mojobytes 352 → small team, one dominant author. — [GitHub bzsanti/oxidizePdf](https://github.com/bzsanti/oxidizePdf)
- Scope: generate (text, graphics, images, tables), parse/extract (claims 99.3% success on 9,000+ real-world PDFs, CJK), split/merge/rotate, encryption, PDF/A validation, signature inspection, RAG chunking; "page rasterization is not provided"; pure Rust, no native crypto. Self-reported benchmark: 6,311 one-page docs/s (5.1.5, i7-3770). — [oxidize-pdf README](https://github.com/bzsanti/oxidizePdf)
- GitHub advisory GHSA-88q9-cmp2-c2vq (low, published 2026-05-11): non-finite floats emitted as invalid PDF tokens; affected ≤ 2.5.7, patched 2.6.0. — [GHSA-88q9-cmp2-c2vq](https://github.com/advisories/GHSA-88q9-cmp2-c2vq)

**genpdf**
- Latest **0.2.0 (2021-06-17)**, no release since; repo on sourcehut. Still 742k total / 152k recent downloads. Apache-2.0 OR MIT. — [crates.io genpdf](https://crates.io/crates/genpdf)

**HTML-to-PDF option seen in the advisory DB: fulgur**
- `fulgur` 0.41.0 (updated 2026-11-01), 16k downloads, "HTML/CSS to PDF conversion library"; two RustSec DoS advisories dated 2026-07-05: RUSTSEC-2026-0200 (unbounded page slicing from attacker-controlled CSS height) and RUSTSEC-2026-0201 (blank-page amplification). — [crates.io fulgur](https://crates.io/crates/fulgur), [advisory-db fulgur](https://github.com/rustsec/advisory-db/tree/main/crates/fulgur)

### Inferences
- For an agent that emits JSON, the cleanest design is: JSON spec → our tool generates Typst markup (or a fixed Typst template reading `sys.inputs`/`json()`) → `typst::compile` → `typst_pdf::pdf`. The agent never writes Typst; we own the template, which bounds what it can do. The `World` trait lets us whitelist fonts (bundle Noto Sans/Serif CJK + Noto Color Emoji) and deny filesystem/network.
- Typst covers ReportLab's Platypus features (flowables, tables, page templates with headers/footers, page numbers, TOC/outlines, images, SVG) and exceeds it on typography (shaping, bidi, hyphenation, CJK breaking). ReportLab's charts (`reportlab.graphics`) have no direct Typst equivalent in core; charts would come from SVG we generate, or a Typst package (packages would need vendoring — no network in the container).
- Cost of Typst: big dependency tree (binary size, compile time), API breaks every minor release, compile of untrusted *markup* is Turing-complete (needs time/memory limits — we control the template, which reduces this). Pin the version and budget an upgrade per release.
- krilla is the right backup if we later want a deterministic, smaller JSON→PDF renderer with our own layout; but then we must write line-breaking, tables and pagination ourselves (or use `parley`/`cosmic-text`, not researched here).
- printpdf's release churn (≈15 releases in 6 weeks) and single author are red flags for a pinned toolchain, but its serde document model and HTML layouter are the closest thing to "declarative out of the box".
- Expect `cargo deny` warnings for `rustybuzz`/`ttf-parser` (unmaintained) through Typst; informational, not vulnerabilities.

### Gaps
- No primary-source user testimonies (Reddit / users.rust-lang.org / HN) about Typst-as-a-library in production were found in this pass; the InfoQ talk is the only production report, and its numbers are unverified.
- Whether Typst has an announced migration from `rustybuzz` to `harfrust`: UNVERIFIED.
- Binary size of a Typst-embedding tool: UNVERIFIED (not built, per constraints).
- printpdf's complex-script (Arabic/Indic) shaping quality via allsorts and its CJK line breaking: UNVERIFIED.
- Use of `unsafe` per crate was not audited (no `cargo geiger` run); none of the generation crates link C code per their dependency lists.

---

## Q2. PDF reading / manipulation (merge, split, rotate, metadata, forms) — replacing pypdf and qpdf

### Takeaway
**First choice: `lopdf` 0.48.0** — by far the most used (40.7M downloads), active, MIT, pure Rust, with page-tree ops, merge examples, metadata, encryption handling and text extraction; but it has a steady stream of untrusted-input DoS advisories in 2026, so run it with resource limits. **Backup: `qpdf` (qpdf-rs 0.3.8)** binding the C++ qpdf when we need repair, linearization or robust encryption — at the cost of a C++ build. `hayro-write` (page copying on top of hayro-syntax) and `oxidize-pdf` are secondary options; `pdf` (pdf-rs) says writing is still experimental.

### Cited Findings

**lopdf**
- Latest **0.48.0 (2026-12-04)**; 0.47.0 2026-11-04, 0.46.0 2026-10-21, 0.45.0 2026-09-08, 0.44.0 2026-07-10, 0.43.0 2026-06-29, 0.42.0 2026-06-24, 0.41.0 2026-06-04, 0.40.0 2026-03-19, 0.39.0 2026-01-12 → a breaking 0.x release roughly monthly. 40.72M total / 20.66M recent. MIT. — [crates.io lopdf](https://crates.io/crates/lopdf)
- GitHub: 2,309 stars, 84 open issues+PRs, push 2026-12-18, ≥100 contributors (J-F-Liu 182, StephanvanSchaik 62, LuisFigueroaG 40) → genuinely multi-contributor. — [GitHub J-F-Liu/lopdf](https://github.com/J-F-Liu/lopdf)
- 0.48.0 changes include ToUnicode CMap fixes for text extraction, inline images, `Object::Real` as f64 (breaking), outline fixes, bounded xref loading. 0.47.0: decompression limits in object streams, xref rebuild when page tree fails to load, merge examples preserving page attributes/outlines. — [lopdf releases](https://github.com/J-F-Liu/lopdf/releases)
- **Advisories:** RUSTSEC-2026-0187 (2026-06-21, CVSS A:H): stack overflow (uncatchable SIGABRT) via ~21 KB deeply nested PDF, fixed in ≥ 0.42.0. GHSA-4597-5x94-x3xg (high, published 2026-11-12): stack overflow via chain of stream `/Length` references, affects ≤ 0.47.0. GHSA-h934-wjjq-gpm9 (high, published 2026-11-19): hang/memory exhaustion in `Document::get_outlines` on cyclic `/Next`, affects 0.47.0. Open issue #693: "Resource exhaustion when loading crafted PDFs (encrypted documents; object streams that expand into millions of objects)". — [RUSTSEC-2026-0187](https://rustsec.org/advisories/RUSTSEC-2026-0187.html), [lopdf security advisories](https://github.com/J-F-Liu/lopdf/security/advisories), [lopdf issues](https://github.com/J-F-Liu/lopdf/issues)
- Optional `skrifa` dependency (lopdf moved off unmaintained `ttf-parser`; pdf-extract issue #156 asks to bump to lopdf ^0.44 "to drop the unmaintained ttf-parser transitive dep"). — [lopdf deps](https://crates.io/crates/lopdf/0.48.0/dependencies), [pdf-extract#156](https://github.com/jrmuizel/pdf-extract/issues/156)
- lopdf has `doc.extract_text(&page_numbers)` and auto-decrypts encrypted PDFs; described as "the tool for page counts, metadata, embedded attachments, or to split and merge documents". — [docs.rs lopdf](https://docs.rs/lopdf), [webscraping.ai guide](https://webscraping.ai/faq/rust/how-do-you-extract-data-from-a-pdf-using-rust)

**qpdf (qpdf-rs, binding to C++ qpdf)**
- Latest **0.3.8 (2026-11-28)**; 0.3.7 2026-09-27, 0.3.6 2026-08-24, 0.3.5 2026-02-26. 72k total / 20k recent. MIT/Apache-2.0 (binding). — [crates.io qpdf](https://crates.io/crates/qpdf)
- GitHub: 30 stars, 1 open, 4 contributors, ancwrd1 138 commits → **one-person binding**. `vendored` feature builds qpdf from source statically; requires clang/libclang for bindgen; `legacy` feature for qpdf 10.x encryption options. — [GitHub ancwrd1/qpdf-rs](https://github.com/ancwrd1/qpdf-rs)

**pdf (pdf-rs)**
- Latest **0.10.0 (2026-03-02)**; 0.9.1 2025-12-22, 0.9.0 2023-11-30 (two-year gap). 696k total / 86k recent. MIT. — [crates.io pdf](https://crates.io/crates/pdf)
- GitHub: 1,737 stars, 17 open, 46 contributors (s3bk 415). README: "Modifying and writing PDFs is still experimental"; text extraction moved to `pdf_text`/`pdf_render`; AI-generated PRs rejected. — [GitHub pdf-rs/pdf](https://github.com/pdf-rs/pdf)

**hayro-write**
- `hayro-write` 0.11.0 (2026-12-14), "A crate for rewriting pages of a PDF file", 4.44M downloads (largely via krilla's optional dependency for embedding PDF pages). — [crates.io hayro-write](https://crates.io/crates/hayro-write), [krilla deps](https://crates.io/crates/krilla/0.8.2/dependencies)
- hayro README: `hayro-syntax` is deliberately **read-only**; "providing support for document manipulation is out-of-scope". — [hayro README](https://github.com/LaurenzV/hayro)

**oxidize-pdf** — split/merge/rotate/reorder via `operations`, encryption RC4/AES, PDF/A validation. (Details in Q1.) — [oxidize-pdf README](https://github.com/bzsanti/oxidizePdf)

**pdf_oxide** — form-field read/write (`DocumentEditor::set_form_field_value`), merge via CLI. (Details in Q3.) — [pdf_oxide README](https://github.com/yfedoseev/pdf_oxide)

**pdfium-render** — also supports editing, page object creation, forms, signatures (details in Q4). — [pdfium-render README](https://github.com/ajrcarey/pdfium-render)

### Inferences
- pypdf parity (merge, split, rotate, metadata, encrypt/decrypt, basic form fill) is achievable with lopdf, but forms (AcroForm appearance-stream regeneration) are low-level in lopdf; pdf_oxide or pdfium-render are the libraries that expose form filling directly.
- qpdf's unique strengths — repair of broken files, linearization, object-stream compression, strict encryption — have no proven pure-Rust equivalent; keep the `qpdf` CLI or Python fallback for those, or accept qpdf-rs's C++ build.
- **ghostscript replacement (PDF compression/downsampling, PS→PDF): no Rust crate found.** Image recompression would be custom code on lopdf + `image`.
- lopdf's cadence of breaking releases plus three DoS advisories in 2026 means: pin exactly, track advisories with `cargo deny`, and run parsing of user-uploaded PDFs in a subprocess with memory/time limits (a stack-overflow abort cannot be caught with `catch_unwind`).

### Gaps
- Whether lopdf 0.48.0 fixes GHSA-4597 and GHSA-h934: the advisories list no patched version and the 0.48.0 notes do not name them — UNVERIFIED.
- lopdf's write-side encryption support and AcroForm filling depth: UNVERIFIED.
- oxidize-pdf form-filling support: UNVERIFIED.
- No user-opinion threads on lopdf vs pypdf parity were found.

---

## Q3. PDF text extraction (replacing pdftotext / pdfinfo)

### Takeaway
No pure-Rust crate is a clear drop-in for `pdftotext -layout`. **First choice (pure Rust): `lopdf`'s `extract_text` or `pdf-extract` 0.12.1 for plain text, with `pdf_oxide` as the most capable pure-Rust extractor if its single-author velocity and open-issue load are acceptable.** **Most accurate overall: `pdfium-render`** (C++ PDFium), especially for reading order in multi-column layouts. `pdfinfo` equivalents (page count, metadata, page sizes) are trivial in lopdf.

### Cited Findings

**pdf-extract (Jeff Muizelaar)**
- Latest **0.12.1 (2026-09-16)**; 0.12.0 2026-06-25, 0.10.0 2025-10-03, 0.9.0 2025-04-03. 10.64M total / 5.49M recent. MIT. — [crates.io pdf-extract](https://crates.io/crates/pdf-extract)
- GitHub: 607 stars, **83 open issues+PRs**, last push 2026-09-16, only 5 commits in 6 months, 18 contributors, jrmuizel 264 commits → effectively one maintainer, slow merges. — [GitHub jrmuizel/pdf-extract](https://github.com/jrmuizel/pdf-extract)
- Pins `lopdf ^0.42` (just past RUSTSEC-2026-0187's fix, but not the later GHSAs). — [pdf-extract deps](https://crates.io/crates/pdf-extract/0.12.1/dependencies)
- Open issues show robustness gaps: panics (#171, #133, #134, #147 "ExtGState not found" multithreaded), 2 GB memory on one vector-heavy page (#167), CIDFont /W ignored causing spaces inside words (#166), an unmerged PR "Security hardening: ~50 panic/crash fixes for untrusted PDF input" (#141, 2026-03-14), and a proposal to port to hayro (#138, #142). — [pdf-extract issues](https://github.com/jrmuizel/pdf-extract/issues)

**pdf_oxide (Yury Fedoseev)**
- Latest crates.io **0.3.78 (2026-09-08)**; crate created 2025-11-05; dozens of 0.3.x releases (e.g. 7 between 2026-06-27 and 2026-07-28). 2.13M total / 1.16M recent. crates.io license MIT OR Apache-2.0 (GitHub reports Apache-2.0). — [crates.io pdf_oxide](https://crates.io/crates/pdf_oxide)
- GitHub: 1,244 stars, **326 open issues+PRs**, push 2026-12-18, 40 contributors; yfedoseev 1,375 commits vs next 83 (dependabot) → one-person project. — [GitHub yfedoseev/pdf_oxide](https://github.com/yfedoseev/pdf_oxide)
- Scope: text/image extraction, markdown conversion, PDF creation, editing, form fields; bindings for ~20 languages; MCP server. Self-reported benchmark on 3,830 PDFs (veraPDF, pdf.js, DARPA SafeDocs corpora), "99.5% text parity vs PyMuPDF and pypdfium2". — [pdf_oxide README](https://github.com/yfedoseev/pdf_oxide)
- Heavy dependency surface: optional `pdfium-render`, `ort` (ONNX runtime), `tract-onnx`, `lcms2` (C), `aws-lc-rs` (C); also depends on `ttf-parser` (unmaintained). — [pdf_oxide deps](https://crates.io/crates/pdf_oxide/0.3.78/dependencies)

**oxidize-pdf** — text extraction with structure-aware RAG chunks, bounding boxes, element types (Title/Paragraph/Table/…), Markdown/JSON export; published OmniDocBench record for 5.7.0. — [oxidize-pdf README](https://github.com/bzsanti/oxidizePdf)

**hayro-interpret**
- hayro has no ready-made text-extraction API ("no text extraction" per the pdf2 comparison, 2026-11-18); text is available only by implementing the `Device` trait and receiving glyph runs with Unicode mapping (issues #1331, #1676, #1814 concern glyph→Unicode details). — [pdf2 docs](https://docs.rs/pdf2/latest/pdf2/), [hayro issues](https://github.com/LaurenzV/hayro/issues?q=text+extraction)
- The elide project rejected hayro for now because it relies on PDFium's per-glyph text boxes, which hayro doesn't provide. — [nvisycom/elide#400](https://github.com/nvisycom/elide/issues/400)

**pdfium-render** — text extraction with per-character boxes; one guide: "Multi-column layouts frequently extract interleaved, and no pure-Rust crate reflows them reliably. pdfium-render is noticeably better here." (guide, not primary). — [webscraping.ai guide](https://webscraping.ai/faq/rust/how-do-you-extract-data-from-a-pdf-using-rust), [pdfium-render README](https://github.com/ajrcarey/pdfium-render)

**Newer entrants (low adoption)**
- `pdf2` 1.40.1: "PDF 2.0 reader, writer and text extractor", pure Rust, no unsafe; 2,246 downloads as of 2026-11-18; its own docs claim an API frozen since 0.7.0-rc.1, inconsistent with 1.40.x numbering. — [docs.rs pdf2](https://docs.rs/pdf2/latest/pdf2/)
- `pdfluent-extract`: text with positions on top of `lopdf::Document`. — [docs.rs pdfluent-extract](https://docs.rs/pdfluent-extract)
- There is no Rust equivalent of pdfplumber/Camelot for table reconstruction. — [webscraping.ai guide](https://webscraping.ai/faq/rust/how-do-you-extract-data-from-a-pdf-using-rust)

### Inferences
- For the agent's typical need ("read this PDF the user uploaded"), plain text in reading order is enough; lopdf's `extract_text` keeps us on one dependency shared with manipulation. Accuracy will be below pdftotext on complex layouts; keep `pdftotext` / Python as the fallback path.
- pdf-extract is widely downloaded but under-maintained (83 open items, a 50-fix hardening PR unmerged since March 2026); avoid it on untrusted input.
- pdf_oxide is the most feature-complete pure-Rust extractor on paper, but: one author, 326 open items, a three-month gap since the last crates.io release while the repo is active, and self-reported benchmarks. Treat as a candidate to evaluate, not a default.
- If we adopt pdfium for rendering anyway (Q4), its text extraction comes for free and is the most accurate.

### Gaps
- No independent benchmark comparing pdf-extract, lopdf, pdf_oxide, oxidize-pdf against pdftotext was found; all accuracy numbers are self-reported.
- Why pdf_oxide's crates.io releases stopped at 0.3.78 (2026-09-08): UNVERIFIED.
- RTL/CJK extraction quality per crate: UNVERIFIED (oxidize-pdf claims CJK).

---

## Q4. PDF page rendering to PNG (replacing pdftoppm)

### Takeaway
**First choice: `hayro` 0.10.0** — pure Rust (Apache-2.0 OR MIT), memory-safe image decoders (JPEG2000, JBIG2, CCITT), a 1,600+ PDF visual regression suite, fuzzing, and in an independent 2026-11 evaluation it had zero crashes on 1,089 pdf.js PDFs and was competitive with PDFium on speed. **Backup: `pdfium-render` 0.9.7 + a prebuilt PDFium binary** — the most mature renderer (Chromium's engine), but it is C++ (28 PDFium CVEs listed in NVD in 2026 per that evaluation), not thread-safe, and adds a binary to the image. MuPDF bindings are **AGPL-3.0** — disqualifying for a closed network service unless we accept AGPL obligations or buy a commercial licence.

### Cited Findings

**hayro (Laurenz Stampfl)**
- Latest **0.10.0 (2026-12-07)**; 0.9.0 2026-11-02, 0.8.0 2026-10-04, 0.7.1 2026-06-05, 0.7.0 2026-05-15, 0.6.0 2026-04-12, 0.5.0 2026-01-08, 0.4.0 2025-10-02; crate created 2025-07-22 → monthly breaking releases. `hayro` 8.82M total / 6.49M recent; `hayro-syntax` 10.32M / 7.36M (pulled in by Typst). Apache-2.0 OR MIT. — [crates.io hayro](https://crates.io/crates/hayro)
- GitHub: 926 stars, 115 open issues+PRs, push 2026-12-17, 55 contributors, LaurenzV 2,002 commits vs next 33 → one main author (also krilla's author, part of the Typst ecosystem). — [GitHub LaurenzV/hayro](https://github.com/LaurenzV/hayro)
- Crates: hayro-syntax (read-only parsing), hayro-interpret (Device-based interpreter), hayro (bitmap rendering via `vello_cpu`), hayro-svg, hayro-jpeg2000, hayro-jbig2, hayro-ccitt, hayro-postscript, hayro-cmap, hayro-font; repo also contains `hayro-fuzz`. MSRV 1.92. — [hayro README](https://github.com/LaurenzV/hayro)
- Author's own state assessment: "basically expect almost any PDF that renders in … Chrome (PDFium) or Firefox (pdf.js) to render correctly"; excludes knockout groups, CMYK blending, 3D. Remaining work: **robustness** ("there are still many ways to trigger timeouts and OOM errors"), performance (no glyph caching), API surface. — [hayro README](https://github.com/LaurenzV/hayro)
- No RustSec or GitHub advisories for hayro crates; hayro fixed a deep-nesting stack overflow (issue #1347, closed 2026-08-13, "same class as RUSTSEC-2026-0187"). — [advisory-db](https://github.com/rustsec/advisory-db), [hayro#1347](https://github.com/LaurenzV/hayro/issues/1347)
- Independent evaluation (HoploDex issue #188, report dated 2026-11-06): corpus of 1,089 pdf.js PDFs → hayro 0 crashes / 0 timeouts, PDFium 1 crash / 2 timeouts; 300 mutated files → PDFium refused 169, hayro 26; hand-made hostile PDFs → hayro SIGABRT on a 60,000 px image claim, PDFium SIGTRAP/SIGABRT on nested-forms and flate bombs. Speed: W-9 at 816 px hayro 5.9 ms vs PDFium 6.0; IRS 1040 hayro 9.3 vs 13.7. Memory: 600 DPI JPEG scan hayro 121 MiB vs PDFium 71. Build: hayro +4.9 MB, `cargo deny` clean; PDFium needs Chromium's clang, 11 GB disk, 300–600 lines of build scripts, +5.7 MB static; "NVD lists 28 PDFium CVEs in 2026". Flags hayro as one main author, pre-1.0. — [HoploDex#188](https://github.com/exodious/HoploDex/issues/188)
- Open PDF Studio added Hayro 0.8 as a selectable engine; a nearly empty page took 9 ms in PDFium vs 35 ms in Hayro, while large pages go to Hayro. A competing renderer's author claimed PDFium is 3–4× faster than Hayro; the hayro side replied it is slower on complex shadings/many glyphs (no glyph caching) but faster on many documents, especially image-heavy. — [open-pdf-studio#628](https://github.com/OpenAEC-Foundation/open-pdf-studio/pull/628), [hayro#1358](https://github.com/LaurenzV/hayro/issues/1358)
- pdf2's comparison table (2026-11-18): hayro "strongest pure-Rust renderer: 1 600+ visual tests"; pdfium-render "strongest overall". — [docs.rs pdf2](https://docs.rs/pdf2/latest/pdf2/)

**pdfium-render (Alastair Carey)**
- Latest **0.9.7 (2026-12-06)**; 0.9.6 2026-11-21, 0.9.5 2026-11-01, 0.9.4 2026-09-06, 0.9.3 2026-07-14, 0.9.2 2026-06-13, 0.9.1 2026-05-02, 0.9.0 2026-03-30, 0.8.37 2025-11-28 → roughly monthly. 4.93M total / 2.52M recent. MIT OR Apache-2.0. — [crates.io pdfium-render](https://crates.io/crates/pdfium-render)
- GitHub: 734 stars, 10 open, 41 contributors, ajrcarey 49 commits (squash style) → one maintainer. — [GitHub ajrcarey/pdfium-render](https://github.com/ajrcarey/pdfium-render)
- Does not include PDFium: bind dynamically at run time (system or bundled `libpdfium.so`) or statically; prebuilt binaries from bblanchon/pdfium-binaries; 0.9.7 targets PDFium build 8179. Rendering, text and image extraction, page-object creation, forms, signatures, WASM. — [pdfium-render README](https://github.com/ajrcarey/pdfium-render)
- "Pdfium makes no guarantees about thread safety"; the `thread_safe` feature serialises every call behind a mutex; PDFium authors recommend multi-process rather than multi-thread. — [pdfium-render README](https://github.com/ajrcarey/pdfium-render)
- Migrating off `chrono` after RUSTSEC-2026-0543 (chrono unmaintained, 2026-09-14) to `jiff`. — [pdfium-render README](https://github.com/ajrcarey/pdfium-render), [advisory-db chrono](https://github.com/rustsec/advisory-db/tree/main/crates/chrono)

**mupdf (mupdf-rs, messense)**
- Latest **0.8.0 (2026-06-22)**; 0.7.0 2026-05-25, 0.6.0 2026-01-19, 0.5.0 2025-04-27. 1.82M total / 157k recent. **AGPL-3.0**. — [crates.io mupdf](https://crates.io/crates/mupdf)
- GitHub: 214 stars, 19 open, 37 contributors (messense 368). `mupdf-sys` builds MuPDF from vendored C source; needs C/C++ toolchain and libclang. — [GitHub messense/mupdf-rs](https://github.com/messense/mupdf-rs)

**Other**
- `typst-render` 0.15.1 rasterises *Typst documents* (not arbitrary PDFs) to PNG — useful for previews of what we generate, not a pdftoppm replacement. — [crates.io typst-render](https://crates.io/crates/typst-render)
- `hayro-svg` 0.10.0 converts PDF pages to SVG (4.56M downloads) — alternative path PDF → SVG → `resvg` PNG. — [crates.io hayro-svg](https://crates.io/crates/hayro-svg)
- `pdfium` crate (newinnovations/pdfium-rs) 0.10.5 is GPL-3.0 and has 31k downloads — not a serious candidate. — [crates.io pdfium](https://crates.io/crates/pdfium)

### Inferences
- In a locked-down container rendering possibly hostile user PDFs, hayro's memory-safe decoders and simple Cargo build are the decisive advantages; its known weakness (timeouts/OOM on crafted input) is handled by running the render in a subprocess with rlimits — which we should do for PDFium too.
- PDFium's run-time `dlopen` model means one extra ~5–6 MB `.so` in the image and a separate update stream for its CVEs; acceptable as a fallback engine selected per document, as Open PDF Studio does.
- hayro + Typst share the same author ecosystem (hayro-syntax is already a Typst dependency), so choosing Typst for generation and hayro for rendering minimises distinct dependency trees.
- Ghostscript-class work (PS/EPS rendering) has no Rust option found; keep it out of scope or on the Python/CLI fallback.

### Gaps
- hayro rendering parity on CJK/emoji-heavy PDFs specifically: UNVERIFIED.
- PDFium CVE count of 28 in 2026 is from the HoploDex report citing NVD; not independently checked.
- `pdf_render` (pdf-rs, Pathfinder) was not evaluated for version/activity.

---

## Cross-cutting summary table (all figures 2026-12-18 unless noted)

| Crate | Role | Latest / date | Downloads total / 90d | Stars | Main-author share | Advisories | C/C++ | License |
|---|---|---|---|---|---|---|---|---|
| typst + typst-pdf | Layout + PDF | 0.15.1 / 2026-07-17 | 5.43M / 2.82M | 57.9k | laurmaedje dominant, 100+ contribs | CLI-only GHSA (low); unmaintained transitive rustybuzz, ttf-parser | none | Apache-2.0 |
| krilla | PDF drawing | 0.8.2 / 2026-06-04 | 5.68M / 3.58M | 518 | one main author | none | none | MIT/Apache-2.0 |
| printpdf | PDF drawing + basic HTML layout | 0.13.4 / 2026-12-17 | 4.81M / 1.90M | 1.2k | one author | none | none | MIT AND BSD-3 |
| pdf-writer | Low-level writer | 0.16.0 / 2026-12-14 | 11.7M / 7.55M | 762 | Typst team | none | none | MIT/Apache-2.0 |
| oxidize-pdf | All-in-one (no render) | 5.8.0 / 2026-12-17 | 249k / 151k | 199 | one main author | GHSA low (fixed 2.6.0) | none | MIT |
| genpdf | Layout | 0.2.0 / 2021-06-17 | 742k / 152k | — | dead | — | none | MIT/Apache-2.0 |
| lopdf | Read/edit/merge/extract | 0.48.0 / 2026-12-04 | 40.7M / 20.7M | 2.3k | many contributors | RUSTSEC-2026-0187 (fixed 0.42) + 2 high GHSAs (≤0.47) | none | MIT |
| pdf (pdf-rs) | Read (write experimental) | 0.10.0 / 2026-03-02 | 696k / 86k | 1.7k | s3bk main | none | none | MIT |
| qpdf (qpdf-rs) | qpdf binding | 0.3.8 / 2026-11-28 | 72k / 20k | 30 | one author | none | C++ qpdf | MIT/Apache-2.0 |
| pdf-extract | Text | 0.12.1 / 2026-09-16 | 10.6M / 5.49M | 607 | one author, 83 open | none (many panic issues) | none | MIT |
| pdf_oxide | Extract/edit/create | 0.3.78 / 2026-09-08 | 2.13M / 1.16M | 1.2k | one author, 326 open | none | optional C | MIT/Apache-2.0 |
| hayro | Render | 0.10.0 / 2026-12-07 | 8.82M / 6.49M | 926 | one main author | none | none | Apache-2.0/MIT |
| pdfium-render | Render/extract/edit | 0.9.7 / 2026-12-06 | 4.93M / 2.52M | 734 | one author | none on crate; PDFium itself has CVEs | C++ PDFium (dlopen) | MIT/Apache-2.0 |
| mupdf | Render/extract | 0.8.0 / 2026-06-22 | 1.82M / 157k | 214 | messense | none | C MuPDF | **AGPL-3.0** |

Sources: [crates.io API](https://crates.io/), [GitHub](https://github.com/), [RustSec advisory-db](https://github.com/rustsec/advisory-db) — per-crate links in the sections above.
