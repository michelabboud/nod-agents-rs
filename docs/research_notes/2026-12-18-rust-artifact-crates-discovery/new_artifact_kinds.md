# New artifact kinds an AI agent could produce with mature Rust crates (beyond Nod's current set)

Research date: 2026-12-18. Method: crates.io API (`/api/v1/crates/<name>`, versions and dependency lists), GitHub REST API (stars, open issues+PRs, last push, archived flag), a fresh shallow clone of `rustsec/advisory-db` (HEAD `d1dd20e`, 2026-12-18), project READMEs and docs.rs pages, and a few Hacker News threads. Nothing was installed or run. "rel12/rel24" means the number of non-yanked releases in the last 12/24 months, computed from the crates.io versions list. "dl" is all-time crates.io downloads; "recent" is crates.io's 90-day download count. Where a figure is from crates.io or GitHub, the source link is the crate or repo page; the numbers were read from the corresponding API on 2026-12-18.

Out of scope (covered by other researchers): PDF, DOCX/PPTX/XLSX, CSV, PNG charts/images in general, Markdown/HTML basics, ZIP, iCalendar, vCard, OCR. Typst appears below only as the engine for *new* kinds (certificates, invoices, math sheets, Gantt/timeline posters), not as a PDF survey.

## 1. Ranked shortlist of new artifact kinds (usefulness x readiness)

### Takeaway
Ten new kinds are ready now with pure-Rust or near-pure-Rust crates: Mermaid-style diagrams (SVG/PNG), self-contained single-file HTML dashboards, QR codes/barcodes, EPUB e-books, SVG posters/infographics (rasterised with resvg), GPX/KML/GeoJSON route and place files, animated GIF/APNG/WebP, `.eml` email drafts, SQLite databases, and Jupyter notebooks. Typst-template documents (invoices, certificates, math sheets) are ready via the `typst` crate. Audio/TTS, 3D models, MIDI, Anki decks, ODF spreadsheets, Lottie and short video are promising; Wallet passes, MusicXML, on-box AI image generation, Rust "manim" engines and Rust-to-WASM single-file apps are not ready for Nod.

### Cited Findings
Ranking (my judgment, evidence per kind in sections 2-8):

| Rank | Kind | Best crate(s) | Verdict |
|---|---|---|---|
| 1 | Diagrams from text (flowchart, sequence, Gantt, timeline, mind map, ER) as SVG/PNG | `merman` 0.12.5, `mermaid-rs-renderer` 0.3.1, `layout-rs` (Graphviz DOT) | Ready (merman), promising (mmdr) |
| 2 | Self-contained single-file HTML dashboards/pages | `minijinja`/`askama`/`maud` + inlined ECharts/Vega JS, `lightningcss`, `oxc_minifier`, `css-inline` | Ready |
| 3 | Typst-template documents: invoices, receipts, certificates, business cards, résumés, math worksheets, Gantt/timeline posters | `typst` 0.15.1 (+ `typst-as-lib`, `typst-svg`, `typst-render`) | Ready |
| 4 | QR codes and barcodes as standalone SVG/PNG | `qrcode` 0.15.0, `fast_qr` 0.15.0, `rxing` 0.9.4, `barcoders` 2.0.0, `datamatrix` 0.4.0 | Ready |
| 5 | SVG posters / infographics / logos, with PNG fallback | `svg` 0.18.0 (writer), `resvg`/`usvg` 0.51.0, `tiny-skia`, `vello_cpu` 0.5.0 | Ready |
| 6 | EPUB e-books (incl. comics as fixed images) | `epub-builder` 0.8.3 | Ready |
| 7 | Map/GPS files: GPX, KML/KMZ, GeoJSON, plus a rendered map preview | `geojson` 1.0.0, `kml` 0.15.0, `gpx` 0.10.0, `geo` 0.34.0, `geo-svg`, `staticmap` | Ready for files; map images promising |
| 8 | Animated GIF / APNG / WebP | `gif` 0.14.2, `png` 0.18.1 (APNG), `image-webp` 0.2.5, `gifski` 1.34.0 (AGPL) | Ready |
| 9 | Email drafts (`.eml`) | `mail-builder` 2.0.2 | Ready |
| 10 | SQLite database deliverables | `rusqlite` 0.44.0 (bundled C SQLite) | Ready |
| 11 | Jupyter notebooks (`.ipynb`) | `nbformat` 3.0.0 | Ready |
| 12 | RSS/Atom feeds, OpenAPI/JSON Schema docs, SRT/VTT subtitles, favicons (ICO) | `rss` 2.1.2, `atom_syndication` 0.12.10, `utoipa` 6.0.0, `schemars` 1.2.3, `ico` 0.6.0; subtitles hand-written | Ready (niche usefulness) |
| 13 | Audio: WAV/FLAC, spoken-word MP3/OGG, text-to-speech narration | `hound` 3.5.1, `flacenc` 0.5.1, `piper-rs` 0.2.0 / `ort` 2.0.0-rc.15, `mp3lame-encoder` (LGPL, C) | Promising |
| 14 | 3D models: STL, OBJ, glTF, 3MF | `stl_io` 0.11.1, `gltf-json` 1.4.1, `threemf` 0.8.1 | Promising (niche) |
| 15 | MIDI music | `midly` 0.5.3 | Promising (stable but unreleased since 2023) |
| 16 | Anki flashcards (`.apkg`) | `genanki-rs` 0.4.0 | Promising (stale; could be hand-built) |
| 17 | ODF (`.ods`; no `.odt`/`.odp`) | `spreadsheet-ods` 1.0.4 | Promising for `.ods` only |
| 18 | Lottie animation JSON / short MP4/WebM video | `velato` 0.13.0, `rav1e` 0.8.1, `openh264` 0.9.10, `muxide` 0.5.0, `webm` 2.2.1 | Promising / not ready without ffmpeg |
| 19 | Apple/Google Wallet passes | `passes` 1.0.1, `pkpass` 1.1.0 | Not ready |
| 20 | MusicXML sheet music | `musicxml` 1.1.2 | Not ready |
| 21 | AI image generation on CPU | `candle-transformers` 0.11.1, `burn` 0.22.1, `ort`, `diffusers` 0.3.1 | Not ready in a CPU container; use external API |

(Versions and dates for each are cited in the per-kind sections.)

### Inferences
- The best value per engineering hour for a personal assistant is (1) diagrams, (2) single-file HTML dashboards, (3) Typst templates, (4) QR codes: each is pure Rust, previews natively in a browser (SVG/HTML/PNG/PDF), and matches frequent everyday requests ("make me a flowchart of…", "a chart I can open offline", "an invoice", "a QR code for my Wi-Fi").
- Several kinds need no special crate at all because the format is simple text/JSON: SRT/VTT, GeoJSON, `.ipynb`, Excalidraw/draw.io JSON, OPML, Lottie JSON. For these the declarative JSON tool can serialise with `serde_json`/`quick-xml`, and a crate matters only for validation.

### Gaps
- No usage telemetry exists for "what do personal-assistant users ask for"; the usefulness ranking is judgment, not data.

## 2. Diagrams, SVG graphics, Typst templates, QR/barcodes — crates, maturity, licences

### Takeaway
Mermaid rendering in pure Rust became real in 2026: `merman` (38 releases in 12 months, 35 diagram families, headless) and `mermaid-rs-renderer`/mmdr (23 types, 100x+ faster than mermaid-cli) both emit SVG/PNG with no browser. SVG authoring and rasterising (`svg`, `resvg`) and QR codes (`qrcode`, `fast_qr`) are mature. Typst is the strongest engine for templated printables, but its layout crate still depends on two crates RustSec flagged unmaintained in mid-2026.

### Cited Findings
**Mermaid / diagram renderers**
- `merman` 0.12.5, released 2026-12-16; 38 releases in the last 12 months; 528,746 downloads (441,844 recent); MIT OR Apache-2.0 — [crates.io/merman](https://crates.io/crates/merman). GitHub 722 stars, 5 open issues+PRs, pushed 2026-12-18 — [Latias94/merman](https://github.com/Latias94/merman).
- merman "runs headlessly: its native rendering path needs no browser or JavaScript runtime"; it "produces compact SVG for plain diagrams in all 35 families"; PNG/JPEG/PDF export behind `png`/`pdf` features with a supplied font context; "The upcoming 0.13.0 release follows Mermaid 13.0.0 input semantics"; ELK layouts are EPL-2.0 but default features are EPL-free; caveat: "Text measurement, host fonts, HTML labels, and hand-drawn paths can differ from browser output" — [merman README](https://github.com/Latias94/merman).
- `mermaid-rs-renderer` (CLI `mmdr`) 0.3.1, released 2026-07-06; 7 releases in 12 months; 421,377 downloads; MIT — [crates.io/mermaid-rs-renderer](https://crates.io/crates/mermaid-rs-renderer). GitHub 1,848 stars, 69 open issues+PRs, last push 2026-10-04 — [1jehuang/mermaid-rs-renderer](https://github.com/1jehuang/mermaid-rs-renderer).
- mmdr "supports 23 Mermaid diagram types" including Gantt, Timeline, Mindmap; SVG and PNG; claims "100–1400x faster" than mermaid-cli 11.4.2 (About section says "500-1000x", an internal inconsistency); "This library is under active early development… may not yet match mermaid-cli in all cases" — [mmdr README](https://github.com/1jehuang/mermaid-rs-renderer).
- mmdr 0.3.1 depends directly on `ttf-parser` (flagged unmaintained, see section 9) — [crates.io dependencies API, mermaid-rs-renderer 0.3.1](https://crates.io/crates/mermaid-rs-renderer/0.3.1/dependencies).
- Other Mermaid-ish crates: `mermaid-svg` 0.8.0 (2026-12-01, 44k downloads, MIT) — [crates.io/mermaid-svg](https://crates.io/crates/mermaid-svg); `merman-ascii` for terminal output — [crates.io/merman-ascii](https://crates.io/crates/merman-ascii).
- Graphviz DOT in pure Rust: `layout-rs` 0.1.3 (2025-04-24, no release in 12 months, 1.08M downloads, MIT, only optional dep `log`) — [crates.io/layout-rs](https://crates.io/crates/layout-rs); GitHub 741 stars, pushed 2026-12-07 — [nadavrot/layout](https://github.com/nadavrot/layout). `graphviz-rust` 0.9.10 (2026-11-14) is a DOT builder whose rendering shells out to Graphviz; crates.io lists its licence as "non-standard" while GitHub reports MIT — [crates.io/graphviz-rust](https://crates.io/crates/graphviz-rust), [besok/graphviz-rust](https://github.com/besok/graphviz-rust).
- ASCII-art-to-SVG: `svgbob` 0.7.6 (2025-01-27, Apache-2.0, 4,238 stars) — [crates.io/svgbob](https://crates.io/crates/svgbob), [ivanceras/svgbob](https://github.com/ivanceras/svgbob). `pikchr` 0.1.5 (C binding, released 2026-12-15) but its repo is **archived** — [kinnison/pikchr](https://github.com/kinnison/pikchr).
- Chart-to-SVG in pure Rust: `charts-rs` 2.7.0 (2026-12-15, 22 releases/12 mo, Apache-2.0, 465 stars) — [crates.io/charts-rs](https://crates.io/crates/charts-rs), [vicanso/charts-rs](https://github.com/vicanso/charts-rs).
- HN view: "Show HN: Mmdr – 1000x faster Mermaid rendering in pure Rust (no browser)": author measured mermaid-cli ~3000 ms vs mmdr ~3 ms per diagram; a later thread commenter called merman "a pretty solid Rust reimplementation of Mermaid" — [HN 46885868](https://news.ycombinator.com/item?id=46885868), [HN 49196657](https://news.ycombinator.com/item?id=49196657).
- For comparison, the JS mermaid 13.0.0 bundle is 2,661,855 bytes minified (936,868 gzip), measured 2026-12-18 — [jsDelivr mermaid.min.js](https://cdn.jsdelivr.net/npm/mermaid/dist/mermaid.min.js).

**SVG authoring and rasterising**
- `svg` 0.18.0 (writer), released 2024-09-27, no release in 24 months, 10.1M downloads, Apache-2.0 OR MIT — [crates.io/svg](https://crates.io/crates/svg).
- `resvg`/`usvg` 0.51.0, released 2026-12-07, 7 releases/12 mo, ~52M/56M downloads, Apache-2.0 OR MIT; GitHub 4,278 stars, under the Linebender org — [crates.io/resvg](https://crates.io/crates/resvg), [linebender/resvg](https://github.com/linebender/resvg).
- usvg 0.51.0 has moved text to `harfrust` + `skrifa` (optional deps), away from the unmaintained `rustybuzz`/`ttf-parser` — [crates.io deps usvg 0.51.0](https://crates.io/crates/usvg/0.51.0/dependencies).
- `tiny-skia` 0.12.0 (2026-02-02, BSD-3-Clause, 94M downloads) — [crates.io/tiny-skia](https://crates.io/crates/tiny-skia); `vello_cpu` 0.5.0 (2026-12-07, 10 releases/12 mo, 20.3M downloads) is Linebender's CPU renderer — [crates.io/vello_cpu](https://crates.io/crates/vello_cpu).
- Raster-to-vector (logos from a sketch/photo): `vtracer` 1.0.0 (2026-11-30, MIT OR Apache-2.0, 7,804 stars) — [crates.io/vtracer](https://crates.io/crates/vtracer), [visioncortex/vtracer](https://github.com/visioncortex/vtracer).
- `svg2pdf` 0.13.0 (2025-03-04) — [crates.io/svg2pdf](https://crates.io/crates/svg2pdf).

**Typst for templated printables (invoices, certificates, cards, math, Gantt/timelines)**
- `typst` 0.15.1, released 2026-07-17; 3 releases/12 mo, 11/24 mo; 5.43M downloads; Apache-2.0 — [crates.io/typst](https://crates.io/crates/typst). GitHub 57,937 stars, 1,393 open issues+PRs — [typst/typst](https://github.com/typst/typst).
- Output crates at the same version: `typst-pdf`, `typst-svg`, `typst-render` (PNG) 0.15.1 — [crates.io/typst-svg](https://crates.io/crates/typst-svg), [crates.io/typst-render](https://crates.io/crates/typst-render).
- Embedding wrapper `typst-as-lib` 0.18.0 (2026-11-17, 9 releases/12 mo, 2.1M downloads, MIT) — [crates.io/typst-as-lib](https://crates.io/crates/typst-as-lib).
- `typst-layout` 0.15.1 still depends on `rustybuzz` and `ttf-parser` — [crates.io deps typst-layout 0.15.1](https://crates.io/crates/typst-layout/0.15.1/dependencies); both were declared unmaintained by RustSec in June/July 2026 — [RUSTSEC-2026-0192](https://rustsec.org/advisories/RUSTSEC-2026-0192.html), [RUSTSEC-2026-0206](https://rustsec.org/advisories/RUSTSEC-2026-0206.html).
- Typst bibliographies: `biblatex` 0.12.0 (2026-06-05) — [crates.io/biblatex](https://crates.io/crates/biblatex). Real LaTeX: `tectonic` 0.17.0 (2026-07-27, MIT, wraps XeTeX C/C++) — [crates.io/tectonic](https://crates.io/crates/tectonic).

**QR codes and barcodes**
- `qrcode` 0.15.0 (2026-11-19, 32M downloads, MIT OR Apache-2.0, 567 stars) — [crates.io/qrcode](https://crates.io/crates/qrcode), [kennytm/qrcode-rust](https://github.com/kennytm/qrcode-rust).
- `fast_qr` 0.15.0 (2026-12-15, MIT, 293 stars) — [crates.io/fast_qr](https://crates.io/crates/fast_qr).
- `rxing` 0.9.4 (2026-11-08, 7 releases/12 mo, Apache-2.0, ZXing port, reads and writes many symbologies) — [crates.io/rxing](https://crates.io/crates/rxing).
- `barcoders` 2.0.0 (2024-04-03, no release in 24 months) — [crates.io/barcoders](https://crates.io/crates/barcoders); `datamatrix` 0.4.0 (2026-12-18) — [crates.io/datamatrix](https://crates.io/crates/datamatrix).

### Inferences
- Merman is the better default (faster cadence, 35 families, Mermaid 13 parity target, few open issues); mmdr is a good second engine. Both remove the need for headless Chrome, which matters in a locked-down container.
- For Gantt charts, timelines and mind maps the cheapest path is Mermaid syntax through merman, not a dedicated crate; no stand-alone mature Rust Gantt or mind-map crate was found.
- Typst's dependency on unmaintained font crates is an informational (not exploitable) advisory but will show up in `cargo audit`/`cargo deny`; expect an upstream migration to harfrust/skrifa as resvg already did (UNVERIFIED for Typst's roadmap).

### Gaps
- Merman's per-family parity dashboard was not read; quality per diagram type is unverified.
- No independent review of `layout-rs` output quality on large graphs was found.

## 3. E-books, documents, data deliverables, communication files

### Takeaway
EPUB (`epub-builder`), `.eml` drafts (`mail-builder`), SQLite (`rusqlite`), Jupyter (`nbformat`), RSS/Atom and OpenAPI/JSON Schema are ready. ODF has only a spreadsheet crate. Anki and Wallet passes have only small, stale crates.

### Cited Findings
- `epub-builder` 0.8.3 (2026-04-10; 1 release/12 mo, 4/24 mo; 200,899 downloads; MPL-2.0); GitHub 169 stars, 13 open — [crates.io/epub-builder](https://crates.io/crates/epub-builder), [crowdagger/epub-builder](https://github.com/lise-henry/epub-builder/).
- epub-builder supports EPUB 2.0.1 (default) and 3.0.1, generates `mimetype`, `toc.ncx`, `nav.xhtml`, `content.opf`, nested TOC, cover image; missing "multiple authors, multiple languages"; no default CSS/XHTML templates; zip via the `zip` crate or system `zip` — [docs.rs epub_builder](https://docs.rs/epub-builder/latest/epub_builder/).
- Alternative `iepub` 1.3.8 (2026-11-05, 9 releases/12 mo, 27k downloads, MIT) — [crates.io/iepub](https://crates.io/crates/iepub).
- ODF: `spreadsheet-ods` 1.0.4 (2026-03-20, MIT/Apache-2.0, 130k downloads, 38 stars) — [crates.io/spreadsheet-ods](https://crates.io/crates/spreadsheet-ods). No crate named `odt` exists on crates.io (API returned not found, 2026-12-18) — [crates.io/odt](https://crates.io/crates/odt).
- `mail-builder` 2.0.2 (2026-12-16, 5 releases/12 mo, 3.9M downloads, Apache-2.0 OR MIT; Stalwart Labs) — [crates.io/mail-builder](https://crates.io/crates/mail-builder), [stalwartlabs/mail-builder](https://github.com/stalwartlabs/mail-builder).
- `lettre` 0.11.26 (2026-12-09) has 13 RustSec advisories, 11 of them in 2026 (header injection via CR/LF in header names, SMTP command injection, MIME boundary predictability on wasm, etc.) — [crates.io/lettre](https://crates.io/crates/lettre), e.g. [RUSTSEC-2026-0668](https://rustsec.org/advisories/RUSTSEC-2026-0668.html), [RUSTSEC-2026-0564](https://rustsec.org/advisories/RUSTSEC-2026-0564.html).
- `rusqlite` 0.44.0 (2026-12-10, 10 releases/12 mo, 196M downloads, MIT) — [crates.io/rusqlite](https://crates.io/crates/rusqlite). Bundled SQLite before 3.54.0 is affected by CVE-2026-119375 (stale memory via crafted `-wal` file); fixed from `libsqlite3-sys` 0.39.0 / rusqlite 0.41 — [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html).
- Pure-Rust SQLite rewrite `turso` 0.8.4 (2026-11-20; 134 releases in 12 months, MIT) — [crates.io/turso](https://crates.io/crates/turso).
- `nbformat` 3.0.0 (2026-04-26, 10 releases/12 mo, BSD-3-Clause, from the runtimed project, 99 stars) — [crates.io/nbformat](https://crates.io/crates/nbformat), [runtimed/runtimed](https://github.com/runtimed/runtimed).
- `rss` 2.1.2 (2026-09-10) and `atom_syndication` 0.12.10 (2026-07-30), MIT/Apache-2.0 — [crates.io/rss](https://crates.io/crates/rss), [crates.io/atom_syndication](https://crates.io/crates/atom_syndication).
- `utoipa` 6.0.0 (2026-09-22, 77M downloads) and `schemars` 1.2.3 (2026-10-12, 792M downloads) — [crates.io/utoipa](https://crates.io/crates/utoipa), [crates.io/schemars](https://crates.io/crates/schemars). (Both are code-first: they derive specs from Rust types, so for an agent writing a spec from scratch plain `serde_json`/`serde_yaml` is the practical path.)
- Subtitles: `srtlib` 0.2.0 (2024-08-18), `subparse` 0.7.0 (2021-04-11), `aspasia` 0.2.1 (2024-06-30) — none released in 12+ months — [crates.io/srtlib](https://crates.io/crates/srtlib), [crates.io/subparse](https://crates.io/crates/subparse), [crates.io/aspasia](https://crates.io/crates/aspasia).
- Anki: `genanki-rs` 0.4.0 (2023-07-29; 130 stars; last push 2024-07-30; depends on `rusqlite` and `zip`) — [crates.io/genanki-rs](https://crates.io/crates/genanki-rs), [yannickfunk/genanki-rs](https://github.com/yannickfunk/genanki-rs).
- Wallet passes: `passes` 1.0.1 (2024-03-01, 6k downloads, 10 stars) and `pkpass` 1.1.0 (2025-08-01, 3.6k downloads) — [crates.io/passes](https://crates.io/crates/passes), [crates.io/pkpass](https://crates.io/crates/pkpass).
- Favicons: `ico` 0.6.0 (2026-10-10, 55.6M downloads, MIT) — [crates.io/ico](https://crates.io/crates/ico). Font subsetting: `subsetter` 0.2.6 (Typst, 2026-06-04), `allsorts` 0.17.0 (2026-05-13) — [crates.io/subsetter](https://crates.io/crates/subsetter), [crates.io/allsorts](https://crates.io/crates/allsorts).
- MIDI: `midly` 0.5.3 (2023-01-01, Unlicense, 828k downloads; repo last push 2024-07-03) — [crates.io/midly](https://crates.io/crates/midly), [kovaxis/midly](https://github.com/negamartin/midly). MusicXML: `musicxml` 1.1.2 (2024-11-05, 24k downloads, 19 stars) — [crates.io/musicxml](https://crates.io/crates/musicxml).

### Inferences
- For `.eml`, use `mail-builder` only to build the message file; never link `lettre`'s transports in the artifact tool (Nod produces drafts, it should not send mail from the container).
- Anki `.apkg` is SQLite + zip + JSON; with `rusqlite` and `zip` already in the tool, a small in-house writer is safer than adopting the stale `genanki-rs`.
- Wallet passes require Apple's Pass Type ID certificate to sign the manifest, so they are blocked by credentials, not by Rust (signing requirement from my knowledge of PassKit — UNVERIFIED in this session).
- Browser preview: EPUB needs an in-page reader (e.g. epub.js, not evaluated); `.eml` can be shown by rendering its HTML part; `.ipynb` needs a renderer (or convert to HTML); SQLite can show a table list via a server-side query; MIDI/MusicXML need JS players.

### Gaps
- No `.odt`/`.odp` writer crate was found; LibreOffice-free ODF text generation would need custom XML.
- User opinions of epub-builder on Reddit/users.rust-lang.org were not found within the budget.

## 4. Maps, GPS, 3D models, audio and text-to-speech

### Takeaway
GeoJSON/KML/geometry are well maintained under GeoRust; `gpx` is stale and pulls unmaintained `xml-rs`. 3D file writers exist but serve a niche. WAV/FLAC are pure Rust; MP3/Opus/Vorbis encoding means C libraries. Neural TTS is feasible through ONNX Runtime (C++), with model licensing the deciding factor: Kokoro-82M is Apache-2.0, while Piper's engine moved to GPL-3.0.

### Cited Findings
- `geojson` 1.0.0 (2026-03-16, 13.7M downloads) — [crates.io/geojson](https://crates.io/crates/geojson); `geo` 0.34.0 (2026-11-30, 29M downloads, 1,976 stars) — [crates.io/geo](https://crates.io/crates/geo); `kml` 0.15.0 (2026-10-21, 3 releases/12 mo, KMZ via optional `zip`) — [crates.io/kml](https://crates.io/crates/kml).
- `gpx` 0.10.0 (2023-12-04; no release in 24 months; repo last push 2025-08-19) depends on `xml-rs` — [crates.io/gpx](https://crates.io/crates/gpx), [georust/gpx](https://github.com/georust/gpx); `xml-rs` is flagged unmaintained — [RUSTSEC-2022-0048](https://rustsec.org/advisories/RUSTSEC-2022-0048.html).
- Map image rendering: `staticmap` 0.4.2 (2024-01-24, 20k downloads, 20 stars; fetches tiles with `attohttpc`) — [crates.io/staticmap](https://crates.io/crates/staticmap); `geo-svg` 0.8.0 (2025-07-14, ISC) draws geometry to SVG without tiles — [crates.io/geo-svg](https://crates.io/crates/geo-svg).
- Other geo formats: `shapefile` 0.9.0 (2026-07-05), `flatgeobuf` 7.1.1 (2026-12-11) — [crates.io/shapefile](https://crates.io/crates/shapefile), [crates.io/flatgeobuf](https://crates.io/crates/flatgeobuf).
- 3D: `stl_io` 0.11.1 (2026-12-03, 6.3M downloads) — [crates.io/stl_io](https://crates.io/crates/stl_io); `gltf`/`gltf-json` 1.4.1 (2024-05-10, no release in 24 months, 94 open issues+PRs) — [crates.io/gltf-json](https://crates.io/crates/gltf-json), [gltf-rs/gltf](https://github.com/gltf-rs/gltf); `threemf` 0.8.1 (2026-10-20, 0BSD) — [crates.io/threemf](https://crates.io/crates/threemf); `tobj` 4.0.5 is an OBJ *loader* — [crates.io/tobj](https://crates.io/crates/tobj).
- Browser 3D preview: Google `model-viewer` 4.4.0 is 1,069,272 bytes minified (288,572 gzip), measured 2026-12-18 — [jsDelivr model-viewer](https://cdn.jsdelivr.net/npm/@google/model-viewer/dist/model-viewer.min.js).
- Audio writing: `hound` 3.5.1 WAV (2023-09-25, 26.6M downloads, Apache-2.0; 652 stars, 41 open) — [crates.io/hound](https://crates.io/crates/hound); `flacenc` 0.5.1 pure-Rust FLAC encoder (2025-12-18) — [crates.io/flacenc](https://crates.io/crates/flacenc); `symphonia` 0.6.1 is decode-only (MPL-2.0) — [crates.io/symphonia](https://crates.io/crates/symphonia).
- Lossy encoders: `mp3lame-encoder` 0.3.0 (2026-11-03, **LGPL-3.0**, wraps LAME C) — [crates.io/mp3lame-encoder](https://crates.io/crates/mp3lame-encoder); `shine-rs` 0.1.6 (LGPL-2.0) — [crates.io/shine-rs](https://crates.io/crates/shine-rs); `vorbis_rs` 0.5.6 (BSD-3, C libvorbis) — [crates.io/vorbis_rs](https://crates.io/crates/vorbis_rs); `opus` 0.4.0 (C libopus) — [crates.io/opus](https://crates.io/crates/opus); `audiopus_sys` is flagged unmaintained — [RUSTSEC-2026-0150](https://rustsec.org/advisories/RUSTSEC-2026-0150.html).
- TTS: `piper-rs` 0.2.0 (2026-05-21; depends on `ort`, `espeak-rs`; 67 stars, 24 open; GitHub reports no licence file while crates.io says MIT) — [crates.io/piper-rs](https://crates.io/crates/piper-rs), [thewh1teagle/piper-rs](https://github.com/thewh1teagle/piper-rs). `sherpa-rs` 0.6.8 (2025-10-05) — [crates.io/sherpa-rs](https://crates.io/crates/sherpa-rs); `sherpa-onnx` 2.0.4 (2026-12-09) — [crates.io/sherpa-onnx](https://crates.io/crates/sherpa-onnx). `tts` 0.26.3 uses OS speech services (2024-07-06) — [crates.io/tts](https://crates.io/crates/tts).
- `ort` 2.0.0-rc.15 (2026-10-19; still a release candidate; 31.8M downloads; 2,659 stars) — [crates.io/ort](https://crates.io/crates/ort), [pykeio/ort](https://github.com/pykeio/ort).
- The original Piper repo "was archived by the owner on Oct 6, 2025"; "Development has moved" to OHF-Voice/piper1-gpl — [rhasspy/piper](https://github.com/rhasspy/piper); the new repo is GPL-3.0 — [OHF-Voice/piper1-gpl](https://github.com/OHF-Voice/piper1-gpl).
- Kokoro-82M: "open-weight TTS model with 82 million parameters", "License: apache-2.0", v1.0 lists 8 languages and 54 voices — [hexgrad/Kokoro-82M](https://huggingface.co/hexgrad/Kokoro-82M). Rust port `Kokoros` (849 stars, Apache-2.0, pushed 2026-10-05) — [lucasjinreal/Kokoros](https://github.com/lucasjinreal/Kokoros); ONNX packaging `kokoro-onnx` (2,993 stars) — [thewh1teagle/kokoro-onnx](https://github.com/thewh1teagle/kokoro-onnx).

### Inferences
- GPX is a small XML schema; writing it with `quick-xml` (already common) avoids the stale `gpx` crate. GeoJSON can be previewed in a browser with Leaflet/MapLibre but tiles need network; in an offline container a `geo-svg` outline is the safe preview.
- A "narrate this as audio" artifact (WAV/FLAC, or MP3 via LGPL LAME) is plausible with Kokoro via `ort`, but adds ~80M-parameter model weights and ONNX Runtime (C++) to the image; Piper voices plus GPL engine are a licence risk for a shipped binary.

### Gaps
- Kokoro CPU latency numbers were not found on the model card.
- Piper voice-model licences (docs/LICENSING.md) were not read.

## 5. Web artifacts made in Rust: single-file HTML pages, dashboards, small web apps

### Takeaway
Self-contained HTML is ready now: a Rust template engine plus inlined CSS/JS produces a file that opens offline. ECharts (via `charming`) is the best size/feature trade-off at ~1.1 MB minified; Plotly embeds ~4.8 MB; Vega-Lite stack ~0.85 MB. Rust-to-WASM frameworks (Leptos, Dioxus, Yew) do not produce one standalone file out of the box.

### Cited Findings
**Templating and escaping**
- `minijinja` 3.1.0 (2026-11-07, 23 releases/12 mo, 55M downloads, Apache-2.0) — [crates.io/minijinja](https://crates.io/crates/minijinja); `askama` 0.16.1 (2026-09-04, compile-time templates, 71M downloads) — [crates.io/askama](https://crates.io/crates/askama); `maud` 0.28.0 (2026-12-13) — [crates.io/maud](https://crates.io/crates/maud); `tera` 2.4.0 (2026-09-11) — [crates.io/tera](https://crates.io/crates/tera); `html-escape` 0.3.1 (2026-11-08) — [crates.io/html-escape](https://crates.io/crates/html-escape).
- Sanitising user/LLM-supplied HTML: `ammonia` 4.2.6 (2026-12-05) — [crates.io/ammonia](https://crates.io/crates/ammonia). It has had 10 advisories including four in 2026 (mXSS via MathML, XSS via SVG `animate`/`set`, CSS `url` case-insensitivity, SVG/MathML mXSS on 2026-11-12) — [RUSTSEC-2026-0533](https://rustsec.org/advisories/RUSTSEC-2026-0533.html), [RUSTSEC-2026-0213](https://rustsec.org/advisories/RUSTSEC-2026-0213.html).
- Streaming HTML rewriter `lol_html` 3.0.3 (Cloudflare, 2026-10-28) — [crates.io/lol_html](https://crates.io/crates/lol_html).

**Inlining and minifying**
- `monolith` 2.12.0 (2026-11-02, CC0-1.0 on crates.io / 0BSD on GitHub; 15,679 stars) — [crates.io/monolith](https://crates.io/crates/monolith), [Y2Z/monolith](https://github.com/Y2Z/monolith). It "embeds CSS, image, and JavaScript assets" as data URLs so pages render "even when no network connection is available"; `-j` strips scripts; it is a "GUI/CLI tool and library" but its README does not document library use on local files — [monolith README](https://github.com/Y2Z/monolith). Its deps include `reqwest` and `html5ever` — [crates.io deps monolith 2.12.0](https://crates.io/crates/monolith/2.12.0/dependencies).
- `css-inline` 0.28.0 (2026-12-14; inlines CSS into `style` attributes, aimed at HTML email) — [crates.io/css-inline](https://crates.io/crates/css-inline).
- `lightningcss` 1.0.0-alpha.72 (2026-07-20; still alpha-numbered; MPL-2.0; 7,755 stars, 390 open) — [crates.io/lightningcss](https://crates.io/crates/lightningcss), [parcel-bundler/lightningcss](https://github.com/parcel-bundler/lightningcss).
- `oxc_minifier` 0.163.0 (2026-12-14; 60 releases/12 mo; MIT; oxc 23,900 stars) — [crates.io/oxc_minifier](https://crates.io/crates/oxc_minifier), [oxc-project/oxc](https://github.com/oxc-project/oxc). `swc_core` 87.0.1 (2026-12-15, 109 releases/12 mo) — [crates.io/swc_core](https://crates.io/crates/swc_core). Bundler `rolldown` 1.5.1 (2026-12-16, MIT) — [crates.io/rolldown](https://crates.io/crates/rolldown). `minify-html` 0.18.1 (2025-10-25) and `minify-js` 0.6.0 (2023-12-25, stale) — [crates.io/minify-html](https://crates.io/crates/minify-html), [crates.io/minify-js](https://crates.io/crates/minify-js).

**Interactive charts as HTML**
- `charming` 0.7.0 (2026-12-10; MIT OR Apache-2.0; 2,617 stars) — [crates.io/charming](https://crates.io/crates/charming). HtmlRenderer "offloads the actual rendering to user's web browser"; ImageRenderer "makes use of an embed deno_core engine" (feature `ssr`) to produce SVG/PNG; README does not say whether ECharts is CDN-loaded or inlined — [charming README](https://github.com/yuankunzhang/charming).
- `plotly` 0.14.1 (2026-02-15) — [crates.io/plotly](https://crates.io/crates/plotly). "By default, the Plotly JavaScript library and some MathJax components will always be included via CDN"; embedding needs the `plotly_embed_js` feature; static images need a WebDriver browser (`plotly_static`) or Kaleido — [plotly.rs README](https://github.com/plotly/plotly.rs).
- `vega_lite_4` 0.9.1 (2026-03-24, 36k downloads) — [crates.io/vega_lite_4](https://crates.io/crates/vega_lite_4).
- Inline JS sizes measured 2026-12-18 (minified / gzip -9): ECharts 6.1.0 1,121,883 / 367,900 B — [jsDelivr echarts](https://cdn.jsdelivr.net/npm/echarts/dist/echarts.min.js); Plotly 4.3.1 4,821,291 / 1,480,646 B — [jsDelivr plotly](https://cdn.jsdelivr.net/npm/plotly.js-dist-min/plotly.min.js); Vega 6.4.3 521,296 / 179,592 + Vega-Lite 6.5.0 257,954 / 81,775 + vega-embed 7.5.0 67,111 / 22,720 B — [vega](https://cdn.jsdelivr.net/npm/vega/build/vega.min.js), [vega-lite](https://cdn.jsdelivr.net/npm/vega-lite/build/vega-lite.min.js), [vega-embed](https://cdn.jsdelivr.net/npm/vega-embed/build/vega-embed.min.js).

**Static site generators and WASM UI frameworks**
- Zola: 17,677 stars, EUPL-1.2, pushed 2026-12-15; not published as a library on crates.io (`zola` crate is a 0.0.0 placeholder) — [getzola/zola](https://github.com/getzola/zola), [crates.io/zola](https://crates.io/crates/zola).
- `leptos` 0.8.23 (2026-10-31, 21,645 stars), `dioxus` 0.7.10 (2026-07-30, 40,193 stars), `yew` 0.23.0 (2026-03-10, 32,877 stars), `sycamore` 0.9.4 — [crates.io/leptos](https://crates.io/crates/leptos), [crates.io/dioxus](https://crates.io/crates/dioxus), [crates.io/yew](https://crates.io/crates/yew), [crates.io/sycamore](https://crates.io/crates/sycamore).
- Dioxus 0.7 SSG "works by running your app locally, querying the app for a sitemap" and caching HTML per page; pages are hydrated by the WASM bundle — [Dioxus SSG docs](https://dioxuslabs.com/learn/0.7/essentials/fullstack/static_site_generation/). A Nov-2026 issue reports `dx bundle --ssg` "silently skips prerendering in 0.7.10" — [boengai/csr-dev-tools#7](https://github.com/boengai/csr-dev-tools/issues/7).

### Inferences
- Recommended web-artifact pipeline: declarative JSON → `minijinja` (autoescape on) → inline a pinned, vendored ECharts or Vega bundle (never a CDN, since the container and often the viewer are offline) → optional `lightningcss`/`oxc_minifier` pass. `monolith` is designed for capturing remote pages and pulls an HTTP client; it is not the right tool for assembling local assets.
- Leptos/Dioxus/Yew require a separate `wasm32` build per artifact, which is unrealistic for an agent producing ad-hoc pages; plain HTML + vendored JS is the right abstraction. Not ready for this use.
- Nod must serve such HTML in a sandboxed iframe with a strict CSP, because "HTML requires inline scripts to be allowed" (charming) — and LLM-authored HTML should pass through `ammonia` only for untrusted fragments, given its 2026 mXSS history.

### Gaps
- Whether `charming`'s HtmlRenderer inlines ECharts was not established (README silent; source not read).
- No Rust crate was found that produces a single self-contained file from a Leptos/Dioxus build.

## 6. Motion and animation artifacts

### Takeaway
Animated GIF/APNG/WebP are ready in pure Rust. Lottie can be *written* as JSON with serde and *rendered* with `velato`, which is incomplete and GPU-oriented. Video without ffmpeg is possible but awkward: `rav1e` (AV1, pure Rust) or `openh264` (Cisco C source) plus a Rust muxer (`muxide`, `webm`). Rust manim-likes (`ranim`) are WIP and call ffmpeg. Verdict: GIF/APNG ready; Lottie and video promising; scene-description video engines not ready.

### Cited Findings
- `gif` 0.14.2 (2026-04-09, 214M downloads, MIT OR Apache-2.0) — [crates.io/gif](https://crates.io/crates/gif); `png` 0.18.1 (2026-02-14, image-rs) — [crates.io/png](https://crates.io/crates/png); `image-webp` 0.2.5 (2026-12-02) — [crates.io/image-webp](https://crates.io/crates/image-webp); `apng` 0.3.4 (2024-02-14, stale) — [crates.io/apng](https://crates.io/crates/apng).
- `gifski` 1.34.0 (2025-07-13; **AGPL-3.0-or-later**; 5,743 stars) — [crates.io/gifski](https://crates.io/crates/gifski), [ImageOptim/gifski](https://github.com/ImageOptim/gifski); ffmpeg is only an optional dependency — [crates.io deps gifski 1.34.0](https://crates.io/crates/gifski/1.34.0/dependencies).
- Animated WebP via `webp-animation` 0.10.0 binds C libwebp — [crates.io/webp-animation](https://crates.io/crates/webp-animation); libwebp had a heap overflow (CVE-2023-4863) — [RUSTSEC-2023-0061](https://rustsec.org/advisories/RUSTSEC-2023-0061.html).
- `velato` 0.13.0 (2026-12-07; Linebender; 164 stars) — [crates.io/velato](https://crates.io/crates/velato). Missing: text, image embedding, stroke dash, most layer effects, split rotations/positions; renders into a `vello::Scene`; "We are working towards correctness, but there are missing features" — [velato README](https://github.com/linebender/velato). Lottie preview JS `lottie-web` 5.13.0 is 305,704 B minified (76,040 gzip), measured 2026-12-18 — [jsDelivr lottie-web](https://cdn.jsdelivr.net/npm/lottie-web/build/player/lottie.min.js).
- `rlottie` 0.5.4 binds Samsung's C++ rlottie — [crates.io/rlottie](https://crates.io/crates/rlottie); `lottie-rs` 0.2.18 is GPL-3.0 with 220 downloads — [crates.io/lottie-rs](https://crates.io/crates/lottie-rs).
- Video encoders: `rav1e` 0.8.1 (2025-06-16, BSD-2-Clause, 4,177 stars) — [crates.io/rav1e](https://crates.io/crates/rav1e); `openh264` 0.9.10 (2026-11-10, BSD-2) — [crates.io/openh264](https://crates.io/crates/openh264); openh264 decoder heap overflow — [RUSTSEC-2025-0008](https://rustsec.org/advisories/RUSTSEC-2025-0008.html); `less-avc` 0.1.6 (lossless-only H.264, 2026-12-07) — [crates.io/less-avc](https://crates.io/crates/less-avc).
- Muxers: `muxide` 0.5.0 (2026-10-19, 10 releases/12 mo, 85 stars, 0 open) — [crates.io/muxide](https://crates.io/crates/muxide); `mp4` 0.14.0 (2023-08-01, stale) — [crates.io/mp4](https://crates.io/crates/mp4); `webm` 2.2.1 (2026-08-25, wraps libwebm C++) — [crates.io/webm](https://crates.io/crates/webm). `ffmpeg-sidecar` 2.7.1 (2026-11-27) drives an ffmpeg binary — [crates.io/ffmpeg-sidecar](https://crates.io/crates/ffmpeg-sidecar).
- `ranim` 0.2.1 (2026-05-28; 669 stars): "inspired by manim and JAnim"; "Ranim is now WIP… the apis are unstable"; uses ffmpeg from PATH or "will automatically download ffmpeg" — [crates.io/ranim](https://crates.io/crates/ranim), [AzurIce/ranim](https://github.com/AzurIce/ranim).
- Frame rendering on CPU: `vello_cpu` 0.5.0, `tiny-skia` 0.12.0, `resvg` 0.51.0 (section 2).

### Inferences
- Simplest robust motion artifact: render frames with `resvg`/`vello_cpu` from an SVG scene description, encode GIF (MIT `gif` + quantiser) or APNG. Avoid gifski in a shipped binary unless Nod accepts AGPL obligations.
- MP4 that plays everywhere needs H.264; that means `openh264` (Cisco C, BSD) or ffmpeg. AV1 via rav1e is pure Rust but slow on CPU and less universally playable (UNVERIFIED performance in this session).
- Animated SVG/CSS needs no crate; it's text the agent writes and browsers preview natively.

### Gaps
- rav1e encode speed for a 10-second 720p clip on CPU was not measured or found.
- `ranim`'s ability to render headless without a GPU was not established.

## 7. Image generation: AI models from Rust and procedural art

### Takeaway
Running Stable Diffusion-class models from Rust exists (candle, burn, ort, diffusers-rs), but in a CPU-only container it is slow and heavy; candle's own FAQ asks for a >8 GB GPU, and FLUX.1-schnell is 12B parameters. Calling an external image API is the practical route. Procedural/generative art (noise, patterns, SVG generators) is cheap and ready.

### Cited Findings
- `candle-core`/`candle-transformers` 0.11.1 (2026-10-31; 21,566 stars, 1,120 open) — [crates.io/candle-core](https://crates.io/crates/candle-core), [huggingface/candle](https://github.com/huggingface/candle). The candle SD example supports "Stable Diffusion v1.5, v2.1, as well as Stable Diffusion XL 1.0, and Turbo"; `--cpu` works but is "much slower"; FAQ: "requires a GPU with more than 8GB of memory" — [candle SD example](https://github.com/huggingface/candle/tree/main/candle-examples/examples/stable-diffusion).
- `burn` 0.22.1 (2026-10-20, 16,484 stars) — [crates.io/burn](https://crates.io/crates/burn); `ort` 2.0.0-rc.15 (section 4).
- `diffusers` 0.3.1 (diffusers-rs, 2023-05-31; repo last push 2024-04-04; libtorch-based) — [crates.io/diffusers](https://crates.io/crates/diffusers), [LaurentMazare/diffusers-rs](https://github.com/LaurentMazare/diffusers-rs).
- C++ alternative `stable-diffusion.cpp` (8,373 stars, MIT, pushed 2026-12-18) — [leejet/stable-diffusion.cpp](https://github.com/leejet/stable-diffusion.cpp); `wasmedge_stable_diffusion` 0.4.0 (2026-12-02) — [crates.io/wasmedge_stable_diffusion](https://crates.io/crates/wasmedge_stable_diffusion).
- FLUX.1 [schnell]: "a 12 billion parameter rectified flow transformer", Apache-2.0, "can be used for personal, scientific, and commercial purposes"; sample code targets CUDA/MPS — [black-forest-labs/FLUX.1-schnell](https://huggingface.co/black-forest-labs/FLUX.1-schnell).
- Procedural: `noise` 0.9.0 (2024-03-23, stale, 1,096 stars) — [crates.io/noise](https://crates.io/crates/noise); `fastnoise-lite` 1.1.1 (2024-03-05) — [crates.io/fastnoise-lite](https://crates.io/crates/fastnoise-lite); `nannou` 0.20.0 (2026-06-22, creative-coding framework, windowed/GPU) — [crates.io/nannou](https://crates.io/crates/nannou); `plottery_lib` 0.23.7 (2026-12-17, pen-plotter generative art) — [crates.io/plottery_lib](https://crates.io/crates/plottery_lib).

### Inferences
- Recommendation: AI image generation should be an external-API tool, not part of the artifact binary. Even SD-Turbo on CPU adds GBs of weights and minutes per image (timing UNVERIFIED), and SD/SDXL weight licences (OpenRAIL family) were not checked here.
- Procedural art (noise backgrounds, patterns, generative posters) composes with the SVG/resvg path in section 2 and needs no new heavy dependency.

### Gaps
- No CPU benchmark for SD-Turbo/SDXL-Turbo in candle was found. SD 1.5/SDXL/SD-Turbo licence terms not verified.

## 8. Security posture across candidate crates (RustSec, unsafe, C deps)

### Takeaway
Most candidate crates have no RustSec advisories. The ones to watch: `lettre` (11 in 2026; avoid), `ammonia` (4 mXSS/XSS in 2026; keep current), bundled SQLite (fixed in rusqlite ≥0.41), `zip` (many 2026 extraction advisories; matters only for reading), and unmaintained `ttf-parser`/`rustybuzz` (pulled in by Typst 0.15 and mmdr), `xml-rs` (pulled by `gpx`), `audiopus_sys`.

### Cited Findings
- No advisories found in `rustsec/advisory-db` (HEAD 2026-12-18) for: epub-builder, spreadsheet-ods, typst, resvg/usvg, svg, tiny-skia, vello, layout-rs, merman, mermaid-rs-renderer, svgbob, geojson, gpx, kml, geo, staticmap, hound, symphonia, flacenc, piper-rs, gif, gifski, png, image-webp, rav1e, mp4, muxide, stl_io, gltf, threemf, qrcode, fast_qr, rxing, rss, atom_syndication, utoipa, schemars, nbformat, mail-builder, midly, genanki-rs, passes, pkpass, ico, subsetter, monolith, lightningcss, oxc, swc_core, charming, plotly, leptos, dioxus, yew, askama, maud, minijinja, tera, velato, candle-core, burn, ort, noise — [rustsec/advisory-db](https://github.com/rustsec/advisory-db) (directory scan of `crates/`).
- `image` has two old advisories (2019, 2020 unsound) — [RUSTSEC-2020-0073](https://rustsec.org/advisories/RUSTSEC-2020-0073.html).
- `zip` has 9 advisories, 8 in Oct 2026, all about extraction/reading (symlink escape, SUID bits, AES auth) — e.g. [RUSTSEC-2026-0546](https://rustsec.org/advisories/RUSTSEC-2026-0546.html).
- `quick-xml` 2026 advisories are DoS (quadratic duplicate-attribute check; unbounded namespace allocation in `NsReader`) — [RUSTSEC-2026-0194](https://rustsec.org/advisories/RUSTSEC-2026-0194.html), [RUSTSEC-2026-0195](https://rustsec.org/advisories/RUSTSEC-2026-0195.html).
- Unmaintained informational advisories: `ttf-parser` (alternative: `skrifa`) — [RUSTSEC-2026-0192](https://rustsec.org/advisories/RUSTSEC-2026-0192.html); `rustybuzz` (alternative: `harfrust`) — [RUSTSEC-2026-0206](https://rustsec.org/advisories/RUSTSEC-2026-0206.html); `xml-rs` — [RUSTSEC-2022-0048](https://rustsec.org/advisories/RUSTSEC-2022-0048.html).
- C/C++ code by kind: SQLite (rusqlite bundled), LAME (mp3lame-encoder), libvorbis, libopus, libwebp (webp-animation), OpenH264, libwebm (webm), ONNX Runtime (ort), libtorch (diffusers), XeTeX (tectonic), deno_core/V8 (charming `ssr`) — from each crate's dependency list on crates.io and READMEs cited above.
- Licence hazards for a shipped binary: gifski AGPL-3.0, mp3lame-encoder LGPL-3.0, shine-rs LGPL-2.0, lottie-rs GPL-3.0, Piper engine GPL-3.0, lightningcss/epub-builder/symphonia MPL-2.0 (file-level copyleft), merman ELK feature EPL-2.0 — crates.io pages cited above.

### Inferences
- For Nod's single tool binary, a pure-Rust core (Typst, resvg, merman, qrcode, gif/png, epub-builder, mail-builder, geojson/kml, nbformat, minijinja) keeps C code limited to SQLite, which is already the dominant C dependency in the Rust ecosystem.
- Run `cargo deny` with the unmaintained-advisory list allowed explicitly for `ttf-parser`/`rustybuzz` until Typst migrates, rather than silently ignoring.

### Gaps
- GitHub Security Advisories (GHSA) were not separately queried beyond what RustSec mirrors.
- Per-crate `unsafe` counts (cargo-geiger) were not gathered (would require running tools).

## 9. Usefulness to everyday users and how Nod's Artifacts page could preview each kind

### Takeaway
Everything that is SVG, PNG, GIF/APNG/WebP, HTML, PDF or plain text previews natively in a browser. EPUB, GeoJSON/GPX/KML, 3D, Lottie, MIDI, `.ipynb`, SQLite and `.eml` need either a JS viewer or a server-side conversion to HTML/SVG/PNG for preview.

### Cited Findings
- Browser-native previews (no extra JS): SVG diagrams/posters/QR codes, PNG/GIF/APNG/WebP, HTML dashboards, MP4 (H.264)/WebM video, WAV/MP3/OGG audio — general web platform behaviour (no single source fetched; standard `<img>`, `<video>`, `<audio>` support).
- JS-viewer sizes measured 2026-12-18 for kinds that need one: model-viewer 1.07 MB (3D) — [jsDelivr](https://cdn.jsdelivr.net/npm/@google/model-viewer/dist/model-viewer.min.js); lottie-web 0.31 MB — [jsDelivr](https://cdn.jsdelivr.net/npm/lottie-web/build/player/lottie.min.js); mermaid.js 2.66 MB (unneeded if merman pre-renders SVG) — [jsDelivr](https://cdn.jsdelivr.net/npm/mermaid/dist/mermaid.min.js).

### Inferences
- Likely everyday requests, highest first (judgment): flowchart/mind-map/timeline/Gantt image; QR code (Wi-Fi, link, contact); invoice/receipt/certificate/flyer; offline interactive chart or dashboard; route file for a hike or trip (GPX/KML) with a map preview; e-book of notes or a story (EPUB); email draft file; narrated audio summary; animated GIF/sticker; flashcard deck; spreadsheet in ODF; 3D-printable STL; MIDI melody.
- Preview strategy for Nod: produce a companion preview (SVG or PNG) server-side for every non-browser-native kind — e.g. GPX → `geo-svg` outline, EPUB → cover + first chapter HTML, `.ipynb` → HTML, SQLite → table summary — so the Artifacts page never needs heavy viewers.

### Gaps
- I found no Reddit/users.rust-lang.org discussions within budget specifically about epub-builder, genanki-rs or kml; user sentiment for those is unverified.
