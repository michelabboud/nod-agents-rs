# nod-artifacts dependency pins (vetting addendum)

*2026-12-18. Addendum to `2026-12-18-rust-artifact-crates-discovery.md`, which holds the vetting (maintenance, user feedback, advisories, licences) for every crate below. This file records the exact pins, where they differ from the report, and the gate.*

## Pins

| Crate | Pin | Use | Note |
|---|---|---|---|
| typst, typst-pdf, typst-assets (fonts) | =0.15.1 | PDF and templates | typst-assets embeds Typst's default fonts so the tool works without system fonts |
| comrak | =1.4.0, no default features | Markdown | ≥1.3.0 carries the fixes for the five 2026 GitHub-only advisories |
| maud | =0.28.0 | HTML | compile-time templates, always escapes |
| rust_xlsxwriter | =0.106.0 | XLSX writing | |
| calamine | =0.40.0 | reading spreadsheets in `inspect` (limits) | ≥0.40 carries RUSTSEC-2026-0436 and -0628 fixes |
| csv | =1.4.0 | CSV | |
| docx-rs | =0.4.22 | DOCX writing | write only; see the zip note below |
| charts-rs | =2.7.0 | charts | single maintainer; plotters is the backup |
| resvg | =0.51.0 | SVG to PNG | moved to harfrust/skrifa |
| merman | =0.12.5, `default-features = false`, features all-diagrams, svg, layout-cytoscape, layout-dagre | diagrams | **differs from the report:** the default features include `layout-elk`, which pulls in the EPL-2.0 `merman-elk-layered`; it is switched off |
| image | =0.25.10, png, jpeg, webp, gif only | images | pure-Rust decoders only |
| fast_image_resize | =6.2.0 | resizing | |
| qrcode | =0.15.0 | QR codes | |
| gif | =0.14.2 | animated GIF | |
| zip | =9.10.0, deflate only | archives, EPUB | ≥9.0.5 carries the 2026 extraction fixes; the tool only writes archives |
| tar | =0.4.47 | archives | |
| flate2 | 1.1.11 | gzip | |
| icalendar | =0.17.17 | calendar files | |
| mail-builder | =2.0.2 | email drafts | `lettre` avoided (11 advisories in 2026) |
| geojson | =1.0.0 | maps | GPX and KML are written in-house (the `gpx` crate is stale, `kml` adds little) |
| rusqlite | =0.43.0, bundled | SQLite files | **differs from the report (0.44):** the workspace already links `libsqlite3-sys` 0.40 through `whatsapp-rust`, and only one SQLite may be linked; 0.43 uses 0.40, which is past the October 2026 SQLite CVE fix (≥0.39) |
| lopdf | =0.48.0 | PDF checks in `inspect` and in tests | two GitHub-only high-severity advisories have no stated fix version; it only parses under the process limits |
| hayro | =0.10.0 | PDF page previews in `inspect` | |
| quick-xml | =0.42.0 | text of Word and PowerPoint parts in `inspect` | **added with task 10:** tafia/quick-xml, MIT, 650M downloads, latest stable (2026-08-22), releases in May, June and August 2026; both 2026 advisories (RUSTSEC-2026-0194 and 0195, denial of service) are patched from 0.41.0; already in the lockfile through `docx-rs`, so no new code enters the build. `roxmltree` was the alternative; quick-xml's streaming reader stops early once the text cap is reached instead of building the whole tree |
| schemars | =1.2.3 | JSON Schemas for `nod-artifacts schema` | **not in the report:** GREsau/schemars, MIT, 791M downloads, 3 releases in 2026, no RustSec advisory |
| serde_path_to_error | 0.1.20 | the JSON path of a bad spec field | already in the lockfile through axum |
| libc | 0.2 | `setrlimit` | the Rust project's own crate |
| rpptx | =0.16.0 (`default-template`, `system-fonts`) | the `pptx` kind | **added with task 8, after a spike:** tensorbee/rdocx, MIT/Apache-2.0, latest stable 0.16.0 (crates.io, checked 2026-12-18, published 2026-12-15), no RustSec advisory, but young: created July 2026, 2,776 downloads in total, so it is pinned exactly and the Python path stays as the fallback. The spike against ppt-rs 0.2.39 decided it: rpptx decks converted cleanly in LibreOffice and read back whole with python-pptx (slides, text, table, picture, charts, notes); ppt-rs dropped underscores and asterisks from literal text, lost a subtitle and a table, and does not build without its PDF feature, and it carries an open bug where PowerPoint rejects its `core.xml` date. `system-fonts` is there only so `oxml-layout` compiles once typst turns on fontdb's `fs` feature; the tool never asks rpptx to render. rpptx runs on its own 64 MiB-stack thread. Not yet opened in PowerPoint itself (no Windows/macOS host here) |

**Dropped:** `epub-builder` — it depends on `zip` 6.0, which carries nine 2026 advisories with no update path; EPUB is written in-house on top of `zip` 9.10.

## Gate

`cargo deny --manifest-path crates/nod-artifacts/Cargo.toml check --config crates/nod-artifacts/deny.toml` passes: advisories, bans, licences and sources all ok on 2026-12-18. Every ignored advisory in `deny.toml` names the crate that pulls it in and why it is unreachable from the tool (unmaintained-only notices under typst; `quick-xml` 0.38 inside typst's bibliography code, which never sees spec input; `zip` 8.6 inside `docx-rs`, whose reading path the tool never calls). Licences are limited to permissive ones plus file-level MPL-2.0 used unmodified; engines that embed a JavaScript runtime or a browser, and the C WebP/JPEG codecs, are banned.
