# Rust crates for Markdown and HTML (artifact toolchain), surveyed 2026-12-18

Method note: all versions, dates, download counts, release counts, owners and reverse-dependency counts come from the crates.io JSON API (`https://crates.io/api/v1/crates/<name>`, `/versions`, `/owner_user`, `/reverse_dependencies`), queried on 2026-12-18. Stars, open-issue counts (GitHub counts issues + PRs together) and last-push dates come from the GitHub REST API (`api.github.com/repos/<owner>/<repo>`) on the same day. Advisories come from the RustSec advisory-db repository (`github.com/rustsec/advisory-db/tree/main/crates/<name>`) and each repo's GitHub Security Advisories endpoint. "Releases in 24 months" = non-yanked versions published since 2024-12-18. "90-day downloads" = crates.io `recent_downloads`. Nothing was installed or run. Short URL forms used below: `crates.io/crates/X` for the API-backed crates.io facts, `github.com/O/R` for GitHub API facts, `rustsec/crates/X/ID` = `https://github.com/rustsec/advisory-db/blob/main/crates/X/ID.md`.

## 1. Markdown parsing and rendering to HTML

### Takeaway
Two serious, actively maintained choices: **comrak** (full CommonMark 0.31.2 + GFM spec pass, mutable AST, CommonMark formatter round-trip, by far the richest extension set, used by crates.io/docs.rs/GitLab; but a 2026 run of five DoS advisories on untrusted input) and **pulldown-cmark** (fastest, streaming event iterator, no AST, no GFM autolink-literal, ~250M downloads, rustdoc/mdBook; two 2026 DoS advisories confined to the opt-in wikilinks option). For an agent tool that builds and edits documents, comrak is the first choice and pulldown-cmark the backup. markdown-rs (`markdown` 1.0.0) is spec-perfect and 100% safe Rust but has had no release or push since 2025-04-23.

### Cited Findings

**comrak**
- Latest 1.4.0, released 2026-12-09; 1.0.0 released 2026-11-17 (MSRV 1.89); 37 releases in the last 24 months (1.1.0 2026-11-20, 1.2.0 2026-11-23, 1.3.0 2026-12-03); total downloads 12,305,952, 90-day 4,404,401; license BSD-2-Clause; 365 reverse dependencies (incl. askama_shared, nickel-lang-core, miniserve, kreuzberg) — [crates.io/crates/comrak](https://crates.io/crates/comrak)
- crates.io owners: kivikakk, gjtorikian, digitalmoksha (3 people) — [crates.io/crates/comrak](https://crates.io/crates/comrak); the README names Asherah Connor (kivikakk) as the contact and security reporting point — [GitHub kivikakk/comrak](https://github.com/kivikakk/comrak)
- GitHub: 1,763 stars, 12 open issues+PRs, last push 2026-12-16 — [github.com/kivikakk/comrak](https://github.com/kivikakk/comrak)
- "Compliant with CommonMark 0.31.2 by default"; badges show CommonMark 652/652 and GFM 670/670 passing — [comrak README](https://github.com/kivikakk/comrak)
- GFM extensions: autolinks, strikethrough, tables, task lists; the tagfilter extension was removed in 0.56.0. Comrak-only extensions (all off by default): alerts, attributes, block directives, CJK-friendly emphasis, description lists, emoji shortcodes, footnotes, front matter, greentext, grid tables, header IDs, highlight, inline footnotes, insert, math, multi-line blockquotes, Obsidian block IDs/callouts/comments, Phoenix HEEx, spoilers, subscript, subtext, superscript, underline, wikilinks — [comrak README](https://github.com/kivikakk/comrak)
- AST is arena-allocated (`typed_arena`) with `RefCell` nodes, mutable via `data_mut()`; outputs HTML, XML and CommonMark ("promised to re-parse to the same AST"), with `--width`, `--list-style` options; `create_formatter` customizes HTML — [comrak README](https://github.com/kivikakk/comrak)
- Raw HTML and dangerous links are scrubbed by default; the `unsafe` option allows them and the README recommends pairing it with `ammonia` — [comrak README](https://github.com/kivikakk/comrak)
- Syntax highlighting via `SyntaxHighlighterAdapter`, with a built-in `SyntectAdapter` — [comrak README](https://github.com/kivikakk/comrak)
- Named users: crates.io, docs.rs, lib.rs, GitLab, Deno (`deno_doc`), Reddit (a fork), Lockbook, Markview; bindings: Ruby Commonmarker, Elixir MDEx, Python, JS/WASM — [comrak README](https://github.com/kivikakk/comrak)
- RustSec: RUSTSEC-2021-0026 (XSS, case-sensitive `data:`/`javascript:` matching, fixed 0.9.1) and RUSTSEC-2021-0063 (XSS via entity-encoded schemes, fixed 0.10.1) — [rustsec 2021-0026](https://github.com/rustsec/advisory-db/blob/main/crates/comrak/RUSTSEC-2021-0026.md), [rustsec 2021-0063](https://github.com/rustsec/advisory-db/blob/main/crates/comrak/RUSTSEC-2021-0063.md)
- GitHub Security Advisories (published): GHSA-8hqf-xjwp-p67v quadratic parsing, GHSA-xxmq-4vph-956w excessive output, GHSA-5r3x-p7xx-x6q5 unvalidated AST data (all 2023-03-28, fixed 0.17.0); **2026**: GHSA-xg9p-p4jc-c46g (high, 2026-09-06) "GFM autolink extension can crash the process or hang it on small untrusted Markdown", fixed 0.55.0; GHSA-j7hq-qg5v-47jq (high, 2026-10-25) "Table rendering to HTML (and XML) is quadratic in the number of columns", fixed 0.58.0; GHSA-7f8r-4rh5-vr5h (medium, 2026-11-23) quadratic time on escaped pipes in a table cell, fixed 1.2.0; GHSA-3cq8-vvcj-gq29 (medium, 2026-12-03) unmatched HEEx braces quadratic, fixed 1.3.0; GHSA-4ph3-gfgp-5p93 (medium, 2026-12-03) "format_commonmark: an entity in a link URL, or a lone CR in a code block, reads back as a different document (HTML injection when rendered unsafely)", fixed 1.3.0 — [github.com/kivikakk/comrak security advisories](https://github.com/kivikakk/comrak/security/advisories). None of these 2026 GHSAs appears in the RustSec advisory-db directory for comrak as of 2026-12-18 (only the two 2021 entries) — [advisory-db crates/comrak](https://github.com/rustsec/advisory-db/tree/main/crates/comrak), so `cargo audit` alone would not flag them.
- Comrak is a near 1:1 port of cmark-gfm; its author said it was ~1.9x cmark's runtime while pulldown-cmark ran faster than cmark; downside "not idiomatic Rust (so many RefCell)" and "any bug in cmark-gfm is likely to be reproduced" (dated: original 2017 announcement era) — [users.rust-lang.org release thread](https://users.rust-lang.org/t/release-comrak-commonmark-gfm-compatible-markdown-parser/10340), [CommonMark forum](https://talk.commonmark.org/t/release-comrak-commonmark-gfm-compatible-parser-in-rust/2410)
- Forum user view: comrak "gives access to an AST" but "not very rusty" API; pulldown-cmark "seems very fast … commonly used", but "anything not implemented in the default Event iterator is lost" (2021 thread) — [users.rust-lang.org "Extensible markdown parser?"](https://users.rust-lang.org/t/extensible-markdown-parser/66259)

**pulldown-cmark**
- Latest 0.13.6, released 2026-10-30 (0.13.5 2026-10-21, 0.13.0 2025-02-12); 7 releases in 24 months; total downloads 249,844,312, 90-day 94,134,665; MIT; MSRV 1.71.1; 2,391 reverse deps (incl. clap_derive, askama_derive, prost-build, deno_lint, iced_widget, mdbook-html) — [crates.io/crates/pulldown-cmark](https://crates.io/crates/pulldown-cmark)
- crates.io owners: marcusklaas, raphlinus, Martin1887; README says development since 2023 is led by Martín Pozo, Michael Howell, Roope Salmi and Martin Geisler; contributors must disclose LLM-generated content — [pulldown-cmark README](https://github.com/pulldown-cmark/pulldown-cmark)
- GitHub (repo moved to pulldown-cmark/pulldown-cmark): 2,778 stars, 96 open issues+PRs, last push 2026-11-30 — [github.com/pulldown-cmark/pulldown-cmark](https://github.com/pulldown-cmark/pulldown-cmark)
- Goal "100% compliance with the CommonMark spec"; "pure Rust with no unsafe blocks (except in the opt-in SIMD feature)"; "Fast; a bare minimum of allocation and copying"; copy-on-write text slices of the source — [pulldown-cmark README](https://github.com/pulldown-cmark/pulldown-cmark)
- Options in 0.13.6: DEFINITION_LIST, FOOTNOTES (+OLD_FOOTNOTES), GFM (`[!NOTE]` alerts), HEADING_ATTRIBUTES, MATH (emits TeX events, not rendered), PLUSES_DELIMITED_METADATA_BLOCKS, YAML_STYLE_METADATA_BLOCKS, SMART_PUNCTUATION, STRIKETHROUGH, SUBSCRIPT, SUPERSCRIPT, TABLES, TASKLISTS, WIKILINKS. No GFM autolink-literal flag is listed — [docs.rs Options](https://docs.rs/pulldown-cmark/latest/pulldown_cmark/struct.Options.html). The README on main also mentions a "Highlight (`==text==`)" extension not in the 0.13.6 docs list (likely unreleased) — [README](https://github.com/pulldown-cmark/pulldown-cmark)
- RustSec: RUSTSEC-2026-0414 (2026-10-18, DoS, exponential event growth with `ENABLE_WIKILINKS`; 112 bytes yield 327,676 events; fixed 0.13.5) and RUSTSEC-2026-0433 (2026-10-28, quadratic nested image wikilinks; fixed 0.13.6). Both: "The option is off by default. Parsing without it is not affected", but `Options::all()` enables it — [rustsec 2026-0414](https://github.com/rustsec/advisory-db/blob/main/crates/pulldown-cmark/RUSTSEC-2026-0414.md), [rustsec 2026-0433](https://github.com/rustsec/advisory-db/blob/main/crates/pulldown-cmark/RUSTSEC-2026-0433.md)
- No published GitHub Security Advisories on the repo (API returned none) — [github.com/pulldown-cmark/pulldown-cmark](https://github.com/pulldown-cmark/pulldown-cmark/security/advisories)
- Rustdoc moved from hoedown to pulldown-cmark; pulldown-cmark returns offsets into the source rather than copying strings (why it is fast) — [users.rust-lang.org thread](https://users.rust-lang.org/t/extensible-markdown-parser/66259), [comrak release thread](https://users.rust-lang.org/t/release-comrak-commonmark-gfm-compatible-markdown-parser/10340)
- Rule of thumb from markdown-it-rust README: "if you want to get result fast, use pulldown-cmark; if you want to render GFM exactly like github, use comrak; if you want to define your own syntax … use this library" — [markdown-it-rust](https://github.com/markdown-it-rust/markdown-it)

**markdown-rs (`markdown` crate)**
- Latest 1.0.0, released 2025-04-23 (alpha.22 2025-01-30, alpha.23 2025-02-28); 4 releases in 24 months, none since 2025-04-23; total downloads 21,335,727, 90-day 10,921,910; MIT; 258 reverse deps (godot-macros, mdxjs, mdq, gpui-component) — [crates.io/crates/markdown](https://crates.io/crates/markdown)
- GitHub: 1,604 stars, 111 open issues+PRs, last push 2025-04-23 (20 months before this survey) — [github.com/wooorm/markdown-rs](https://github.com/wooorm/markdown-rs)
- Claims 100% CommonMark, 100% GFM and MDX, plus frontmatter and math; 2,300+ tests, 100% coverage, fuzzing; "100% safe Rust, also 100% safe HTML by default"; exposes mdast via `to_mdast` with positions; recommends capping input (mentions 500 kB) and processing in a separate thread since large inputs or many unclosed constructs can cause slowdowns or crashes; initial development funded by Vercel; one maintainer (Titus Wormer) — [markdown-rs README](https://github.com/wooorm/markdown-rs)
- RUSTSEC-2022-0044 (unmaintained, for the old 0.3 crate) was withdrawn 2025-04-28 after 1.0.0 — [rustsec 2022-0044](https://github.com/rustsec/advisory-db/blob/main/crates/markdown/RUSTSEC-2022-0044.md)
- The mdast → Markdown serializer `mdast_util_to_markdown` is 0.0.2 (2025-04-23), 54,989 downloads — [crates.io/crates/mdast_util_to_markdown](https://crates.io/crates/mdast_util_to_markdown)

**markdown-it (Rust port)**
- 0.6.1, 2024-07-07; 0 releases in 24 months; 457,534 downloads; 121 stars; last push 2024-07-07 — [crates.io/crates/markdown-it](https://crates.io/crates/markdown-it), [github.com/markdown-it-rust/markdown-it](https://github.com/markdown-it-rust/markdown-it)

**Front-matter helpers**
- gray_matter 0.3.2 (2025-07-10), 1,207,952 downloads, MIT; pulldown-cmark-frontmatter 0.4.0 (2024-09-16), 23,070 downloads — [crates.io/crates/gray_matter](https://crates.io/crates/gray_matter), [crates.io/crates/pulldown-cmark-frontmatter](https://crates.io/crates/pulldown-cmark-frontmatter)

### Inferences
- comrak fits a declarative-spec tool best: build an AST from JSON, mutate it, emit HTML and normalized CommonMark from one model. pulldown-cmark has no tree; you would build Event streams (fine for generation, awkward for edits).
- comrak's five 2026 DoS GHSAs show active fuzzing/auditing and fast fixes (each patched within the same release train), but also that untrusted-input hardening is still converging. Pin `>= 1.3.0` (better: 1.4.0), and still apply input-size caps and a wall-clock timeout in the tool. Because RustSec lacks these GHSAs, add GitHub advisory checks (e.g. `cargo deny` with GHSA sources / Dependabot) rather than trusting `cargo audit` alone.
- For pulldown-cmark, never use `Options::all()` on untrusted input; enumerate options.
- markdown-rs: strongest correctness claims, but 20 months without a push and 111 open issues/PRs is a maintenance risk; treat as tertiary.

### Gaps
- Head-to-head current (2026) benchmarks comrak 1.x vs pulldown-cmark 0.13: none found; the speed figures above are old (2017-era) — UNVERIFIED for today.
- pulldown-cmark's exact CommonMark spec-test pass count for 0.13.6: not stated on the pages fetched.
- comrak GitHub contributor count / bus factor beyond the 3 crates.io owners: not checked.
- No Reddit threads found comparing them in 2025–2026.

## 2. Markdown generation, formatting, normalizing, linting

### Takeaway
For generating Markdown from structured data, the best path is to build a comrak AST and call its CommonMark formatter (note GHSA-4ph3 fixed in 1.3.0 for round-trip fidelity). Backup: pulldown-cmark-to-cmark (event stream → Markdown, very widely used). For linting/normalizing, rumdl is the active Rust option; dprint-plugin-markdown is a formatter library. For HTML → Markdown, htmd is the clear leader.

### Cited Findings
- comrak CommonMark output re-parses to the same AST, configurable width/list style — [comrak README](https://github.com/kivikakk/comrak); fidelity bug GHSA-4ph3-gfgp-5p93 (entity in link URL / lone CR in code block read back as a different document, HTML injection if rendered unsafely), fixed 1.3.0 — [comrak advisories](https://github.com/kivikakk/comrak/security/advisories)
- pulldown-cmark-to-cmark 23.0.3 (2026-11-17), 11 releases in 24 months, 116,816,441 downloads (90-day 46,210,454), Apache-2.0; owner/repo Byron/pulldown-cmark-to-cmark, 64 stars, 10 open issues+PRs, last push 2026-12-07 — [crates.io/crates/pulldown-cmark-to-cmark](https://crates.io/crates/pulldown-cmark-to-cmark), [github.com/Byron/pulldown-cmark-to-cmark](https://github.com/Byron/pulldown-cmark-to-cmark)
- dprint-plugin-markdown 0.31.1 (2026-12-09), 26 releases in 24 months, 1,085,501 downloads, MIT, 61 stars — [crates.io/crates/dprint-plugin-markdown](https://crates.io/crates/dprint-plugin-markdown), [github.com/dprint/dprint-plugin-markdown](https://github.com/dprint/dprint-plugin-markdown)
- rumdl "A fast Markdown linter and formatter written in Rust", 0.4.2 (2026-12-11), 404 releases since 2024-12-18 (first published 2025-02-28), 141,142 downloads, MIT — [crates.io/crates/rumdl](https://crates.io/crates/rumdl)
- mdformat (Rust) 0.2.1 (2026-06-05), 2,276 downloads — [crates.io/crates/mdformat](https://crates.io/crates/mdformat)
- markdown-table-formatter 0.3.0 (2023-11-02), 40,990 downloads (a comrak dependent) — [crates.io/crates/markdown-table-formatter](https://crates.io/crates/markdown-table-formatter)
- HTML → Markdown: htmd 0.8.0 (2026-12-16), 18 releases in 24 months, 16,520,097 downloads (90-day 12,158,301), Apache-2.0, 466 stars, 3 open issues+PRs, 160 reverse deps (langchain-rust, smolagents-rs, mdka) — [crates.io/crates/htmd](https://crates.io/crates/htmd), [github.com/letmutex/htmd](https://github.com/letmutex/htmd); html2md 0.2.17 (2026-08-20) is **GPL-3.0+** — [crates.io/crates/html2md](https://crates.io/crates/html2md); mdka 3.3.0 (2026-10-06), 138,596 downloads, Apache-2.0 — [crates.io/crates/mdka](https://crates.io/crates/mdka)

### Inferences
- The declarative JSON → AST → comrak `format_commonmark` design gives normalized, spec-valid Markdown for free and avoids hand-escaping (the #1 source of broken Markdown from agents). Tables are first-class comrak nodes, so "table generation" needs no separate crate.
- rumdl's release velocity (404 versions in < 2 years) suggests an unstable API; use it as a CLI-style check, not a library dependency (inference).
- Avoid html2md for licensing (GPL) in a shipped binary.

### Gaps
- rumdl/dprint-plugin-markdown library-API suitability and maintainer counts: not checked.
- Whether comrak's formatter preserves every extension node (e.g. alerts, math) losslessly: not verified beyond the README claim.

## 3. Markdown → PDF / DOCX in Rust

### Takeaway
Typst is the mature Rust-native typesetting engine (typst 0.15.1, 2026-07-17; PDF/A and PDF/UA tagged output) and the realistic "pandoc-like" PDF path; embed it via typst-as-lib or a Markdown→Typst crate. All Markdown→Typst wrapper crates are young, small, mostly single-author (2026 births). For DOCX, docx-rs (bokuweb) is the established writer; rdocx is a fast-rising 2026 newcomer. No Rust crate approaches pandoc's breadth.

### Cited Findings
- typst 0.15.1 (2026-07-17), 0.15.0 (2026-06-15), 0.14.2 (2025-12-12); 11 releases in 24 months; 5,428,461 downloads; Apache-2.0; typst-pdf same versions; 219 reverse deps — [crates.io/crates/typst](https://crates.io/crates/typst), [crates.io/crates/typst-pdf](https://crates.io/crates/typst-pdf)
- GitHub typst/typst: 57,937 stars, 1,393 open issues+PRs, last push 2026-12-14 — [github.com/typst/typst](https://github.com/typst/typst)
- Typst 0.15.0 (June 15, 2026): variable fonts, equations exported to MathML in HTML, experimental multi-file "bundle" export, target multiple PDF standards at once (e.g. PDF/UA-1 + PDF/A-2a), tagged-PDF fixes, typst-kit reworked "to make it easier to create a Typst World implementation", MSRV 1.92; several breaking HTML-export changes — [Typst 0.15.0 changelog](https://typst.app/docs/changelog/0.15.0/)
- Typst GHSA-rw6x-h3xm-cvq5 (low, 2026-10-22): path traversal in `typst init` template path (CLI-only) — [typst security advisories](https://github.com/typst/typst/security/advisories)
- typst-as-lib 0.18.0 (2026-11-17), 18 releases in 24 months, 2,114,419 downloads, MIT, 130 stars, 3 open issues+PRs — [crates.io/crates/typst-as-lib](https://crates.io/crates/typst-as-lib), [github.com/Relacibo/typst-as-lib](https://github.com/Relacibo/typst-as-lib)
- Markdown→Typst crates (all 2025–2026): mdxport 0.3.2 (2026-08-11, 19,171 downloads; comrak AST + in-process Typst + LaTeX math; depends on typst 0.13 per lib.rs); md2pdf-core 0.4.0 (2026-09-26, 245 downloads; no OS access, returns Typst/HTML/PDF bytes); markdown-to-typst 0.3.0 (2026-12-03, 15 downloads; optional bundled-typst); mdtopdf 0.6.4 (2026-12-18, 117 downloads); md-pdf 0.3.0 (2026-10-01); md-typ-pdf 0.1.1 needs the typst CLI — [crates.io API for each](https://crates.io/crates/mdxport), [web search summary incl. lib.rs](https://lib.rs/crates/mdxport), [docs.rs md2pdf_core](https://docs.rs/md2pdf-core/latest/md2pdf_core/), [docs.rs markdown_to_typst](https://docs.rs/markdown-to-typst/latest/markdown_to_typst/)
- markdown2pdf 1.6.4 (2026-12-17), 24 releases in 24 months, 66,793 downloads, MIT, 248 stars — [crates.io/crates/markdown2pdf](https://crates.io/crates/markdown2pdf), [github.com/theiskaa/markdown2pdf](https://github.com/theiskaa/markdown2pdf)
- md2pdf 0.0.3 (2022) is dead — [crates.io/crates/md2pdf](https://crates.io/crates/md2pdf)
- DOCX: docx-rs 0.4.22 (2026-07-21), 6 releases in 24 months, 4,267,682 downloads, MIT, 560 stars, 85 open issues+PRs; rdocx 0.18.0 (2026-12-16, first release 2026-02-22), 24 releases, 88,839 downloads, MIT/Apache-2.0, "reading, writing, and converting DOCX"; docx-rust 0.1.11 (2026-01-22) — [crates.io/crates/docx-rs](https://crates.io/crates/docx-rs), [github.com/bokuweb/docx-rs](https://github.com/bokuweb/docx-rs), [crates.io/crates/rdocx](https://crates.io/crates/rdocx), [crates.io/crates/docx-rust](https://crates.io/crates/docx-rust)
- Pandoc-like Rust converters are stale: shiva 1.4.9 (2024-11-07), panduck-core 0.1.4 (2022-09-22) — [crates.io/crates/shiva](https://crates.io/crates/shiva), [crates.io/crates/panduck-core](https://crates.io/crates/panduck-core)

### Inferences
- Best path for the tool: own a small comrak-AST → Typst-markup emitter (the wrappers above show this is ~a few hundred lines, and none is mature enough to depend on), compile in-process with typst + typst-pdf (via typst-as-lib or a minimal `World`), and bundle fonts in the container. Backup: mdxport as a reference implementation (but it pins typst 0.13).
- Typst HTML export plus MathML means the same Typst source could also yield HTML, but HTML export had breaking changes in 0.15; do not rely on it for the primary HTML path.
- DOCX: see the sibling note `docx_pptx_office.md` for depth; from a Markdown AST, walking comrak nodes into docx-rs builders is the straightforward route.

### Gaps
- Typst compile-time/resource behavior on hostile input (infinite loops in user Typst code) — not researched here; relevant only if the agent writes raw Typst.
- Whether Typst 0.15 still labels HTML export "experimental": the 0.15.0 changelog page did not say either way — UNVERIFIED.

## 4. HTML generation / templating

### Takeaway
Since the agent drives the tool at runtime with JSON, a runtime engine is needed for agent-supplied templates: **minijinja** is the first choice (Armin Ronacher; auto-escape by extension, fuel and recursion limits for untrusted templates). **tera** 2.x is the backup. For the tool's own fixed, built-in layouts, compile-time engines are safer and faster: **maud** (macro DSL, always escapes) or **askama** (Jinja syntax compiled to Rust, now absorbed rinja). No RustSec or GitHub advisories found for any of these.

### Cited Findings
- minijinja 3.1.0 (2026-11-07), 36 releases in 24 months, 55,366,931 downloads (90-day 20,855,802), Apache-2.0, single crates.io owner (mitsuhiko), 2,863 stars, 31 open issues+PRs, last push 2026-12-12, 956 reverse deps (mistralrs-core, iceberg, axum-template) — [crates.io/crates/minijinja](https://crates.io/crates/minijinja), [github.com/mitsuhiko/minijinja](https://github.com/mitsuhiko/minijinja)
- minijinja: "The default implementation (default_auto_escape_callback) turns on escaping depending on the file extension"; `Environment::empty()` has no auto-escaping; fuel is off by default (feature `fuel`), and a budget "bounds both the time a render takes and the memory the template can allocate"; recursion limit defaults to 500 — [docs.rs minijinja Environment](https://docs.rs/minijinja/latest/minijinja/struct.Environment.html)
- tera 2.4.0 (2026-09-11), 2.0.0 (2026-06-26), 1.20.1 (2025-10-30); 16 releases in 24 months; 46,991,584 downloads; MIT; single owner (Keats); 4,365 stars, 12 open issues+PRs; runtime engine behind Zola — [crates.io/crates/tera](https://crates.io/crates/tera), [github.com/Keats/tera](https://github.com/Keats/tera), [Leapcell comparison](https://leapcell.io/blog/rust-template-engines-compile-time-vs-run-time-vs-macro-tradeoffs)
- askama 0.16.1 (2026-09-04), 0.13.0 (2025-03-27) is the rinja re-merge; 13 releases in 24 months; 70,946,269 downloads; MIT OR Apache-2.0; 3 owners (GuillaumeGomez, djc, Kijewski); 1,281 stars; MSRV 1.88; 602 reverse deps (uniffi_bindgen, plotly) — [crates.io/crates/askama](https://crates.io/crates/askama), [github.com/askama-rs/askama](https://github.com/askama-rs/askama); rinja is now `0.4.0+deprecated` (2025-03-29) — [crates.io/crates/rinja](https://crates.io/crates/rinja)
- maud 0.28.0 (2026-12-13), previous 0.27.0 (2025-02-02): 2 releases in 24 months; 10,024,996 downloads; MIT OR Apache-2.0; single owner (lambda-fairy); 2,670 stars, 56 open issues+PRs; 270 reverse deps (lettre, miniserve) — [crates.io/crates/maud](https://crates.io/crates/maud), [github.com/lambda-fairy/maud](https://github.com/lambda-fairy/maud)
- Comparison: Askama and Maud render faster (no runtime parsing), give compile-time errors, but slow builds; Tera most flexible with Jinja-style inheritance; Maud reuses markup via Rust functions; Maud docs suggest nightly for better errors — [Leapcell](https://leapcell.io/blog/rust-template-engines-compile-time-vs-run-time-vs-macro-tradeoffs), [pistack.xyz, 2026-08-28](https://www.pistack.xyz/posts/2026-08-28-rust-template-engines-askama-maud-tera-comparison/)
- sailfish 0.11.9 (2026-10-26), 830,725 downloads, MIT, 1,000 stars; horrorshow 0.8.9 (2026-02-15), 485,593 downloads; hypertext 0.12.1 (2025-08-10), 80,718 downloads; typed-html 0.2.2 (2020) dead — [crates.io/crates/sailfish](https://crates.io/crates/sailfish), [crates.io/crates/horrorshow](https://crates.io/crates/horrorshow), [crates.io/crates/hypertext](https://crates.io/crates/hypertext), [crates.io/crates/typed-html](https://crates.io/crates/typed-html)
- Escaping helpers: html-escape 0.3.1 (2026-11-08), 59,790,720 downloads; v_htmlescape 1.1.0 (2026-12-17); pulldown-cmark-escape 0.11.0 (2024-05-15) — [crates.io/crates/html-escape](https://crates.io/crates/html-escape), [crates.io/crates/v_htmlescape](https://crates.io/crates/v_htmlescape), [crates.io/crates/pulldown-cmark-escape](https://crates.io/crates/pulldown-cmark-escape)
- GitHub Security Advisories endpoint returned none for maud, askama, tera, minijinja; no RustSec directory exists for any of them — [advisory-db crates/](https://github.com/rustsec/advisory-db/tree/main/crates)

### Inferences
- For an agent-driven declarative spec, the cleanest design is: JSON spec → typed Rust structs → maud (or askama) components compiled into the tool, so escaping is structural and the agent never writes raw template code. If agent-authored templates are wanted, minijinja with `fuel` enabled, a recursion cap, auto-escape forced on (custom callback returning HTML for every name, since `.j2`/unnamed templates may not escape by extension), and no filesystem loader.
- minijinja and tera are both effectively one-maintainer projects (well-known maintainers); askama has three owners.

### Gaps
- tera 2.x default auto-escape rules and whether it has resource limits: not verified.
- maud 0.28 changelog contents: not fetched.

## 5. HTML parsing and sanitizing; safe `<title>` extraction from untrusted HTML

### Takeaway
For the Nod server's `<title>` read: **lol_html** (Cloudflare, streaming, hard memory cap via `MemorySettings`, CSS-selector handlers, can stop early) is the best fit; backup is **html5gum** (zero-dependency, no-unsafe WHATWG tokenizer; read the RCDATA text after a `title` start tag) combined with a byte cap. html5ever/scraper are spec-complete tree builders but build the whole DOM with no built-in size limits — heavier for this job. **tl** is unmaintained (last release 2024-01-29). For sanitizing, **ammonia** is the only serious Rust option; it had six XSS/mXSS advisories in 2025–2026, all in non-default configurations (SVG/MathML/style allowed).

### Cited Findings

**lol_html**
- 3.0.3 (2026-10-28), 3.0.0 (2026-06-02), 2.0.0 (2024-09-25); 14 releases in 24 months; 8,709,845 downloads; BSD-3-Clause; crates.io user owner inikulin (latest published by kornelski); 2,122 stars, 44 open issues+PRs, last push 2026-12-11; 133 reverse deps (trunk, cargo-deadlinks) — [crates.io/crates/lol_html](https://crates.io/crates/lol_html), [github.com/cloudflare/lol-html](https://github.com/cloudflare/lol-html)
- `MemorySettings.max_allowed_memory_usage` is a hard byte limit (default `usize::MAX`, i.e. none); `preallocated_parsing_buffer_size` default 1024; exceeding returns `MemoryLimitExceededError` from `write`/`end`; optional graceful bail-out flushes unprocessed input — [docs.rs lol_html 3.0.3 MemorySettings](https://docs.rs/lol_html/latest/lol_html/struct.MemorySettings.html)
- GHSA-c3x7-354f-4p2x (high, 2023-08-08): "lol-html can cause panics on certain HTML inputs", fixed 1.1.1 — [lol-html advisories](https://github.com/cloudflare/lol-html/security/advisories)

**html5gum**
- 0.9.2 (2026-11-18), 8 releases in 24 months, 2,724,844 downloads, MIT, 178 stars, 14 open issues+PRs, last push 2026-12-17 — [crates.io/crates/html5gum](https://crates.io/crates/html5gum), [github.com/untitaker/html5gum](https://github.com/untitaker/html5gum)
- "A WHATWG-compliant HTML tokenizer", passes html5lib tokenizer tests, "No unsafe Rust", no default dependencies, assumes UTF-8 and recovers from invalid UTF-8, no charset detection, no mis-nesting correction; tokenization can depend on tree construction (caller may need to switch tokenizer states); experimental `tree-builder` feature integrates with html5ever/scraper; author says ~2x slower than quick-xml and html5ever's tokenizer 10–15x slower than quick-xml for their use case — [html5gum README](https://github.com/untitaker/html5gum)

**html5ever / scraper / kuchikiki**
- html5ever 0.40.1 (2026-09-14), 13 releases in 24 months, 190,266,235 downloads, MIT OR Apache-2.0, owners include SimonSapin, Manishearth, jdm (5 users), 2,679 stars, 83 open issues+PRs, last push 2026-12-18; 512 reverse deps — [crates.io/crates/html5ever](https://crates.io/crates/html5ever), [github.com/servo/html5ever](https://github.com/servo/html5ever)
- markup5ever_rcdom is published as `0.40.1+unofficial` (2026-11-05) — [crates.io/crates/markup5ever_rcdom](https://crates.io/crates/markup5ever_rcdom)
- scraper 0.29.0 (2026-10-21), 7 releases in 24 months, 42,716,767 downloads, ISC, 3 owners, 2,440 stars, 10 open issues+PRs, 1,513 reverse deps — [crates.io/crates/scraper](https://crates.io/crates/scraper), [github.com/rust-scraper/scraper](https://github.com/rust-scraper/scraper)
- kuchikiki (Brave fork): max stable 0.8.2, newest `0.8.9-speedreader` (2026-07-13), 81 stars; original kuchiki is RUSTSEC-2023-0019 unmaintained — [crates.io/crates/kuchikiki](https://crates.io/crates/kuchikiki), [rustsec 2023-0019](https://github.com/rustsec/advisory-db/blob/main/crates/kuchiki/RUSTSEC-2023-0019.md)
- No RustSec entries and no published GHSAs for html5ever or scraper — [advisory-db crates/](https://github.com/rustsec/advisory-db/tree/main/crates), [servo/html5ever advisories](https://github.com/servo/html5ever/security/advisories)

**tl**
- 0.7.8 (2024-01-29), 0 releases in 24 months, last push 2024-08-14, 406 stars, 31 open issues+PRs, MIT — [crates.io/crates/tl](https://crates.io/crates/tl), [github.com/y21/tl](https://github.com/y21/tl)

**ammonia**
- 4.2.6 / 4.1.10 / 3.3.6 all released 2026-12-05 (three maintained branches); 27 releases in 24 months; 26,215,098 downloads; MIT OR Apache-2.0; **single crates.io owner (notriddle)**; 694 stars, 24 open issues+PRs; MSRV 1.85; 205 reverse deps (feed-rs, harper-core) — [crates.io/crates/ammonia](https://crates.io/crates/ammonia), [github.com/rust-ammonia/ammonia](https://github.com/rust-ammonia/ammonia)
- RustSec history: 2019-0001 stack overflow on deep nesting (fixed 2.1.0); 2021-0074 SVG/MathML mXSS; 2022-0003 `clean_text` form-feed injection; **2025-0071** (2025-09-21) mXSS after removal, only when `svg`/`math` allowed; **2026-0193** (2026-06-30, CVE-2026-63430) mXSS via MathML `annotation-xml` encoding strip; **2026-0213** (2026-07-21) XSS via SVG `animate`/`set` ("neither are allowed by default"); **2026-0373** (2026-10-16) CSS `URL("")` case-sensitive matching when style filtering enabled; **2026-0533** (2026-11-12) MathML/SVG integration-point mXSS (fixed 4.2.5/4.1.9/3.3.5); RUSTSEC-2021-0157 (CSS url() quote escaping, needs style attribute + filter_style_properties) and RUSTSEC-2021-0158 (SVG animateMotion/animateTransform/animateColor, not allowed by default) both list patched `>= 4.2.3` — [advisory-db crates/ammonia](https://github.com/rustsec/advisory-db/tree/main/crates/ammonia), e.g. [2026-0533](https://github.com/rustsec/advisory-db/blob/main/crates/ammonia/RUSTSEC-2026-0533.md), [2026-0193](https://github.com/rustsec/advisory-db/blob/main/crates/ammonia/RUSTSEC-2026-0193.md)
- Date conflict: RUSTSEC-2021-0157/0158 carry `date = "2021-10-10"` in advisory-db, but their GHSA twins (GHSA-69v2-w9vg-4g83, GHSA-f2pc-rwv3-69mv) were published 2026-10-11 and the patched version 4.2.3 is a 2026 release; the "2021" dates look like a typo in advisory-db — [rustsec 2021-0157](https://github.com/rustsec/advisory-db/blob/main/crates/ammonia/RUSTSEC-2021-0157.md); contradicted by [ammonia GHSAs](https://github.com/rust-ammonia/ammonia/security/advisories)

### Inferences
- `<title>` extraction recipe (server side): cap input bytes before parsing (e.g. read at most N KB, since `<title>` belongs in `<head>`), use lol_html with `max_allowed_memory_usage` set and an `element!("title", …)` + text handler, stop after the first title, then decode entities, collapse whitespace, truncate to a fixed char count, and treat the result as plain text (escape on output). This avoids building a DOM and bounds memory. html5gum is the backup when zero dependencies and no unsafe are preferred; it needs manual handling of the RCDATA state (inference from README).
- Ammonia's advisories all require allowing SVG, MathML or `style`; a strict allowlist (default `Builder` without those) has been unaffected. Keep ammonia current; its single-owner status is a bus-factor risk.
- For agent-produced HTML pages that will be shown to users, sanitize with ammonia only if the pages must be served in the same origin; designed pages with CSS/SVG conflict with strict sanitizing, so sandboxed iframes + CSP are the more practical control (inference, out of scope).

### Gaps
- Whether lol_html 3.x uses `unsafe` internally and its fuzzing status: not checked.
- html5ever behavior on extremely deep nesting / huge inputs (stack, memory): no primary source found — UNVERIFIED.
- Whether html5gum auto-switches to RCDATA for `<title>` without a tree builder: README unclear — UNVERIFIED.

## 6. Syntax highlighting and math rendering

### Takeaway
**syntect** remains the default highlighter (comrak has a built-in adapter, used by Typst, bat, delta); build it with the pure-Rust `default-fancy` feature to avoid the Oniguruma C library, accepting ~2x slower highlighting. Tree-sitter-based alternatives are active: **arborium** (bearcove, HTML rendering) and **lumis** (formerly autumnus, 110+ languages, 200+ themes) but they add C grammar code and binary size. inkjet is archived. For math, **math-core** (LaTeX → MathML Core, active, 0.9.1 on 2026-12-09) is the best Rust-native option; katex-rs embeds a JS engine (QuickJS default) and is stale since 2023; pulldown-latex is archived.

### Cited Findings
- syntect 5.3.0 (2025-09-27), previous 5.2.0 (2024-02-07): 1 release in 24 months; 51,912,426 downloads (90-day 24,191,793); MIT; 4 owners (trishume, robinst, Enselic, keith-hall); 2,477 stars, 82 open issues+PRs, last push 2026-12-04; 1,174 reverse deps (miette, cosmic-text, typst-library) — [crates.io/crates/syntect](https://crates.io/crates/syntect), [github.com/trishume/syntect](https://github.com/trishume/syntect)
- syntect: Oniguruma is the default regex engine; `default-fancy` uses pure-Rust fancy-regex, "about half the speed", equally correct in tests but less production-tested, very slow in debug builds; many users have trouble building onig (Windows, WASM); "mostly complete and no longer under heavy development", maintainer still reviews PRs; users include bat, delta, Typst, Comrak, Yazi, mdcat — [syntect README](https://github.com/trishume/syntect)
- syntect-no-panic 6.0.0 (2025-01-03), "temporary fork of Syntect" by Canop, 138,845 downloads — [crates.io/crates/syntect-no-panic](https://crates.io/crates/syntect-no-panic)
- RustSec yaml-rust RUSTSEC-2024-0320 (unmaintained) exists; yaml-rust was historically a syntect dependency — [advisory-db crates/yaml-rust](https://github.com/rustsec/advisory-db/tree/main/crates/yaml-rust) (whether syntect 5.3.0 still pulls it: UNVERIFIED)
- two-face 0.5.3+bat-0.27.0 (2026-11-28), extra syntaxes/themes for syntect, 24,196,953 downloads — [crates.io/crates/two-face](https://crates.io/crates/two-face)
- onig 6.5.3 (2026-04-27); fancy-regex 0.21.0 (2026-12-03), 372,128,482 downloads — [crates.io/crates/onig](https://crates.io/crates/onig), [crates.io/crates/fancy-regex](https://crates.io/crates/fancy-regex)
- tree-sitter-highlight 0.27.3 (2026-12-14), 28 releases in 24 months, 5,263,418 downloads, MIT; tree-sitter repo 27,804 stars — [crates.io/crates/tree-sitter-highlight](https://crates.io/crates/tree-sitter-highlight), [github.com/tree-sitter/tree-sitter](https://github.com/tree-sitter/tree-sitter)
- arborium 2.18.2 (2026-08-28), first published 2025-12-04, 43 releases, 360,572 downloads, MIT/Apache-2.0, "Tree-sitter syntax highlighting with HTML rendering and WASM support" — [crates.io/crates/arborium](https://crates.io/crates/arborium)
- lumis 0.19.9 (2026-12-13), 46,900 downloads; repo 250 stars, 39 open issues+PRs; "110+ Tree-sitter languages and 200+ built-in Neovim themes", HTML inline or linked CSS, ANSI; credits Inkjet; users Hex.pm, MDEx — [crates.io/crates/lumis](https://crates.io/crates/lumis), [github.com/leandrocp/lumis](https://github.com/leandrocp/lumis). autumnus 0.9.0 (2026-01-23) has its repository field pointing at leandrocp/lumis and is a lumis reverse dependency — [crates.io/crates/autumnus](https://crates.io/crates/autumnus)
- inkjet 0.11.1 (2024-09-15); GitHub repo archived — [crates.io/crates/inkjet](https://crates.io/crates/inkjet), [github.com/Colonial-Dev/inkjet](https://github.com/Colonial-Dev/inkjet)
- giallo 0.6.0 (2026-11-04), Zola's "code highlighter giving the same output as VSCode", **EUPL-1.2** — [crates.io/crates/giallo](https://crates.io/crates/giallo)
- math-core 0.9.1 (2026-12-09), 24 releases in 24 months, 109,866 downloads, MIT; LaTeX subset → MathML Core; aims at KaTeX-supported commands, coverage incomplete (issues #154, #155, #431); forked from latex2mathml; needs CSS + math font for full rendering — [crates.io/crates/math-core](https://crates.io/crates/math-core), [github.com/tmke8/math-core](https://github.com/tmke8/math-core)
- pulldown-latex 0.8.0 (2026-07-28), repo (now carloskiki/pulldown-latex) archived, 75 stars — [crates.io/crates/pulldown-latex](https://crates.io/crates/pulldown-latex), [github.com/carloskiki/pulldown-latex](https://github.com/carloskiki/pulldown-latex)
- katex (katex-rs) 0.4.6 (2023-02-05), 0 releases in 24 months; backends quick-js (default), duktape, wasm-js; 127 stars — [crates.io/crates/katex](https://crates.io/crates/katex), [github.com/xu-cheng/katex-rs](https://github.com/xu-cheng/katex-rs)
- latex2mathml 0.2.3 (2020) dead; mathemascii 0.4.0 (2023-12-27) AsciiMath — [crates.io/crates/latex2mathml](https://crates.io/crates/latex2mathml), [crates.io/crates/mathemascii](https://crates.io/crates/mathemascii)
- Typst 0.15 itself exports equations to MathML in HTML — [Typst 0.15.0 changelog](https://typst.app/docs/changelog/0.15.0/)

### Inferences
- First choice: syntect with `default-fancy` (no C), class-based HTML output via comrak's adapter, plus two-face for extra syntaxes. Backup: arborium or lumis if grammar accuracy matters more than binary size.
- Math: comrak/pulldown-cmark emit math nodes; render them with math-core to MathML (no JS, no C). For PDF, Typst does math natively (LaTeX → Typst conversion needed; mdxport does this). Avoid katex-rs (embedded JS engine, stale).

### Gaps
- syntect behavior on adversarial code blocks (catastrophic regex backtracking with fancy-regex, panics) — the existence of the syntect-no-panic fork suggests panics occurred, but specific issues not fetched — UNVERIFIED.
- Binary-size cost of tree-sitter grammar bundles (lumis/arborium): not measured.
- Whether math-core has unsafe code or fuzzing: not stated.
