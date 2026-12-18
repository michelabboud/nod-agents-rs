# Rust crates for charts, diagrams and images (Matplotlib / Pillow replacement survey)

*Researched 2026-12-18. Method: version, date, download and licence figures come from the crates.io JSON API (`https://crates.io/api/v1/crates/<name>`), read on 2026-12-18. Repository figures come from the GitHub REST API on the same day. Advisories come from the `rustsec/advisory-db` repository (`crates/<name>/`) and the GitHub global advisory database (`ecosystem=rust`). Nothing was installed or run.*

*How to read the numbers:*
- **"Releases in the last 12 months"** counts every published version, pre-releases included, from 2025-12-18 to 2026-12-18.
- **"Recent downloads"** is the crates.io 90-day figure.
- **"Open issues"** is GitHub's `open_issues_count`, which includes open pull requests.
- **"Contributors"** is the size of the first contributors page and is capped at 100, so "100" means 100 or more.

---

## 1. Charts to PNG and SVG without a browser

### Takeaway
**First choice: `charts-rs`.** It is the only pure-Rust chart library built for exactly our job. It takes an ECharts-style JSON document, validates it against JSON Schemas, and renders SVG and PNG without any browser or JavaScript. It is also the riskiest choice on maintenance: one author wrote 580 of its 584 commits.

**Backup: `plotters`.** It is pure Rust and very widely used, but it is low-level, has had no release since September 2024, and has a weak story for fonts and fallback fonts.

**Avoid as primary engines:**
- `charming` (its image output embeds the V8 JavaScript engine through `deno_core`).
- `plotly` (static export needs a WebDriver plus Chrome or Firefox).
- `vl-convert` (embeds V8).

### Cited Findings

**charts-rs (vicanso/charts-rs)**
- Latest stable is 2.7.0, released 2026-12-15. There were 22 releases in the last 12 months and 29 in the last 24 months, so the release cadence is very high. Downloads: 153,004 in total and 20,398 in the last 90 days. Licence: Apache-2.0. — [crates.io](https://crates.io/crates/charts-rs)
- GitHub has 465 stars and 2 open issues, with a push on 2026-12-18. There are 3 contributors: vicanso made 580 commits, and the other two made 3 and 1. It is effectively a one-person project. — [GitHub](https://github.com/vicanso/charts-rs)
- The README pitches it as "Charts & Diagrams for Rust, without a browser":
  - It renders 32 chart types and `MultiChart` compositions.
  - It renders 8 diagram languages: mermaid, dot, dbml, wavedrom, svgbob, plantuml, c4 and d2.
  - Output formats are SVG, PDF, PNG, JPEG, WebP and AVIF.
  - Input is either "a few lines of Rust or an ECharts-style JSON document".
  - "Every key is documented and checked: a typo returns an error with a hint."
  - It is "Built for servers, bots & AI / MCP". It exposes two-tier (Essential / Full) JSON Schemas, `chart_catalog()`, `validate_chart_json` and `RenderLimits`, and ships an `llms.txt`.
  - It supports custom TTF, OTF and TTC fonts, "Chinese, Japanese and Korean ones included".

  — [README](https://github.com/vicanso/charts-rs/blob/main/README.md)
- Its crate root declares `#![forbid(unsafe_code)]`. — [src/lib.rs](https://github.com/vicanso/charts-rs/blob/main/src/lib.rs)
- Dependencies:
  - Raster output goes through `resvg` 0.50 (with `system-fonts`) plus `image` 0.25.10, enabled per format by the `png`, `jpeg`, `webp` and `avif` features. AVIF "pulls in the heavyweight rav1e encoder".
  - PDF output goes through `krilla` 0.8.2 and `krilla-svg`, which pins a second copy of usvg at 0.47.
  - It depends directly on `ttf-parser` 0.25.1. That crate has had an "unmaintained" RustSec advisory since 2026-06-28 (see section 3).

  — [Cargo.toml](https://github.com/vicanso/charts-rs/blob/main/Cargo.toml)
- There are no RustSec or GitHub advisories against charts-rs (`crates/charts-rs` does not exist in advisory-db; checked 2026-12-18). — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)
- An ecosystem list maintained by egui_plot classifies charts-rs as a "JS wrapper". The charts-rs README contradicts that: it says "No headless browser, no Node.js" and describes a pure-Rust SVG renderer. — [egui_plot ECOSYSTEM.md](https://github.com/emilk/egui_plot/blob/main/ECOSYSTEM.md); contradicted by [charts-rs README](https://github.com/vicanso/charts-rs/blob/main/README.md)

**plotters (plotters-rs/plotters)**
- Latest stable is 0.3.7, released 2024-09-08. There have been no releases in the last 24 months. Downloads: 308,427,077 in total and 80,116,167 in the last 90 days. Most of those downloads are transitive, for example through criterion. Licence: MIT. — [crates.io](https://crates.io/crates/plotters)
- GitHub has 4,657 stars and 193 open issues (pull requests included), with the last push on 2026-04-13. It has 100+ contributors and belongs to an organization. The last five commits on master are merges dated 2026-02-01 to 2026-03-17. — [GitHub](https://github.com/plotters-rs/plotters)
- Issue #698 is still open (2025-05-18): "Last time I made a contribution... I was told to make it to the next-release-devel branch. They still haven't been merged to main, and the branch is 200+ commits behind master." — [issue #698](https://github.com/plotters-rs/plotters/issues/698)
- Third-party summary as of 2026-10-08: "Activity is slowing." It describes the project as "Mostly" maintained, with no announced 0.3.8 or 0.4. — [hysenlabs](https://hysenlabs.com/projects/plotters-rs-plotters), [awesomedataviz](https://awesomedataviz.com/tools/plotters/)
- Fonts:
  - The default `ttf` feature pulls in `font-kit`, `ttf-parser` and `pathfinder_geometry`.
  - The Cargo file itself warns that "fontconfig has lots of C dependencies" and offers `fontconfig-dlopen` as a workaround.
  - An `ab_glyph` feature is the pure-Rust alternative.

  — [plotters/Cargo.toml](https://github.com/plotters-rs/plotters/blob/master/plotters/Cargo.toml)
- `font-kit` 0.14.3 was last released on 2025-05-26. — [crates.io](https://crates.io/crates/font-kit)
- 39 font-related issues are open. They include #700, "Support fallback fonts in `style::FontDesc`" (2025-06-12), which matters for mixed CJK, emoji and Latin text. They also include #735 and #736, which propose removing font-kit and pathfinder (April 2026). — [GitHub issue search](https://github.com/plotters-rs/plotters/issues?q=font+is%3Aopen)
- Backends are bitmap (PNG and GIF), SVG and others. Series cover area, line, point and surface. Elements cover errorbar, candlestick, boxplot and histogram. — [Cargo.toml features](https://github.com/plotters-rs/plotters/blob/master/plotters/Cargo.toml)
- User view: plotters is "the most popular Rust native approach... solid library, but you will not find feature parity with matplotlib" (crumplecup, 2025-08-20). — [users.rust-lang.org](https://users.rust-lang.org/t/seeking-rust-alternative-to-python-s-matplotlib-for-plotting/133204)
- The author of Charton built a new library because they found plotters "too low-level". — [users.rust-lang.org Charton thread](https://users.rust-lang.org/t/charton-a-versatile-plotting-library-for-rust/137339), via [search summary](https://awesomedataviz.com/categories/rust/)
- There are no RustSec advisories against plotters. — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)

**charming (yuankunzhang/charming), an ECharts wrapper**
- Latest stable is 0.7.0, released 2026-12-10. There was 1 release in the last 12 months and 4 in the last 24 months. Downloads: 1,908,506 in total and 461,976 in the last 90 days. Licence: MIT OR Apache-2.0. — [crates.io](https://crates.io/crates/charming)
- GitHub has 2,617 stars and 22 open issues, with a push on 2026-12-10. It has 27 contributors, and two of them lead: LukaOber with 168 commits and yuankunzhang with 159. — [GitHub](https://github.com/yuankunzhang/charming)
- **Image rendering needs an embedded JavaScript runtime, though not a browser.** In the README's words, `ImageRenderer` "makes use of an embed deno_core engine to execute the JavaScript code of Echarts". It sits behind the `ssr` feature (`deno_core` 0.412, `serde_v8` 0.321, `tokio`). Raster output needs `ssr-raster`, which uses resvg 0.46 and image. `ssr` and `wasm` cannot be enabled together. — [README](https://github.com/yuankunzhang/charming/blob/main/README.md), [Cargo.toml](https://github.com/yuankunzhang/charming/blob/main/charming/Cargo.toml)
- The MSRV is Rust 1.98.1. — [Cargo.toml](https://github.com/yuankunzhang/charming/blob/main/charming/Cargo.toml)

**plotly / plotly_static / plotly_kaleido (plotly/plotly.rs)**
- `plotly` 0.14.1 was released 2026-02-15, with 2 releases in the last 12 months. Downloads: 4,818,791 in total. Licence: MIT. GitHub has 1,463 stars, 20 open issues and 54 contributors, with a push on 2026-12-17. — [crates.io](https://crates.io/crates/plotly), [GitHub](https://github.com/plotly/plotly.rs)
- `plotly_static` 0.1.0 (2025-08-16) "Export[s] Plotly plots to static images using WebDriver and headless browsers": Chrome or Chromium through chromedriver, or Firefox through geckodriver. It takes plotly JSON as input. — [plotly_static README](https://github.com/plotly/plotly.rs/blob/main/plotly_static/README.md), [crates.io](https://crates.io/crates/plotly_static)
- `plotly_kaleido` 0.13.6 (2026-01-10) is the older Kaleido-based exporter. — [crates.io](https://crates.io/crates/plotly_kaleido)
- **Not headless-safe for us**, because it needs a browser binary and a driver process.

**vl-convert-rs (vega/vl-convert), the Vega-Lite approach**
- Latest stable is 1.9.0 (2025-12-27). Version 2.0.0-rc7 is the newest (crate updated 2026-09-14). Licence: BSD-3-Clause. Downloads: 88,019. GitHub has 175 stars and 7 contributors. — [crates.io](https://crates.io/crates/vl-convert-rs), [GitHub](https://github.com/vega/vl-convert)
- The README says it embeds the V8 runtime (no browser or Node.js) and renders PNG through Vega's canvas renderer. Remote data, images, Google Fonts and plugins are blocked by default. — [README](https://github.com/vega/vl-convert/blob/main/README.md)
- Vega-Lite is the most mature declarative chart grammar of the options here. The cost is a whole JavaScript engine (V8) in the binary.

**poloto (tiby312/poloto-project)**
- Version 19.2.0 was released 2026-11-25, its only release in 24 months. Downloads: 1,257,886. Licence: MIT. GitHub has 163 stars, 25 open issues and 2 contributors (a one-person project). It outputs SVG only. egui_plot's list describes it as "SVG, no interaction". — [crates.io](https://crates.io/crates/poloto), [GitHub](https://github.com/tiby312/poloto-project), [ECOSYSTEM.md](https://github.com/emilk/egui_plot/blob/main/ECOSYSTEM.md)

**Others found**
- `charton` 0.9.3 (2026-12-12) has had 32 releases in 12 months. Downloads: 16,328. Licence: Apache-2.0. It is Polars-first with a pure-Rust SVG renderer, and can "drop down" to Altair or Matplotlib. — [crates.io](https://crates.io/crates/charton), [forum thread](https://users.rust-lang.org/t/charton-a-versatile-plotting-library-for-rust/137339)
- `plotlars` 0.12.6 (2026-06-27) is built on plotly, so the same browser export problem applies. — [crates.io](https://crates.io/crates/plotlars)
- `gnuplot` 0.0.46 (2025-04-20) is LGPL-3.0 and shells out to the external gnuplot binary. — [crates.io](https://crates.io/crates/gnuplot)
- `egui_plot` 0.39.0 is for interactive GUIs, not headless files. — [crates.io](https://crates.io/crates/egui_plot)
- `textplots` 0.8.7 draws terminal plots only. — [crates.io](https://crates.io/crates/textplots)

### Inferences
- For an agent driven by JSON, charts-rs fits unusually well. Its JSON schemas, its validation with hints, `RenderLimits` (bounding the resources a hostile or runaway spec can use) and `llms.txt` are exactly the surface an LLM tool needs. No other crate has them, so we would otherwise build them ourselves on top of plotters.
- charts-rs carries three kinds of risk:
  - **Bus factor:** one author.
  - **Feature-surface explosion:** 32 chart types, 8 diagram languages and 22 releases a year suggest very fast, possibly AI-assisted development. This is an inference and has not been verified. It raises the chance of rendering bugs.
  - **A transitive dependency on the unmaintained `ttf-parser`.**

  Mitigations: pin the version, vendor or fork it if needed, and keep our own JSON layer thin so that plotters could take over behind it.
- plotters is the safer choice for longevity, since an organisation owns it and the code is mature. It is not the safer choice on release freshness or text handling. Without fallback fonts, CJK or emoji labels next to Latin text need a font that covers everything, or our own glyph handling.
- One way to cut text-rendering risk: have the chart layer emit SVG only, and do all rasterisation through our own `resvg` with a `fontdb` we control and Noto fonts loaded. charts-rs already works this way (SVG first, then resvg).
- Matplotlib gaps across all the Rust options: no general imshow or colourmap images (except plotters colormaps and surface series), no LaTeX mathtext, a weaker log/symlog scale story, no annotations with arrows in a mature form, and no subplot grids with shared axes as flexible as Matplotlib's. This depends on the library; the charts-rs `MultiChart` covers some composition.

### Gaps
- No Reddit threads on charts-rs or charming quality were found in this pass, and no head-to-head output-quality comparison with Matplotlib exists in the sources found.
- Whether charts-rs log axes, error bars and annotations reach Matplotlib parity is UNVERIFIED. The gallery was not inspected image by image.
- The actual charming `ssr` binary size cost of V8 is UNVERIFIED.

---

## 2. Diagrams (flowcharts, sequence diagrams) to SVG or PNG without a browser

### Takeaway
**First choice for Mermaid: `merman`.** It aims at parity with Mermaid's output, covers 35 diagram families, declares `forbid(unsafe_code)`, exports PNG and PDF, and Zed's editor uses it.

**Backup: `mermaid-rs-renderer` (`mmdr`).** It is faster and lighter, but its README calls it "early development".

**For Graphviz DOT: `layout-rs`.** It is pure Rust and small.

charts-rs also includes Mermaid, DOT, D2, PlantUML and C4 renderers, so one engine could cover both charts and diagrams.

### Cited Findings

**merman (Latias94/merman)**
- Latest stable is 0.12.5, released 2026-12-16. The crate was first published 2026-02-23 and has had 38 releases since. Downloads: 528,746 in total and 441,844 in the last 90 days. Licence: MIT OR Apache-2.0. — [crates.io](https://crates.io/crates/merman)
- GitHub has 722 stars and 5 open issues, with a push on 2026-12-18. One author made 11,242 commits; the next contributors are dependabot with 16 and lovasoa with 8. — [GitHub](https://github.com/Latias94/merman)
- README claims:
  - It "runs headlessly: its native rendering path needs no browser or JavaScript runtime".
  - It covers 35 diagram families.
  - A "Mermaid 12.4.1 Parity" mode exists. One layout option includes EPL-2.0 ELK, which brings a licence to watch.
  - The `png`, `pdf` and `bundled-fonts` features handle headless export.
  - It renders to ASCII and Unicode for terminals.
  - "Used by Zed. Zed uses Merman as its Rust Mermaid backend."
  - The upcoming 0.13.0 follows Mermaid 13.0.0 semantics.

  — [README](https://github.com/Latias94/merman/blob/main/README.md), [Zed PR #57644](https://github.com/zed-industries/zed/pull/57644)
- Its crate root declares `#![forbid(unsafe_code)]`. — [lib.rs](https://github.com/Latias94/merman/blob/main/crates/merman/src/lib.rs)

**mermaid-rs-renderer / mmdr (1jehuang/mermaid-rs-renderer)**
- Latest stable is 0.3.1 (2026-07-06), with 7 releases since its first in 2026-01. Downloads: 421,377 in total and 295,354 in the last 90 days. Licence: MIT. — [crates.io](https://crates.io/crates/mermaid-rs-renderer)
- GitHub has 1,848 stars and 69 open issues, with the last push on 2026-10-04. The author made 501 commits; the next contributor made 17. — [GitHub](https://github.com/1jehuang/mermaid-rs-renderer)
- The README's own caveat: "under active early development. Visual output quality... may not yet match mermaid-cli in all cases." It claims 100–1400x the speed of mermaid-cli, for example a 4.49 ms flowchart against 1,971 ms. — [README](https://github.com/1jehuang/mermaid-rs-renderer/blob/master/README.md)
- On Hacker News ("Show HN: Mmdr"), one commenter said the main speedup simply comes from not launching a browser. — [HN](https://news.ycombinator.com/item?id=46885868)
- A third-party Python wrapper (`mmdr` on PyPI) ships both engines. It describes merman as the default, targeting full parity with all diagram types, and mmdr as "faster and lighter, covers the most common diagram types". — [PyPI mmdr](https://pypi.org/project/mmdr/0.3.0/)

**layout-rs (nadavrot/layout), Graphviz DOT**
- Version 0.1.3 was released 2025-04-24, the only release in 24 months. Downloads: 1,076,255 in total and 366,197 in the last 90 days. Licence: MIT. GitHub has 741 stars, 22 open issues and 14 contributors, with a push on 2026-12-07. — [crates.io](https://crates.io/crates/layout-rs), [GitHub](https://github.com/nadavrot/layout)
- It "can parse Graphviz dot files and render them", both as a library and as a standalone tool. — [README](https://github.com/nadavrot/layout/blob/main/README.md)

**Others**
- `graphviz-rust` 0.9.10 (2026-11-14) has a non-standard licence on crates.io. Executing a layout needs the external Graphviz `dot` binary (UNVERIFIED from the primary source in this pass; the crate also contains a DOT parser and printer). — [crates.io](https://crates.io/crates/graphviz-rust)
- `pikchr` 0.1.5 (2026-12-15) wraps the C pikchr. Its GitHub repo `kinnison/pikchr` is **archived**, has 21 stars and 2 contributors. — [crates.io](https://crates.io/crates/pikchr), [GitHub](https://github.com/kinnison/pikchr)
- `d2`: no crate named `d2` exists on crates.io (the API returned not found). charts-rs claims a built-in D2 renderer. — [crates.io API](https://crates.io/api/v1/crates/d2), [charts-rs README](https://github.com/vicanso/charts-rs/blob/main/README.md)
- `mermaid-rs` 0.1.1 (2024-10-27, 6,027 downloads) is stale. — [crates.io](https://crates.io/crates/mermaid-rs)

### Inferences
- Mermaid is the best diagram input language for an LLM agent, because models write it fluently. merman is the strongest native renderer: it aims at parity, Zed uses it in production, and it has no unsafe code. Its single-author velocity, 11k commits in about 10 months, is an inference flag for review risk, as with charts-rs.
- Leave the ELK (EPL-2.0) layout feature off unless its licence is cleared.

### Gaps
- No independent visual comparison of merman, mmdr and charts-rs Mermaid output was found.
- No sequence-diagram-specific quality reports were found.

---

## 3. Vector rendering (SVG to PNG) and text and font handling

### Takeaway
Use **resvg + usvg + tiny-skia** (Linebender) to rasterise SVG. They are pure Rust, have no system libraries and declare `forbid(unsafe_code)` in resvg and usvg. Use **fontdb** to load fonts.

**For text shaping, use `harfrust`, not `rustybuzz`.** rustybuzz and `ttf-parser` both received "unmaintained" RustSec advisories in mid-2026, and usvg 0.51 already moved to harfrust and skrifa.

Use **cosmic-text** or **parley** only if we lay out rich text ourselves.

### Cited Findings
- **resvg / usvg** 0.51.0 were released 2026-12-07, with 7 releases in 12 months. Downloads for resvg: 52,366,428 in total and 26,220,634 in the last 90 days. Licence: Apache-2.0 OR MIT. GitHub (linebender/resvg) has 4,278 stars and 174 open issues, with a push on 2026-12-13 and 100+ contributors. — [crates.io resvg](https://crates.io/crates/resvg), [crates.io usvg](https://crates.io/crates/usvg), [GitHub](https://github.com/linebender/resvg)
- The resvg README claims:
  - "around 1600 tests", all SVG-to-PNG regression tests.
  - It "doesn't rely on any system libraries".
  - "There is no non-Rust code in the final binary".
  - "almost no unsafe code".
  - It targets static SVG, excluding `a`, `script`, `view` and `cursor`.
  - SVG 2 support is "in progress".

  — [README](https://github.com/linebender/resvg)
- `#![forbid(unsafe_code)]` is declared in both resvg and usvg. — [resvg lib.rs](https://github.com/linebender/resvg/blob/main/crates/resvg/src/lib.rs), [usvg lib.rs](https://github.com/linebender/resvg/blob/main/crates/usvg/src/lib.rs)
- **usvg 0.51's text stack is `fontdb` 0.24 + `harfrust` 0.16.1 + `skrifa` 0.50.** rustybuzz and ttf-parser are no longer listed. resvg's optional raster decoders are `gif` 0.14.1, `image-webp` 0.2.4 and `zune-jpeg` 0.5.9. — [usvg Cargo.toml](https://github.com/linebender/resvg/blob/main/crates/usvg/Cargo.toml), [resvg Cargo.toml](https://github.com/linebender/resvg/blob/main/crates/resvg/Cargo.toml)
- **tiny-skia** 0.12.0 was released 2026-02-02 (1 release in 24 months). Downloads: 93,975,933. Licence: BSD-3-Clause. GitHub has 1,707 stars and 32 contributors. It does not declare `forbid(unsafe_code)` at its crate root. — [crates.io](https://crates.io/crates/tiny-skia), [GitHub](https://github.com/linebender/tiny-skia)
- **vello_cpu** 0.5.0 (2026-12-07, 10 releases in 12 months) is Linebender's newer CPU renderer. — [crates.io](https://crates.io/crates/vello_cpu)
- **RUSTSEC-2026-0206** (2026-07-11): "`rustybuzz` is unmaintained". The recommended alternative is harfrust. The last rustybuzz release was 0.20.1 on 2024-11-12. — [advisory](https://rustsec.org/advisories/RUSTSEC-2026-0206.html), [crates.io](https://crates.io/crates/rustybuzz)
- **RUSTSEC-2026-0192** (2026-06-28): "`ttf-parser` is unmaintained". The recommended alternative is skrifa (Google Fonts' fontations). — [advisory](https://rustsec.org/advisories/RUSTSEC-2026-0192.html)
- **harfrust** 0.16.2 was released 2026-11-27, with 25 releases in 12 months. Downloads: 34,186,764. Licence: MIT. GitHub (harfbuzz org) has 353 stars and 40 contributors. — [crates.io](https://crates.io/crates/harfrust), [GitHub](https://github.com/harfbuzz/harfrust)
- **skrifa** 0.50.0 (2026-11-10) has had 17 releases in 12 months. Downloads: 77,629,824. Licence: MIT OR Apache-2.0. It comes from googlefonts/fontations. — [crates.io](https://crates.io/crates/skrifa)
- **fontdb** 0.24.0 (2026-07-29) had 1 release in 24 months. Licence: MIT. GitHub (RazrFalcon, a personal account) has 182 stars and 21 contributors. — [crates.io](https://crates.io/crates/fontdb), [GitHub](https://github.com/RazrFalcon/fontdb)
- **cosmic-text** 0.19.0 (2026-04-22) has had 8 releases in 12 months. Downloads: 16,349,494. Licence: MIT OR Apache-2.0. GitHub (pop-os) has 2,210 stars and 142 open issues. — [crates.io](https://crates.io/crates/cosmic-text), [GitHub](https://github.com/pop-os/cosmic-text)
- **parley** 0.14.0 (2026-12-02, Linebender) has had 8 releases in 12 months. — [crates.io](https://crates.io/crates/parley)
- **swash** 0.2.11 (2026-12-14) has had 5 releases in 12 months. GitHub (dfrg, a personal account) has 889 stars. — [crates.io](https://crates.io/crates/swash), [GitHub](https://github.com/dfrg/swash)
- **ab_glyph** 0.2.33 (2026-12-11) is a simple glyph rasteriser. Downloads: 63,473,989. — [crates.io](https://crates.io/crates/ab_glyph)
- No RustSec advisories exist for resvg, usvg, tiny-skia, fontdb, harfrust, cosmic-text or swash, and no GitHub advisories exist for resvg, usvg, tiny-skia, fontdb, cosmic-text or swash. — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates), [GitHub advisories](https://github.com/advisories?query=ecosystem%3Arust)

### Inferences
- For CJK and emoji: load Noto Sans CJK and Noto Color Emoji into a `fontdb::Database` and pass it to usvg. Emoji colour support in resvg (COLR, CBDT or SVG glyphs) was not verified in this pass, so it must be tested.
- Every crate we pick should be on the harfrust/skrifa side of the split. Run `cargo deny` with the RustSec database, and the unmaintained `ttf-parser` will show up through plotters' `ttf` feature and through charts-rs.

### Gaps
- resvg's exact pass rate against Chrome and librsvg was not available in the README text.
- Emoji (colour font) rendering in resvg 0.51 is UNVERIFIED.

---

## 4. Raster image processing to replace Pillow

### Takeaway
**Base: `image` 0.25.10.** It handles format input and output, EXIF orientation (`apply_orientation`) and basic operations.

**Add:**
- `fast_image_resize` for fast, high-quality resizing.
- `imageproc` for drawing and filters, at version 0.26.2 or later and with the patched lines in mind.
- Prefer the pure-Rust decoders: `png`, `gif` and `image-webp` all declare `forbid(unsafe_code)`, and `zune-jpeg` is the JPEG decoder.

**Avoid the C-library bindings** `webp`/`libwebp-sys` and `mozjpeg`. Each has a past advisory, including the libwebp heap overflow that was exploited in the wild.

The `image` crate itself warns that "many decoders will panic on malicious input". Decoding untrusted input therefore needs panic isolation and size limits.

### Cited Findings

**image (image-rs/image)**
- Latest stable is 0.25.10, released 2026-03-10. There were 5 releases in 24 months. Downloads: 301,210,095 in total and 109,273,142 in the last 90 days. Licence: MIT OR Apache-2.0. — [crates.io](https://crates.io/crates/image)
- GitHub has 5,947 stars and 256 open issues, with 100+ contributors (image-rs org). — [GitHub](https://github.com/image-rs/image)
- The release notes say, under "Known issues": "**Many decoders will panic on malicious input.**" An unreleased "Version Next" with breaking changes (MSRV 1.88) points to a coming 0.26. — [CHANGES.md](https://github.com/image-rs/image/blob/main/CHANGES.md)
- **EXIF orientation:**
  - 0.25.4 added `ImageDecoder::orientation()` for JPEG, WebP and TIFF, `DynamicImage::apply_orientation()`, and `ImageDecoder::exif_metadata()`.
  - 0.25.7, later yanked, added Exif embedding for JPEG, PNG and WebP writes, plus functions to extract or clear orientation.
  - 0.25.9 added XMP extraction (PNG, JPEG, GIF, WebP, TIFF) and IPTC reading.

  — [CHANGES.md](https://github.com/image-rs/image/blob/main/CHANGES.md)
- Its crate root does not declare `forbid(unsafe_code)`. — [lib.rs](https://github.com/image-rs/image/blob/main/src/lib.rs)
- Past advisories:
  - **RUSTSEC-2019-0014** / CVE-2019-16138: use-after-free in the HDR decoder, CVSS critical, fixed in 0.21.3 and later.
  - **RUSTSEC-2020-0073** / CVE-2020-35916: unsound, fixed in 0.23.12 and later.

  None is open against 0.25. — [RUSTSEC-2019-0014](https://rustsec.org/advisories/RUSTSEC-2019-0014.html), [RUSTSEC-2020-0073](https://rustsec.org/advisories/RUSTSEC-2020-0073.html)

**Decoders and encoders (all checked in advisory-db and GitHub advisories: no entries for png, gif, tiff, image-webp, zune-jpeg, jpeg-decoder, ravif, rav1e, avif-decode or exr)** — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)

| Crate | Latest stable (date) | Releases in 12 / 24 months | Total downloads | Unsafe policy | Notes |
|---|---|---|---|---|---|
| `png` | 0.18.1 (2026-02-14) | 1 / 6 | 383,330,742 | `#![forbid(unsafe_code)]` | image-rs org, 535 stars, 91 open issues |
| `gif` | 0.14.2 (2026-04-09) | 1 / 5 | 213,875,937 | `#![forbid(unsafe_code)]` | image-rs |
| `image-webp` | 0.2.5 (2026-12-02) | 1 / 5 | 141,975,289 | `#![forbid(unsafe_code)]`; README: "this crate and all of its dependencies currently contain no unsafe code" | Decoder handles all WebP features at 70–100% of libwebp's speed; the encoder handles lossy and lossless but compresses less well than libwebp |
| `tiff` | 0.11.3 (2026-02-10) | 4 / 8 | 186,660,451 | No crate-root forbid | image-rs; licence MIT |
| `zune-jpeg` | 0.5.17 (2026-12-16) | 12 / 35 | 208,381,909 | No crate-root forbid (uses SIMD) | GitHub etemesi254/zune-image: 516 stars, 69 contributors; the default JPEG decoder in image 0.25.9 and later |
| `jpeg-decoder` | 0.3.2 (2025-06-21) | 0 / 1 | 105,583,496 | n/a | Superseded by zune-jpeg in image |
| `jpeg-encoder` | 0.7.1 (2026-07-27) | 2 | 13,347,091 | n/a | Licence (MIT OR Apache-2.0) AND IJG |
| `ravif` (AVIF encoder) | 0.13.0 (2026-01-19) | 1 / 4 | 72,845,588 | n/a | BSD-3-Clause; pulls in rav1e (heavy) |
| `avif-decode` | 3.0.0 (2026-09-20) | 3 | 105,850 | n/a | BSD-3-Clause |
| `oxipng` | 10.2.1 (2026-09-02) | 4 | 2,763,578 | n/a | PNG optimiser |

— Sources: [png](https://crates.io/crates/png), [gif](https://crates.io/crates/gif), [image-webp](https://crates.io/crates/image-webp), [tiff](https://crates.io/crates/tiff), [zune-jpeg](https://crates.io/crates/zune-jpeg), [jpeg-decoder](https://crates.io/crates/jpeg-decoder), [jpeg-encoder](https://crates.io/crates/jpeg-encoder), [ravif](https://crates.io/crates/ravif), [avif-decode](https://crates.io/crates/avif-decode), [oxipng](https://crates.io/crates/oxipng); unsafe checks from each repo's `src/lib.rs` ([png](https://github.com/image-rs/image-png/blob/master/src/lib.rs), [image-webp](https://github.com/image-rs/image-webp), [gif](https://github.com/image-rs/image-gif)); [image CHANGES](https://github.com/image-rs/image/blob/main/CHANGES.md) for the zune-jpeg upgrade.

**C-binding WebP and JPEG crates, with advisories**
- **RUSTSEC-2023-0061** (`libwebp-sys`, CVE-2023-4863 / CVE-2023-5129): an out-of-bounds write in `BuildHuffmanTable`. "Google warns the vulnerability has been exploited in the wild." Patched in 0.9.3 and later. — [advisory](https://rustsec.org/advisories/RUSTSEC-2023-0061.html)
- **RUSTSEC-2024-0443** (`webp`): an out-of-bounds read when encoding from a short input slice. Patched in 0.3.1 and later. — [advisory](https://rustsec.org/advisories/RUSTSEC-2024-0443.html)
- `mozjpeg` has **RUSTSEC-2020-0165**. Its content was not read in this pass. — [advisory-db dir](https://github.com/rustsec/advisory-db/tree/main/crates/mozjpeg)

**imageproc (image-rs/imageproc)**
- Version 0.27.0 was released 2026-06-02, with 7 releases in 12 months. Downloads: 16,688,456. Licence: MIT. GitHub has 994 stars, 89 open issues and 88 contributors. — [crates.io](https://crates.io/crates/imageproc), [GitHub](https://github.com/image-rs/imageproc)
- Three soundness advisories were published 2026-05-01, all out-of-bounds reads:
  - **RUSTSEC-2026-0115**: `binary_descriptors::brief`, an overflowed bounds check.
  - **RUSTSEC-2026-0116**: `Kernel` size check overflow leading to an OOB read in an `unsafe` function.
  - **RUSTSEC-2026-0117**: `warp_into` NaN bounds check, giving an "arbitrary read primitive in the first 32-bits of address space" with bilinear sampling.

  Patched in 0.26.2 and later (plus backports to 0.23.1, 0.24.1 and 0.25.1). 0.27.0 is therefore patched. — [0115](https://rustsec.org/advisories/RUSTSEC-2026-0115.html), [0116](https://rustsec.org/advisories/RUSTSEC-2026-0116.html), [0117](https://rustsec.org/advisories/RUSTSEC-2026-0117.html)

**fast_image_resize (Cykooz/fast_image_resize)**
- Version 6.2.0 was released 2026-11-20, with 5 releases in 12 months and 16 in 24 months. Downloads: 28,562,124. Licence: MIT OR Apache-2.0. GitHub has 473 stars, 4 open issues and 12 contributors, and is mainly one maintainer. It does not declare a crate-root `forbid(unsafe_code)` (it uses SIMD). No advisories. — [crates.io](https://crates.io/crates/fast_image_resize), [GitHub](https://github.com/Cykooz/fast_image_resize)

**photon-rs (silvia-odwyer/photon)**
- Version 0.3.3 (2025-05-10) had 1 release in 24 months. Downloads: 102,445. Licence: Apache-2.0. GitHub has 3,923 stars, 51 open issues and 49 contributors, with the last push on 2026-09-18. It is WASM-oriented. — [crates.io](https://crates.io/crates/photon-rs), [GitHub](https://github.com/silvia-odwyer/photon)

**zune-image**
- Version 0.5.0 (2026-01-24) is an alternative full stack from the zune-jpeg author. Downloads: 176,926. — [crates.io](https://crates.io/crates/zune-image)

**EXIF crates**
- **kamadak-exif** 0.6.2 (2026-11-05) is BSD-2-Clause. It has 262 stars and 7 contributors. Past advisory **RUSTSEC-2021-0143** / CVE-2021-21235: an infinite-loop denial of service on crafted PNG, affecting 0.5.2 only and patched in 0.5.3 and later. — [crates.io](https://crates.io/crates/kamadak-exif), [advisory](https://rustsec.org/advisories/RUSTSEC-2021-0143.html)
- **nom-exif** 3.8.0 (2026-09-07) has had 23 releases in 12 months. crates.io lists its licence as "non-standard". — [crates.io](https://crates.io/crates/nom-exif)

### Inferences
- Because `image` documents panics on malicious input, decoding untrusted uploads should:
  - run in a subprocess or behind `catch_unwind`;
  - set `image::Limits` (maximum width, height and allocation);
  - stay inside the locked-down container that already exists.

  A pure-Rust panic is a denial of service, not memory corruption. That is still far better than libwebp's exploited heap overflow.
- Use only the pure-Rust decoder features (`png`, `gif`, `webp` via image-webp, `jpeg` via zune-jpeg) and never enable `libwebp`-, `mozjpeg`- or `dav1d`-based features. This keeps the C attack surface out of the binary.
- With `image::DynamicImage::apply_orientation` built in, a separate EXIF crate is unnecessary just for orientation.
- Gaps against Pillow:
  - No ImageFont-quality text drawing (imageproc's `draw_text` uses ab_glyph, with no shaping). Draw text by composing SVG and rendering it through resvg instead.
  - No built-in ImageOps or ImageEnhance equivalents beyond imageproc and image's blur, contrast and brighten.
  - Animated GIF and WebP writing is more limited.
  - Weaker colour management, though CICP and moxcms support was added in 0.25.7 (yanked) and later.

### Gaps
- Whether `image`, `png` or `zune-jpeg` are continuously fuzzed (for example in OSS-Fuzz) was not verified in this pass.
- Whether `image-webp`'s lossy encoder is in the 0.2.5 release or only on main is UNVERIFIED. The README currently says lossy and lossless.
- The content of RUSTSEC-2020-0165 (mozjpeg) was not read.

---

## 5. QR codes and barcodes

### Takeaway
**QR, first choice: `qrcode`** (kennytm). Version 0.15.0 came out in November 2026, it has 32 million downloads, and it renders SVG and images natively. **Backup: `fast_qr`.**

**1-D barcodes: `barcoders`.** It is stable, but its last release was April 2024. **Wider symbology coverage (DataMatrix, PDF417, Aztec): `rxing`,** a ZXing port that is active.

No advisories exist for any of them.

### Cited Findings
- **qrcode** 0.15.0 was released 2026-11-19, its only release in 24 months. Downloads: 32,018,348 in total and 11,808,177 in the last 90 days. Licence: MIT OR Apache-2.0. GitHub has 567 stars, 34 open issues and 15 contributors (a personal account). Default features are `std`, `image`, `svg`, `pic` and `eps`. It does not declare a crate-root `forbid(unsafe_code)`. — [crates.io](https://crates.io/crates/qrcode), [GitHub](https://github.com/kennytm/qrcode-rust), [Cargo.toml](https://github.com/kennytm/qrcode-rust/blob/master/Cargo.toml)
- **fast_qr** 0.15.0 was released 2026-12-15, with 2 releases in 12 months. Downloads: 484,837. Licence: MIT. GitHub has 293 stars and 16 contributors. The README claims it is "approximately 15-34 times faster than `qrcode`" and offers raw matrix, SVG and image output. — [crates.io](https://crates.io/crates/fast_qr), [README](https://github.com/erwanvivien/fast_qr)
- **qrcodegen** 1.8.0 (2022-04-17, Nayuki) has had no release since 2022. — [crates.io](https://crates.io/crates/qrcodegen)
- **barcoders** 2.0.0 (2024-04-03) has had no release in 24 months. Downloads: 800,245. Licence: MIT OR Apache-2.0. GitHub has 185 stars, with the last push on 2025-10-31. — [crates.io](https://crates.io/crates/barcoders), [GitHub](https://github.com/buntine/barcoders)
- **rxing** 0.9.4 (2026-11-08) has had 7 releases in 12 months. Downloads: 1,118,658. Licence: Apache-2.0. GitHub has 346 stars and 26 contributors. — [crates.io](https://crates.io/crates/rxing), [GitHub](https://github.com/rxing-core/rxing)
- No RustSec or GitHub advisories exist for qrcode, fast_qr, barcoders or rxing. — [advisory-db](https://github.com/rustsec/advisory-db/tree/main/crates)

### Inferences
- QR and barcode generation has no decoding of untrusted input, so its attack surface is minimal. Pick on output formats and maintenance. qrcode's built-in SVG output feeds straight into the resvg pipeline.

### Gaps
- The symbology list of barcoders (EAN-13, Code128 and others) and rxing's encoder support per format were not verified from primary docs in this pass.

---

**Cross-cutting summary for the report writer (every cell is drawn from the cited findings in sections 1 to 5):**

| Area | First choice | Backup | Main risk |
|---|---|---|---|
| Charts | charts-rs 2.7.0 (JSON + schemas, pure Rust) | plotters 0.3.7 | charts-rs has one author; plotters has had no release since 2024-09 and weak font fallback |
| Diagrams | merman 0.12.5 (Mermaid parity, used by Zed) | mermaid-rs-renderer 0.3.1; layout-rs 0.1.3 for DOT | single-author velocity; EPL-2.0 ELK option |
| SVG to PNG and text | resvg/usvg 0.51 + fontdb 0.24 + harfrust 0.16 + skrifa | vello_cpu 0.5 (newer); cosmic-text or parley for layout | rustybuzz and ttf-parser unmaintained (RustSec 2026); keep them out |
| Raster | image 0.25.10 + fast_image_resize 6.2 + imageproc ≥0.26.2 | zune-image 0.5 | decoders may panic on malicious input; never use the libwebp or mozjpeg bindings |
| QR and barcode | qrcode 0.15 | fast_qr 0.15; rxing 0.9.4 / barcoders 2.0 | low |
| JavaScript-runtime engines (not recommended) | — | charming ssr (deno_core V8), vl-convert (V8), plotly_static (WebDriver + browser) | a large binary and a JavaScript attack surface inside the container |
