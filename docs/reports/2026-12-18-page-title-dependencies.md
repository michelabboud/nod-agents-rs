# Dependency vetting — HTML page titles in the server (task 12)

**Date:** 2026-12-18 · **Crate:** `nod-server` · **Use:** an HTML artifact is titled by its `<title>`, as upstream's `artifactTitle` does with parse5 (first 8 KiB, HTML-namespace title, whitespace collapsed).

| Crate | Pin | Why it won | Health and security (checked 2026-12-18 on crates.io and RustSec) |
|---|---|---|---|
| `lol_html` | =3.0.3, no default features | Cloudflare's streaming HTML parser: spec tokenizer with RCDATA handling for `<title>`, CSS selectors with descendant combinators, a hard memory cap (`MemorySettings::with_max_allowed_memory_usage`; the default is unlimited, so it is set to 256 KiB) | Latest stable (2026-10-28); releases in June, July and October 2026; 8.7M downloads; BSD-3-Clause; no RustSec advisory. New to the lockfile. |
| `htmlize` | =1.1.0, feature `unescape` | lol_html passes text through undecoded; a title's character references (`&amp;`, `&mdash;`, `&#x26;`) are decoded by the browser, so they must be decoded here. htmlize implements the full WHATWG entity table with the spec's text-context rules | Latest stable (2026-04-13); 7M downloads; MIT OR Apache-2.0; single maintainer; no RustSec advisory. Already in the lockfile through `merman` (nod-artifacts); the `unescape` feature adds `phf`. |

**Alternatives weighed.** `html5gum` (backup in the discovery report): a tokenizer that decodes entities but does not track SVG/MathML nesting, so excluding a foreign `<title>` would be hand-written. `html5ever` (already in the tree through merman): a full tree builder like parse5, but it needs a `TreeSink` implementation for one string. A hand-written entity table: 2,231 entries to keep correct.

**Gotcha found while building.** lol_html reports an SVG `<title>` in the HTML namespace (it is an HTML integration point), so `namespace_uri()` alone does not exclude it; a `svg title, math title` handler registered first marks it, and handlers for one element run in registration order. A regression test covers it.

**Advisory check (2026-12-18):** `cargo deny --manifest-path crates/nod-server/Cargo.toml check advisories` reports only RUSTSEC-2026-0543 (chrono unmaintained). chrono is a direct server dependency from before this change and is not reached through `lol_html` or `htmlize` (`cargo tree -i chrono`); it is logged in BACKLOG.
