# Rust crates for archives, calendar/contact files, OCR, data formats, SQLite and dependency auditing (survey as of 2026-12-18)

Method note: version numbers, release dates, download counts, owners, MSRV and feature lists come from the crates.io JSON API (`https://crates.io/api/v1/crates/<name>`), pulled 2026-12-18. Stars, open issue+PR counts, last push and archive status come from the GitHub REST API on the same day. "Open" counts from GitHub include pull requests. Advisory facts come from the raw files in `rustsec/advisory-db` (`crates/<name>/RUSTSEC-*.md`). Nothing was installed or run. A crate absent from `advisory-db/crates/` had no RustSec entry on 2026-12-18; GitHub security advisories that never reached RustSec were not checked crate by crate (gap).

## 1. Archives: zip, async_zip, rc-zip, tar, flate2, xz/lzma, zstd, 7z, and safe extraction

### Takeaway
Writing archives is safe with all of these crates. Extracting untrusted archives is where the advisories cluster. `zip` 9.x (after a large wave of extraction advisories in October 2026) and `tar` ≥ 0.4.45 are the first choices, plus `flate2` (pure-Rust backend), `liblzma` (C, maintained) or `lzma-rust2` (pure Rust) for xz, `zstd` ≥ 0.14.3, and `sevenz-rust2` for 7z. Nod's tool should still do its own path, symlink and size checks rather than call any crate's `extract()`/`unpack()` convenience function.

### Cited Findings

**zip (crate `zip`, repo zip-rs/zip2)**
- Latest 9.10.0 released 2026-12-18. The 9.x line started 2026-10-09. It has 162 published versions (17 yanked), 71 of them released in 2025–2026. Major versions in that time: 2.3.0 (2025-03-16), 3.0.0 (2025-05-15), 4.0.0 (2025-05-21), 5.0.0 (2025-09-05), 6.0.0 (2025-10-09), 7.0.0 (2025-12-19), 8.0.0 (2026-02-15), 9.0.0 (2026-10-09). License MIT, MSRV 1.89. Default features: aes-crypto, bzip2, deflate64, deflate, lzma, ppmd, time, zstd, xz — [crates.io API](https://crates.io/crates/zip)
- 403.3M total downloads, 132.1M recent. crates.io owners are `Plecra` and `Pr0methean`. Repo: 396 stars, 46 open issues+PRs, pushed 2026-12-18, owned by the zip-rs org. Top committers are Pr0methean (1,685 commits) and mvdnes (304, the original author) — [crates.io](https://crates.io/crates/zip), [GitHub zip-rs/zip2](https://github.com/zip-rs/zip2)
- Maintainer history: Pr0methean maintained the fork `zip_next`. On 2024-04-18 he opened "This crate is unmaintained" against the old repo (now `zip-rs/zip-old`). `zip_next` became a wrapper around `zip` ("where all future development will take place"), and that wrapper repo was archived 2024-04-20. The first unyanked `zip` 1.x on crates.io is 1.1.0 (2024-04-20), and 2.0.0 (2024-05-24) is yanked — [zip-old issue #446](https://github.com/zip-rs/zip-old/issues/446), [zip-next-wrapper](https://github.com/Pr0methean/zip-next-wrapper), crates.io API. UNVERIFIED: the exact date and terms of the crates.io name handover from mvdnes.
- The October 2026 yank incident: on 2026-10-16 every version except 9.0.3/9.0.4 was yanked ahead of publishing advisories GHSA-vv5m-jxxh-4627, GHSA-4v9h-p7m9-rh26 and GHSA-4684-h2q9-2vcp. The maintainer cited "over 90% of the downloads were still of vulnerable versions". On 2026-10-18 all versions were unyanked and the yank policy was repealed. The maintainer said backports would wait because "we've had security issues reported even against 9.0.5". Downstream CI broke (wasm-pack `cargo install`, SpacetimeDB, cargo-deny in Lucerna) — [zip2 issue #1075](https://github.com/zip-rs/zip2/issues/1075), [quarto-dev/q2 #853](https://github.com/quarto-dev/q2/issues/853), [SpacetimeDB PR #6312](https://github.com/clockworklabs/SpacetimeDB/pull/6312)
- Maintainer strain: a dev.to piece says the lead maintainer received 27 advisories, 18 of them in one month, and is "operating under severe personal and financial strain". This is a secondary source with an advocacy tone — [DEV Community](https://dev.to/serbyte/zip-crate-maintainer-overwhelmed-community-support-and-funding-needed-to-sustain-project-16ll)
- In 9.x, entry `name()` returns a `Result`, so moving to 9.x is an API break — [microvms-agentd PR #619](https://github.com/laithalsaadoon/microvms-agentd/pull/619)
- RustSec advisories against `zip`, all extraction or reading paths:
  - RUSTSEC-2025-0168 / CVE-2025-29787 (2025-03-16): symlink path canonicalization allowed an arbitrary file write; patched ≥ 2.3.0.
  - RUSTSEC-2026-0367 (2026-10-09): SUID/SGID/sticky bits preserved on extract.
  - RUSTSEC-2026-0368: `extract` creates symlinks whose targets are outside the destination.
  - RUSTSEC-2026-0369: Unix permissions applied through symlinks.
  - RUSTSEC-2026-0429: process abort from a symlink entry with a huge declared size (`Vec::with_capacity(file.size())`).
  - RUSTSEC-2026-0545: AES entries returned without checking the HMAC when data is truncated.
  - RUSTSEC-2026-0546: writes outside the destination via absolute or chained symlink targets (text-only path comparison).
  - RUSTSEC-2026-0547: legacy Shrink/Reduce/Implode decoders preallocate the declared size (memory exhaustion).
  - All of the above are patched ≥ 9.0.0. RUSTSEC-2026-0548 (local-header name differs from the central directory in `ZipStreamReader`) is patched ≥ 9.0.5.
  - [advisory-db crates/zip](https://github.com/rustsec/advisory-db/tree/main/crates/zip)
- The README says native async is not implemented and points to `async_zip`, calling it "still in beta" and possibly "not as secure". The project fuzzes with `cargo afl` and carries an OpenSSF Best Practices badge — [zip2 README](https://github.com/zip-rs/zip2)
- `zip-extract` (a helper for extracting zips) is deprecated by its author, archived 2025-09-08, and flagged RUSTSEC-2025-0172 "use the `zip >= 2.4.0` crate instead" — [RUSTSEC-2025-0172](https://github.com/rustsec/advisory-db/blob/main/crates/zip-extract/RUSTSEC-2025-0172.md)

**async_zip**
- 0.0.19 released 2026-08-22. The previous releases were 0.0.18 (2025-08-09) and 0.0.17 (2024-04-03), so it ships about once a year. License MIT. 9.0M total / 2.7M recent downloads. Repo Majored/rs-async-zip: 196 stars, 24 open, pushed 2026-12-01. Effectively one maintainer (Majored, 380 commits; the next contributor has 18). No RustSec entry — [crates.io](https://crates.io/crates/async_zip), [GitHub](https://github.com/Majored/rs-async-zip)

**rc-zip**
- 5.4.1 released 2025-11-19, with a burst of releases in November 2025 and nothing after it. Apache-2.0 OR MIT. 2.8M / 865K downloads. Repo bearcove/rc-zip: 410 stars, 23 open; the GitHub API reports the last push as 2026-11-15, a year after the last crates.io release (see Gaps). It is a sans-I/O zip reader. No RustSec entry — [crates.io](https://crates.io/crates/rc-zip), [GitHub](https://github.com/bearcove/rc-zip)

**tar**
- 0.4.47 released 2026-12-14. Earlier releases: 0.4.46 (2026-05-18), 0.4.45 (2026-03-19), 0.4.44 (2025-02-22), so about four releases a year. MIT OR Apache-2.0, MSRV 1.65, default feature `xattr`. 337.0M / 103.4M downloads. The repo is now composefs/tar-rs (751 stars, 175 open, pushed 2026-12-14). The single crates.io owner is `cgwalters`; the crate was originally alexcrichton's. Recent commits include "builder: Reject `..` in long paths past the 100-byte mark" (2026-10-23) — [crates.io](https://crates.io/crates/tar), [GitHub](https://github.com/composefs/tar-rs)
- RustSec advisories against `tar`:
  - RUSTSEC-2021-0080 (links can create directories outside the target; patched ≥ 0.4.36).
  - RUSTSEC-2026-0067 / CVE-2026-33056 (`unpack_in` can chmod arbitrary directories through symlinks; patched ≥ 0.4.45).
  - RUSTSEC-2026-0068 / CVE-2026-33055 (PAX size header ignored when the base size is nonzero, a parser differential; patched ≥ 0.4.45).
  - Also RUSTSEC-2018-0002.
  - [advisory-db crates/tar](https://github.com/rustsec/advisory-db/tree/main/crates/tar)
- Async tar is a minefield:
  - `tokio-tar` has had no release since 2023-07-14 and carries RUSTSEC-2025-0111 ("TARmageddon", CVE-2025-62518, PAX smuggling, no patch).
  - `astral-tokio-tar` had six advisories and was declared unmaintained on 2026-11-03 (RUSTSEC-2026-0440). Astral recommends its `tar-codec` instead (0.0.21, 2026-12-09, pre-1.0).
  - `async-tar` 0.7.0 (2026-11-24) has no RustSec entry.
  - [RUSTSEC-2025-0111](https://github.com/rustsec/advisory-db/blob/main/crates/tokio-tar/RUSTSEC-2025-0111.md), [RUSTSEC-2026-0440](https://github.com/rustsec/advisory-db/blob/main/crates/astral-tokio-tar/RUSTSEC-2026-0440.md), [Edera "tarmageddon"](https://edera.dev/stories/tarmageddon)

**flate2 (gzip/deflate)**
- 1.1.11 released 2026-11-06, with several releases in 2026 (1.1.8 Jan, 1.1.9 Feb, 1.1.10 Aug). MIT OR Apache-2.0, MSRV 1.67. The default backend is `rust_backend` (miniz_oxide), and `zlib-rs`, `zlib-ng` and C `zlib` are optional. 993M / 305M downloads. Repo rust-lang/flate2-rs: 1,140 stars, 34 open, pushed 2026-12-13. No RustSec entry — [crates.io](https://crates.io/crates/flate2), [GitHub](https://github.com/rust-lang/flate2-rs)
- Backends: `miniz_oxide` 0.9.1 (2026-03-13, 1.30B downloads) and `zlib-rs` 0.6.10 (2026-12-15, Trifecta Tech Foundation, "memory-safe zlib implementation", license Zlib) — [crates.io miniz_oxide](https://crates.io/crates/miniz_oxide), [crates.io zlib-rs](https://crates.io/crates/zlib-rs)

**xz / LZMA**
- `xz2`: last release 0.1.7 on 2022-06-06, repo last pushed 2024-02-26, 40 open. It binds C liblzma through `lzma-sys`. No RustSec entry but effectively dormant — [crates.io](https://crates.io/crates/xz2), [GitHub](https://github.com/alexcrichton/xz2-rs)
- `liblzma` (a maintained fork of xz2 by the portable-network-archive org): 0.4.9 released 2026-10-19, about six releases in 2025–2026. MIT OR Apache-2.0. 32.6M / 11.1M downloads. Small repo (31 stars, 10 open, pushed 2026-12-18). It wraps C liblzma. No RustSec entry — [crates.io](https://crates.io/crates/liblzma), [GitHub](https://github.com/portable-network-archive/liblzma-rs)
- `lzma-rs` (pure Rust): last release 0.3.0 on 2023-01-04, repo last pushed 2024-07-17, 42 open. MIT. It still gets 49.9M total downloads, mostly as a transitive dependency — [crates.io](https://crates.io/crates/lzma-rs), [GitHub](https://github.com/gendx/lzma-rs)
- `lzma-rust2` (pure Rust, by hasenbanck, the same author as sevenz-rust2): 0.26.1 released 2026-12-11. Apache-2.0. 43.4M / 20.9M downloads. 56 stars, 5 open, pushed 2026-12-14 — [crates.io](https://crates.io/crates/lzma-rust2), [GitHub](https://github.com/hasenbanck/lzma-rust2)
- `xz` (youknowone): its version list is anomalous — max_stable is 0.1.0 (2020), with a 0.4.6-rc.0 published 2026-06-02 — [crates.io](https://crates.io/crates/xz)

**zstd**
- `zstd` (gyscos, binds C libzstd via `zstd-sys`): two maintained lines, 0.14.5 and 0.13.6, both released 2026-11-24. BSD-3-Clause. 557M / 165M downloads. 676 stars, 64 open, pushed 2026-12-14. A single-person owner (gyscos) — [crates.io](https://crates.io/crates/zstd), [GitHub](https://github.com/gyscos/zstd-rs)
- RustSec advisories, all dated 2026-10-16:
  - RUSTSEC-2026-0391 (data leaks between streams on a reused context; patched ^0.13.4 / ≥ 0.14.3).
  - RUSTSEC-2026-0392 (uninitialized memory on a corrupt legacy frame; ≥ 0.8.0).
  - RUSTSEC-2026-0393 (unsound out-of-bounds read in dictionary training; ≥ 0.4.10).
  - `zstd-sys` RUSTSEC-2026-0410 (a wasm-only allocator shim; patched ≥ 2.1.2).
  - [advisory-db crates/zstd](https://github.com/rustsec/advisory-db/tree/main/crates/zstd)
- `ruzstd` (pure Rust): 0.9.1 released 2026-10-11. MIT. 94.0M / 28.0M downloads. 462 stars, 18 open. No RustSec entry — [crates.io](https://crates.io/crates/ruzstd), [GitHub](https://github.com/KillingSpark/zstd-rs). UNVERIFIED: whether ruzstd's compressor is production-grade at higher levels.

**7z**
- `sevenz-rust` (dyz1990): last release 0.6.1 on 2024-07-17; the repository was deleted. RUSTSEC-2026-0246 marks it unmaintained ("migrate … to `sevenz-rust2`"), and RUSTSEC-2026-0245 is an unpatched path traversal in `decompress_impl` (arbitrary file write) — [RUSTSEC-2026-0245](https://github.com/rustsec/advisory-db/blob/main/crates/sevenz-rust/RUSTSEC-2026-0245.md), [RUSTSEC-2026-0246](https://github.com/rustsec/advisory-db/blob/main/crates/sevenz-rust/RUSTSEC-2026-0246.md)
- `sevenz-rust2` (hasenbanck fork, pure Rust): 0.28.0 released 2026-12-11, with 48 releases since 2025-01-01. Apache-2.0, MSRV 1.93. Default features: aes256, bzip2, compress, ppmd, util; zstd, lz4, brotli and deflate are optional. 3.3M / 2.0M downloads. 134 stars, 4 open, pushed 2026-12-16. A single owner. No RustSec entry — [crates.io](https://crates.io/crates/sevenz-rust2), [GitHub](https://github.com/hasenbanck/sevenz-rust2)

**Other**
- `compress-tools` (libarchive bindings) 0.16.2 (2026-12-07) fixed RUSTSEC-2026-0658, symlink-based writes outside the destination — [RUSTSEC-2026-0658](https://github.com/rustsec/advisory-db/blob/main/crates/compress-tools/RUSTSEC-2026-0658.md)
- `unrar` 0.5.8 (2025-02-19) binds the proprietary UnRAR source. UNVERIFIED: license terms for redistribution — [crates.io](https://crates.io/crates/unrar)

### Inferences
- Every extractor in this set (zip, tar, tokio-tar/astral, sevenz-rust, compress-tools, zip-extract) has had a symlink or path-traversal advisory. The pattern is systemic, not crate-specific. Nod's tool should do the following itself:
  1. Never call `ZipArchive::extract` / `Archive::unpack`.
  2. Iterate entries.
  3. Reject absolute paths, `..`, and symlink and hardlink entries by default.
  4. Mask permission bits.
  5. Cap entry count, per-entry size and total size by counting bytes actually decompressed, never the declared sizes.
  6. Write with `openat`-style confinement (for example `cap-std`; not researched here).
- For create-only use (the agent builds archives), the risk surface is small. `zip` 9.x with only the `deflate` (+ `zstd`/`xz` if needed) features and `tar` + `flate2` covers .zip, .tar.gz, .tar.xz and .tar.zst.
- Pin `zip` to ≥ 9.0.5 (≥ 9.10.0 today). Expect frequent majors (a new major roughly every 2–4 months in 2025–2026) and maintainer-driven churn such as the yank incident. A pure-Rust backup for reading is `rc-zip`, though it has had no release since 2025-11.
- xz: `liblzma` if C is acceptable (it is the maintained xz2 successor); `lzma-rust2` if pure Rust is preferred. Avoid `xz2` and `lzma-rs` as direct dependencies.
- Async tar crates should be avoided; Nod's tool is a one-shot CLI and needs no async.
- zstd: first choice `zstd` ≥ 0.14.3 (C libzstd, the reference implementation), backup `ruzstd` (pure Rust).

### Gaps
- The rc-zip push date is ambiguous: the GitHub API said 2026-11-15 while the last crates.io release is 2025-11-19. I did not reconcile these by reading the commit log.
- Per-crate `unsafe` counts (cargo-geiger) were not measured; that would require running a tool.
- No first-hand r/rust thread was found. Issue #1075 links a Reddit post titled roughly "zip needs a lot more support", whose content was not retrieved.
- Zip-bomb protections built into `zip` 9.x (beyond the RUSTSEC-2026-0429/0547 fixes) were not confirmed from docs.

## 2. iCalendar (.ics): icalendar, ical, calcard, rrule, others

### Takeaway
`icalendar` (hoodie) is the clear first choice for building .ics files. It is actively released, MIT/Apache, has an optional parser, and has `chrono-tz` and `recurrence` features. `calcard` was technically the most complete (iCal + vCard + JSCalendar, RRULE expansion), but its standalone repo was archived on 2026-10-26 and development moved into the Stalwart monorepo, so it is a risky dependency. `rrule` has had no release since 2025-04.

### Cited Findings
- **icalendar** 0.17.17 released 2026-10-26, with 25 releases since 2025-01-01 (roughly monthly). MIT/Apache-2.0, MSRV 1.88. Features: `parser` (default), `chrono-tz`, `recurrence`, `strict-dates`. 1.32M / 478K downloads. Repo hoodie/icalendar: 192 stars, 14 open, pushed 2026-12-02, "maintenance: yes/2027" badge. Essentially one maintainer (hoodie, 489 commits; the next contributor has 25). It describes itself as "A builder and parser for rfc5545 iCalendar" and "reexport[s] a select subset of `rrule` types". No RustSec entry — [crates.io](https://crates.io/crates/icalendar), [GitHub](https://github.com/hoodie/icalendar)
- **ical** (Peltoche/ical-rs): last release 0.11.0 on 2024-03-13; the repo is archived (last push 2024-08-17). The license field is "non-standard". 1.96M / 432K downloads. A parser only, covering iCal and vCard — [crates.io](https://crates.io/crates/ical), [GitHub](https://github.com/Peltoche/ical-rs)
- **ical-rs** (pimalaya): 0.7.3 released 2026-11-20, described as an "iCalendar parser, validator, editor, merger and builder". 2 stars, 11.9K downloads, so very new — [crates.io](https://crates.io/crates/ical-rs), [GitHub](https://github.com/pimalaya/ical)
- **calcard** (Stalwart Labs): 0.3.14 released 2026-09-15, with 20 releases since 2025-01-01. Apache-2.0 OR MIT. 143K / 90K downloads. Single crates.io owner `mdecimus`. The README says: "This repository is archived. Development … has moved to the Stalwart repository … `calcard` 0.3.14 is the last version published from here." Features: iCalendar/vCard/JSCalendar/JSContact parse and generate, RRULE expansion, IANA timezone detection, and the "Postel's law" liberal parsing. No RustSec entry — [GitHub stalwartlabs/calcard](https://github.com/stalwartlabs/calcard), [crates.io](https://crates.io/crates/calcard)
- **rrule**: 0.14.0 released 2025-04-20 (the previous release was 0.13.0 on 2024-08-03). The last commit is also 2025-04-20. MIT OR Apache-2.0, MSRV 1.74. 2.33M / 1.13M downloads. 95 stars, 36 open. A single owner (fmeringdal). It supports RRULE, RDATE, EXRULE and EXDATE. Time zones are limited to chrono-tz, and it imposes "arbitrary limitation" on `RRuleSet::all` to prevent abuse. No RustSec entry — [crates.io](https://crates.io/crates/rrule), [GitHub README](https://github.com/fmeringdal/rust-rrule)
- **ics** (hummingly): last release 0.5.8 on 2022-09-25 — dormant — [crates.io](https://crates.io/crates/ics)
- **iCalendar_parser**: GPL-3.0, 16 recent downloads — not viable — [crates.io](https://crates.io/crates/iCalendar_parser)

### Inferences
- First choice: `icalendar` with features `parser`, `chrono-tz`, `recurrence`. Building events with TZID, plus VTIMEZONE generation, should be verified in a spike; I did not confirm that `icalendar` emits VTIMEZONE blocks (gap).
- Backup: `calcard` 0.3.14 pinned, accepting that future fixes may only land in the Stalwart monorepo. Or `ical-rs` (pimalaya) if it matures.
- `rrule` is needed only if the tool must expand recurrences, for example to preview occurrences. Writing an RRULE string into an .ics file does not need expansion.

### Gaps
- Whether `icalendar` generates VTIMEZONE components or only TZID references — not verified.
- Whether `calcard` will continue to be published on crates.io from the Stalwart monorepo — UNVERIFIED.
- No user-opinion threads (Reddit/HN) were found for these crates within the call budget.

## 3. vCard (.vcf): vcard, vcard4, calcard, ical, others

### Takeaway
For generating .vcf, `vcard` (magiclen) 0.6.0 is a pure-Rust vCard 4.0 implementation (RFC 6350 + RFC 9554) with a typed builder and validation. It has very low adoption. `calcard` covers both 3.0 and 4.0 but its repo is archived. vCard 3.0 output (still what many phone importers handle best) is UNVERIFIED for magiclen/vcard, which states only 4.0.

### Cited Findings
- **vcard** (magiclen): 0.6.0 released 2026-10-17, 0.5.0 2026-07-11, and before those 0.4.13 in 2023. MIT, MSRV 1.89. 55.7K total / 1.8K recent downloads. 22 stars, 3 open. Its README calls it "A pure Rust implementation of vCard 4.0 for generating and parsing vCards, based on RFC 6350 and RFC 9554 … correct line folding (75 octets) and value escaping … Supports all RFC 6350 properties … RFC 6868 caret encoding", with `vcard.validate()` — [crates.io](https://crates.io/crates/vcard), [GitHub](https://github.com/magiclen/vcard)
- **vcard4** (tmpfs): 0.7.3 released 2026-02-07. MIT OR Apache-2.0. 74K / 24K downloads, 4 stars. A "Fast and correct vCard parser based on RFC6350". It accepts `CHARSET=UTF-8` for interoperability with older software and rejects other charsets — [crates.io](https://crates.io/crates/vcard4), [GitHub](https://github.com/tmpfs/vcard4)
- **vcard_parser** 0.2.3 (2026-05-30, 32K downloads) and **vobject** 0.9.0 (2026-04-01; the previous release was 2018) — both low activity — [crates.io vcard_parser](https://crates.io/crates/vcard_parser), [crates.io vobject](https://crates.io/crates/vobject)
- **calcard** handles vCard plus JSContact conversion (see section 2; repo archived 2026-10-26) — [GitHub](https://github.com/stalwartlabs/calcard)
- **ical** (archived) has a vCard parser module — [GitHub](https://github.com/Peltoche/ical-rs)

### Inferences
- vCard is a simple line format. Given low adoption of every dedicated crate, a backup option is a small in-house writer (folding at 75 octets, escaping `,;\` and newlines) tested against `vcard4`'s parser. That is cheap and removes a dependency.
- If 3.0 output is required for compatibility with older contact importers, neither magiclen/vcard nor vcard4 appears to provide it. `calcard` is the only maintained-until-recently crate claiming both versions (UNVERIFIED in detail).

### Gaps
- Exact vCard 3.0 support per crate was not verified against docs.rs.
- No real-user opinions found.

## 4. JSON / YAML / TOML

### Takeaway
`serde_json` (patch to ≥ 1.0.157 because of three December 2026 advisories) and `toml` 1.x are uncontroversial. For YAML, `serde_yaml` is deprecated and archived. `serde_yml` is unsound, unmaintained and AI-generated (avoid). The recommended successor is `serde-saphyr` (pure Rust, with a `forbid(unsafe_code)` claim), with `yaml_serde` (YAML org) or `serde_norway` as drop-in serde_yaml-API backups.

### Cited Findings
- **serde_json** 1.0.157 released 2026-12-07. 1.87B / 550M downloads. 5,759 stars, 264 open. Three advisories dated 2026-12-06: RUSTSEC-2026-0649 (RawValue from a Map skips validation; patched ≥ 1.0.157), RUSTSEC-2026-0650 (stack overflow bypassing the 128-depth limit via the RawValue token; ≥ 1.0.157), RUSTSEC-2026-0659 (UB from non-UTF-8 error messages with `bool` map keys; ≥ 1.0.156) — [crates.io](https://crates.io/crates/serde_json), [advisory-db crates/serde_json](https://github.com/rustsec/advisory-db/tree/main/crates/serde_json)
- **toml** 1.2.3+spec-1.1.0 released 2026-11-25 (TOML spec 1.1.0), with frequent releases. 1.32B downloads. toml-rs org, 1,102 stars. No RustSec entry — [crates.io](https://crates.io/crates/toml), [GitHub](https://github.com/toml-rs/toml)
- **serde_yaml**: the last version is 0.9.34+deprecated (2024-03-25) and the repo is archived. It depends on `unsafe-libyaml`, which is archived and flagged RUSTSEC-2024-0449 unmaintained ("a machine translation of libyaml's C code into unsafe" Rust) — [crates.io](https://crates.io/crates/serde_yaml), [RUSTSEC-2024-0449](https://github.com/rustsec/advisory-db/blob/main/crates/unsafe-libyaml/RUSTSEC-2024-0449.md)
- **serde_yml**: 0.0.13 released 2026-05-27, repo archived. RUSTSEC-2025-0068 (2025-09-11) calls it "unsound and unmaintained": `Serializer.emitter` can segfault. Its C-translation dependency `libyml` has RUSTSEC-2025-0067. David Tolnay (January 2025) called it a "blatantly AI-'maintained'" fork where the AI added "a big heap of stuff that is variously complete nonsense or unsound" — [RUSTSEC-2025-0068](https://github.com/rustsec/advisory-db/blob/main/crates/serde_yml/RUSTSEC-2025-0068.md), [Tolnay on X](https://x.com/davidtolnay/status/1883906113428676938)
- **serde-saphyr**: 3.1.0 released 2026-12-13 (3.0.0 on 2026-12-06), with 45 releases since 2025-01-01. MIT OR Apache-2.0, MSRV 1.89. Default features: serialize, deserialize, comments. 32.9M / 25.9M downloads (rapid adoption). 264 stars, 2 open. Essentially a single maintainer (bourumir-wyngs, 848 commits). Built on `granit-parser` (3.1.1, 2026-12-18, "pure Rust", same author). Migration PRs describe it as `#[forbid(unsafe_code)]`, fuzz-tested, "designed not to panic on malformed YAML". One project found that "11/18 baseline divergences remain blockers" versus serde_yaml behaviour — [crates.io](https://crates.io/crates/serde-saphyr), [GitHub](https://github.com/bourumir-wyngs/serde-saphyr), [panic-attack PR #234](https://github.com/hyperpolymath/panic-attack/pull/234), [Recursive AI comparison](https://recursiveai.org/oneyaml/articles/rust-yaml-parser/), [zudo-front-builder #2755](https://github.com/Takazudo/zudo-front-builder/issues/2755)
- **saphyr** (non-serde YAML, saphyr-rs org): 0.4.1 released 2026-11-25. 343 stars, pushed 2026-12-16 — [crates.io](https://crates.io/crates/saphyr)
- **yaml-rust2**: 0.13.2 released 2026-11-21, 87M downloads. The maintained fork of `yaml-rust`, which is RUSTSEC-2024-0320 unmaintained — [crates.io](https://crates.io/crates/yaml-rust2), [RUSTSEC-2024-0320](https://github.com/rustsec/advisory-db/blob/main/crates/yaml-rust/RUSTSEC-2024-0320.md)
- **yaml_serde** ("serde_yaml maintained by The YAML Organization"): 0.10.7 released 2026-08-18. **serde_yaml_ng**: 0.10.0, last release 2024-05-26. **serde_norway**: 0.9.42, last release 2024-12-21. The comparison article says the serde_yaml forks keep the `unsafe-libyaml` dependency — [crates.io yaml_serde](https://crates.io/crates/yaml_serde), [crates.io serde_yaml_ng](https://crates.io/crates/serde_yaml_ng), [crates.io serde_norway](https://crates.io/crates/serde_norway), [Recursive AI](https://recursiveai.org/oneyaml/articles/rust-yaml-parser/)
- **jsonschema** 0.66.1 (2026-12-14, 152M downloads) can validate the agent's JSON spec — [crates.io](https://crates.io/crates/jsonschema)

### Inferences
- JSON: `serde_json` ≥ 1.0.157. Avoid `RawValue` on untrusted input, and set an input size cap before parsing.
- YAML: first choice `serde-saphyr`; backup `yaml_serde` (YAML org, serde_yaml-compatible API, but per the comparison article still on unsafe-libyaml, which is UNVERIFIED for yaml_serde specifically). Never `serde_yml`.
- TOML: `toml` 1.x.
- Validating the declarative spec with `jsonschema`, or with serde `deny_unknown_fields`, gives the agent precise errors.

### Gaps
- Whether `yaml_serde` still depends on `unsafe-libyaml` was not checked directly.

## 5. OCR in Rust: ocrs, tesseract-rs, leptess, tesseract

### Takeaway
No pure-Rust OCR matches Tesseract's breadth. `ocrs` (pure Rust on the RTen ONNX runtime) is active but describes itself as an "early preview", supports Latin script only, and downloads models on first run. That last point matters in a locked-down container: the models must be pre-baked. Tesseract bindings (`tesseract-rs` by cafercangundogdu, or the older `leptess`/`tesseract`) need the C++ libtesseract + leptonica. Keeping the `tesseract` CLI as the fallback is the pragmatic path.

### Cited Findings
- **ocrs** 0.14.0 released 2026-11-08, with 10 releases since 2025-01-01 (0.12.0 2025-12-27, 0.13.0 2026-08-29). MIT OR Apache-2.0. 915K / 621K downloads. Repo robertknight/ocrs: 1,935 stars, 22 open, pushed 2026-12-13. A single author (robertknight, 487 commits). The README says it is "currently in an early preview", expects more errors than commercial engines, supports Latin alphabet only, and has the CLI download models to `~/.cache/ocrs` on first run. Models are trained in PyTorch, exported to ONNX, and run on RTen. No benchmarks are published. No RustSec entry — [GitHub](https://github.com/robertknight/ocrs), [crates.io](https://crates.io/crates/ocrs)
- **rten** (the inference engine under ocrs): 0.28.0 released 2026-11-08, by the same author — [crates.io](https://crates.io/crates/rten)
- **tesseract-rs** (cafercangundogdu): 0.6.1 released 2026-12-03, with a rapid burst of releases from 0.4.3 to 0.6.1 between 2026-11-29 and 2026-12-03. MIT. 147K / 65K downloads, 36 stars. UNVERIFIED: whether it builds Tesseract from source or links the system library — [crates.io](https://crates.io/crates/tesseract-rs), [GitHub](https://github.com/cafercangundogdu/tesseract-rs)
- **tesseract** (antimatter15): 0.15.2 released 2025-04-19, 177 stars, 8 open, last push 2025-04-19. Built on `tesseract-plumbing` 0.11.1 (2025-02-28) and `tesseract-sys` 0.6.3 (2025-06-14) — [crates.io](https://crates.io/crates/tesseract), [GitHub](https://github.com/antimatter15/tesseract-rs)
- **leptess**: last release 0.14.0 on 2023-02-21, repo last push 2024-01-19, 286 stars — dormant — [crates.io](https://crates.io/crates/leptess), [GitHub](https://github.com/houqp/leptess)
- No head-to-head ocrs-vs-Tesseract benchmark was found. General figures quoted for Tesseract 5.5 LSTM: 93–97% on clean printed text, 60–80% on challenging documents (secondary aggregator, not verified) — [intuitionlabs](https://intuitionlabs.ai/articles/non-llm-ocr-technologies)

### Inferences
- First choice for a Rust-native path: `ocrs` with models baked into the image (no runtime download), limited to Latin-script documents. Fall back to the Tesseract CLI for other scripts or when ocrs confidence is low.
- Binding Tesseract from Rust adds a C++ toolchain and libraries to the build for little gain over invoking the existing CLI. The Tesseract bindings are a weak backup; the CLI is the real backup.

### Gaps
- Measured accuracy of ocrs versus Tesseract on Nod-like inputs — would need a benchmark (rule: performance claims need measurement).
- ocrs model size and hosting location were not retrieved.

## 6. SQLite (.sqlite artifacts)

### Takeaway
`rusqlite` with the `bundled` feature is the standard choice. It is actively released (0.44.0 on 2026-12-10) and builds SQLite from C source. Keep `libsqlite3-sys` ≥ 0.39.0 for the October 2026 SQLite CVE.

### Cited Findings
- **rusqlite** 0.44.0 released 2026-12-10, with six releases between 2026-08 and 2026-12. MIT, MSRV 1.89. Features include `bundled`, `backup`, `limits`, `serialize` and others. 196M / 87M downloads. Repo rusqlite/rusqlite: 4,623 stars, 178 open, pushed 2026-12-18. RustSec: RUSTSEC-2020-0014 and RUSTSEC-2021-0128 (historical) — [crates.io](https://crates.io/crates/rusqlite), [GitHub](https://github.com/rusqlite/rusqlite)
- **libsqlite3-sys** 0.41.0 released 2026-12-10. RUSTSEC-2026-0459 (2026-10-30, CVE-2026-119375): SQLite < 3.54.0 can return uninitialized page-cache memory with a crafted DB+WAL pair; patched ≥ 0.39.0. Also RUSTSEC-2022-0090 — [RUSTSEC-2026-0459](https://github.com/rustsec/advisory-db/blob/main/crates/libsqlite3-sys/RUSTSEC-2026-0459.md)
- Alternative: the `sqlite` crate (stainless-steel), 0.37.4 released 2026-10-07 — [crates.io](https://crates.io/crates/sqlite)

### Inferences
- When writing artifacts, open with no WAL (journal_mode=DELETE) and run `VACUUM INTO` or the backup API to produce a single self-contained file. Never open user-supplied DB+WAL pairs without the patched library.

### Gaps
- None material for this brief scope.

## 7. Dependency auditing: cargo-audit, cargo-deny

### Takeaway
Both tools are actively maintained and complementary. `cargo-audit` (RustSec's own) checks advisories. `cargo-deny` checks advisories plus licenses, bans, duplicate versions and sources, which makes it the better CI gate. The October 2026 zip yank shows that a deny gate can break builds overnight, so pin the advisory DB or allow scoped ignores.

### Cited Findings
- **cargo-audit** 0.23.0 released 2026-11-10 (the previous release was 0.22.2 on 2026-06-05). Apache-2.0 OR MIT. 17.2M / 5.2M downloads. Repo rustsec/rustsec: 2,018 stars, 111 open, pushed 2026-12-17 — [crates.io](https://crates.io/crates/cargo-audit), [GitHub](https://github.com/rustsec/rustsec)
- **cargo-deny** 0.22.3 released 2026-12-03, with five releases from 2026-11-16 to 2026-12-03 (0.21.0 to 0.22.3). MIT OR Apache-2.0. 9.0M / 3.2M downloads. Repo EmbarkStudios/cargo-deny: 2,537 stars, 89 open, pushed 2026-12-08 — [crates.io](https://crates.io/crates/cargo-deny), [GitHub](https://github.com/EmbarkStudios/cargo-deny)
- In practice, cargo-deny failed downstream builds when `zip` 2.4.2 was yanked (Lucerna), and projects added cargo-deny ignore rules referencing zip2#1075 — [Lucerna PR #516](https://github.com/AntonBabchenko/Lucerna/pull/516), [zip2 issue #1075](https://github.com/zip-rs/zip2/issues/1075)

### Inferences
- Gate the tool with `cargo deny check advisories licenses bans sources`, plus `cargo audit` as a second opinion. Add `deny` on `unmaintained` advisories so that cases like `serde_yml`, `sevenz-rust`, `astral-tokio-tar` and `zip-extract` are caught automatically.
- License policy must allow MIT, Apache-2.0, BSD-3-Clause (zstd), Zlib (zlib-rs) and, if ical is ever used, its non-standard license.

### Gaps
- The cargo-deny 0.21→0.22 changelog (breaking config changes) was not read.
- The stewardship of cargo-deny after Embark — whether Embark still funds it — is UNVERIFIED.

---

### Summary table: first choice / backup (as of 2026-12-18)

| Area | First choice | Backup | Avoid |
|---|---|---|---|
| ZIP | `zip` ≥ 9.10.0 (minimal features, own extraction checks) | `rc-zip` (read), `async_zip` | `zip-extract`, `zip` < 9.0.5 for extraction |
| tar | `tar` ≥ 0.4.47 | `async-tar` / `tar-codec` (pre-1.0) | `tokio-tar`, `astral-tokio-tar` |
| gzip/deflate | `flate2` (rust_backend or zlib-rs) | `miniz_oxide` directly | — |
| xz | `liblzma` (C) | `lzma-rust2` (pure Rust) | `xz2`, `lzma-rs` (dormant) |
| zstd | `zstd` ≥ 0.14.3 | `ruzstd` | old `zstd` < 0.13.4 |
| 7z | `sevenz-rust2` | CLI fallback | `sevenz-rust` |
| .ics | `icalendar` (+chrono-tz, recurrence) | `calcard` 0.3.14 (archived repo) | `ical` (archived), `ics` |
| recurrence | `icalendar` recurrence feature / `rrule` 0.14 | `calcard` | — |
| .vcf | `vcard` (magiclen, 4.0) | `calcard` / small in-house writer | — |
| JSON | `serde_json` ≥ 1.0.157 | — | — |
| YAML | `serde-saphyr` | `yaml_serde` / `yaml-rust2` | `serde_yml`, `serde_yaml`, `yaml-rust` |
| TOML | `toml` 1.x | — | — |
| OCR | `ocrs` (models baked in, Latin only) | Tesseract CLI | `leptess` (dormant) |
| SQLite | `rusqlite` (bundled) ≥ 0.44 | `sqlite` crate | `libsqlite3-sys` < 0.39 |
| Audit | `cargo-deny` | `cargo-audit` | — |
