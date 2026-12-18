# Batch 2 review — Rust artifact tool tasks 7–9 and 12 (2026-12-18)

**Target:** `4fa8171` (main after merging lanes A–F, checkpoint/1.36.26) · **base:** `11d4759` · read from a locked detached snapshot worktree.
**Reviewers:** deep: Claude Opus 5.5 (Strong tier), in-process subagent; mechanical: Claude Haiku 5.5 (qualified mechanical seat; runs on Haiku 5.5 are noted per the roster), in-process subagent. Same-family pair: Sol (second family) is unavailable until 2026-12-22, so the deep seat is Opus 5.5. The two ran as separate subagents with separate scratch folders and a cold-read note each; in-process subagents of one session are not counted as blind.
**Validation:** coordinator (Opus 5.5) checked every blocking finding against source; fixes landed in `f0b71fc` (1.36.27) and `336f9be` (1.36.28). A focused re-review of the target plus those fixes rules the batch.

## Dispositions

| Finding | Source | Verdict | Resolution |
|---|---|---|---|
| pptx image budget counts WebP bytes, deck stores PNG | deep B1 | CONFIRMED (reproduced) | budget counts stored bytes — 1.36.28; the SIGXFSZ death it caused was already fixed in 1.36.27 |
| Nested inline Markdown overflows the stack (email, epub) | deep B2 | CONFIRMED (reproduced) | same fix as batch 1 deep B1 — 1.36.28 |
| WebVTT cue text unescaped; lone CR ends a cue | deep B3, mech I-03 (part) | CONFIRMED (reproduced) | escaped and normalised — 1.36.28 |
| Empty first `<title>` lets a later title win | mech M-01, deep I4 | CONFIRMED (failing test first) | capture ends at the end tag — 1.36.28 |
| Picture bytes of another format than the extension | mech M-05 | CONFIRMED | converted to PNG — 1.36.28 |
| email attachment comment | deep M1 | CONFIRMED | comment corrected — 1.36.28 |
| mech M-02, M-03, M-04, I-01, I-02, I-04, I-05; deep I1–I3, I5–I9 | — | queued | BACKLOG (minor findings lane) |

## Raw reviewer output

### b2-deep/cold-read.md (verbatim)

# Cold read — batch 2 deep review (4fa8171)

Skimmed: brief, paths.rs, lib.rs, limits.rs, registry.rs, kind.rs, main.rs, file sizes of the 16 kinds + artifacts.rs.

Initial impressions / hypotheses to test:
- Path confinement (Root::input / Root::output) looks sound lexically and after canonicalize. TOCTOU between canonicalize and open exists (symlink swap) but attacker = the same agent, so low value.
- RLIMIT_AS (4 GiB) turns big allocations into allocation failure, which in Rust is an ABORT (handle_alloc_error), not a panic: `guarded` cannot convert it to JSON. So any spec-driven allocation without an up-front cap = crash outside the error contract. Hunt: image/gif dimensions and frame counts, qr sizes, sqlite rows, archive entries, pptx.
- RLIMIT_FSIZE 1 GiB: an over-size write gets SIGXFSZ (default action terminates) unless ignored -> another non-JSON crash path. Check whether SIGXFSZ is ignored anywhere.
- temp_sibling uses pid only: stale temp from a killed run blocks write_atomic via create_new (EEXIST) — mostly a non-issue as pids differ.
- archive: entry names from spec -> need `..`/absolute/backslash/NUL checks; sources via Root::input (symlinks resolved). Directory sources? recursion following symlinks?
- sqlite: identifiers quoting, values bound as params? ATTACH via raw SQL fields?
- email: header CRLF injection; MIME boundary collisions.
- XML-ish kinds: escaping of control chars invalid in XML 1.0; vCard/iCal line folding at octets not chars.
- pptx on its own thread: join() Err handling; stack size.
- task 12 artifact_title: bounded read of HTML? entity decode.

### b2-deep/findings.md (verbatim)

# Batch 2 deep review — findings (snapshot 4fa8171)

Reviewer: deep (architecture, security, data paths, concurrency). Range 11d4759..4fa8171, files per b2.md.
Method: read every in-scope file in full, read the library code each kind leans on (image 0.25.10 blur,
icalendar 0.17.17 escaping/folding, mail-builder 2.0.2 quoting/encoding, rpptx 0.16 storage, lol_html 3.0.3
text emission, comrak 1.4 nesting cap), then built the binary once (`--release`, target dir in my scratch
dir, host load 12 at start) and ran real specs against it in a scratch working folder. Every BLOCKING finding
below was reproduced with the built binary; the commands and outputs are quoted.

Counts: BLOCKING 3 · MINOR 1 · INFORMATIONAL 9.

---

## BLOCKING

### B1 — pptx: the image cap counts WebP bytes, but the deck stores PNG; a modest photo deck crosses the 1 GiB output limit and the process is killed by SIGXFSZ with no JSON error and a 1 GiB temp file left behind
- **Where:** `crates/nod-artifacts/src/kinds/pptx.rs:824` (cap adds `bytes.len()` of the file as read) and `:832-842` (WebP decoded and re-encoded as lossless PNG after the cap check). Interacts with `src/limits.rs:43` (`RLIMIT_FSIZE` = 1 GiB, SIGXFSZ not ignored anywhere).
- **What is wrong:** `MAX_TOTAL_IMAGE_BYTES` (400 MB) is meant to bound the deck, but a lossy WebP becomes a lossless PNG about 14 times larger. The cap never sees the PNG size. When the written deck passes 1 GiB, the kernel sends SIGXFSZ, whose default action kills the process: no JSON on stderr, exit by signal, and the hidden temp file from `write_atomic` (`.<name>.nod-artifacts-<pid>.tmp`, exactly 1 GiB) stays in the workspace. Every retry by the agent leaves another 1 GiB file.
- **Reproduced:** 45 distinct 4000×3000 lossy WebP photos, 1.9 MB each, **87 MB in total (22 % of the cap)**, one per image slide:
  ```
  $ /usr/bin/time -v nod-artifacts make w45.json
  exit=153   Command terminated by signal 25        (SIGXFSZ)
  Maximum resident set size (kbytes): 2502576
  -rw-r--r-- 1073741824 .w45.pptx.nod-artifacts-3641849.tmp
  ```
  One such WebP alone gives a 27.6 MB deck (`w1.pptx`, 27605454 bytes from a 1916912-byte WebP).
- **Realistic?** Yes: WebP is the common format of images saved from the web, and a 40–60 slide photo deck is an ordinary request. No attacker needed.
- **Fix (one line):** count the bytes that go into the deck (the PNG after conversion, or the converted size) against the cap, and keep the cap well below `MAX_OUTPUT_MB`; separately, ignore SIGXFSZ in `limits::apply` so an over-size write fails with EFBIG and becomes a JSON error (see I1).

### B2 — Inline-Markdown nesting aborts the process with a stack overflow (no JSON); email reaches it with no Markdown size cap at all
- **Where:** `crates/nod-artifacts/src/kinds/email.rs:525` (`doc::markdown_blocks(text)` on the whole body, up to `MAX_BODY_BYTES` = 2 MiB, line 43, bypassing `doc::expand`'s 512 KiB `MAX_MARKDOWN_BYTES` cap) and `epub.rs:532` (`inline` → `doc::spans` on every paragraph). The recursion itself is in the shared `doc.rs` (`write_inline`/`wrap`, `collect_inline`), context code from batch 1; comrak caps *block* nesting at 100 (`MAX_NESTING_DEPTH`) but not emphasis nesting.
- **What is wrong:** a run of `*` on both sides of a word parses as emphasis nested about n/2 deep, and the converters recurse once per level on the 8 MiB main-thread stack. The abort is a SIGSEGV-style "stack overflow, aborting", which `guarded`/`catch_unwind` cannot turn into the JSON contract.
- **Reproduced** (`text = "*"*n + "a" + "*"*n`):
  ```
  email markdown:true  n=40000 -> ok;  n=60000 -> "thread 'main' has overflowed its stack / fatal runtime error: stack overflow, aborting", exit 134
  email markdown:false n=60000 -> ok   (the plain path never parses Markdown)
  epub paragraph       n=100000 -> stack overflow, exit 134
  markdown kind (batch 1, same doc.rs) n=100000 -> stack overflow, exit 134
  pptx bullet          n=100000 -> ok   (runs on the 64 MiB pptx-build thread)
  ```
  So about 120 KB of text, well inside the 8 MiB spec and the 2 MiB email body caps, kills the run.
- **Attack story:** who: a hostile web page; through what: the agent pipes scraped text into an email or e-book spec with a script (an LLM would not type 120 KB of asterisks itself); what they get: the artifact run aborts without the JSON error the agent expects (denial of that one run, no data exposure). Realistic enough for a tool fed scraped content; impact is low, but it is a crash outside the error contract.
- **Fix (one line):** run `make` on a worker thread with a large fixed stack (as pptx already does) for every kind, or bound recursion depth in `doc.rs` (stop styling below, say, 64 levels) — and apply `MAX_MARKDOWN_BYTES` to the email body before it reaches comrak.

### B3 — subtitles (.vtt): cue text is written unescaped, so `<` silently swallows the rest of the caption; a lone CR ends the cue early
- **Where:** `crates/nod-artifacts/src/kinds/subtitles.rs:74-81`.
- **What is wrong:** WebVTT cue text is markup (WebVTT §6.4 cue-text tokenizer: `<` starts a tag that runs to `>` or end of cue; `&` starts a character reference). The writer only replaces `-->`. A caption such as `I <3 you` or `x < y` is shown as `I ` / `x ` in every browser and player that follows the spec; the rest of the line is consumed as an unknown tag and dropped. Separately, `.lines()` splits only on `\n`, but WebVTT and SRT parsers treat a lone `\r` as a line end, so `first\r\rsecond` writes an empty line inside the cue: the cue ends after `first` and `second` becomes a block with no timing line, which parsers skip.
- **Reproduced:**
  ```
  cue text "I <3 you & x < y"  ->  c.vtt line: "I <3 you & x < y$"        (raw `<` and `&`)
  cue text "first\r\rsecond line kept?" -> d.vtt: "first^M^Msecond line kept?$"
  ```
- **Realistic?** `<3`, `a < b`, `<laughs>`-style asides and math are normal caption content; the loss is silent (the tool reports `ok`).
- **Fix (one line):** for .vtt escape `&`→`&amp;`, `<`→`&lt;`, `>`→`&gt;` in cue text, and normalise lone `\r` to `\n` before splitting (both formats).

---

## MINOR (comments that misdescribe the code)

### M1 — email: "Attachments are base64" is false for text attachments
- **Where:** `crates/nod-artifacts/src/kinds/email.rs:424-425` (doc of `unique_boundary`).
- **What is wrong:** mail-builder 2.0.2 sends `text/*` attachments (`.txt`, `.csv`, `.md`, `.html`, `.ics`, `.vcf`, `.log`) as quoted-printable or **7bit raw** (`write_leaf_part` → `BodyEncoding::for_text`). Reproduced: a CRLF ASCII `note.txt` holding the line `--=_nod_fake` is written with `Content-Transfer-Encoding: 7bit` and the line verbatim. The boundary check scans only the body text and HTML, not text attachments.
- **Practical risk:** none found: the boundary contains the 128-bit content digest, which covers the attachment bytes, so an attachment cannot practically contain its own boundary. The comment is still wrong and the guarantee rests on the digest, not on base64.
- **Fix (one line):** correct the comment, and include text attachments in the clash scan (cheap, removes the reliance on the hash).

---

## INFORMATIONAL

### I1 — SIGXFSZ and SIGXCPU end the process without JSON; archive's total-size cap equals the output cap
- **Where:** `src/limits.rs:43` (context), `kinds/archive.rs:27` (`MAX_TOTAL_BYTES` = 1 GiB = `MAX_OUTPUT_MB`).
- Archive content may total 1 GiB exactly, but ZIP/gzip framing adds bytes, so incompressible content within about 100 KB of the cap produces an archive past `RLIMIT_FSIZE` → SIGXFSZ kill and a 1 GiB temp file (same mechanism as B1, narrow window, not reproduced to spare 1 GB of disk). A later `folders` archive of the same folder would then include that stale hidden temp file. Fix: ignore SIGXFSZ at start (then writes fail with EFBIG → JSON), and keep archive's cap below the output cap.

### I2 — image blur on a maximum-size picture needs about 3 GB and minutes of CPU
- **Where:** `kinds/image.rs:721`, `:794` → `image::imageops::blur` (0.25.10 `gaussian_blur_indirect`).
- That implementation allocates two `f32` copies of the picture (64 MP × 4 channels × 4 B = 1.02 GB each) plus the output and, with transparency, a premultiplied copy: about 2.9 GB peak for 64 MP, under the 4 GiB address-space cap but with little margin (an operator lowering `NOD_ARTIFACTS_MAX_MEMORY_MB` turns it into an allocation abort). At sigma 100 the kernel has about 665 taps: about 3.4×10¹¹ multiply-adds, close to the 300 s CPU cap on a slow core. Estimated from the library source, not run. Fix: cap sigma relative to size, or downscale/blur/upscale for large sigma; or check `w*h*32` bytes against a budget before calling.

### I3 — Timestamps converted to UTC can leave the 0001–9999 range and are written invalid
- **Where:** `kinds/rfc3339.rs:146` (feed, geo, epub) and `kinds/calendar.rs:714/731` (`compact`, `next_day`).
- Reproduced: all-day `9999-12-31` → `DTEND;VALUE=DATE:100000101`; `0001-01-01T00:30:00+01:00` → `DTSTART:00001231T233000Z`; feed item `9999-12-31T23:30:00-01:00` → `<updated>10000-01-01T00:30:00Z</updated>`. Absurd inputs, no crash. Fix: refuse results outside 0001–9999 after conversion.

### I4 — task 12: an empty first `<title>` leaves capture on, so a later SVG/second title becomes the page title
- **Where:** `crates/nod-server/src/artifacts.rs:220-233`.
- `capturing` is cleared only by a text chunk with `last_in_text_node`. lol_html 3.0.3 emits no chunk for an element with no text (`text_decoder.rs` flushes only a pending decoder), so `<title></title> … <svg><title>Logo</title></svg>` titles the page "Logo" (the `text!("title")` handler matches the SVG title and `capturing` is still true); upstream would fall back to the file name. Derived from library source, not executed. Fix: in the `title` element handler, set `capturing = false` whenever `seen` is already true (or clear it from `el.on_end_tag`).
- Checked and sound in the same function: 8 KiB input slice, 256 KiB parser memory cap, errors fall back to the file name, entity decoding once (RCDATA), whitespace collapsed (so `&#13;`/`&#10;` cannot put a line break in the title), title is used only in JSON views/search, not in `Content-Disposition` (that uses `row.name`, `artifacts.rs:1284`). The call site (`thread.rs:14396`) passes bytes only for `mime_type == "text/html"`; `application/xhtml+xml` pages keep the file-name title (parity gap, harmless).

### I5 — epub SVG filter misses `java&#9;script:` and similar
- **Where:** `kinds/epub.rs:189-200`. roxmltree decodes `&#9;` to a tab, `trim()` keeps inner tabs, so `href="java&#9;script:…"` passes; browsers strip tabs from URLs. Not exploitable as written because the SVG is only ever shown through `<img>` (scripts and links inert in SVG-as-image). Fix if it matters: strip ASCII whitespace/control characters before the `javascript:` test, or refuse any `href`/`xlink:href` not starting with `#`.

### I6 — email: a subject or display name that already looks like an RFC 2047 encoded word is written raw
- Reproduced: subject `=?utf-8?q?hi?=` is written as `Subject: =?utf-8?q?hi?=`, which mail apps display as `hi`. Silent but needs an absurd input. Fix: encode the subject when it contains `=?`.

### I7 — archive accepts names that are drive paths on Windows, and lets a file name shadow a folder
- Reproduced: `name_in_archive: "C:/Windows/x.txt"` is accepted. A file named `docs` plus a folder `docs/…` in one archive cannot be extracted. Most extractors refuse or sanitise both; not a path escape on Linux. Fix: refuse `:` and names equal to another entry's folder prefix.

### I8 — feed: RSS `<title>` is XML-escaped only
- Some feed readers decode and render item titles as HTML; descriptions are double-escaped but titles are not, so a title with markup may render as markup in such readers. Reader-side sanitising is the norm; RSS 2.0 leaves title type undefined. Fix (optional): HTML-escape RSS titles like descriptions.

### I9 — qr: a transparent background in SVG is written as `#00000000`
- 8-digit hex is SVG 2 / CSS Color 4; SVG 1.1 renderers treat it as invalid paint, and invalid `fill` falls back to black, giving an all-black square. Fix: write `fill="none"` (or `fill-opacity="0"`) for a fully transparent background.

---

## Checked and found sound
- **Archive confinement.** Every `files` path goes through `Root::input` (canonicalised, inside the base) and `refuse_symlinks` (every component `lstat`-checked); `folders` walk uses `symlink_metadata`, refuses symlinks by name, pipes/sockets/devices, depth > 32, > 10 000 entries, > 1 GiB total; the output and itself are skipped/refused. `archive_name` refuses empty, `..`, `.`, leading `/`, backslash, control characters, empty parts. Reproduced: `../evil.txt`, `/abs.txt`, `x/..`, a symlink inside a folder, and a path through a symlinked folder are all refused with JSON errors. Content is read with a size-pinned `ExactReader`, so a file growing or shrinking during the write cannot pass the caps or corrupt the tar header. Entries get fixed mode 0644, uid/gid 0, fixed mtime; no symlink or device entries can be produced. Tar long names go through `append_data` (GNU long-name), which also refuses `..`.
- **Image/GIF decoding.** Pure-Rust decoders only, format allow-list, `Limits` with 16 384-pixel sides and a 512 MiB allocation cap, `total_bytes()` checked before decoding, decoder panics caught; every produced size checked by `check_output_size` (64 MP); grid spans use checked arithmetic; crop uses `checked_add`; GIF frames decoded one at a time with a 100 M total-pixel cap and 4096-pixel sides; delays and loop counts range-checked. pptx's WebP decode uses `image::load_from_memory` (default 512 MiB alloc cap) on its own thread, where a panic becomes a JSON error through `join`.
- **SQLite.** Identifiers restricted to `[A-Za-z0-9_]`, not `sqlite_…`, ≤ 64 bytes, and double-quoted; default index names are built from already-validated names; every value is a bound parameter; no ATTACH, PRAGMA or raw SQL reachable from a spec; journal mode forced to DELETE and verified; temp file and journal removed on error; VACUUM before rename.
- **Email headers.** Subject, display names and file names refuse every control character (no CR/LF header injection); addresses refuse whitespace, controls and `"<>,;:\()[]`; mail-builder quotes display names correctly (reproduced: name `Evil", attacker@evil.com, "x` is written as one quoted phrase `"Evil\", attacker@evil.com, \"x" <a@b.c>`); attachment names go through RFC 2231/quoted parameters; HTML body is built with maud escaping and `safe_link` schemes only.
- **iCalendar.** icalendar 0.17.17 escapes TEXT values (`\ , ; \n`) for SUMMARY/DESCRIPTION/LOCATION/UID/X-…, and quotes parameter values containing `: ; ,`; the kind adds CR normalisation, control-character removal, its own escaping for NAME, quote removal in CN, address/URL/time-zone/RRULE shape checks; folding is byte-bounded on char boundaries with CRLF.
- **vCard.** Own writer: escapes `\ \n , ;`, parameters only from fixed lists, phone/e-mail/URL/birthday shape-checked, folding at 75 octets counting the continuation space, CRLF.
- **XML writer** (`xml_util.rs`): element and attribute names are `&'static str` from code; text and attribute values escaped, XML-1.0-invalid characters replaced; used by GPX, KML, EPUB (OPF, NCX, nav, XHTML) and RSS/Atom. The RSS description double escaping is correct.
- **Notebook:** serde_json output, kernel name restricted; nothing executed.
- **rfc3339.rs parsing:** fixed-width digits, range-checked fields, offsets bounded, no slicing that can panic on non-ASCII (ASCII required first); derived `Ord` on (seconds, trimmed fraction digits) orders correctly.
- **pptx thread:** `thread::scope` + explicit `join`, so a panic on the 64 MiB build thread becomes `Failed` JSON instead of propagating; spec sizes are capped before rpptx sees them; rpptx shares part bytes through `Arc<Vec<u8>>`, so its per-edit staging copies do not duplicate images (memory is the images plus the output, which is what B1 is about).
- **Task 12 memory:** bounded as described in I4.

### b2-mech/cold-read.md (verbatim)

# Cold read, batch 2 mechanical review (before opening source)

Scope from brief: 16 kind modules under crates/nod-artifacts/src/kinds/ (image, qr, gif, archive, calendar, contact, email, sqlite, geo, epub, notebook, feed, subtitles, pptx, xml_util, rfc3339) plus crates/nod-server/src/artifacts.rs (artifact_title, page_title) and its call site in thread.rs. About 13,200 lines in the kinds, 1,500 in artifacts.rs.

Initial impressions, from the brief alone:
- Archive kind: the classic risks are entry names with `..` or absolute paths, symlink following, and unbounded output size. The brief asks whether spec paths can escape the working folder.
- Image and GIF: dimensions and frame counts come from the spec or from workspace files. Watch for unchecked multiplication (width * height * frames), allocation before limit checks, and `Vec` indexing on decoded data.
- SQLite: spec strings reaching SQL. Look for identifier quoting, string formatting into SQL, and ATTACH or file path access.
- Email: CRLF in subject or address fields. Headers are a classic injection point.
- Calendar, contact, feed, KML/GPX, EPUB: XML escaping, line folding (RFC 5545 75-octet folding), and attribute vs text escaping.
- pptx runs on its own thread: a panic there may not reach the JSON error path, and the stack size should be checked.
- rfc3339: parser edge cases (leap seconds, fractional seconds, offsets out of range, indexing on non-ASCII bytes).
- artifacts.rs page_title: unbounded HTML scan, entity decoding, and foreign title extraction.
- Likely hazards: `unwrap`, `expect`, and direct indexing on spec-derived input; ignored `Result`s on writes; declared limits from limits.rs or the spec that are never enforced.

Plan: read the kinds in the order given, then artifacts.rs and the thread.rs call site, then context files (paths.rs, lib.rs, registry.rs, doc.rs) for shared helpers, then write findings.md.

### b2-mech/findings.md (verbatim)

# Batch 2 mechanical review: findings

Commit under review: 4fa8171 (snapshot `/home/michel/projects/nod-agents-rs_lanes/review-batches-4fa8171`).
Paths below are relative to `crates/nod-artifacts/src/` unless prefixed with `nod-server:` (then `crates/nod-server/src/`).
Nothing was built or run; every finding is from source reading, and the failing inputs are traced by hand.

## Counts

- BLOCKING: 0
- MINOR: 5
- INFORMATIONAL: 5

## Findings

### B2-M-01 (MINOR) nod-server: artifacts.rs:221-236 (`page_title`)
Problem: the `capturing` flag is set on the first HTML-namespace `<title>` start tag, but it is cleared only when a text chunk ends. An empty first `<title></title>` produces no text chunk, so `capturing` stays true. Text from any later `<title>` element is then appended, including an SVG or MathML `<title>` that the foreign-marking was meant to exclude. Browsers take an empty first title as "no title", so the file name should be used.
Failing input: `<title></title><svg><title>Evil</title></svg>` gives library title `Evil`. `<title></title><title>Second</title>` gives `Second`. Expected: the file name.
Fix: add an `on_end_tag` handler for the HTML `title` element that sets `capturing = false` and marks it done, or clear `capturing` in the start handler when the element is not the captured one.
Note for the coordinator: the output is a display label only, and no stored content or limit is affected, so I put it under MINOR. Reclassify to BLOCKING if "silent wrong output" is read to cover library titles.

### B2-M-02 (MINOR) geo.rs:197-200 (`ring`)
Problem: the message says "needs at least 3 distinct positions", but the code checks `ring.len() < 4` (a count of positions, including the closing point). Distinctness is never checked.
Failing input: `{"type":"polygon","coordinates":[[[2,48],[2,48],[2,48],[2,48]]]}` is accepted as a polygon with zero area, and it is written to GPX/KML.
Fix: either reject rings with fewer than 3 distinct positions after dropping the closing point, or change the message to match the check. The first is the one that matches the message.

### B2-M-03 (MINOR) sqlite.rs:275 (default index name)
Problem: the default name `idx_<table>_<cols>` is built with `format!` and is not checked against `MAX_IDENTIFIER_BYTES` (64, line 34). The explicit name at line 481 is checked, so the default path is not.
Failing input: a table named 40 characters long with two 20-character columns gives an index name of about 85 bytes. It is accepted silently, and the doc comment at line 34 says 64 is the longest index name.
Fix: validate the generated name with the same check as line 481, or truncate with an error when it is too long.

### B2-M-04 (MINOR) archive.rs:72 and 97-112 (`EXTENSIONS`, `format_of`)
Problem: `EXTENSIONS` lists `gz`, so the extension gate accepts it. `format_of` does not map `.gz`, so the failure comes later, as a generic error. The schema pattern also advertises `.gz`.
Failing input: output `backup.gz` passes the extension gate and then fails in `format_of`.
Fix: either drop `gz` from `EXTENSIONS` and the schema, or add a `.gz` mapping that matches what the schema promises.

### B2-M-05 (MINOR) pptx.rs:831 (`add_image`, non-WebP branch)
Problem: the stored part name and content type come from the spec's file extension, and the bytes are passed through unchanged. Only `check_raster` looks at the bytes, and it checks dimensions, not format. A `.png` file holding JPEG bytes is therefore written as `image0.png` containing JPEG data.
Failing input: `"image": "photo.png"` where photo.png is a JPEG. The deck is written without an error. Whether PowerPoint then reports a repair is not verified here.
Fix: compare the sniffed format (`image::guess_format`) with the extension, and reject a mismatch or convert the bytes as the WebP branch does.

### B2-I-01 (INFORMATIONAL) calendar.rs:355 and 382 (DTSTAMP)
The default DTSTAMP for a local-time start is the wall-clock time with a `Z` suffix, so it is labelled UTC when it is not. Fix: convert to UTC before adding `Z`, or emit a local time with a TZID.

### B2-I-02 (INFORMATIONAL) calendar.rs:722-725 and rfc3339.rs (`Date::from_days`, year range)
UTC conversion across a year boundary can produce year 0000 or a 5-digit year. Example: start `0001-01-01T00:30:00+01:00` gives `00001231T233000Z`, and end `9999-12-31T23:30:00-01:00` gives a 5-digit year. `from_days` silently maps an out-of-range year to 9999 with `unwrap_or(9999)`. The docs of `rfc3339::Timestamp::parse` promise 0001-9999 only for the input. Fix: check the converted year range and return a spec error, instead of clamping.

### B2-I-03 (INFORMATIONAL) subtitles.rs:96-97 (`timestamp`)
`(seconds * 1000.0).round() as u64` has no upper bound. An input of `f64::MAX` saturates to `u64::MAX` and produces an invalid SRT or VTT time. VTT cue text is also not escaped for `<` or `&`. Fix: validate the cue time against an upper bound, and escape cue text in the VTT writer.

### B2-I-04 (INFORMATIONAL) epub.rs:168 (`sniff`)
The SVG check does not catch `href` values pointing at remote or `file:` resources, nor `javascript:` URLs with entity-encoded whitespace. These are not blocking, since the reader decides what to load. Fix: note the limit in the docs or reject `href` values that are not fragments.

### B2-I-05 (INFORMATIONAL) archive.rs `archive_name` (about lines 465-490)
Names with a drive prefix such as `C:/x` are not refused, since `:` is allowed. Non-UTF-8 names are converted with `to_string_lossy` through `slash_path`. The `..`, `/` and `\` checks are correct. Fix: reject `:` in the first segment.

## Checked and found sound

Files read in full: `paths.rs`, `lib.rs`, `kind.rs`, `limits.rs`, `registry.rs`, `error.rs`, `kinds/mod.rs`, `kinds/xml_util.rs`, `kinds/rfc3339.rs`, `kinds/subtitles.rs`, `kinds/notebook.rs`, `kinds/feed.rs`, `kinds/image.rs`, `kinds/gif.rs`, `kinds/qr.rs`, `kinds/archive.rs`, `kinds/calendar.rs`, `kinds/contact.rs`, `kinds/email.rs`, `kinds/sqlite.rs`, `kinds/geo.rs`, `kinds/epub.rs`, `kinds/pptx.rs` (all of it, including the chart, table and image paths), `nod-server: artifacts.rs` (`artifact_title`, `page_title`, `strip_title_extension`, `stored_name`), and the `artifact_title` call site in `nod-server: thread.rs:14396`.

- `paths.rs`: confinement, symlink refusal, `write_atomic` and `commit_temp`.
- `image.rs`: decode caps, colour parsing, bounds on crop, rotate, pad, thumbnail and blur, grid spans.
- `gif.rs`: delays, loop count, canvas size, total-pixel cap.
- `qr.rs`: size limits and module arithmetic.
- `archive.rs`: symlink refusal, `archive_name` `..`, `/` and `\` checks, `ExactReader`, tar mtime. The timestamp test value 1_798_135_200 was checked by hand.
- `calendar.rs`: text escaping. Parameter quoting was checked against icalendar 0.17.17 source (`to_line` escapes Text values, `X-` keys are Text, `quote_special_chars` covers `:;,`). RRULE validation. The hostile-text test covers the behaviour.
- `contact.rs`: folding at 75 octets on UTF-8 boundaries, escaping.
- `email.rs`: header control-character refusal, Message-ID and boundary logic, markdown links via `doc::safe_link` (`http(s)://` and `mailto:` only, prefix check on the trimmed lowercased URL; `javascript:` is blocked).
- `sqlite.rs`: values bound as parameters, identifiers restricted and double-quoted.
- `geo.rs`: XML via `XmlWriter`, GPX and KML element order.
- `xml_util.rs`: `escape_text`, `escape_attr`, forbidden-character replacement with U+FFFD.
- `feed.rs`: `escape_html` then `escape_text`.
- `epub.rs`: image ids (no spec-controlled zip paths), zip layout, `mimetype` stored first.
- `notebook.rs`: kernel-name validation.
- `pptx.rs`: build runs on a 64 MiB-stack thread, and a join panic maps to `failed`. Table, bullet, chart and image bounds are enforced. The pie chart uses the first series, as documented at line 180. `check_raster` caps pixels at 50,000,000 before any decode.
- `nod-server: artifacts.rs`: `shorten` (200 chars, with the ellipsis inside the limit), the 8 KiB read cap, the parser memory cap, whitespace collapse, `htmlize::unescape` on the raw text.

Not checked: `inspect.rs` (out of scope), `src/doc.rs` beyond the `safe_link` and `expand` excerpts, and the other reviewers' directories (not read by design).

No test was run. Each failing input above is a hand trace of the source at 4fa8171.
