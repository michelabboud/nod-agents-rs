# Deep review — task 10, `nod-artifacts inspect`

**Target:** `5f7cdfd` (checkpoint/1.36.24) · **base:** `5f7cdfd^` · **kind:** deep, security-floor task (plan: task 10 reads untrusted files)
**Reviewer:** Claude Opus 5.5, single reviewer, in-process subagent (not blind; the coordinator wrote the code). Astra and Sol were unavailable: the Codex allowance is dry until 2026-12-22.
**Isolation:** the reviewer read a detached, locked worktree of exactly `5f7cdfd` (`nod-agents-rs_lanes/review-inspect-5f7cdfd`) and the dependency sources; it built and ran nothing. Its first dispatch returned ESCALATE (read-only tools could not read git objects), and the snapshot was prepared for the retry.
**Validation:** the coordinator checked B1 (hayro 0.10.0 `lib.rs:274-292`, saturating `as u16` cast then `Pixmap::new`), B3 (calamine 0.40.0 `MAX_CELLS = 100_000_000`) and M2 (lopdf 0.48.0 `LoadOptions` default 256 MiB) against source: **CONFIRMED**. B2 is confirmed by reading `inspect.rs` (no cap on sampled cells, title, author, sheet names). The other findings are recorded as the reviewer gave them and are triaged in the fix commit.

**Verdict: blocking.** Path confinement holds; three hostile files end the process outside the JSON error contract or flood the agent.

## Blocking

- **B1** — huge MediaBox: preview rendering asks for up to 65535×65535 RGBA (~17 GB) and the process aborts under the 4 GB cap. A legal 200-inch page at scale 2 (~3.3 GB) aborts too. Fix: pixel budget checked before `hayro::render`, scale lowered to fit.
- **B2** — the 20,000-character cap does not cover CSV and spreadsheet sample rows, PDF title/author, or sheet names: an unclosed quote in a 150 MB CSV puts the whole file on stdout; 200M commas in one row allocate ~4.8 GB of `String`s and abort.
- **B3** — a few-KB xlsx with cells at A1 and XFD6103 makes calamine build a ~100M-cell dense range, then a second one for formulas while the first is alive: abort. calamine also reads the zip outside `MAX_PART_BYTES` / `MAX_ZIP_ENTRIES`.

## Minor

- **M1** — hayro inflates xref and object streams without limit during `Pdf::new`; contained only by the process caps (residual risk).
- **M2** — `lopdf::Document::load_mem` uses the 256 MiB default, not `MAX_PDF_DECOMPRESSED`.
- **M3** — one bad page or font makes lopdf return `Err` for all text, reported as `""`; `text_pages` still claims 20.
- **M4** — `take(N).read_to_string` fails on valid UTF-8 cut mid-character (text files > 80 KB, Office parts at the cap).
- **M5** — `Root::output` creates parent folders before the containment check, so a `.nod` symlink can create an empty folder outside.
- **M6** — preview names collide across folders; `--preview 1,99` writes page 1 then fails; very long stems fail as `Failed`.
- **M7** — a library panic exits 101 without the JSON error.
- **M8** — counts: empty `<w:p/>` not counted, paragraph count partial after the text cap, `w:tbl` matched by prefix, `word/media/` folder counted as an image, slide numbering from file names, byte vs character mix; `--preview` on a non-PDF refused only after parsing; image over the side cap reported as unreadable instead of measured; calamine's cell limit returned as `Failed`; non-UTF-8 CSV fails instead of sampling lossily; `--preview ,` silently empty.
- **M9** — the zip entry cap is checked after the whole central directory is parsed.

## Informational

- **I1** — `number as usize - 1` underflows for page 0 through the library API.
- **I2** — `NOD_ARTIFACTS_MAX_MEMORY_MB * 1024 * 1024` can overflow; the variable can raise the caps.
- **I3** — Word deletions, comments, headers and footers, and PowerPoint notes are not shown, so hidden text can be shared unseen.
- **I4** — `type` follows a symlink target while `file` is the raw path.
- **I5** — the PDF bytes are held twice.

## Test gaps named by the reviewer

Success paths for spreadsheets and PowerPoint; hostile cases for B1–B3 and M1–M4; `.nod` symlink, preview collisions, a failing page after a good one; one CLI test proving a hostile file ends with exit 1 or 2 and JSON, never a signal.

## Disposition

Recorded in the fix commit's CHANGELOG entry (1.36.25).
