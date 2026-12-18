# Focused re-review of the batch 1 and 2 fixes — Rust artifact tool

**Target:** `4fa8171` (batches 1 and 2, pinned) plus fix commits `f0b71fc` (1.36.27), `336f9be` (1.36.28), `72e3b81` (1.36.29) and `dc796e8` (1.36.30).
**Reviewer:** one Opus 5.5 in-process subagent at deep depth, three rounds (336f9be, 72e3b81, dc796e8). Same-family; not blind to the coordinator (in-process). Astra and Sol were unavailable until 2026-12-22.
**Validation:** coordinator (Opus 5.5) checked every blocking finding against source before fixing.

## Ruling

| Round | Commit | Findings | Disposition |
|---|---|---|---|
| 1 | 336f9be | F1 blocking (backslashes inside fences and HTML blocks), 1 minor, 7 informational | F1 fixed in 72e3b81 |
| 2 | 72e3b81 | R1 blocking (a line starting with `<` turned escaping off), R2 minor (wrong field for tiny quantity), R3 | all fixed in dc796e8 |
| 3 | dc796e8 | none blocking, none minor; 2 informational | queued in BACKLOG (minor-findings lane) |

**Batches 1 and 2 are ruled** on `main` as of `dc796e8`: every blocking finding from the mechanical, deep and focused reviews is fixed and the focused review of the fixes returned clean.

Informational from round 3, queued: a closing fence followed by a non-breaking space ends the fence for the escaper but not for comrak (fixed in 1.36.31: trim only spaces and tabs); the 12-decimal limit refuses computed floats such as `0.3333333333333333` (the reference now tells agents to round).

The reviewer's first background rebuild at dc796e8 failed once with `could not compile nod-artifacts (lib)` and a plain rebuild succeeded; not reproduced (likely another session's cleanup of a shared target, as happened earlier this session).

---

## Reviewer output, verbatim

# Focused re-review — fixes f0b71fc (1.36.27) and 336f9be (1.36.28) over 4fa8171

Reviewer: focused deep re-review (Opus 5.5, in-process subagent). Read only git objects. Built a release
binary from a locked detached worktree of 336f9be (`/home/michel/projects/nod-agents-rs_lanes/review-fixes-336f9be`,
clean, left in place for the coordinator to reproduce) into `.../scratchpad/reviews/focused/target`, host load 24 → 20
on 28 cores at start. Every finding marked "reproduced" was run against that binary; specs are in `work/`.

Counts: **BLOCKING 1 · MINOR 1 · INFORMATIONAL 7.**

---

## BLOCKING

### F1 — `escape_block_starts` puts visible backslashes into fenced code and HTML blocks (regression from the B2 fix)
- **Where:** `crates/nod-artifacts/src/doc.rs:281-301` (`escape_block_starts`), `:305-329` (`block_marker`); doc comment `:274-280` says "Fences, raw HTML and indented code are left alone" — only indented code (>3 spaces) is.
- **What:** the escaper has no fence or HTML-block state. Every line *inside* a ``` / ~~~ fence or a `<div>` HTML block that starts with `#`, `-`/`+`/`*` + space, `>`, `|`, `N.`/`N)`, `[x]:` or a rule line gets a backslash inserted. Inside code and HTML blocks a backslash is literal, so it is printed. Before f0b71fc these blocks came out exact (`spans` parsed the raw text and `literal_block` printed the literal).
- **Input (reproduced, `work/fence_html.json`, `work/fence_md.json`):** paragraph text
  `"Example:\n```\n# a comment\n- item\n> prompt\n1. step\n| a | b |\n```"` →
  html: `<code>\# a comment<br>\- item<br>\&gt; prompt<br>1\. step<br>\| a | b |</code>`;
  markdown kind: `` `\# a comment \- item \> prompt 1\. step \| a | b |` ``.
  Paragraph `"<div>\n# x\n- y\n</div>"` → html `&lt;div&gt;<br>\# x<br>\- y<br>&lt;/div&gt;`.
  Same `spans` path feeds pdf, docx, pptx, epub, template, so all print the backslashes.
- **Why blocking:** silent wrong output in code, introduced by the fix. Python/shell/YAML snippets (`# comment`, `- key`, `> prompt`, `1. step`) in a fenced block inside a paragraph, quote or list item are ordinary agent output, and the tool's own doc and test (`fenced` in `text_markdown_reads_as_blocks_is_never_dropped`) advertise fences in inline text as supported.
- **Fix (one line):** in `escape_block_starts`, track an open fence (≤3-space indent, ≥3 `` ` `` or `~`, closed by the same char at ≥ the same length) and an open HTML block (a line starting `<` until the next blank line) and copy their lines unescaped — or, instead, parse the raw text and emit the source lines of any top-level node that is not `Paragraph`/`CodeBlock`/`HtmlBlock` literally (the batch-1 reviewer's first suggested fix). Add a test with `# comment` inside a fence and inside `<div>`.

---

## MINOR

### F2 — Wrong field blamed for an over-precise quantity
- `crates/nod-artifacts/src/kinds/template.rs:416`: `exact_line_minor` returns `None` for either operand, but the error always says `items[i].unit_price … has too many digits`. Reproduced: `quantity: 1e-300, unit_price: 1` → `{"field":"items[0].unit_price","message":"has too many digits"}`. Fix: test `decimal(quantity)` and `decimal(unit_price)` separately and name the field that fails (or say "quantity × unit_price has too many digits").

---

## INFORMATIONAL (residuals and side effects; none is a crash, a lost limit or a security regression)

- **I1 — Lone CR still drops block markers** (`doc.rs:283`, splits on `\n` only; CommonMark treats a lone `\r` as a line end). Reproduced: paragraph `"Intro\r1. item"` → `Intro / item` (the `1.` is gone); heading `"a\r# b"` → `a b` (the `#` gone). Same class as batch-1 B2 but an input the finding did not name and an LLM rarely writes. Fix: `text.replace("\r\n", "\n").replace('\r', "\n")` before escaping (as subtitles.rs now does).
- **I2 — Setext underline with a trailing tab is not escaped** (`doc.rs:312`: the all-same-char test accepts spaces, not tabs). Reproduced: `"Title\n---\t"` → `Title` (the `---` vanishes as a setext H2 underline). `_\t_\t_` survives only through the thematic-break fallback. Fix: allow `b'\t'` beside `b' '` in that arm.
- **I3 — Multi-line code span gets a visible backslash**: `"Use `a\n- b` here"` → code `a \- b` (reproduced). Before the fix the same input broke into a list, so this is no worse than the target; the parse-then-emit-source approach in F1 would fix it too.
- **I4 — `validate` on Markdown-expanded blocks newly rejects 8-level lists** (`doc.rs:168` with the off-by-one in `check_depth`, `:225-226`). `list_items` deliberately flattens past `MAX_LIST_DEPTH` (8) so Markdown never fails, but `check_depth` errors at depth 9 even for an empty child list, so an 8-level list (the most `list_items` produces) is refused: Markdown with 8+ nested levels now exits 2 `"blocks[0].items nests deeper than 8 levels"` where 4fa8171 rendered it (reproduced `work/lst8.json`, `lst12.json`; 7 levels pass). Spec lists have had the same off-by-one since the target (`spec8.json` refused). Not a crash or wrong output, but an unrequested behaviour change and a message that contradicts the limit. Fix: `if depth > MAX_LIST_DEPTH && !items.is_empty()` (or check before descending).
- **I5 — EFBIG from SQLite and archive writers is reported as `failed`, not `limit`**: sqlite gives `{"error":"failed","message":"sqlite: disk I/O error"}` exit 1 (reproduced with `ulimit -f 200`); zip/tar wrap the io error in `ArtifactError::failed(format!(…))` (`archive.rs` `write_archive`). Still JSON, temp files removed (checked: no `.tmp` left), so the SIGXFSZ fix holds; only the error class differs. Also, under an inherited lower `RLIMIT_FSIZE` the message still says "larger than 1024 MB".
- **I6 — Quantity is shown rounded to 3 decimals while the line uses all digits** (pre-existing, outside B4): `quantity 0.3333333333333333 × 3.00` prints `0.333 … 1.00`; `quantity 1e-9` prints `0`. Same reconcile problem B4 fixed for unit prices. Fix if wanted: show the quantity with the decimals it has (as `unit_price_minor` does), or refuse more than 3.
- **I7 — CSV quoting side effects (intended, noted):** with formulas off every non-numeric field is quoted, including the header, `true`/`false` and empty cells (`""`); text cells that parse as numbers (`NaN`, `1e5`, `inf`) stay bare, which is harmless (they cannot hold a separator or a formula start). The `allow_formulas: true` path keeps `Necessary` quoting, so `a;=1+1` stays splittable there — consistent with formulas being opted in.

---

## Fixes verified sound

- **Nested inline Markdown stack overflow (b1 deep B1 / b2 deep B2):** `collect_inline_at` and `write_inline_at` bounded at 100, `flat_text` uses comrak's iterative `descendants()`; comrak caps block nesting at 100 (`parser/mod.rs:54`). Reproduced all exit 0, no overflow: email body (markdown) 900k `*` each side, 1.9M `[`, 900k `> `, 1000-level indented list, 300k nested links, 300k `~~`; pdf markdown block 250k `> `; docx 250k `*`; html paragraph 170k `**_`; markdown-kind title 1M `*`. Worst: 1.9M `[` in an email body, 681 MB RSS / 1.2 s (under the 4 GiB cap; the email body still bypasses `MAX_MARKDOWN_BYTES`, as the batch-2 reviewer noted, but no crash).
- **Block markers lost (b1 mech B4 / deep B2):** every input the finding names now keeps its marker (heading `1. Introduction`, paragraph `2024. A year`, cell `1. Paris`, `## 2. Methods` from Markdown, `> 2 eggs`, `- milk`, `Line one\n---`); `\X` escapes are on ASCII punctuation only, so no stray backslash in ordinary text (`#hashtag`, `**bold** first`, `__init__`, `-5%`, `+33` all checked); indentation is counted in bytes of spaces only, so Unicode is safe; CRLF is handled (body trimmed of `\r\n`); 1–3 leading spaces are kept and escaped after them; a double pass (`inline_text_markdown` → `spans`) adds no visible backslash because `escape_inline` output starts with `\` and is skipped. Residuals: F1, I1–I3.
- **Code/HTML nested in quotes and list items (mech B5):** `nested_block_text` / `write_literal_lines` keep them (code as one code span per line — blank lines and leading indentation are dropped, cosmetic).
- **Ragged table padding (mech B1, B2):** padded grid `columns × lines` checked with `saturating_mul`, and Markdown tables are now validated.
- **Invoice half-cent rounding (deep B4) and unit price display (mech B3):** `decimal` uses f64 `Display` (never exponent form; shortest round-trip, so it is the decimal the JSON wrote), negatives parse (`"-05"` → -5), overflow of mantissa or `10^exp` returns `None` → spec error, never a panic (checked `5e-324`, `1e-300`, `1e20`); the f64 range check (`≤ 1e15` minor units) runs first, so sums × rate key stay far inside i128. Reproduced: `1 × 1.005` → unit `1.005`, amount `1.01`; `-0.005` → `-0.01`.
- **CSV formula guard (deep B3):** `QuoteStyle::NonNumeric` quotes every text field; reproduced `"a;=1+1"`, `"b,=c"`, `"é;=1"`, header `"h;=1+1"` all quoted; apostrophe protection still applied inside quotes; TSV covered by the updated test.
- **SIGXFSZ (mech B6 part, b2 deep B1 part):** `SIG_IGN` before `RLIMIT_FSIZE`; reproduced with `ulimit -f 200`: csv → `{"error":"limit",…}` exit 2, no temp file left; sqlite → JSON `failed`, no temp file (I5).
- **pptx image budget (b2 deep B1):** counted after conversion, on stored bytes.
- **pptx format/extension mismatch (b2 mech M-05):** extension lowercased, `from_extension` maps jpg/jpeg; reproduced `a.JPG`(jpeg) and `b.jpeg` kept as JPEG, `c.gif` kept as GIF, `d.jpg` holding PNG bytes and `f.gif` holding BMP bytes stored as `.png` with PNG bytes; unrecognised bytes are refused earlier by `check_raster`.
- **WebVTT (b2 deep B3):** `&`, `<`, `>` escaped; lone CR normalised; reproduced `a --> b <i>x</i> &amp;\r\rnext` → `a -&gt; b &lt;i&gt;x&lt;/i&gt; &amp;amp;` / `next`, one cue.
- **page_title (b2 mech M-01 / deep I4):** capture is ended by an end-tag handler registered on the first HTML title; an unterminated title in the 8 KiB window still ends on `last_in_text_node`; tests cover empty-then-SVG and empty-then-HTML titles.
- **Docs (deep M1, M2, b2 deep M1):** csv number wording, limits/main error-contract wording and the email boundary comment now match the code.

---

# Re-check of 72e3b81

Checkout moved to 72e3b81 (detached, locked, clean) and rebuilt into the same scratch target dir (load 18 on 28
cores at start). Probe specs: `work2/r_{html,pdf,docx,md}.json` (one heading + paragraph per case, cases in
`work2/cases.json`); invoice and list probes re-run from `work/`. Counts: **BLOCKING 1 · MINOR 1 · INFORMATIONAL 1.**

## Results per earlier finding

- **F1 — closed for the inputs it named.** html, pdf and docx all print the fence lines exactly (`# a comment`, `- item`, `> prompt`, `1. step`, `| a | b |`) and the `<div>` block lines exactly (`# x`, `- y`), with no backslash.
- **State machine, sound cases (all reproduced in html; pdf/docx match):** unclosed fence (rest stays code); `~~~` not closed by ```` ``` ````; info string ```` ```python ````; a shorter closing fence does not close ```` ```` ````, a longer one does; 1–3-space indented fence and closer; HTML block then blank line then `1. after` (marker kept); CRLF and lone CR inside and after a fence (`# a` code, `1. after` kept).
- **Lone CR (I1) — fixed:** `Intro\r1. item` → `Intro 1. item`.
- **Tab after a setext underline (I2) — fixed:** `Title\n---\t` → `Title ---`.
- **I4 off-by-one — fixed:** Markdown lists of 7, 8 and 12 levels render; a spec list of 8 levels passes, 9 is refused with the limit error.
- **F2 — not closed for its own reproduction (MINOR, below).**

## BLOCKING

### R1 — The new HTML-block state treats any line starting with `<` as an HTML block, so the next lines lose their markers again (partial regression of the batch-1 B2 fix)
- **Where:** `crates/nod-artifacts/src/doc.rs` `escape_block_starts`, the `if body.starts_with('<') { in_html = true; … }` arm and the `if in_html { in_html = !body.trim().is_empty(); … }` arm (72e3b81).
- **What:** CommonMark starts an HTML block only for specific openers (types 1–7), and type 7 (any other tag) cannot interrupt a paragraph. Text such as `<3`, `<=`, an autolink, or an inline tag at the start of a line is plain paragraph text. The escaper still switches to "HTML, copy unescaped" until the next blank line. Following lines that 336f9be escaped are now parsed as blocks again, and their markers are dropped.
- **Reproduced (html, pdf and docx all agree):**
  - `"<3 love\n1. first"` → `&lt;3 love<br>first` (the `1.` is lost)
  - `"<= 5 items\n- milk"` → `… <br>milk` (the dash is lost)
  - `"Text\n<b>bold</b> next\n- item"` → `Text <b>bold</b> next<br>item` (the dash is lost)
- **Same class, via the fence opener:** `"```x``` is code\n1. Intro"` → `x is code<br>Intro`. A backtick run whose line contains another backtick is an inline code span, not a fence (CommonMark: a backtick fence's info string may not contain a backtick). The escaper opens a "fence" anyway and stops escaping until the end of the text.
- **Why blocking:** this is silent wrong output, and the commit brings it back for inputs that 336f9be handled. Inline HTML or `<`-text at the start of a line, followed by a numbered or bulleted line, is ordinary agent text.
- **Fix:** do not guess HTML blocks in the escaper. Escape every line outside fences, and in `spans` print an `HtmlBlock` node from the *original* text's `source_lines(text, start, end)`; escaping adds no lines, so the line numbers are the same. For fences, open on backticks only when the rest of the line has no backtick. Add the four inputs above as tests.

## MINOR

### R2 — F2 is still open for its own reproduction
- **Where:** `crates/nod-artifacts/src/kinds/template.rs` `compute`, the new `decimal(item.quantity)` check (72e3b81).
- **What:** `quantity: 1e-300, unit_price: 1` still answers `{"field":"items[0].unit_price","message":"has too many digits"}` (reproduced). `decimal(1e-300)` succeeds: the mantissa is 1 and the exponent 300. The failure comes later, in `10i128.checked_pow(q_exp + p_exp)` inside `exact_line_minor`, so the new check never fires.
- **Fix:** have `decimal` also require `10i128.checked_pow(exponent)` to succeed, or word the error as "quantity × unit_price has too many digits" without naming one field.

## INFORMATIONAL

- **R3 — An HTML comment block that contains a blank line still shows a backslash:** `"<!-- c\n\n# x\n-->"` → `\# x` in html, pdf and docx (reproduced). Comment, `<script>`, `<pre>` and `<style>` blocks (CommonMark types 1–5) end at their end marker, not at a blank line. Rare in agent text; the source-lines approach in R1 fixes this too.

---

# Re-check of dc796e8

Checkout moved to dc796e8 (detached, locked, clean) and rebuilt into the same scratch target dir (load 11–17 on 28 cores). The first background build reported `could not compile nod-artifacts (lib)`. A plain rebuild then finished cleanly, and the probes below ran on that binary (mtime 19:26:46; its outputs differ from the 72e3b81 binary's, for example `lt_text`). I could not reproduce the failure, so it is recorded here only. Probes: `work3/r_{html,pdf,docx}.json` hold all 19 work2 cases (F1 fence and HTML included) plus 16 new cases (`work3/cases.json`). Invoice probes are `work/j1–j4.json`. Counts: **BLOCKING 0 · MINOR 0 · INFORMATIONAL 2.**

## Closed

- **R1 — closed.** `<3 love\n1. first` → `<3 love 1. first`; `<= 5 items\n- milk` and `Text\n<b>bold</b> next\n- item` keep their dash; ```` ```x``` is code\n1. Intro ```` → code `x`, `is code 1. Intro`.
- **R3 — closed.** The `<!-- c\n\n# x\n-->` comment prints `# x` with no backslash. All seven HTML block types print their lines from the original text, unescaped, and the marker line after each block is kept:
  - `<script>…</script>` with a blank line inside
  - `<!-- -->`
  - `<?php … ?>`
  - `<![CDATA[ … ]]>`
  - `<!DOCTYPE`
  - `<pre>` with a blank line inside
  - `<div>` (type 6) starting right after a paragraph line
  
  A type 7 tag (`<custom-tag>`) after a paragraph line stays paragraph text, and the `# x` after it keeps its `#` (it is escaped, as comrak parses no HTML block there).
- **Line correspondence between escaped and original text holds:**
  - CRLF, lone CR and mixed `\r\n`/`\r`/`\n` around and inside HTML blocks (`crlf_html`, `cr_html`, `mixed`, `html_then_cr_text`)
  - a fence closing on the last line without a newline (`fence_eof`, `fence_crlf_eof`)
  - two HTML blocks with a heading-like line between them (`two_html`)

  Every case prints the right lines, and no backslash appears in html, pdf or docx outside I-A below.
- **F1 is still closed:** fence and `<div>` lines print exactly in html, pdf and docx. The fence-state cases from the previous re-check are unchanged.
- **R2 — closed.** `quantity 1e-300` → `{"field":"items[0].quantity","message":"has too many digits"}`, and `1 × 1.005` still gives `1.01`.

## INFORMATIONAL

- **I-A — A closing fence followed by a non-ASCII space is closed by the escaper but not by comrak.** `"```\n# a\n```\u00a0\n# b\n```"`: the escaper's `body.trim_start_matches(marker).trim().is_empty()` strips U+00A0 and treats the fence as closed. CommonMark allows only spaces and tabs there, so comrak keeps the fence open, and the next line prints as `\# b` inside the code block (html, pdf and docx; reproduced). This is rare. Fix: `.trim_matches([' ', '\t'])` instead of `.trim()`.
- **I-B — More than 12 decimal places is now refused, which changes behaviour for computed floats.** `quantity 0.3333333333333333` → `quantity has too many digits`, and `unit_price 23.987999999999996` (a script's `19.99 * 1.2`) → `unit_price has too many digits`. 336f9be accepted both. The error is clear and is not a crash or a wrong amount, but agents that pass computed floats will hit it. Mention "round prices and quantities to at most 12 decimals" in the schema or skill text, or round to 12 places in `decimal` instead of refusing.
