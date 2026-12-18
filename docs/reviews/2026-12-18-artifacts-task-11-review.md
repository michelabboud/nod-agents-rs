# Review of task 11 — Rust artifact tool in the workspace image, Rust-first skill, live check

**Target:** `5c18e84` (1.36.31). **Base:** `dc796e8`. `69d83c7` (a review record) is out of scope.
**Reviewers:** mechanical — Haiku 5.5, in-process subagent; deep — Opus 5.5, in-process subagent with a cold-read note. Both read git objects only. Same-family pair, not blind to the coordinator (in-process). Astra and Sol were unavailable until 2026-12-22.
**Validation:** coordinator (Opus 5.5) checked every finding against source before fixing.

## Ruling

No blocking findings from either reviewer. Task 11 is ruled once the fixes below land; they are documentation and comment corrections plus one skill-text addition, with no behaviour change to the tool.

| Finding | Validated | Disposition |
|---|---|---|
| Mech M1 / Deep M3 — reference says exit 153 and a file-size limit end without JSON; the tool ignores SIGXFSZ and reports a JSON `limit` error (exit 2); the real allocation message is "memory allocation of N bytes failed" | confirmed (`limits.rs:51`) | fixed in 1.36.32 |
| Mech M2 / Deep M4a — skill says the tool "embeds" other-script and emoji fonts; it reads the container's Noto (`fonts.rs`) and embeds fonts only in PDFs | confirmed | fixed in 1.36.32 |
| Deep M4b — "inspect shows the size" is wrong for SVG | confirmed (`inspect.rs:131-132`) | fixed in 1.36.32 |
| Deep M4c — "maps" and "captions" read as map pictures and picture captions | confirmed | fixed: "GeoJSON map data", "subtitle files" |
| Deep M1 — prompt comment still calls the delivery text upstream's; the parity audit has no entry | confirmed | comment and `docs/parity-audit.md` entry added |
| Deep M2 — built-in skills described as "embedded verbatim" | confirmed | comment corrected |
| Deep M5 — live test comment blames large output for the "invalid response" error | confirmed (the cause was the wrong mount) | comment corrected |
| Deep M6 — BACKLOG said the 10-file request "never got past the schemas"; the report says all ten were made | confirmed: about 25 schema approvals, then one command made all ten (21:07:55), then more re-reads until HTTP 500 | BACKLOG and report corrected |
| Mech M3 — CHANGELOG presents the live test as coverage though it skips without its env vars | confirmed | CHANGELOG 1.36.32 says when it runs |
| Deep I — read every needed schema in one command to shorten the approval loop | accepted | added to the skill |
| Deep I — "before making any file" also covers scratch files; narrowing it would save reads | not taken: the guide is read once per request, and the broad wording is what fixed the miss | — |
| Mech I4 / Deep I — the image build recompiles `nod-artifacts` on every change | accepted cost; a cache mount is a BACKLOG idea | BACKLOG |
| Mech I2 — "DejaVu is not installed" not verifiable from git | verified on the built image (`/usr/share/fonts/truetype`: crosextra, liberation, libreoffice, noto) | none |
| Other informational items | read | none |

---

## Mechanical review, verbatim

# Mechanical review: commit 5c18e84 (1.36.31)

- Target: 5c18e84 (Ship nod-artifacts in the workspace image, Rust-first skill, live check)
- Base: dc796e8
- Reviewer: mechanical, read-only, claude-haiku-5-5 (git objects only; working tree not read or built)
- Counts: BLOCKING 0 · MINOR 3 · INFORMATIONAL 4

## Checked and consistent

- Versions: VERSION, Cargo.toml, Cargo.lock (all 7 workspace crates), docker-compose.yml (5 tags/defaults), CHANGELOG heading all read 1.36.31. No 1.36.30 left outside the lock-free history in docs and CHANGELOG.
- Skill links: SKILL.md → `references/nod-artifacts.md`, `references/pages.md`; nod-artifacts.md → `pages.md`; pages.md → `page-layouts.md`, `pages.md`. All are in BUILT_IN_SKILL_FILES (thread.rs 7118–7122 and the artifacts entries).
- CLI surface in the reference: `kinds`, `schema KIND`, `make SPEC.json`, `inspect FILE [--preview PAGES]`, `help` exist (main.rs). `--preview 1,3-4` is parsed by `parse_pages` (ranges supported). Output dir `.nod/preview` matches `PREVIEW_DIR`.
- Error shape: `spec`, `path`, `limit`, `failed` JSON keys match error.rs; exit 2 for spec/path/limit and 1 for failed match `exit_code()`.
- Kind names: all 23 `NAME` constants (archive, calendar, chart, contact, csv, diagram, docx, email, epub, feed, geo, gif, html, image, markdown, notebook, pdf, pptx, qr, sqlite, subtitles, template, xlsx) match the names in SKILL.md and the reference. Template variants are invoice, certificate, letter, business card (snake_case of the enum).
- Document block types in the reference (heading, paragraph, list, table, image, quote, code, divider, page_break, markdown) match `enum Block` in doc.rs, which is shared by pdf, docx, epub, html, markdown, pptx, xlsx, template and email.
- Dockerfile: stage `artifacts` builds `-p nod-artifacts`; the binary `target/release/nod-artifacts` is what `COPY --from=artifacts --chmod=555 /src/target/release/nod-artifacts /usr/local/bin/nod-artifacts` copies. No `.dockerignore` rule removes `crates/` or `Cargo.*`. The nod-artifacts `include_str!` paths stay inside `crates/nod-artifacts`.
- New tests: the doc.rs assertion fails on the base logic (the old `trim()` closes the fence on NBSP, so "# b" is escaped to `\# b`, which contains a backslash). The prompt.rs test checks a sentence present in both RESULT constants. The thread.rs link test resolves real entries. The live test asserts exit 0 and exactly 200000 bytes. None is a tautology.
- Untrusted input: no new `unwrap()` or ignored `Result` in non-test changed Rust code.

## MINOR

### M1. Exit-code paragraph misdescribes the file-size limit and signal 153
- File: `crates/nod-server/assets/builtin_skills/artifacts/references/nod-artifacts.md`, the "Results and errors" section, third bullet.
- Target text: "An exit of 134, 137, 152 or 153 with no JSON, or "memory allocation failed", means the process hit its memory, CPU-time or file-size limit".
- Evidence in source: limits.rs `apply()` sets `signal(SIGXFSZ, SIG_IG)`, with the comment "Ignored, the write fails with EFBIG instead". error.rs maps `FileTooLarge` to `ArtifactError::limit`, which is printed as JSON with exit 2. limits.rs also says "the output-size limit ends as the usual JSON error".
- Why it matters: an exit of 153 cannot come from the file-size cap, and an output over 1 GB arrives as a JSON `limit` error with exit 2. The agent is told to look for a no-JSON exit that will not happen. It does not change behaviour. Fix: drop 153 and the file-size wording from that bullet, and say that an oversize output is an exit-2 `limit`.

### M2. SKILL.md says the tool embeds the CJK and emoji fonts
- File: `crates/nod-server/assets/builtin_skills/artifacts/SKILL.md`, paragraph beginning "`nod-artifacts` embeds fonts for other scripts and emoji".
- Evidence in source: fonts.rs header: "The container ships Noto (Latin, CJK, colour emoji) and Liberation under `/usr/share/fonts`; `NOD_ARTIFACTS_FONT_DIRS` ... overrides that. Engines also load the fonts bundled with the binary (Typst's defaults)". The CJK and emoji glyphs are read from the container's Noto at run time. They are not embedded.
- Why it matters: the claim is wrong about where the glyphs come from. It would mislead a reader who builds a different image without the Noto packages. Fix: say the tool reads Noto from `/usr/share/fonts` at run time and falls back to Typst's bundled fonts.

### M3. CHANGELOG presents the live large-output test as coverage, but it is env-gated
- File: `CHANGELOG.md` 1.36.31, "Added" bullet 3: "Live workspace test: a command with 200 KB of output comes back whole through the real supervisor."
- Evidence: `crates/nod-providers/tests/workspace_live.rs` (diff hunk +104 to +131): `let Some((container, root)) = live() else { eprintln!("skipped: ..."); return; };`. Without `NOD_TEST_WORKSPACE_CONTAINER` and `NOD_TEST_WORKSPACE_ROOT` the test passes as a no-op.
- Why it matters: a default `cargo test` run reports green without exercising the supervisor. The entry should say the test runs only with those variables set (the other test in the file says "Runs everywhere" for the same reason).

## INFORMATIONAL

### I1. Fence-closing change is a behaviour change, and it matches CommonMark
- File: `crates/nod-artifacts/src/doc.rs`, `escape_block_starts`, the closing-fence test (diff hunk at line 309 in the target).
- Old: `body.trim_start_matches(marker).trim().is_empty()`. New: `.trim_matches([' ', '\t']).is_empty()`. A closing fence followed by NBSP now keeps the fence open. This is the CommonMark rule and agrees with the new test. The change is not requested by the task text, but CHANGELOG 1.36.31 records it under Fixed.

### I2. "DejaVu is not installed" in SKILL.md cannot be verified from git
- The Dockerfile does not install fonts-dejavu, but the LibreOffice packages may pull it in transitively. The claim depends on the built image, not on the diff.

### I3. The link test covers only `.md` relative targets
- File: `crates/nod-server/src/thread.rs`, `relative_md_links` (test module, added hunk). Links with a `#anchor` suffix, or to non-`.md` files, are skipped, so a broken anchor or image link would pass. Acceptable for this skill set; noted for later.

### I4. The workspace image now compiles nod-artifacts on every build
- The `artifacts` stage builds typst, resvg, merman, rusqlite and the rest with no cache mount. The build is slower and larger in CI. Not a defect; it is the cost of the design in the comment.

## Not reviewed
- Build, tests and the Docker build were not run (read-only mandate). Test results come from the live-check report, not from this review.

---

## Deep review — cold-read note, verbatim

# Cold read — task 11 (5c18e84 vs dc796e8), before opening sources

Read: brief + diff only.

Suspicions to verify:
1. Dockerfile `COPY crates ./crates` copies whole crates tree into build stage; final image only gets the binary (good), but cache invalidates on any crate change -> full rebuild of nod-artifacts each time. No .dockerignore check yet (target/ dirs, secrets in crates?). Only nod-artifacts deps compiled? `cargo build -p` still needs all workspace manifests; fine. Does lockfile/--locked need git deps / network? Base pinned by digest, good.
2. Rust toolchain: rust-toolchain.toml left out deliberately; check nod-artifacts MSRV/edition matches 1.100.
3. Binary built for glibc bookworm, final node:bookworm-slim -> glibc compatible. Dynamic libs needed (e.g. fontconfig, freetype, sqlite)? If nod-artifacts links system libs present in rust image but absent in slim image, binary fails at runtime. Check build.rs / -sys crates.
4. Reference text claims: exit codes 134/137/152/153, error JSON `error` in {spec,path,limit}, `field`/`path`, exit 2 vs 1, success JSON fields ok/kind/output/bytes, "written whole or not at all", kinds list (template, geo, subtitles, archive...), 12-decimal rule, title printing for pdf/docx/epub/markdown/html, inspect --preview to .nod/preview/, "paths may not leave current folder". Verify all.
5. SKILL text: "DejaVu is not installed", Noto paths exist in image? `set -e` advice fine.
6. Prompt change: tests asserting old phrase "read the artifacts guide before writing one" / "for page requests" elsewhere? Upstream parity tests? Prompt-length/snapshot tests?
7. Fence fix: trim_matches([' ','\t']) on both sides — after trim_start of marker, leading spaces/tabs fine. But other `.trim()` / `trim_start()` in escape_block_starts (indent computation, blank-line detection, HTML block) may still use Unicode whitespace.
8. Link test: relative_md_links `[pages.md](pages.md)` in nod-artifacts.md resolves to references/pages.md — check exists in BUILT_IN_SKILL_FILES.
9. Security: skill tells agent to run `nod-artifacts make` in container — same sandbox as python, no widening apparently. Archive kind: can it read outside cwd? symlinks? "may not leave it" claim.

---

## Deep review, verbatim

# Deep review — task 11 (Rust artifact tool: image, skill, prompt, fence fix)

- Target: 5c18e84ecf5ddd1a2ba47aa5472117795625fcbf (1.36.31)
- Base: dc796e8ca2634be2ca9f08c59c9347cfe7f8be82 (69d83c7 between them is review-record only, out of scope)
- Reviewer: Claude Opus 5.5 (claude-opus-5-5), read-only, git objects only (one `git archive` export to scratch for `cargo tree --offline`)
- Counts: **BLOCKING 0 · MINOR 6 · INFORMATIONAL 10**

## What was verified and holds

- **Dockerfile stage** (docker/Dockerfile.workspace:11-22, 34): base pinned by digest (same digest as the `rtk` stage), `cargo build --release --locked -p nod-artifacts`, smoke run of `kinds`. Only `/src/target/release/nod-artifacts` reaches the final image, `--chmod=555`, owned by root; the crates tree, lockfile and registry stay in the build stage. `cargo tree -p nod-artifacts -e normal` shows no system-library `-sys` crate except `libsqlite3-sys` (bundled) and `linux-raw-sys`, so the binary needs only glibc, which bookworm and bookworm-slim share. No git sources in Cargo.lock, so `--locked` needs only crates.io. Leaving out rust-toolchain.toml is correct (image is 1.100.0; crate rust-version 1.95).
- **Reference claims checked against crates/nod-artifacts**: commands and argument order (main.rs `run`: `inspect FILE --preview PAGES`), exit 2 for spec/path/limit and 1 for failed (error.rs `exit_code`), error JSON fields `error`/`field`/`path`/`message` (error.rs `to_json`), success `{ok,kind,output,bytes}` (registry.rs `Made`), atomic write (paths.rs `write_atomic`/`commit_temp`), the 23 kind names (registry.rs `kinds!` vs every `const NAME`), shared document blocks (doc.rs `Block`), title printed at the top (pdf/docx/html/epub/markdown specs), 12-decimal rule (template.rs `MAX_DECIMAL_PLACES = 12`, `decimal()` refuses more with "has too many digits"), `.nod/preview/` (inspect.rs `PREVIEW_DIR`), path confinement to the current folder (paths.rs), html is script-free (html.rs SUMMARY and tests), inspect output fields per format.
- **Fence fix** (crates/nod-artifacts/src/doc.rs:309-318): correct against CommonMark — up to 3 spaces of indent (only `' '` counted; a tab gives body starting with `\t`, fence_run 0, so not a closer, which matches CommonMark's 4-column tab), a run of at least the opening length, then only spaces/tabs; `"``` ```"` correctly stays open. The new test is discriminating: if the fence closed, `# b` would become a heading and "# b" would not appear. No other Unicode trimming remains inside `escape_block_starts` or `block_marker` (all byte/ASCII checks).
- **Prompt change**: the only test touching the old wording was none; the RESULT/COMPACT_RESULT constants are referenced only at prompt.rs:393/395; `TASK_TAIL` ("A page request gets that line before you read the artifacts guide") stays consistent. New test covers both variants.
- **Link test** (thread.rs:18298-18338): resolves `references/nod-artifacts.md` from SKILL.md and `pages.md` relative to `references/`; all three artifacts links are in `BUILT_IN_SKILL_FILES`.
- **Security floor**: nothing in the skill or reference widens what runs without approval — no auto-approve or allowlist entry for `nod-artifacts` exists (`git grep` over crates); commands still go through the per-command workspace approval inside the sandbox; path confinement, resource limits and the panic-to-JSON guard are unchanged. `set -e` advice reduces risk. The xlsx formula-from-outside-content question stays an open owner decision in BACKLOG, at the same risk level as openpyxl before.

## MINOR

### M1 — prompt.rs still labels the changed text as upstream's `deliveryGuide`
- crates/nod-runtime/src/prompt.rs:68-73. Comment: "// Upstream `deliveryGuide` (4369bb17; formerly inline at `prompt.ts:68`)." The RESULT and COMPACT_RESULT texts now deliberately differ ("Read the artifacts guide before making any file…"). The file's own convention for divergences is to say so in the comment (prompt.rs:331 "recorded divergence"), and docs/parity-audit.md has no entry; only CHANGELOG records it. ADR 0003 line 23 records the *skill* divergence, not the prompt one.
- Failure scenario: an upstream catch-up (plan-06 style) re-syncs `deliveryGuide` from upstream by the comment's pointer and silently reverts the line, bringing back the live-check defect (agent writes ReportLab, never opens the guide). The new test would catch that — but only if the re-sync does not also "fix" the test as stale.

### M2 — thread.rs says built-in skills are "embedded verbatim" from upstream
- crates/nod-server/src/thread.rs:7077-7079: "upstream `src/runtime/skills/<name>/SKILL.md`, embedded verbatim under `assets/builtin_skills/`". The artifacts SKILL.md is now rewritten and gains a reference file upstream does not have. ADR 0003 records it; the code comment contradicts it. Same re-sync risk as M1.

### M3 — reference exit-code line names an exit that cannot occur and a message that is not printed
- crates/nod-server/assets/builtin_skills/artifacts/references/nod-artifacts.md:51: "An exit of 134, 137, 152 or 153 with no JSON, or "memory allocation failed", means … file-size limit".
- limits.rs `apply()` sets `SIGXFSZ` to `SIG_IGN`, so the file-size cap surfaces as EFBIG → `ArtifactError::limit` (error.rs `From<io::Error>`) → JSON `{"error":"limit"}` with exit 2, never 153. Rust's allocator failure prints "memory allocation of N bytes failed", not the quoted phrase. Also with soft == hard CPU limit (limits.rs `set`) Linux sends SIGKILL (137), so 152 is unlikely. No wrong action follows (the extra codes are harmless), hence MINOR.

### M4 — skill wording overclaims in three places
- SKILL.md:7 "`nod-artifacts` embeds fonts for other scripts and emoji." True for the Typst kinds (pdf, template) and rendered pictures; docx/pptx/xlsx reference fonts, they do not embed them (docx default font Arial, docx.rs Spec `font`). An agent can tell an owner a Word file with CJK text is self-contained when it is not.
- SKILL.md:18 "Charts and pictures: inspect shows the size". `chart`, `diagram` and `qr` may write `.svg` (their EXTENSIONS), and inspect.rs routes `svg` to `text_file`, which reports text, not a size.
- SKILL.md:3 lists "maps" and "captions": `geo` makes map *data* (GeoJSON/GPX/KML), and "captions" means `subtitles`; the live check's turn 3 shows a picture caption is not supported by `image`. The reference (lines 39-40) words both correctly. Also reference line 32 "Text in the other blocks accepts inline Markdown" includes `code` (literal) and `image.path`.

### M5 — new live test's doc comment states a cause the live report contradicts
- crates/nod-providers/tests/workspace_live.rs:105-107: "the four `nod-artifacts schema` calls an agent ran printed 45 KB) must come back whole, not as "its supervisor sent an invalid response"." docs/reports/2026-12-18-artifact-tool-live-check.md finding 6 attributes that error to the container mounting the wrong host folder, and says the test shows large output is fine. The comment reads as if large output had caused the failure. The test itself is a sound guard.

### M6 — BACKLOG and the live report disagree about the 10-file request
- BACKLOG.md:30 "a 10-file request never got past the schemas", while the report's results table, turn 4, says "all ten correct" (with finding 3 noting 37 schema-read approvals and two HTTP 500s). One of the two records is wrong or they describe different runs without saying so; the owner decision this BACKLOG line asks for depends on which.

## INFORMATIONAL

- **I1 — Build cost on every change.** Dockerfile.workspace:19-20 copies all of `crates/` and the root Cargo.toml, whose version changes on every task. Any commit therefore invalidates the `artifacts` stage and recompiles nod-artifacts and its full graph (typst, resvg, rusqlite bundled C, merman…) from nothing under `lto = "thin"` and `codegen-units = 1`, with no BuildKit cache mount. Expect a long, CPU-heavy rebuild per image build, which collides with the host-load rule. Options: `RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/target` (then copy the binary out of the cache in the same RUN), or a cargo-chef recipe stage.
- **I2 — Binary not stripped.** No `strip` in `[profile.release]`; the binary carries symbols and absolute `/src/crates/...` and cargo-registry paths (they also appear in panic messages returned as JSON). Harmless; `strip = "symbols"` for this binary would cut image size. Third-party licence notice is already in BACKLOG (task 11 line).
- **I3 — `.dockerignore` patterns are root-anchored.** `/target`, `/.env`, `.env.*` match only at the context root, so a nested `crates/*/target` or `crates/**/.env` would enter the build stage's context and cache. It never reaches the final image (only the binary is copied). Worth `**/target` / `**/.env` for hygiene.
- **I4 — "before making any file" is broad.** prompt.rs:70/73 now send the model to the artifacts guide for any file, which literally includes scratch scripts, code files and the spec JSONs themselves. Cost is one extra skills read per file-making turn for coding/data tasks; "any file you will share with the owner" would keep the fix and drop the noise. Intended behaviour per the live check, so not a defect.
- **I5 — Schema-per-kind plus per-command approval.** SKILL.md:3 and reference line 8 require `nod-artifacts schema KIND` per kind; with per-command approval each read is its own approval and resumed turn (BACKLOG owner decision). Until decided, the skill could tell the agent to read every needed schema in one command (`for k in pdf docx; do nod-artifacts schema "$k"; done`), which the live agent already did once (45 KB output).
- **I6 — Remaining Unicode trim outside the escaper.** doc.rs `source_lines(...).trim()` and the `spans` fallback `text.trim()` use Unicode trimming; they only shape displayed HTML-block/empty-block text, not escaping decisions. Cosmetic.
- **I7 — 12-decimal guidance vs invoice display.** template.rs LineItem.quantity: "up to 3 decimals are shown", while computation uses up to 12. A quantity like `0.3333` prints as `0.333` but the line amount uses `0.3333`, so the printed quantity × price can disagree with the printed amount. Pre-existing; the reference's "at most 12 places" nudges toward it.
- **I8 — Live test leaves its thread folder** under the live root (no cleanup), same as the existing `live_workspace_runs_a_command_and_writes_a_file`.
- **I9 — Link test scope.** `relative_md_links` skips links with anchors (`x.md#y`) and resolves `../` naively; the skills-read tool requires the full `references/pages.md` while the reference's link text is `pages.md` (pre-existing convention in pages.md/page-layouts.md); an agent that passes `pages.md` gets "not found" and must retry.
- **I10 — Live test assumes no `pipefail`.** `yes … | head -c 200000` exits 0 only because the pipeline's status is `head`'s; if the session shell ever sets `pipefail`, the test fails with 141 for an unrelated reason.
