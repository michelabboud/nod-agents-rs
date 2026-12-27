# Changelog

Newest first. Each version has a `checkpoint/<version>` tag. Versions before 1.36.3 are described by their commits (`git log`).

## 1.37.3 — 2026-12-28

- Main schedules use the latest eligible submitted Telegram or WhatsApp Cloud conversation. Bot schedules stay on web. History and latest runs distinguish confirmed delivery from waiting, blocked, unconfirmed, unrouted and silent results.
- Telegram resumes refused text parts after explicit rate limits. A reset blocks queued replies. Missing attachments produce a notice and an incomplete delivery result.
- Direct chat requests retrieve relevant, current notes from the same chat. Compaction keeps a bounded record of requests and reported tool outcomes. Model and tool completions renew a 30-minute inactivity window up to four hours per turn.
- Saving an edited spreadsheet creates a version and preserves the original. A stale save returns HTTP 409. Hosted clients can query desktop capabilities without activating a browser bridge.

## 1.37.2 — 2026-12-27

- Recurring schedules that failed on a disconnected model stay paused after the retry delay until the account reconnects.
- Desktop startup preserves a database whose PG_VERSION file is missing. If setup was already complete, a missing data directory also requires recovery. Restore the original cluster and matching state file before retrying.
- Database startup now checks the actual messages and private objects tables selected by PostgreSQL. Same-named tables in other schemas can no longer block approval upgrades or suppress archive timestamps.

## 1.37.1 — 2026-12-21

- Connected-app sign-in works again for managed apps (Gmail, Google
  Calendar, and the other Composio toolkits): the hosted sign-in page
  accepts the browser key shape real browsers send, and the broker
  loopback addresses use the `ipv4`/`localhost`/`ipv6` host labels it
  expects instead of the raw address.

## 1.37.0 — 2026-12-21

**Alpha prerelease for early testing.** Use an isolated test account and
back up your database before upgrading. Startup adds a nullable column
to the threads table. Read the [downgrade notes](https://github.com/michelabboud/nod-agents-rs/blob/v1.37.0/docs/adr/0005-main-chat-clear-and-approval-scope.md)
before reverting.

- Workspace approvals show the complete command. Browser confirmations
  identify the destination and submitted fields. Site reads honor saved rules.
- Telegram webhook status requires sign-in. Tool output masks known secrets
  before it reaches the model.
- Public fetch works with Claude CLI. Model readiness checks reject remote
  HTTP endpoints that would receive a key.
- Clearing the main conversation preserves bot and task history. Timed
  checks retain the task revision and avoid repeating completed deliveries.

The archives contain unsigned binaries. Packaged desktop behavior on
Linux, macOS and Windows, live models, real WhatsApp pairing and the pinned
browser worker still need hands-on verification. Browser history actions
require a verifiable destination. Task resumes queued before the upgrade do
not automatically gain the new task links.

## 1.36.44 — 2026-12-20

### Follow-up to the 1.36.43 reviews

- A final task answer closes the current task in the message transaction.
  Timed checks and approvals retain task identity and revision.
- Public fetch and browser navigation ask for confirmation when the owner's
  rules require it. A confirmed read is tied to the URL and the saved rules.
- Approval failures mask cached credentials before saving or shortening the
  error. Claude Code and schedule errors give more specific guidance without
  copying private command output or database messages.
- Model selection rejects remote HTTP connections that would send a key.
  Reviews can use a configured chat backup when the primary is unusable.
- Main chat `/clear` preserves bot and task history. Startup adds a nullable
  column to the threads table. See [ADR 0005](docs/adr/0005-main-chat-clear-and-approval-scope.md)
  before downgrading.
- Scheduled writes require verified authority. Background events can use
  current owner rules and standing instructions. Uncovered background writes
  stop quietly. Delegated tasks retain their identity after confirmation.
- The stop endpoint accepts JSON media types ending in `+json`. Vault
  deletion applies the same 16 KiB request limit as other individual entries.

## 1.36.43 — 2026-12-20

### Release candidate repairs

- Workspace approvals show the full command and use the displayed timeout.
  Telegram and WhatsApp refuse actions that cannot fit one confirmation.
  Request those actions from the desktop. Older incomplete confirmations
  must be requested again.
- Browser approvals show the saved page, controls, action and submission
  details. Open and reload require an allowed read. Use an explicit URL
  instead of Back or Forward when the destination cannot be checked.
- Telegram status requires login. Public provider ingress is unchanged.
  Webhook setup checks resolved addresses. Public fetches and previews
  connect directly to the checked address.
- Loopback model traffic bypasses proxies. Saved remote keyed HTTP models
  require HTTPS before they can be selected. Public fetch reviews use
  the selected Claude CLI connection.
- Model-facing tool and approval results mask known credentials. Non-read
  permission decisions require a quote from the cited owner text. Structured
  decisions may make a second model call for the quote. Uncovered background
  writes fail without a confirmation prompt.
- Task approvals use native database identifiers and revision types. Hosted
  servers refuse local file access. Late sign-in responses cannot block a
  subsequent sign-in.
- Desktop launch remembers the selected folder, including default setup.
  Authenticated desktop requests use a direct connection with no redirects.
  Downloaded attachments have a private staging directory.
- The server bounds Vault, feedback and link-event bodies during extraction.
  Bot deletion and message forwarding reject extra fields. A nonempty
  stop request requires a JSON content type.
- Conversation reset waits for concurrent memory edits and signals workers
  after commit. Main chat accepts `/clear` without sending it to the model.
  State refresh no longer loads every bot message ID.
- Schedule edits distinguish an omitted watch list from `watch: null`.
  Schedule text rejects embedded null characters. Database and model errors
  give more specific reasons.
- Multi-step turns keep owner corrections, Gemini tool metadata and matching
  deferred tool definitions.
- Artifact schemas work with JavaScript regular expressions. Subtitle cues
  must survive millisecond rounding. Windows artifact processes require
  memory and CPU limits.

See [operating constraints](docs/adr/0004-release-boundaries.md). The
[release checklist](docs/release-checklist.md) still applies to 1.37.0.

## 1.36.42 — 2026-12-20

### Fixed
Release gate review fixes, lane A (Ari, Astra), each with a regression test that failed first:
- Approval cards and questions for workspace actions show the exact command, folder and timeout, or the file operation and path; the timeout conversion no longer overflows.
- A model address without a scheme defaults to `https://` (loopback keeps `http://`); a key is never sent over plain HTTP to a non-loopback host, at connect, discovery or inference.
- The workspace `read` tool clamps its line range, so huge `offset`/`limit` values cannot panic the turn.
- `fetch_content` asks the owner-rule read check before any DNS lookup or network request, like the other read tools, and fails closed without it.
- A Composio event that cannot be stored answers 503 so the provider retries; stored events and duplicates still answer 202.
- A stale `forget` reset answers 409 and touches nothing; learned data is cleared in the same transaction as the reset, and caches are invalidated after commit.

## 1.36.41 — 2026-12-20

### Changed
- README: the hero banner (`docs/assets/hero.webp`), a one-line tagline and three badges (CI, license, Rust toolchain) open the page; the version now lives only in `VERSION`.
- Documentation sweep of all living documents by an Ari lane, checked against the code: crate graph (adds `nod-artifacts`), route, schema and environment inventories, self-host, desktop, evals, QA and release guides, security invariants. Broken local links: 1 → 0 across 354. Dated records were left as history apart from link fixes.
- Four built-in agent skill edits from the sweep were held back for a behaviour check (see BACKLOG).

## 1.36.40 — 2026-12-20

### Fixed
Release gate review fixes, lane B (Ari, Sol), each with a regression test that failed first:
- The artifact tool refuses an output that is the same file as one of its inputs, hard links included, so an image edit can no longer overwrite its source.
- The desktop app saves its settings through a private temporary file that is synced and then renamed over the old one, so a crash or failed write keeps the previous settings.
- The release workflow publishes only for a pushed version tag; a manual run on a tag builds but never publishes.
- The self-host image carries a pinned Docker CLI (`docker:29.10.2-cli` by digest), which the workspace and browser bridges need for `docker exec`; Docker CI checks it runs.

## 1.36.39 — 2026-12-20

### Added
- `docs/assets/hero.webp`: a README hero banner generated with genie (OpenAI `gpt-image-2`), with its prompt and provenance in `docs/assets/README.md`.

## 1.36.38 — 2026-12-20

### Added
- Release gate review of candidate `bc04c6a` by Astra and Sol through hexe, with the coordinator's validation: [docs/reviews/2026-12-20-release-gate-review-bc04c6a.md](docs/reviews/2026-12-20-release-gate-review-bc04c6a.md). Verdict: blocking. No `v*` tag until the fixes land.

## 1.36.37 — 2026-12-19

### Fixed
- Windows build: the filesystem Vault key store's hardened key-file code (Unix owner, mode bits, `O_NOFOLLOW`, ancestor fsync) is now compiled only on Unix. The server selects that store only on Linux (Keychain on macOS, environment elsewhere, as upstream does), so nothing changes at run time; on other platforms its `get_key` refuses instead of reading an unchecked key file.

## 1.36.36 — 2026-12-19

### Changed
- README: the Run section says port 4310 is claimed with [troll](https://github.com/michelabboud/troll), the port manager, and links its repository.

## 1.36.35 — 2026-12-19

### Changed
- README: an alpha warning under the introduction (not fully tested; the desktop app untested by hand on macOS and Windows), and the Status section's version brought up to date (it still said 1.36.9).

## 1.36.34 — 2026-12-19

Fixes found by the first all-platform build and the first CI run that reached the Postgres tests.

### Fixed
- Windows build: `nod-providers` called the Unix-only shebang helpers from a function compiled on every platform; that function is now Unix-only too, like both of its callers.
- Release workflow: a single `--bin nod-server` filter applied to every package, so `nod-desktop` and `nod-artifacts` were never built. Each binary is now named.
- Postgres tests that failed only when run together, or only on some servers:
  - the bot sanitization test renamed the shared `tasks` table, so concurrent tests recreated it and the rename back failed; it now uses a throwaway database of its own (a second schema is not enough, because schema set-up reads `information_schema` without naming a schema);
  - the archive-pruning test compared a list sorted by the server's collation with a byte-sorted list; it now sorts in Rust;
  - the added-skills round trip read `messages` without building the schema; it now builds it.

## 1.36.33 — 2026-12-19

CI repair and a build for every platform.

### Added
- `.github/workflows/release.yml` compiles `nod-server`, `nod-desktop` and `nod-artifacts` for Linux (x86_64, aarch64), macOS (Apple Silicon, Intel) and Windows (x86_64). Run by hand it only builds and keeps the archives as workflow artifacts; a pushed `v<VERSION>` tag also publishes a GitHub release with the archives and `SHA256SUMS`. The release job refuses a tag that does not match `VERSION` and a commit whose CI run did not pass. The binaries are unsigned; signed desktop bundles stay an owner step (`crates/nod-desktop/packaging/README.md`).

### Fixed
- CI Docker: the image's dependency-planning stage now copies the `nod-artifacts` manifest, so `cargo chef prepare` no longer fails on the new workspace member.
- CI: the test job installs the Noto fonts (Latin, CJK, colour emoji) the artifact tool uses in the workspace image, so the PDF test that reads Chinese and Japanese text back passes on GitHub's runner.

## 1.36.32 — 2026-12-18

Fixes from the mechanical and deep reviews of 1.36.31 (no blocking findings; [review](docs/reviews/2026-12-18-artifacts-task-11-review.md)).

### Fixed
- The artifacts reference no longer says a file-size limit ends the tool without JSON (it is an exit-2 `limit` error) and quotes the real allocation-failure message.
- The artifacts skill says where its fonts come from (the container's Noto, embedded in PDFs), which formats `inspect` sizes, and names GeoJSON map data and subtitle files plainly. It also asks agents to read every schema they need in one command, which shortens the per-command approval loop the live check found.
- Comments and records corrected: the prompt's deliberate difference from upstream is listed in `docs/parity-audit.md`; the live workspace test (it runs only when `NOD_TEST_WORKSPACE_CONTAINER` and `NOD_TEST_WORKSPACE_ROOT` are set) no longer blames large output for the mount error; the BACKLOG entry on the approval loop matches the live check.

## 1.36.31 — 2026-12-18

Rust artifact tool, task 11: the workspace image ships `nod-artifacts`, the artifacts skill puts it first, and every kind was made through a live agent turn ([report](docs/reports/2026-12-18-artifact-tool-live-check.md)).

### Added
- The workspace image builds `nod-artifacts` in its own build stage and installs it at `/usr/local/bin/nod-artifacts`.
- The artifacts skill makes files with `nod-artifacts` first and keeps Python, LibreOffice and the CLIs as the fallback; a new reference (`references/nod-artifacts.md`) covers the commands, the shared document blocks, which kind fits which request, results and errors, and when to fall back. A test checks that every link in a built-in skill resolves to a served file.
- Live workspace test: a command with 200 KB of output comes back whole through the real supervisor.

### Changed
- **The system prompt sends every file request to the artifacts guide**, not only page requests. Without it the agent never learned the tool exists and wrote ReportLab for a PDF. This differs from upstream's wording on purpose.
- The skill names the exact Noto Sans font paths for Python, asks for `set -e` in multi-step commands, and says not to share a file whose last step failed; the reference says a document's title is printed at the top and that amounts take at most 12 decimal places.
- `docker-compose.yml` image tags follow the version again (they had stayed at 1.36.25).

### Fixed
- A closing code fence followed by a non-breaking space no longer ends the fence for the Markdown marker escaper (CommonMark allows only spaces and tabs there), so the next line is not printed with a backslash inside the code.

## 1.36.30 — 2026-12-18

Second re-check of the marker fix (Opus 5.5, focused re-review of 1.36.29).

### Fixed
- **A line starting with `<` switched marker escaping off** until the next blank line, so "<3 love" followed by "1. first" lost the "1." again (a regression of 1.36.29). HTML blocks are no longer guessed: every line outside a code fence is escaped, and an HTML block the Markdown parser finds is printed from the original text's lines. An HTML comment holding a blank line now prints without stray backslashes too.
- "```x``` is code" is inline code, not the start of a fence.
- A quantity or unit price with more than 12 decimal places is refused against its own field.

## 1.36.29 — 2026-12-18

Fixes from the focused re-review of 1.36.27–1.36.28 (Opus 5.5), which confirmed every earlier fix but one.

### Fixed
- **Code inside a fence or an HTML block gained visible backslashes** (`\# a comment`), a regression of the 1.36.27 marker fix. Lines inside a fence or a raw HTML block are now left as written; only lines outside them are escaped.
- Line-start markers after a lone carriage return, and a `---` underline followed by a tab, are kept too.
- A list nested exactly eight levels deep (the documented maximum) was refused as "deeper than 8 levels".
- An invoice quantity with too many digits is reported against `quantity`, not `unit_price`.

## 1.36.28 — 2026-12-18

Fixes from the batch 1 deep review and the batch 2 deep and mechanical reviews of the Rust artifact tool, each validated against source (the deep reviews reproduced theirs on a release build).

### Fixed
- **Deeply nested Markdown styling crashed the tool** with a stack overflow and no JSON error (about 50,000 nested `*` in a title, paragraph or e-mail body). Styles are now followed 100 levels deep; deeper text is kept, unstyled, and gathered without recursion.
- **A CSV formula could be split out of a cell** by a spreadsheet whose list separator is `;`: `a;=1+1` in a comma file was written unquoted. Without `allow_formulas`, every text field is now quoted.
- **Invoice line amounts were rounded in floating point**, so a unit price of 1.005 printed 1.00 instead of 1.01. Line amounts are now computed from the decimals the spec wrote, rounded once, half away from zero.
- **A PowerPoint deck of WebP photos outgrew its image budget tenfold**: the budget counted the WebP files, but each is stored as PNG. The budget now counts what is stored. A picture whose bytes are another format than its name says (a JPEG saved as `.png`) is converted to PNG instead of being stored mislabelled.
- **WebVTT captions lost text after a `<` or `&`** ("I <3 you"), and a lone carriage return could end a cue early. Cue text is now escaped and line breaks normalised.
- **An empty first `<title>` let a later SVG or HTML title name an HTML artifact.** The first title now ends at its end tag.
- Comments that overstated the error contract (memory and CPU limits end without JSON), the exactness of CSV numbers, and the encoding of e-mail attachments now say what the code does.

## 1.36.27 — 2026-12-18

Fixes from the batch 1 mechanical review of the Rust artifact tool (tasks 1–6), each validated against source.

### Fixed
- **A ragged table could exhaust memory with no JSON error.** Renderers pad every row to the widest, so 2,000 real cells (one wide row over many short ones) became about a million, and the 200,000-cell limit counted only the real cells. The limit now counts the padded grid, and tables that come from a `markdown` block are checked too (they skipped validation before).
- **Invoice unit prices finer than the currency were rounded** (0.2345 EUR printed as 0.23 while the line amount used 0.2345). Unit prices now print with up to four extra decimals, so the line reads correctly.
- **Text that Markdown reads as a block lost its marker** in headings, paragraphs, table cells and slides: "- 5 items left" printed as "5 items left", "1. first" as "first". Line starts that would open a list, heading, quote, table, rule or link definition are now kept as written; inline styling still works.
- **Code and HTML inside a quote or a list item vanished** when Markdown was turned into blocks. Their lines are now kept, code as code.
- **An output past the 1 GB size cap killed the tool mid-write** and left its temporary file behind. The tool now gets an ordinary write error, removes the temporary file and reports the JSON limit error.

## 1.36.26 — 2026-12-18

Rust artifact tool, tasks 2–9: the artifact kinds themselves. Six lanes worked in parallel worktrees and were merged into main with true merge commits; `nod-artifacts kinds` now lists 23 kinds.

### Added
- **Pictures and pages:** `chart` (bar, line, pie and more as SVG or PNG, charts-rs and resvg with bundled fonts), `diagram` (Mermaid text to SVG or PNG through merman), `html` (a self-contained page or dashboard: inline CSS and SVG charts, no scripts, no network, every link checked so no `javascript:` survives).
- **Documents:** `pdf` (document blocks or Markdown, typeset by Typst with its bundled fonts, CJK and emoji included), `template` (invoice, certificate, letter, business card), `markdown`, `docx` (docx-rs, document properties rewritten), `pptx` (rpptx: title, bullet, two-column, table, image, editable chart and section slides, speaker notes, light, dark and ocean themes, fixed dates so output is reproducible).
- **Data:** `xlsx` (formats, formulas, tables, charts; read back with calamine in the tests), `csv`, `sqlite` (bundled SQLite).
- **Media:** `image` (resize, crop, convert, compose), `qr`, `gif` (animated, from frames).
- **Everything else:** `archive` (.zip, .tar.gz from workspace files), `calendar` (.ics), `contact` (.vcf 3.0 and 4.0), `email` (.eml draft), `geo` (GeoJSON, GPX, KML), `epub`, `notebook` (.ipynb, nbformat 4.5), `feed` (RSS 2.0, Atom), `subtitles` (.srt, .vtt).
- `rpptx` 0.16.0 is a new direct dependency, chosen over ppt-rs by a spike: rpptx decks converted cleanly in LibreOffice and read back whole with python-pptx, while ppt-rs dropped characters and lost a subtitle and a table. Vetting row in `docs/reports/2026-12-18-nod-artifacts-dependency-pins.md`.

### Fixed
- Minor findings of the focused re-review of `inspect`: preview file names are cut at 160 bytes on a character boundary; `main` runs the whole command under the panic guard, treats a non-UTF-8 argument as a spec error and ignores a closed output pipe; the module comment names every stream the PDF renderer decodes without its own limit.
- A Markdown link reference definition standing alone no longer loses its text in the shared document model.

### Known limitations
- `pptx`: links are not clickable and the base design is plain; decks have been opened in LibreOffice and python-pptx, not yet in PowerPoint itself.
- `docx`: JPEG images are stored as PNG, and table header rows do not repeat across pages.
- `calendar`: no VTIMEZONE block is written; times are UTC or floating.
- `epub`: not yet run through epubcheck.
- `inspect` does not parse legacy `.xls` or `.ods` (it asks the agent to convert them).
- The workspace image, the skill text and the live check of every kind through an agent turn are task 11, still to come; until then agents use the Python path.

## 1.36.25 — 2026-12-18

Rust artifact tool: the deep review of `inspect` (three blockers) fixed, task 12 (HTML page titles) done, and a text-loss defect in the shared document model fixed.

### Fixed
- **`inspect` could be crashed or flooded by a hostile file** (review record `docs/reviews/2026-12-18-inspect-deep-review-5f7cdfd.md`). A PDF page with a giant MediaBox asked for a 17 GB preview: previews now have a 40-megapixel budget, the scale is lowered to fit, and the scale used is reported. Sampled CSV and spreadsheet cells, PDF title and author, and sheet names were returned whole (a 150 MB unclosed CSV quote went to stdout): every string is now cut at 200 characters and sampled rows at 30 columns. A few-KB spreadsheet with one far-away cell made the parser build a 100-million-cell grid: xlsx and xlsb sheets are now read as a stream of cells, after the archive's entry count and declared sizes are checked (zip refuses data beyond a declared size); legacy `.xls` and `.ods`, which can only be read by building the grid, are not parsed and the agent is told to convert them.
- Also from that review: lopdf now uses the 64 MB decompression limit; one unreadable page no longer blanks all PDF text (`text_error` says what failed); text files and Office parts cut mid-character still read; all preview pages are checked before any is rendered, and preview names carry a tag of the file's path so two `report.pdf` files do not overwrite each other's previews; a panic inside any library now ends as the usual JSON error (`make` too); no folder is created through a symlinked `.nod`; the memory and CPU environment variables are clamped (16 GB, 1 hour); Word paragraphs, tables and images and PowerPoint slide numbering are counted correctly; `not_in_text` names comments, tracked deletions, headers, footers and speaker notes that the text leaves out; images too large to edit are still measured.
- **Text that Markdown reads as an HTML or code block vanished** from PDF, Word, HTML, EPUB and every other document kind (a paragraph starting with `<div>`, `<script>`, four spaces or a code fence). It is now kept as text (found by two lanes).

### Added
- **HTML artifacts are titled by their `<title>`**, as upstream: the first 8 KiB, the HTML title only (an SVG or MathML `<title>` does not count), entities decoded, whitespace collapsed, falling back to the file name. Uses `lol_html` 3.0.3 with a 256 KiB memory cap and `htmlize` 1.1.0 for entities (vetting: `docs/reports/2026-12-18-page-title-dependencies.md`).

## 1.36.24 — 2026-12-18

Rust artifact tool, task 10: checking a file before sharing it.

### Added
- **`nod-artifacts inspect FILE [--preview PAGES]`**: reports what a file in the working folder holds, as JSON. PDF: page count, title, author and the text of the first 20 pages; `--preview 1,3-4` renders those pages as PNG under `.nod/preview/` so the agent can look at its own layout. Spreadsheets (xlsx, xls, ods): every sheet's size, formula count and first rows. CSV/TSV: rows, columns and first rows. Word: paragraphs, tables, images and text. PowerPoint: slide count and each slide's text. Images: format and size. Text formats (Markdown, HTML, SVG, JSON, calendar, contact, subtitles, maps, feeds, notebooks): the first 20,000 characters.
- Files may come from the web, so `inspect` never extracts anything to disk: Office parts are read through a 32 MB cap whatever size the archive claims, entries are capped at 10,000, images are decoded with side and allocation limits, PDF text extraction has a decompression cap, at most 10 pages are previewed per call, and the process limits of 1.36.22 still apply. A corrupt file is reported as a failure (exit 1), never a crash.
- `quick-xml` 0.42.0 is now a direct dependency (it was already in the tree); see the dependency pins report.

## 1.36.23 — 2026-12-18

Rust artifact tool, foundation for the document kinds.

### Added
- **Shared document model** (`nod-artifacts` `doc.rs`): one JSON shape — title, subtitle, author, date and blocks (heading, paragraph, list with nesting, table, image, quote, code, divider, page break, Markdown) — that the PDF, Word, Markdown and HTML kinds will all accept. Text fields take inline Markdown, turned into styled runs the same way for every format; links other than `https`, `http` and `mailto` become plain text; a `markdown` block is converted into ordinary blocks. Block count, table size, Markdown length and list depth are capped.
- **Font locator** (`fonts.rs`): fonts come from `/usr/share/fonts` in the container, or `NOD_ARTIFACTS_FONT_DIRS`, with caps on file count and size.

## 1.36.22 — 2026-12-18

First task of the Rust artifact tool plan (`docs/plans/2026-12-18-rust-artifact-tool.md`, ADR 0003): the `nod-artifacts` crate and its safety frame. Nothing in the agent uses it yet.

### Added
- **`nod-artifacts` binary** (`crates/nod-artifacts`): `kinds`, `schema KIND` and `make SPEC.json`. A spec is one JSON object with `kind`, `output` and the kind's own fields; unknown fields are refused with their JSON path (`cues[0].txt`), so a model's typo gets a precise error. Results are JSON on stdout; errors are one JSON object on stderr, exit 2 when the spec can be fixed and 1 otherwise.
- **Path confinement:** every path in a spec is relative to the working folder; `..`, absolute paths, NUL bytes, symlinks that resolve outside, a folder or symlink as the output, a wrong extension, and an output that would overwrite the spec are refused. Files are written atomically.
- **Resource limits** the tool sets on its own process (memory, CPU time, output size, spec size), overridable through `NOD_ARTIFACTS_MAX_MEMORY_MB` and `NOD_ARTIFACTS_MAX_CPU_SECONDS`.
- **First kind, `subtitles`** (.srt and .vtt), the reference for the kinds that follow.
- **Supply-chain gate:** `crates/nod-artifacts/deny.toml` (`cargo deny` passes: advisories, bans, licences, sources), and the pin record `docs/reports/2026-12-18-nod-artifacts-dependency-pins.md`. Two corrections to the research: merman's default `layout-elk` feature pulls in EPL-2.0 code and is switched off, and `epub-builder` is dropped because it bundles a `zip` with nine advisories.

## 1.36.21 — 2026-12-18

Research only: no code changes. A discovery of Rust libraries that could replace the Python scripts the agent uses to make artifacts, done before building a Rust artifact tool (Rust first, Python as the fallback).

### Added
- **Report: `docs/reports/2026-12-18-rust-artifact-crates-discovery.md`.** For each artifact kind it names a first-choice and a backup Rust crate, with evidence of maintenance, user feedback, security advisories and licences, all read on 2026-12-18. It also covers the gaps where Python or LibreOffice must stay, new artifact kinds that Rust makes possible (diagrams, self-contained HTML dashboards, Typst templates, QR codes, EPUB, map files, animation, image generation), a security section, and 15 verification spikes to run before relying on the weakest picks (PPTX, DOCX editing, Office-to-PDF, charts, OCR).
- **The seven research notes behind it**, under `docs/research_notes/2026-12-18-rust-artifact-crates-discovery/`.

## 1.36.20 — 2026-12-18

Agent artifacts (the docs, slides, data, images and files an agent makes in its workspace and shares) now work end to end. Each kind was checked live: the agent wrote the file in the workspace container, shared it, the API served it, and the Artifacts page opened it.

### Fixed
- **Workspace commands were refused before they could ask for approval.** The integrations preflight refused every `NOD_*` action with "Nod management actions are not available yet.", including `NOD_workspace_command`, so an agent could never write a file. Upstream lets `NOD_browser`, `NOD_vault_allow`, `NOD_bug_report_send` and `NOD_workspace_command` through preflight unchecked (`composition.ts`); the port now does the same (`PREFLIGHT_PASS_THROUGH`). Other `NOD_*` actions are still refused (see BACKLOG).
- **An approved command failed with "the supervisor sent an invalid response".** The task's folder under `/workspace` was never created, so `docker exec --workdir` could not enter it. Opening a workspace session now creates the folder, owner-only (0700), as upstream's runtime does.
- **Approved `bash` commands could not see the artifact tools.** The session shell swaps in a fixed system `PATH` for its wrapper lines and never gave the command the container's own `PATH` back, so `import pptx` failed and `pip install` hit the managed-environment guard. The command now runs with the container's `PATH` (upstream `sandbox.ts`), and it travels to the shell as an argument rather than being spliced into the script.
- **Opening an artifact in the Artifacts page showed nothing.** The page asks for an artifact's versions, and deletes it, by the version-group id that the list hands out; the port looked both up by file id and answered 404. Both routes now take the group id (upstream `readArtifactVersions`, `deleteArtifact`), and a file id still works for the port's internal callers.
- **Artifact titles kept their extension**, so the viewer showed names like "report.pptx (version 1).pptx". Published files are now titled without the extension, capped at 200 characters, as upstream's `artifactTitle` does. Titles of artifacts published before this version are unchanged.
- **`BROWSER_CONTAINER` is read** when `NOD_BROWSER_CONTAINER` is unset, as `WORKSPACE_CONTAINER` already was (upstream names).

### Changed
- **The self-host compose builds the full workspace image** (`docker/Dockerfile.workspace`, with the artifact tools, `yt-dlp`, `rtk` and `save-video`) instead of a trimmed copy. The trimmed `deployment/self-host/Dockerfile.workspace` and its `workspace-network.sh` are removed.
- **Local development runs a workspace.** `docker-compose.yaml` gains the `workspace` container (`nod-workspace-local`) and its network guard, mirroring upstream's compose, and `.env.example` explains that artifacts need it.

### Tests
- Regression tests, each shown failing on the old code: the preflight pass-through list, the thread folder's creation and mode, the replay running with the container's `PATH`, versions and delete by group id (Postgres-backed), and the title rule. A live workspace test (`crates/nod-providers/tests/workspace_live.rs`) runs a command and writes a file in a real container when `NOD_TEST_WORKSPACE_CONTAINER` and `NOD_TEST_WORKSPACE_ROOT` are set.

## 1.36.19 — 2026-12-18

### Fixed
- **The desktop window no longer cuts off its bottom.** The body row and its columns kept their content's height (a flex item's default minimum), so when the sidebar or the setup panel was taller than the window it pushed the layout past the bottom edge: the sidebar's last items and the whole message composer were cut off, with nothing to scroll. The body now shrinks to the window; the sidebar and setup panel scroll on their own, the message list scrolls, and the title bar, banner, feedback panel and composer keep their size.

## 1.36.18 — 2026-12-18

### Fixed
- **The desktop window can be moved, resized and closed where the system draws no frame.** Under WSLg (and GNOME on Wayland) the compositor gives windows no title bar or border of its own; GPUI then expects the app to draw them, and the app never did, so its window had no way to be dragged, resized, minimized, maximized or closed. When GPUI reports client-side decorations the app now draws its own: dragging the title bar moves the window, double-clicking it maximizes or restores, right-clicking opens the system window menu, a 6-pixel border (scaled with the UI) resizes from every side and corner with the matching cursor, and minimize, maximize/restore and close buttons sit at the right of the title bar. Snapped or maximized sides get no border. Where the system does draw a frame, nothing changes. The window also now has a title, an application id, and a minimum size (640×420 at scale 1).
- **Closing the desktop window quits the app and stops its local server.** Before, closing the only window (from any frame, or Alt+F4) left the process and its server running with no window; the tray lives inside that window, so nothing could bring it back. A test covers the frame's edge-and-corner rule, including tiled sides and invalid input.

## 1.36.17 — 2026-12-18

### Changed
- **The desktop window and its text now fit the screen.** The window opened at a fixed 1100×720 with 15-pixel text, which on a 4K screen reported at scale 1 (as WSLg and many X11 setups do) took a quarter of the screen with tiny text. The app now derives a UI scale from the display (its logical size against a 1080p reference, in quarter steps, never below 1, so an OS that already scales is not scaled twice), multiplies it by the stored zoom preference (which was saved but never applied), and sets GPUI's base text size from it every frame, so moving the window to another monitor rescales it. The remaining hard-coded pixel sizes (input, title bar, sidebar, buttons, image previews, cursor) now follow the same scale. The first window takes 70 % × 80 % of the screen, at least the scaled base size, at most 95 %. On a 3840×2160 screen: scale 2, window 2688×1728. Two tests cover the scale rule (4K, 1080p, 1440p, small, ultrawide, 8K, invalid sizes, zoom) and the window-size rule.

## 1.36.16 — 2026-12-18

### Fixed
- **The desktop app's local mode now starts its server.** Choosing "local" launched the bundled server, which exited at once with "Unlock or configure Nod's key store before connecting apps": in desktop mode the server expects the shell to provide the credential-vault key (`NOD_VAULT_KEY`), as upstream's Electron shell does, and the Rust shell never did. The shell now creates a random 32-byte key once in the profile folder (`vault-key`, owner-only, validated with the server's own key check), reuses it on every launch, and passes it to the server. A corrupt key file is reported, never replaced, since replacing it would make saved credentials unreadable. Decision record: [docs/adr/0002-desktop-vault-key-file.md](docs/adr/0002-desktop-vault-key-file.md). Three tests cover creation, reuse, permissions, the corrupt-file error, and that the key never shows in debug output; the relaunched app's server answered `/api/health` with `{"ok":true}`.

## 1.36.15 — 2026-12-18

### Fixed
- **The desktop app no longer crashes on start on Linux.** Its first live launch panicked with "GTK has not been initialized" before the window opened: the system-tray library's default Linux backend (GTK + AppIndicator) builds its menu through GTK, and the GPUI app never starts GTK. The tray now uses the library's KSNI backend (StatusNotifierItem over D-Bus, on its own thread), so the menu is built without GTK at all and a desktop with no tray host just runs without one. This also drops the whole GTK3 binding stack from the build (924 → 899 crates; no GTK or AppIndicator system libraries needed for the tray). A regression test builds the tray in a process where GTK was never started and fails on the old backend; the rebuilt app launched under WSLg and stayed up.

## 1.36.14 — 2026-12-18

### Fixed
- **Chat replies now appear without reloading the page.** `GET /api/events` wrote named events (`event: refresh`) with an empty body, while upstream writes unnamed `data: {"type":"refresh"}` frames. Browsers drop events that have no `data:` line, and the web client listens through `EventSource.onmessage`, which only sees unnamed events, so no live update ever reached the page: a reply was saved but showed only after a reload. Every event is now an unnamed JSON `data:` frame with its `type` (and a delta's `botId`), matching upstream. A regression test reads the real SSE body; a Playwright check on the live server saw the reply appear 4.8 s after sending, with no reload.

## 1.36.13 — 2026-12-17

### Fixed
- **App catalog no longer 503s.** The integration proxy client sent no `User-Agent`, so the connection service's bot protection (Cloudflare 1010) rejected enrollment and the catalog call before they reached the app; the failure surfaced as `GET /api/apps/catalog → 503`. The client now sends a versioned `nod/<version>` product agent, verified against the live service. `GET /api/apps/catalog` returns 200 with the full toolkit list; two regression tests (agent format, header on the wire) cover the fix.
- **Main page no longer crashes.** `GET /api/state` omitted `turns` and `configuration` and dropped empty `attachments`, while the client reads all three unguarded, so every page showed an error boundary. State now returns the real turn slice (50 most recent plus turns behind visible messages, with handoff pointers), the effective configuration, and always-present attachment lists; serialization and query tests cover the shape.
- **Apps page no longer claims connections are unavailable.** `integrationsReady` was stuck at its static default instead of the live provider state; it now follows the integration provider like upstream, so the setup notice clears once the broker is reachable.

## 1.36.12 — 2026-12-17

Fixes from the full code review of 1.36.11 ([docs/code-review-1.36.11.md](docs/code-review-1.36.11.md): 2 blockers, 18 major, 18 minor, 9 nits). This release takes the two blockers, the verification-gate majors, and the Gemini thinking-token accounting; the remaining findings stay in [BACKLOG.md](BACKLOG.md) and the review for later lanes.

### Fixed
- **Blocker: channel codes no longer leak.** Telegram and WhatsApp intake now screens verification codes before storage and before the approval classifier, through the same accept service as the web route. A matched code stores only masked text and starts no turn; a refused code gets a fixed reply carrying no code. Ordinary messages are unchanged.
- **Blocker: late follow-ups are no longer dropped.** A message sent while a turn runs that cannot ride a next step now settles as its own queued turn (terminal text, waiting, failed, and single-shot endings) instead of being recorded as answered. Cancellation and lease loss still win and resurrect nothing. Burst coalescing at claim time (review M1) remains open in [BACKLOG.md](BACKLOG.md).
- **Verification gate parity:** ordinary text that merely mentions a code ("HTTP code 404", pasted order numbers) falls through to a normal message when no payment is waiting or recently waited; the recent-payment window is keyed on the turn and thread like upstream, so a late wrong-chat code is refused instead of stored; the audio route screens with the same rules and submits ordinary dictation verbatim.
- **Gemini accounting:** `thoughtsTokenCount` now counts as output tokens in both Google parsers, so preparation settlement no longer understates Gemini spend.

## 1.36.11 — 2026-12-17

The remaining code-finishable backlog ports from the 1.36.10 close-out, executed as workflow slices and merged onto `main`. Open follow-ups that remain are in [BACKLOG.md](BACKLOG.md).

### Added
- **Verification-code acceptance.** Sending a bare or labelled card security code to `POST /api/messages` now completes the waiting payment instead of answering 409: the code is fingerprinted (HMAC, never stored), reserved under the thread lock, entered once, and answered with a masked receipt (`Security code sent securely.`) whose text never echoes the code. Replays by message id return the stored receipt, wrong-owner/thread/bot codes get the same 409 as an unknown id, wrapped prose codes are held back, and at most three distinct attempts are allowed per request before it expires (a stricter-than-upstream cap, recorded in [BACKLOG.md](BACKLOG.md) notes and the design in [docs/plans/2026-12-15-verification-accept-security-test-design.md](docs/plans/2026-12-15-verification-accept-security-test-design.md)). Code-like audio transcripts are masked on the audio route but not entered (see [BACKLOG.md](BACKLOG.md)).
- **Preparation reserve enforcement.** Automatic preparation (observer/restricted turns and main decision checks) now estimates each request, reserves against the monthly preparation allowance before dispatch, records declines durably when a request does not fit, and settles against actual spend. Check-ins pause on a recorded decline (`reached`) while other preparation pauses only when the allowance is exhausted (`exhausted`).

### Fixed
- **Memory dedup:** a bot note identical to another chat's note at the same path is silently dropped as a duplicate (the original is kept); differing content still errors.
- **Bot workspace reads:** moved-aside bot folders are quarantined under a 700 ancestor, and `share_file` from a bot session cannot read another bot's `.home` (lexical or symlink path). Folder-root sync, owner files, team notes, and staged attachments remain shared by documented design.
- **Coverage:** the Wave-2 test debts are pinned — integrations recovery/backoff, spoofed trust-args stripping, restricted `max_tokens` wiring, docker-proxy bot gate, approvals/schedules bot scoping, `/api/bots` HTTP layer, and skill-import refusals — plus prep-reserve, verification-accept, and bot-isolation regression suites.

### Changed
- `thinkingLevelMap` and the GPUI bot themes picker shipped as reviewed specs, not code: the map source is models.dev `reasoning_options` behind the wire-API gate ([docs/plans/2026-12-17-resid2-thinkingmap-source.md](docs/plans/2026-12-17-resid2-thinkingmap-source.md)), and the picker is a staged no-go because the server never serializes theme `suggestions` and the desktop has no bot surface ([docs/plans/2026-12-17-gpui-bot-themes-picker-no-go.md](docs/plans/2026-12-17-gpui-bot-themes-picker-no-go.md)).

## 1.36.10 — 2026-12-15

Plans 01–06 from [PLAN.md](PLAN.md), executed as slices with independent reviews after each wave. Follow-ups that remain open are in [BACKLOG.md](BACKLOG.md).

### Added
- **Bots.** Named bots with their own chats, memory, schedules, and workspace folders (`/api/bots`), including pass cards between chats and screened starter themes. Bot work runs as its own workspace user, and bot replies never leak into the owner's channels or main chat.
- **Skills management.** Learned skills can be previewed, saved, restored, and forgotten from settings, with private links hidden in previews.
- **The effort setting works.** The level picked per model is clamped to what the model supports and sent on every provider request format, including the Claude CLI summarizer and the background curator.

### Fixed
- **The server stops cleanly.** On SIGTERM/ctrl-c it stops streams and running work at once, waits at most 10 seconds for requests to finish, and a second signal forces exit; a signal during startup is no longer lost.
- **Keyless local model servers** (Ollama, LM Studio, llama.cpp) connect and can be selected without a key, and a saved key can be cleared without deleting the connection.
- **Token refreshes are kept immediately.** A rotated sign-in token is saved before anything else happens, so a crash no longer loses it (a crash inside that single save can still need a new sign-in).
- **Housekeeping runs itself:** expired uploads are swept on a schedule, old session copies are pruned (newest five, 30 days), stray `.nod-*.tmp` files are cleaned, and a cancelled schedule run's browser session is cleared even if the caller or the process dies in between (durable outbox + retry sweep).
- **Safer tool use:** reading commands run after an action with an unknown result (a deterministic shell guard decides what "reading" means); database and service errors no longer reach the model in their original wording; speech and browser failures with unknown outcome say so; a dismissed question is recorded for the next turn; a waiting turn is logged once; nothing is appended to a cleared chat; a confirmed cross-origin redirect carrying a body is refused and says the first request already ran; interrupted-action notices name the actual app and action; refusals from chat apps say the desktop can approve.
- **Strict request fields:** the three broken web routes (message attachments, onboarding profile, phone offer) work again, and mutating routes refuse unknown fields instead of ignoring them. Message text is capped at 100,000 characters, uploads refuse extra form fields, and a stale cleared-chat stamp now also stops the approval fast path.

### Changed
- Docker CI runs on pull requests and smoke-tests the app and browser images with synthetic bundles.
- The development stage is declared `mvp` in [PLAN.md](PLAN.md), with graduation criteria in [docs/release-checklist.md](docs/release-checklist.md).

## 1.36.9 — 2026-12-14

### Fixed
- **Setup finishes.** "Start chatting" at the end of onboarding did nothing: the server ignored the request and answered as if it had worked. It now completes setup and opens the chat, and the chat's first load writes the greeting before it answers. Without a usable model it sends you back to the model step (409 with `step: "brain"`).
- `PATCH /api/account` refuses fields it does not know, and `false` for the fields that can only be switched on, instead of accepting and ignoring them. `usageData` and `traces` are still accepted and forced off, as since 1.36.8.

### Changed
- When setup finishes for the first time, the owner gets a monthly spending limit of 200 USD, as in the original, unless a spending limit was already saved. It can be changed or removed in the settings.
- `POST /api/account/welcome` only writes the greeting: it takes an empty body, answers `{ok: true}` instead of the session, answers 409 before setup is finished, and waits for the greeting before it replies. It no longer completes setup itself.

### Reviewed
- Reviewed by Opus 5.5 as the fallback reviewer because Astra had no allowance: no blocking findings ([review](docs/reviews/2026-12-14-1.36.9-review.md)). The follow-ups are in [BACKLOG.md](BACKLOG.md).

## 1.36.8 — 2026-12-13

Fixes for the findings of the 1.36.6 review, done in three rounds. The evidence is in [docs/reviews](docs/reviews/).

### Fixed
- **Conversations survive crashes.** Session entries are saved in the same transaction as the answer, so a crash can no longer lose a turn or bring a compacted one back. A session log that grew too large is archived and repaired, not replaced.
- **Actions are not repeated.** When an action was sent but its result is unknown, the assistant says so and does not send it again. After Stop, a failure or a restart it also knows which actions completed.
- **Approvals show the whole request.** The confirmation of a request to a connected service names the account and shows the full body. Approvals of such requests that were waiting before this version expire and must be asked again.
- **Attachments arrive.** Messages sent through the API keep their attachments, files sent with a final answer stay available, and a message keeps its text when its attachment is deleted.
- **Background jobs stop when they lose their claim**, so a second worker cannot repeat their work.
- **Models:** a refreshed sign-in is kept, an incomplete model list no longer replaces a good one, and a configured backup model counts as ready. Models of custom servers can be selected, and adding a server again without a key keeps the saved one.
- **Settings** changed at the same moment in two places no longer overwrite each other.
- **Desktop:** sent messages are not duplicated or lost during a refresh, older history can always be reached, cards show their content, and an existing database is never given new credentials.
- **Vault:** the correct key is accepted when saved sign-ins are the only stored secrets and the key check is missing.

### Changed
- Nothing is sent to the upstream vendor: analytics, trace sharing, feedback and onboarding email are off, whatever the saved settings say.
- Evaluation scenarios must contain at least one check that can fail.
- The self-host installer takes the image version from `VERSION`. Docker CI starts the real Compose stack and checks that a message survives recreating the containers.

## 1.36.7 — 2026-12-12
- Add the QA plan and the full code review of 1.36.6.

## 1.36.6 — 2026-12-12
- Stop sharing data with the upstream vendor. Fix model setup answering 409.

## 1.36.5 — 2026-12-12
- Read subscription model lists, so an OpenAI subscription shows its models.

## 1.36.4 — 2026-12-12
- Fix the session response so the web app opens.

## 1.36.3 — 2026-12-11
- Rewrite the README around the current state.
