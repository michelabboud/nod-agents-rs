# Live check of the Rust artifact tool through agent turns — 2026-12-18

Task 11 of the [Rust artifact tool plan](../plans/2026-12-18-rust-artifact-tool.md): every kind made by a real agent turn on the local stack, then the Python fallback.

## Set-up

- Server 1.36.31 (release build) on port 4310 against the local Postgres; model `gpt-6-luna` (OpenAI).
- Workspace image `nod-local-workspace` rebuilt with the 1.36.31 tool at `/usr/local/bin/nod-artifacts`; container `nod-workspace-local` mounting `/tmp/nod-serve-data/workspaces`.
- A driver script sent each request through `POST /api/messages` and answered every workspace-command approval: approve any command, except one that runs Python or LibreOffice to make a file (refused, so a miss shows), unless the turn was the fallback check. Python used only as glue around `nod-artifacts` (writing specs, calling `make`) was approved and labelled.
- Turns 2–5 ran in a fresh conversation (`c3cfdd96…`). The earlier conversation (`0077c27f…`, 151 messages of earlier Python-made files and tests) was archived through `POST /api/conversation/reset`; nothing was deleted, and `UPDATE threads SET archived_at = NULL WHERE id = '0077c27f-c4a5-45b1-9fac-2453a5088d53'` brings it back.

## Results

| Turn | Asked for | Made by | Result |
|---|---|---|---|
| 1 | PDF report (2 pages, table, list), the same as DOCX, invoice PDF, Markdown summary | `nod-artifacts` (`pdf`, `docx`, `template`, `markdown`), Python as spec-writing glue | all four correct; invoice total EUR 1,900.00 |
| 2 | 5-slide PPTX with a table slide, XLSX with a formula total and a native column chart, CSV, chart PNG | `nod-artifacts` (`pptx`, `xlsx`, `csv`, `chart`) | all four correct; `SUM(B2:B7)`, `xl/charts/chart1.xml`, table on slide 5 |
| 3 | static HTML dashboard, Mermaid flowchart, QR code; resized picture with a caption, GIF | `nod-artifacts` (`html`, `diagram`, `qr`, `image`, `gif`); caption by Pillow (fallback: `image` has no text operation) | all correct after the fallback was allowed |
| 4 | calendar invite, contact card, e-mail draft, GeoJSON map, SQLite, EPUB, notebook, RSS feed, SRT captions, zip of the nine | `nod-artifacts` (10 kinds) | all ten correct; invite `TZID=Europe/Berlin` 10:00, zip of 9 files, 6 rows |
| 5 (fallback) | edit slide 1's title of an existing PPTX; caption a picture | Python (python-pptx, Pillow), as the skill says for editing Office files and for features the schema lacks | both correct; the other four slides untouched |

Every kind the tool registers was made by an agent at least once. The `inspect` command checked every file in the turns, and again by hand afterwards.

## Findings

1. **The agent did not open the artifacts guide for file requests (fixed).** The system prompt sent the model to the guide only for *page* requests, and the guide list shows bare names. For a PDF or Word file the model never learned the tool exists and wrote ReportLab. The prompt now says to read the artifacts guide before making any file (both prompt variants, with a test). This is a deliberate difference from upstream's wording.
2. **A long conversation full of Python file-making steered the model back to Python** even after reading the guide (two misses in the old conversation); in a fresh conversation it used the tool every time. The skill now also says plainly that python-pptx, openpyxl, python-docx and ReportLab are not used for kinds the tool makes.
3. **Per-command approval leaves the agent without the earlier command outputs.** Each approved command resumes in a new turn that receives only that one command's result; earlier outputs remain only as "Can Nod go ahead?"/"Yes" pairs. With several kinds, the agent re-read the same schemas many times (turn 3: about 50 approvals for 5 files; turn 4: about 25 approvals of schema reads before one command made all ten files, then more re-reads until the provider returned HTTP 500 twice). The same flow exists upstream, where every workspace command is approved too. Two ways out, both owner decisions: let `nod-artifacts` run without a per-command approval (a trust-boundary change), or carry the outputs of the earlier approved commands of the same request into the resumed turn. Recorded in BACKLOG.
4. **The Python fallback guessed a font path that does not exist** (`DejaVuSans.ttf`), the chained command went on, and the agent shared the picture without its caption. The skill now names the exact Noto Sans paths and asks for `set -e` and for never sharing a file whose last step failed; the re-run captioned correctly.
5. **A document's title was repeated as its first heading.** The reference now says the title is printed at the top.
6. Not product defects: an early run hit "its supervisor sent an invalid response" because the workspace container had been recreated with the wrong host folder mounted (`NOD_DATA_ROOT` not set for compose); a new live test (`live_workspace_returns_a_large_output_whole`) shows 200 KB of output comes back whole through the real supervisor. The message itself hides the cause and is in BACKLOG.
