# Full-parity audit — upstream Nod (TS) vs Rust port

Date: 2026-12-09. Upstream: `github.com/n8n-io/nod @ 23b3df84`.
Rust: `nod-agents-rs` at checkpoint/1.35.0 plus the uncommitted fix pass
described below. Four area audits were run against source (server HTTP API,
agent tools + runtime, providers/channels/integrations/speech, desktop/web/
packaging/evals), then a fix pass closed every server GAP that existing Rust
services could serve pinned to upstream source. A second, gap-closure
batch 1 (server + tools, at VERSION 1.35.1) then landed the remaining
server GAP routes and the implementable tool dispatches; its integration
pass is recorded below and the server/tools classifications are
re-verdicted. Providers and desktop sections are unchanged except the
counts table. This document synthesizes the four audits, records the
fixes, and gives the final classification of every audited upstream
surface.

## Final classifications

- **DONE** — Rust implements the surface equivalently (same method+path,
  dispatch chain, or provider behavior). A DONE route may still answer
  fail-closed when an external dependency is unconfigured, exactly like
  upstream's no-config branch.
- **SEAM-EXTERNAL** — upstream itself depends on an external binary, process,
  or owner-run step, and Rust retains that boundary: agent-browser binary,
  Kokoro TTS and Whisper STT sidecars, the Baileys linked-WhatsApp sidecar,
  and the live-model eval gate (owner-run, never CI).
- **SEAM-DESIGN** — a deliberate, documented owner/design decision diverges
  from upstream: GPUI instead of Electron, non-streaming provider (token
  streaming stays out by design), recorded tool divergences.
- **SEAM-UNPINNED** — work is blocked on an upstream behavior that is not yet
  pinned to source: the `web_search` provider decision (pin 2), the
  `browser_run` trust interleaving pin, and the compaction trigger predicate
  (inferred from the upstream test oracle).
- **GAP** — no production route, dispatch, or provider path. Every GAP is
  listed exactly in the final table. The GAP count is not zero, so the
  version stays at 1.35.1 (see "VERSION decision").

## Counts after the fix pass

Rows are counted per area audit; a few surfaces appear in two areas
(`web_search`, `browser_run`, `flights`, `codemode`) and are counted in
each area with a cross-reference, so row totals exceed distinct surfaces.

| Area | DONE | SEAM-EXTERNAL | SEAM-DESIGN | SEAM-UNPINNED | GAP | Rows |
|---|---|---|---|---|---|---|
| Server HTTP API | 165 | 1 | 0 | 0 | 0 | 166 |
| Agent tools + runtime | 17 | 1 | 4 | 5 | 3 | 30 |
| Providers / channels / speech | 40 | 4 | 1 | 2 | 19 | 66 |
| Desktop / web / packaging / evals | 7 | 5 | 3 | 0 | 22 | 37 |
| **Total rows** | **229** | **11** | **8** | **7** | **44** | **299** |

Batch 1 moved server GAP 13 → 0 and tools GAP 10 → 3 (unit basis
unchanged from the fix-pass counts): `share_file`, `create_audio`, and
the `files` dispatch plus the `nod` `prepared_*` actions resolved to
DONE, `computer` was reclassified SEAM-EXTERNAL, and
`get_search_content` / `source_check` / `codemode` were reclassified
SEAM-UNPINNED (see the batch-1 notes below). The remaining tools GAP
units are `flights` (provider), `read_source` (reader + proactivity
binding), and `proactive_issue` (proactivity binding).

Original audit counts before fixes: server DONE 131 / SEAM 1 / GAP 34;
tools DONE 12 / SEAM 7 / GAP 11; providers DONE 40 / SEAM 3 / GAP 23;
desktop DONE 7 / PARTIAL 4 / SEAM 8 / GAP 18. The four PARTIAL desktop
rows (remote-mode persistence, self-host env/volumes/hardening knobs) are
counted as GAP here because the brief's categories have no PARTIAL bucket;
their missing pieces are named in the table.

## Fixes applied in the fix pass (21 server GAPs + 1 tool GAP)

All handlers call existing services and are pinned to upstream source.
No behavior was invented. `unicode-segmentation 1.14.0` was added to
`nod-server` (same version as `nod-providers`, already in the lockfile).

Server routes added (all in `crates/nod-server/src/lib.rs` unless noted):

- `GET /api/desktop/status` — desktop-mode gate mirrors upstream's
  registration-only-when-desktop; 404 catch-all shape otherwise.
- `POST /api/onboarding/updates-email` (`account.rs`, n8n webhook wired in
  `main.rs` from `NOD_ONBOARDING_EMAIL_URL`) — consent-gated per upstream.
- `POST /api/sleep-notice` (`account.rs`) — marks seen; the Rust
  GET/`/seen` split stays for the existing web client.
- `GET /api/messages/search`, `GET /api/messages/around/{id}`,
  `POST /api/messages/{id}/reaction`, `POST /api/conversation/reset`,
  `POST /api/conversation/restart-context`,
  `POST /api/interactions/{id}/select` (`thread.rs` services).
- `POST /api/uploads`, `POST /api/uploads/renew` — upstream paths bound to
  the existing artifact handlers (the `/api/artifacts/*` aliases stay).
- `GET /api/webhooks/telegram` (`channels.rs`) — upstream's generic
  GET|POST channel route shape.
- `GET|PATCH /api/computer-use`, `POST /api/computer-use/permission`,
  `DELETE /api/computer-use/keep-out` (`account.rs`) — the no-desktop
  branch, matching upstream when no desktop host is wired.
- `GET|DELETE /api/local-files/keep-out` (`account.rs`) — unavailable
  branch; the local-files service itself remains a GAP below.
- `GET /api/vault/activity` (`vault_use.rs`).
- `GET /api/traces`, `GET /api/turns/{id}/trace` (`traces.rs` routes).

Tool dispatch added:

- `react_to_message` — `dispatch_react_to_message` in `thread.rs`, backed
  by the new reaction store. This also closes the server reaction GAP's
  tool half.

## Batch-1 gap closure (server + tools, at 1.35.1)

Server routes added (the 13 remaining GAPs):

- `POST /api/onboarding/suggestions` — new `onboarding_suggestions.rs`
  service (`prepare`/`load`/`build`/`complete`/`deliver`/`initialize`,
  fallback cards plus curator `choose`/`checkedCards`/`assembled` port),
  handler `onboarding_suggestions.rs:1020`, route `lib.rs:1456`, wired
  and initialized at boot in `main.rs:821-834`.
- `GET /api/prepared/{id}` — `prepared_issue` `lib.rs:480`, route
  `lib.rs:1497` (owner-scoped read with source-revision freshness).
- `GET /api/channels` — `channels::channels_handler`
  `channels.rs:1105`, route `lib.rs:1459` (upstream `channelConfiguration`
  derivation from env).
- Discovered-connections HTTP in `integrations::routes()`
  (`integrations.rs:6377-6387`): `PATCH /api/apps/mcp/{service}`,
  `POST /api/apps/mcp`, `GET /api/apps/discovery/{id}`,
  `POST /api/apps/discovery/{id}/instance`,
  `POST /api/apps/discovery/{id}/authorize`,
  `POST /api/apps/discovery/{id}/complete`. The bundled app catalog
  loader has no Rust port yet, so the bundled map is empty
  (`integrations.rs:6392-6402`): manual/custom proposals take the
  correct branches, `catalogApp` is false, and the instance flow
  answers upstream's "does not take an address" error
  (`integrations.rs:6897-6936`). The loader remains a providers-area
  GAP row below.
- `GET|POST /api/apps/connect/{capability}` — new
  `integration_browser.rs` hosted browser (in-memory attempts,
  EC-proof page), `routes()` `integration_browser.rs:586`, merged
  outside the protected router when wired (`lib.rs:1627-1632`) and
  passed into `ComposioProxy` in `main.rs:613-699` (hosted mode only).
- `GET /api/trust/export` — CSV export `ledger::export_handler`
  `ledger.rs:2014`, route `lib.rs:1549`.
- `GET /api/usage/work` — `ledger::work_usage_handler`
  `ledger.rs:2393`, route `lib.rs:1550`. Integral amounts serialize as
  integers (`ledger.rs:1551-1560`), matching upstream JS numbers.

Tool dispatches added (`crates/nod-server/src/thread.rs` unless noted):

- `share_file` — `dispatch_share_file` `thread.rs:11035` with
  publication versioning and turn-scoped staging onto `send_message`.
- `create_audio` — `dispatch_create_audio` `thread.rs:11278`; the
  speech slot is wired from `AppState.speech` through
  `RuntimeToolServices` (`thread.rs:4651`, `main.rs:1071`).
- `nod prepared_list` / `prepared_update` — `thread.rs:9566` /
  `thread.rs:9658`, arms at `thread.rs:8554-8555` (direct reads and the
  `control()` port; no approvals routing, upstream-pinned).
- `files` — `dispatch_files` `thread.rs:11802` routes through
  approvals as `LOCAL_FILES_<ACTION>` exactly like upstream. No
  local-files service exists yet, so the executor still answers 503
  (`integrations.rs:3994-3999`) and the def stays unbound at the
  composition root (`thread.rs:12387-12406`), which is upstream's
  hosted-mode shape; the service and trash remain GAPs in their own
  areas below.
- `flights` — `dispatch_flights` `thread.rs:11412` plus the in-memory
  offer store landed, but no Google Flights provider exists and the
  slot stays `None` (`thread.rs:4552-4556`, `main.rs:1075`), so
  the def stays unbound in production: still GAP (providers slice).
- `read_source` — `dispatch_read_source` `thread.rs:9854` landed over
  the `ObservationReaderPort`, but no production reader is registered
  and normal binding excludes the tool
  (`crates/nod-runtime/src/tools.rs:992`): still GAP.
- `proactive_issue` — `dispatch_proactive_issue` `thread.rs:10198`
  landed, but proactivity-mode binding has no production caller
  (`proactivity: true` appears only in a runtime test,
  `crates/nod-runtime/src/tools.rs:1239`): still GAP.
- `computer` — reclassified SEAM-EXTERNAL: upstream binds it only
  with a desktop accessibility helper (`thread.rs:12107-12112` keeps
  the fail-closed arm and the unbound def). The helper itself remains
  a desktop-area GAP below.
- `get_search_content` / `source_check` — reclassified
  SEAM-UNPINNED: their schemas live in the `pi-web-access` dist,
  which is absent on this host (no `node_modules` under
  `~/projects/nod`); the arms fail closed explicitly without
  inventing a schema (`thread.rs:12115-12122`).
- `codemode` — reclassified SEAM-UNPINNED: no JS/script engine
  dependency exists in any workspace `Cargo.toml`; the arm fails
  closed (`thread.rs:12123-12127`) pending an engine decision.

## Integration gates (this pass)

- `cargo fmt --all` — applied; changed files are format-clean.
- `cargo check --workspace` — clean. One touched-file warning
  (`unused_must_use` in `account.rs` `sleep_notice_post`) was fixed.
- `cargo clippy --workspace --all-targets -- -D warnings` — exit 0.
  The only remaining warnings are the pre-existing cargo manifest
  `missing [lints] inheritance` notices in every crate, untouched here.
- `cargo test --workspace` — 723 passed, 0 failed, 98 ignored.
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored` —
  68 passed, 0 failed, first run (no solo rerun was needed).
- `cargo build --release -p nod-server` — built (40 MB binary).

Batch-1 integration gates (pinned toolchain, bare `cargo`):

- `cargo fmt --all` — applied; changed files are format-clean.
- `cargo check --workspace` — clean after fixing 10 compile errors in
  the new code (channels `&&str` maps, ledger CSV moves/header
  lifetimes, thread escape/`contains_key` types) and one dead-code
  warning (`onboarding_suggestions.rs` test-only `reasons` field).
- `cargo clippy --workspace --all-targets -- -D warnings` — clean
  after 19 mechanical fixes in the touched files (collapsible
  `if`/`match`, redundant closures/guards, complex-type aliases) and
  6 `tool_call` arity fixes in the new `phase4_runtime` tests. The
  pre-existing manifest `missing [lints] inheritance` notices remain.
- `cargo test --workspace` — 739 passed, 0 failed, 107 ignored.
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored` —
  69 passed, 0 failed, first run (no solo rerun was needed).
- Same env, `cargo test -p nod-server --test gap_routes -- --ignored`
  — 8 passed, 0 failed (the ninth test,
  `connect_browser_http_flow`, is not ignored and passed in the
  workspace run). Two new-test defects were fixed en route: a
  text-bound UUID in a proposal-row query, `100.0` vs `100` number
  serialization in `/api/usage/work`, and fixed seed ids that
  collided on rerun (now UUID-suffixed).
- `cargo build --release -p nod-server` — built (41,598,416-byte
  binary).

## Area findings (summary)

### Server HTTP API (166 endpoints, DONE 165 / SEAM-EXTERNAL 1 / GAP 0)

131 endpoints were already route-exact before the fix pass, covering
account/session, messages intake and SSE events, artifacts, browser
handoff, channel settings and webhooks, integrations lifecycle, trust
ledger, feedback, models and OAuth, payments, vault, memory and learned
skills, schedules, tasks, speech settings, and static web serving with
its security headers. The fix pass closed 21 of the 34 GAPs (listed
above), and batch 1 closed the remaining 13 (listed in the batch-1
section above), leaving no server GAPs. Routing the computer-use and
local-files keep-out paths to upstream's own unavailable branches makes
those rows DONE as routes; the desktop host and the local-files service
behind them remain GAPs in their own areas below. The discovered
instance route is DONE on the same basis: it validates and answers
upstream's own errors for every proposal reachable today, while the
bundled catalog loader behind n8n instance proposals remains a
providers-area GAP. The one remaining seam is
`POST /api/browser-handoff/save-login`: the route exists but always
answers 404 because typed-login capture into the vault has no Rust
vault-save port.

### Agent tools + runtime (30 units, DONE 17 / SEAM-EXTERNAL 1 / SEAM-DESIGN 4 / SEAM-UNPINNED 5 / GAP 3)

The production chain (`TurnExecutor` → delegate → workspace → browser →
server registries, wired in `main.rs` with all services present) already
executed skills, send_message, ask_user, pay, apps, manage_apps, memory,
task, expanded `mcp__*`, `nod_tool_search`, and sandbox read/bash/write/
edit. The fix pass added `react_to_message`, and batch 1 added
`share_file`, `create_audio`, the `files` approvals dispatch, and the
`nod` `prepared_*` actions (see the batch-1 section above). SEAM-DESIGN
rows are delegate (shared parent thread/session, no child workspace or
partial harvest), browser (fail-closed file actions, text-only
screenshot, evaluate trust classification), sign_in (no saved-login
vault fill), and fetch_content (public-fetch grade, single-url).
`computer` is SEAM-EXTERNAL on the missing desktop accessibility
helper. `browser_run` is SEAM-UNPINNED on the trust-interleaving pin,
`web_search` on the pin-2 provider decision, `get_search_content` /
`source_check` on the absent `pi-web-access` dist schemas, and
`codemode` on the pending script-engine decision. The remaining GAPs
are `flights` (dispatch landed; Google Flights provider missing, def
unbound in production), `read_source` (dispatch landed; no production
reader registered), and `proactive_issue` (dispatch landed; no
production proactivity-mode binding), plus the prompt-tail sub-items.
Runtime behaviors: guard/admission, steering, delegate caps, model
fallback, and session checkpoint semantics are DONE; prompt assembly is
reduced (chat tail for every turn — the task/background/compact tails
are GAP sub-items); token streaming is SEAM-DESIGN (non-streaming
provider by design); the compaction budget formulas are DONE and its
trigger predicate is SEAM-UNPINNED (inferred, pinned by test).

### Providers, channels, integrations, speech (66 surfaces, DONE 40 / SEAM-EXTERNAL 4 / SEAM-DESIGN 1 / SEAM-UNPINNED 2 / GAP 19)

DONE includes the core LLM catalog and four wire APIs, OpenAI/OpenRouter
OAuth and Anthropic CLI auth, MCP streamable-HTTP and legacy-SSE
transports with discovered OAuth, the Composio provider family,
Telegram (webhook and long-polling) and WhatsApp Cloud, OpenAI/
ElevenLabs/OpenRouter speech, all three key stores, vault crypto,
container bridge and Docker workspace clients, n8n feedback/traces/
onboarding-email delivery, PostHog analytics, and SSRF-pinned link
preview. SEAM-EXTERNAL rows are the agent-browser binary, Kokoro TTS,
Whisper STT, and Baileys linked WhatsApp (see the discrepancy note in
the final table). No standalone SMTP/email provider exists upstream;
email surfaces are Composio Gmail/Outlook, the n8n onboarding webhook,
and the mail-check gate (a GAP).

### Desktop, web, packaging, evals (37 features, DONE 7 / SEAM-EXTERNAL 5 / SEAM-DESIGN 3 / GAP 22)

Bundled local-server launch and the web serving layer (static files,
SPA fallback, headers, auth parity, JSON 404, traversal containment)
are DONE. The GPUI-over-Electron decision (2026-12-09) makes the
window, IPC bridge, and hardening rows SEAM-DESIGN; the native app has
no webview surface. The live-model eval program (tiers, judge,
statistical gate, LongMemEval/WhisperBench, decision corpus) is
SEAM-EXTERNAL under the owner-run gate; the recorded-fixture harness
is DONE. Everything else desktop-side (embedded runtime provisioning,
setup wizard, notifications, tray, auto-update, packaging/signing,
settings UI, downloads, computer-use helper, feedback capture,
deeplinks), the web SPA client itself, and the self-host gaps (real
web assets in the image, Caddy HTTPS, browser/workspace sidecars,
operator scripts, registry publishing) remain GAPs.

## Final table — every audited surface

DONE groups below name the surfaces compactly; every non-DONE surface is
listed on its own row. GAP is intentionally non-empty.

### Server HTTP API — DONE (165)

All endpoints in the server audit except the SEAM row below, including
the 21 routes added by the fix pass and the 13 added by batch 1. The
analytics capture hook has no HTTP endpoint on either side (hook-only
parity, not counted). The discovered instance route is DONE as a route
(empty bundled catalog: upstream's own address error for every proposal
reachable today; the loader itself is a providers-area GAP below).

| Surface | Class |
|---|---|
| `POST /api/browser-handoff/save-login` (route exists, always 404; no vault-save port) | SEAM-EXTERNAL |

### Agent tools + runtime

DONE (17): skills, send_message, ask_user, pay, apps, manage_apps,
memory, task, `mcp__*` expanded, nod_tool_search, react_to_message
(fix pass), sandbox read, sandbox bash/write/edit, share_file
(batch 1), create_audio (batch 1), files dispatch (batch 1; service
absent, hosted-mode equivalence — see batch-1 notes), nod including
`prepared_list`/`prepared_update` (batch 1). Runtime DONE also
covers guard/admission, steering, delegate caps, model fallback, and
session/checkpoint semantics (semantics, not Pi file format).

| Surface | Class |
|---|---|
| delegate (shared thread/session; no child workspace or harvest) | SEAM-DESIGN |
| browser (fail-closed file actions; text screenshot; evaluate trust) | SEAM-DESIGN |
| sign_in (no saved-login vault fill) | SEAM-DESIGN |
| fetch_content (single-url public fetch, no readable extraction) | SEAM-DESIGN |
| prompt assembly layers 1-2 (task/background/compact tails missing) | SEAM-DESIGN |
| token streaming (non-streaming provider by design) | SEAM-DESIGN |
| computer (desktop accessibility helper absent; def unbound, fail-closed) | SEAM-EXTERNAL |
| browser_run (trust interleaving unpinned; fail-closed) | SEAM-UNPINNED |
| web_search (pin-2 provider decision pending; fail-closed) | SEAM-UNPINNED |
| compaction trigger predicate (inferred from upstream test oracle) | SEAM-UNPINNED |
| get_search_content (pi-web-access dist schemas absent; pin 2) | SEAM-UNPINNED |
| source_check (pi-web-access dist schemas absent; pin 2) | SEAM-UNPINNED |
| codemode (no JS engine in workspace; engine decision pending) | SEAM-UNPINNED |
| flights (dispatch + offer store landed; Google Flights provider missing, def unbound) | GAP |
| read_source (dispatch landed; no production reader, no proactivity binding) | GAP |
| proactive_issue (dispatch landed; no production proactivity binding) | GAP |
| prompt task/background/compact tails + compact shaping | GAP |

### Providers, channels, integrations, speech

DONE (40): core LLM catalog/connect/inference; endpoint core catalog;
OpenAI ChatGPT and OpenRouter OAuth; Anthropic subscription auth via
Claude CLI; openai-completions/responses, anthropic-messages, and
google-generative-ai wire APIs; MCP streamable-HTTP and legacy-SSE
transports; discovered MCP OAuth; discovered-connections server;
Composio proxy, provider, activity readers, files/downloads, identity,
and Gmail helpers; Telegram webhook, long-polling, and send; channel
setup verifier; combined messaging transport; WhatsApp Cloud API;
OpenAI, ElevenLabs, and OpenRouter speech (TTS+STT); speech router and
settings routes; environment, macOS Keychain, and filesystem key
stores; vault crypto and sealed store; container-browser bridge
client; Docker workspace execution; n8n feedback, traces, and
onboarding-email delivery; PostHog analytics; link preview; raster
image validation; model/speech error text.

| Surface | Class |
|---|---|
| agent-browser binary + daemon (upstream spawns native binary) | SEAM-EXTERNAL |
| Kokoro local TTS (upstream forked ONNX worker; Rust sidecar contract, no shipped binary) | SEAM-EXTERNAL |
| Whisper local STT (same worker/sidecar) | SEAM-EXTERNAL |
| WhatsApp Linked-device / Baileys (see note below) | SEAM-EXTERNAL |
| nodFetch attribution headers (deliberate omission) | SEAM-DESIGN |
| web search, pi-web-access (pin 2; same surface as tools row) | SEAM-UNPINNED |
| browser_run snippet bridge (trust pin; same surface as tools row) | SEAM-UNPINNED |
| LLM long-tail providers x16 (models.dev definitions, empty baseUrl) | GAP |
| Amazon Bedrock catalog/inference (503) | GAP |
| Google Vertex catalog/inference (503) | GAP |
| Endpoint enrichment: Ollama/LM Studio probes, Bifrost price feed | GAP |
| Pi-only wire APIs (mistral-conversations native, codex-responses, pi-messages, openrouter-images) | GAP |
| Claude CLI inference relay | GAP |
| Claude picker models | GAP |
| Discovered SEARCH_TOOLS catalog half (`discovered: []`) | GAP |
| Bundled app catalog loader + bundled MCP apps | GAP |
| Local speech prepare/status route wiring (prepare never reaches sidecar) | GAP |
| Native-audio normalization + model audio input | GAP |
| Browser/workspace container images + compose services | GAP |
| Google Flights provider (same surface as flights tool row) | GAP |
| Decisions provider client (OpenAI/OpenRouter/Typesafe; wired None) | GAP |
| OTLP usage telemetry | GAP |
| Mail-check access-secret classifier | GAP |
| Desktop shell providers (computer control, trash, keep-awake) | GAP |
| Local-files service (routes answer unavailable; service absent) | GAP |
| Codemode execution (same surface as codemode tool row) | GAP |

Note on Baileys: the providers audit scored this GAP because upstream
imports Baileys in-process (`makeWASocket` in the server process) while
Rust ships a fail-closed placeholder. This document follows the brief's
classification scheme, which names the Baileys linked sidecar under
SEAM-EXTERNAL; the underlying Rust state (no working linked transport)
is unchanged either way and still needs a real implementation.

### Desktop, web, packaging, evals

DONE (7): bundled server launch (D2); static files + SPA fallback (W1);
cache/security headers (W2); server-side auth parity (W3); `/api/*`
JSON 404 + traversal containment (W4); app+Postgres self-host stack
(P1); recorded-fixture eval harness (E1).

| Surface | Class |
|---|---|
| GPUI chat window replaces Electron BrowserWindow (D1, partial impl) | SEAM-DESIGN |
| preload/IPC bridge eliminated by GPUI-native design (D10) | SEAM-DESIGN |
| window hardening lifecycle concepts N/A without webview (D16) | SEAM-DESIGN |
| live-model eval runner, owner-run gate (E2) | SEAM-EXTERNAL |
| eval judge model (E3) | SEAM-EXTERNAL |
| statistical baseline gate (E4) | SEAM-EXTERNAL |
| LongMemEval + WhisperBench runners (E5) | SEAM-EXTERNAL |
| decision-level trust corpus (E6) | SEAM-EXTERNAL |
| embedded Postgres/VM runtime provisioning (D3) | GAP |
| remote mode without settings persistence UI (D4, was PARTIAL) | GAP |
| setup wizard / first-run prepare (D5) | GAP |
| notifications (D6) | GAP |
| tray, login-item, keep-awake (D7) | GAP |
| auto-update (D8) | GAP |
| packaging/signing/installers (D9) | GAP |
| desktop settings/preferences UI (D11) | GAP |
| downloads & artifact file actions (D12) | GAP |
| computer-use helper + overlay (D13) | GAP |
| feedback screenshot capture in desktop (D14) | GAP |
| second-instance / `nod://` deeplink / focus IPC (D15) | GAP |
| the web SPA client itself (W5; serving layer is DONE) | GAP |
| real web assets built into the image (P2) | GAP |
| self-host env parity knobs (P3, was PARTIAL) | GAP |
| self-host volumes parity (P4, was PARTIAL) | GAP |
| Caddy HTTPS profile (P5) | GAP |
| browser/workspace sidecars + docker-proxy runtime (P6) | GAP |
| compose hardening parity (P7, was PARTIAL) | GAP |
| operator scripts setup/backup/restore/check (P8) | GAP |
| registry + multi-arch release publishing (P9) | GAP |
| evals CLI / HTML report surface (E7) | GAP |

## VERSION decision

GAP count after batch 1 is **44 rows** (0 server + 3 tool + 19
provider + 22 desktop/packaging/evals, with a few surfaces counted in
two areas), so it is not zero. **No version bump**: `VERSION` stays at
**1.35.1** and the README Status paragraph is unchanged. Batch 1 did
not close every row it touched. The exact batch-1 remainders are:

- `flights` — dispatch and offer store landed
  (`thread.rs:11412`), but the Google Flights provider does not exist
  and the def stays unbound in production (`thread.rs:4552-4556`,
  `main.rs:1075`); provider slice.
- `read_source` — dispatch landed (`thread.rs:9854`); no production
  `ObservationReaderPort` implementation is registered and normal
  binding excludes the tool (`crates/nod-runtime/src/tools.rs:992`).
- `proactive_issue` — dispatch landed (`thread.rs:10198`); no
  production caller binds proactivity mode
  (`crates/nod-runtime/src/tools.rs:1239` is test-only).
- Cross-area remainders noted, not reclassified here: the
  local-files service and trash behind the `files` dispatch
  (providers/desktop rows), and the bundled app catalog loader behind
  n8n instance proposals (providers row).

`computer`, `get_search_content`, `source_check`, and `codemode` left
GAP only by reclassification to SEAM-EXTERNAL / SEAM-UNPINNED with the
evidence in the batch-1 section above. The exact remaining GAPs overall
are the GAP rows in the final table above. Nothing was committed in
this pass.


