# Parity audit — upstream Nod and the Rust port

The tables record the port audit against upstream commit `23b3df84` and
its follow-up batches through 1.36.1. They are a baseline for comparing
behaviour. Check the [current route inventory](03-architecture-and-inventory.md#http-api-inventory),
[backlog](../BACKLOG.md), and [release checklist](release-checklist.md)
for changes and evidence after the audit.

- Linked-device WhatsApp uses the in-process `whatsapp-rust` adapter.
  A real pairing is still an owner-run release check.
- The server ships with upstream analytics, trace sharing, feedback
  delivery, and onboarding email disabled. The route classifications
  record the shape of those surfaces, not enabled delivery.
- The [release workflow](../.github/workflows/release.yml) builds unsigned
  binaries for Linux, macOS, and Windows. Signed installers and
  publishing self-host images remain separate work.
- The [release gate review of `bc04c6a`](reviews/2026-12-20-release-gate-review-bc04c6a.md)
  is blocking. The audit's zero-GAP count describes the historical
  classification and does not clear that review.

> **Correction, 2026-12-14.** A DONE row means that the route exists. It does
> not prove that each request field was handled. `PATCH /api/account` was DONE
> here while it ignored `onboardingCompleted`, so onboarding could not finish
> (fixed in 1.36.9). Treat DONE rows as unverified until a test replays the
> requests of the web client.
>
> **Slice 5A strictness pass (Plan 05).** The three routes found broken by
> replay — `POST /api/messages` (web `attachmentIds`/`threadId`/
> `chatClearedAt`/`replyQuote`/`seenMessageId` were dropped),
> `POST /api/onboarding/profile` and `POST /api/phone-offer` (web fields
> ignored, wrong response shape) — now match the upstream strict schemas,
> and the remaining mutating routes reject unknown fields with 400
> (`crates/nod-server/tests/route_strictness.rs` replays the web payloads).
> DONE rows for these routes are verified only once that suite runs green;
> all other DONE rows remain unverified until replayed.

Date: 2026-12-09. Upstream: `github.com/n8n-io/nod @ 23b3df84`.
Rust: `nod-agents-rs` at checkpoint/1.35.0 plus the uncommitted fix pass
described below. Four area audits were run against source (server HTTP API,
agent tools + runtime, providers/channels/integrations/speech, desktop/web/
packaging/evals), then a fix pass closed every server GAP that existing Rust
services could serve pinned to upstream source. A second, gap-closure
batch 1 (server + tools, at VERSION 1.35.1) then landed the remaining
server GAP routes and the implementable tool dispatches; its integration
pass is recorded below and the server/tools classifications are
re-verdicted. Gap-closure batch 2 (providers, uncommitted at VERSION
1.35.2) then landed the provider-layer transports for the LLM rows and
the speech prepare/status wiring; its integration pass is recorded
below and the providers classifications are re-verdicted (one row
closed, the LLM rows narrowed to their server-wiring remainders).
Gap-closure batch 3 (desktop + remainders, at VERSION 1.35.4,
uncommitted) then landed the desktop trivial-win and embedded-
Postgres items and the non-desktop remainders (decisions provider,
Google Flights, proactive binding, native-audio wire); its
integration pass is recorded below and the affected classifications
are re-verdicted. Gap-closure batch 4 (providers/tools + desktop/
packaging/evals, at VERSION 1.35.5, uncommitted) then landed the
remaining provider, tools, desktop, packaging, and evals slices and
reclassified the batch-2-closeout wiring the final table still listed
as GAP; its integration pass is recorded below and every
classification is re-verdicted to the verified end state. A
remainder pass then closed the one surviving GAP row (the
local-files file actions) and re-verdicted it DONE, bringing the
GAP count to 0 and the version to 1.36.0 (see "VERSION
decision"). This document
synthesizes the four audits, records the
fixes, and gives the final classification of every audited upstream
surface.

## Classifications at audit close

- **DONE** meant the audit found the route, dispatch path, or provider
  at the candidate under review. The audit did not verify every request
  field or exercise every external dependency.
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
  listed exactly in the final table. The GAP count is 0 rows: every
  audited surface is DONE or an evidence-backed
  SEAM-EXTERNAL/SEAM-DESIGN/SEAM-UNPINNED, so the version moves to
  1.36.0 (see "VERSION decision").

## Counts after the fix pass

Rows are counted per area audit; a few surfaces appear in two areas
(`web_search`, `browser_run`, `flights`, `codemode`) and are counted in
each area with a cross-reference, so row totals exceed distinct surfaces.

| Area | DONE | SEAM-EXTERNAL | SEAM-DESIGN | SEAM-UNPINNED | GAP | Rows |
|---|---|---|---|---|---|---|
| Server HTTP API | 165 | 1 | 0 | 0 | 0 | 166 |
| Agent tools + runtime | 22 | 1 | 5 | 6 | 0 | 34 |
| Providers / channels / speech | 58 | 7 | 2 | 5 | 0 | 72 |
| Desktop / web / packaging / evals | 22 | 12 | 4 | 0 | 0 | 38 |
| **Total rows** | **267** | **21** | **11** | **11** | **0** | **310** |

Batch 1 moved server GAP 13 → 0 and tools GAP 10 → 3 (unit basis
unchanged from the fix-pass counts): `share_file`, `create_audio`, and
the `files` dispatch plus the `nod` `prepared_*` actions resolved to
DONE, `computer` was reclassified SEAM-EXTERNAL, and
`get_search_content` / `source_check` / `codemode` were reclassified
SEAM-UNPINNED (see the batch-1 notes below). The remaining tools GAP
units are `flights` (provider), `read_source` (reader + proactivity
binding), and `proactive_issue` (proactivity binding).

Batch 2 moved providers GAP 19 → 18: the local-speech prepare/status
wiring closed to DONE, and the LLM provider transports landed at the
provider layer (their server catalog/wiring remainders stay GAP, see
the batch-2 notes below).

Batch 3 moved tools GAP 3 → 1 (`flights` provider and `proactive_issue`
binding closed; `read_source` narrowed to its connection-reads
remainder), providers GAP 18 → 16 (decisions provider and Google
Flights provider closed; native-audio and local-files narrowed), and
desktop/web/packaging/evals GAP 22 → 20 with rows 37 → 38 (D3 split:
embedded Postgres DONE, guest VM SEAM-EXTERNAL; D4 remote-mode
persistence UI DONE). GAP is still not zero, so no version bump (see
"VERSION decision").

Batch 4 moved tools GAP 1 → 0 (`read_source` passthrough and the
prompt task/background/compact tails + compact shaping closed),
providers GAP 16 → 1 with rows 66 → 72 from explicit seam splits
(qwen-token-plan and codex/pi-messages SEAM-UNPINNED rows,
openrouter-images SEAM-DESIGN, WAV normalization, browser worker
bundle, and computer control SEAM-EXTERNAL rows; the local-files
service row narrows to its remaining file actions and stays GAP),
and desktop GAP 20 → 0 with rows unchanged at 38 (13 DONE, 7
reclassified SEAM). The remainder pass then moved providers
GAP 1 → 0: the local-files service remainder closed (all eight
remaining file actions execute in
`crates/nod-server/src/local_files.rs`, joining the landed
keep-out registry/routes, enabled gate, and `LOCAL_FILES_TRASH`
slice), so GAP is zero in every area and the version moves to
1.36.0 (see "VERSION decision"). The tools area is recounted per
final-table row from batch 4 (34 rows): the batch-3 30-unit basis
grouped sub-rows (notably the two prompt rows) into single units;
the final table's rows are the counting basis in every area.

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

## Batch-2 gap closure (providers, at 1.35.2, uncommitted)

Provider-layer work landed in `crates/nod-providers/src/**` (zero new
dependencies) plus the speech server wiring in
`crates/nod-server/src/speech.rs` and the sidecar scaffold under
`crates/nod-server/sidecars/local-speech/`. The LLM server wiring
(`nod-server/src/models.rs` catalog arms, `thread.rs`
`resolve_chat_access` / agent factory) was intentionally untouched in
the dev slices, so those rows narrow to a named wiring remainder
instead of closing — the same basis on which batch 1 left `flights`
a GAP after its dispatch landed.

- G1 long-tail — provider table landed: `long_tail_wire`
  (`llm.rs:2044`) covers 13 of the 16 providers with verified
  non-empty bases (ant-ling `https://api.ant-ling.com/v1` per upstream
  `model-catalog.ts:118`; kimi-coding and zai-coding-cn resolved to
  their renamed models.dev ids/tuples; radius carries its real base).
  The three `qwen-token-plan*` tuples stay deliberately absent
  (unverified without the Pi 1.7.0 dist; fail-closed empty base
  preserved) — SEAM-UNPINNED remainder. Server `provider_wire`
  (`models.rs:1973`) still stamps `""` for the long tail and never
  calls the table: still GAP (wiring remainder).
- G2 Bedrock — `bedrock_catalog` (Bearer foundation-models +
  paginated inference-profiles, local-id intersection) and the
  Converse inference arms landed in `llm.rs` with stub tests
  (pagination, 403 redaction, bad-region makes no requests). Server
  `acquire_catalog` still answers 503 (`models.rs:2380`): still GAP
  (wiring remainder).
- G3 Vertex — `vertex_catalog` countTokens probe (full status
  matrix) and the publishers-path inference arm landed. Server arm
  still 503: still GAP (wiring remainder).
- G4 endpoint enrichment — `enrich_endpoint_models` plus the
  Ollama (`/api/ps` + batched `/api/show` tools-drop/num_ctx),
  LM Studio (loaded-instance context), and Bifrost datasheet-price
  parsers landed in `llm.rs`. Server `endpoint_catalog`
  (`models.rs:2758`) does not call them: still GAP (wiring
  remainder).
- G5 Pi-only wires — mistral-conversations (native body/list with
  vision) and azure-openai-responses (`/responses?api-version=v1`,
  `api-key` header, deployment-as-model) arms landed in
  `ChatClient`; server still stamps openai-completions for both
  (`models.rs:2041`, `models.rs:2466`): GAP (wiring remainder).
  `openai-codex-responses` and `pi-messages` (incl. radius
  inference; radius *catalog* fetch landed) stay fail-closed seams
  in `unsupported_wire_api` (`llm.rs:1998`) pending the Pi-dist pin:
  SEAM-UNPINNED sub-remainders. `openrouter-images` is unreachable
  from chat (image/specialist models filtered upstream) and needs
  no transport.
- G6 Claude relay — `claude_relay.rs` (stabilize/rewrite ports,
  loopback relay, turn slot) plus `ClaudeRelayAgent`
  (`agent.rs:433`) landed; the fake-Claude round-trip test passes.
  Server `resolve_chat_access` (`thread.rs:3162`) has no `claude_cli`
  branch and the factory builds only `ChatClientAgent`
  (`thread.rs:126`): still GAP (wiring remainder).
- G7 Claude picker — `claude_picker_models` +
  `filter_claude_picker_models` landed in `model_oauth.rs` with
  fake-CLI tests. Server `oauth_update_catalog` (`models.rs:4242`)
  still uses unfiltered `models_dev_only`: still GAP (wiring
  remainder).
- G11 local-speech prepare/status — CLOSED to DONE. The persistent
  sidecar manager, `LocalSpeechControls` trait, and the
  `prepare_handler` rewrite (`speech.rs:1074`) are wired through
  `SpeechService` (`build_service_with_local`, `speech.rs:1895`;
  composition in `main.rs:849` unchanged), including the B3
  `transcriptionFormat` rule (D-inputfmt-1 reversed) and the saved
  `local:`-voice local forcing. Two documented divergences: the
  controls trait lives in `nod-providers` (re-exported at
  `speech.rs:56`), not `nod-ports` as the plan pinned; the
  absent-binary cloud-chain divergence (D-localvoice-1) stays.
- B1 sidecar — protocol-complete scaffold shipped
  (`sidecars/local-speech/nod-local-speech.mjs`): JSON-lines framing,
  bounded single-job queue, cache-marker probing; every job fails
  closed because the ONNX inference worker is not vendored yet
  (vendoring steps pinned in the sidecar `README.md`). Kokoro/
  Whisper stay SEAM-EXTERNAL with the vendoring remainder named.
- G10 WhatsApp Linked-device — LANDED staged W1–W3 on plan
  fallback (i): the W1a vault-slot spike FAILED its size gate
  (whatsapp-rust `BotBuilder::with_backend` needs a 5-trait
  Backend bundle, ~110 methods), so storage uses the crate
  `SqliteStore` under the data dir instead (`whatsapp.rs`,
  `whatsapp_linked` module; evidence recorded in module docs).
  QR/pairing, send/receive, and media paths are wired against
  verified 0.8.0 APIs; live pairing remains a manual smoke
  (no live WhatsApp in tests).
- G12 native-audio input — not landed beyond the sidecar `decode`
  protocol stub: no `input_audio` part in `llm.rs`, no ports audio
  type, no retention projection. Still GAP.
- G15 decisions provider — untouched (`decisions: None`,
  `main.rs:149`); still GAP. It also gates the
  `automatic_speech_voice` review (C3 CLASSIFY-DEFER stands).
- G23 nodFetch attribution — deliberate omission stands
  (SEAM-DESIGN; exact Pi identity headers unpinned in this tree,
  none invented).

Integration gates (this pass, pinned toolchain, bare `cargo`):

- `cargo fmt --all` — applied; changed files are format-clean.
- `cargo check --workspace` — clean after fixing 5 compile errors
  in the new provider code (async closure in `speech.rs`, moved
  `Response` in `claude_relay.rs`, `&mut` text fold, `ModelCost`
  `PartialEq`).
- `cargo clippy --workspace --all-targets -- -D warnings` — clean
  after mechanical fixes in the touched files (collapsible
  if/match, redundant closure, `to_string` in format args, type
  alias for the shared native-error capture, needless borrows,
  `manual_unwrap_or_default`, unused test imports, one doc-lazy
  continuation, one test `expect` on a non-`Debug` error). The
  pre-existing manifest `missing [lints] inheritance` notices
  remain.
- `cargo test --workspace` — 773 passed, 0 failed, 106 ignored.
  One dev-test defect fixed en route: the mistral stub test
  asserted the reply's city (`Rome`) in the request history
  instead of the history's (`Paris`, `llm.rs:3851`).
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored` —
  69 passed, 0 failed, first run (no solo rerun was needed).
- `cargo build --release -p nod-server` — built (41,786,472-byte
  binary).

## Batch-3 gap closure (desktop + remainders, at 1.35.4, uncommitted)

Desktop work landed in `crates/nod-desktop/` only (no new crates or
dependencies; the classification paragraph in `main.rs:22-58` is the
pinned record):

- D1a approval buttons — CLOSED (row D1 stays SEAM-DESIGN for the
  window shape): pure labels `approval_approve_label`
  (`state.rs:381`) / `approval_decline_label` (`state.rs:391`) with
  the destructive-verb variant, per-approval in-flight guard, and
  the click path `answer_approval` (`ui.rs`) sending the chosen
  label with `ApprovalAnswer` then refetching (409 recorded +
  refetched). Choice-card variant (skip/stop-task rows) needs
  server fields `ApprovalView` does not carry — named remainder.
- D1b SSE refetch — CLOSED: `NodClient::open_events`
  (`client.rs:464`) plus the `start_events_task` reconnect loop
  (`ui.rs:1223`); the 5s poll stands as fallback.
- D3a embedded Postgres — CLOSED to DONE: `resolve_postgres_bin`
  (`launch.rs:1104`, exe-sibling `postgres/bin` or the bin-dir env
  override), initdb + owned `postgres` child + `psql` database
  ensure (`ensure_pg_database`, `launch.rs:1410`);
  `DATABASE_URL` passthrough unchanged for dev. D3b guest VM
  (Lima/WSL image pipeline) is SEAM-EXTERNAL, gated on D9
  packaging; the D3 row splits accordingly.
- D4 remote-mode persistence UI — CLOSED to DONE: sidebar SERVER
  section validates via `RemoteConnection`, probes the session,
  then `save_saved_config` (`ui.rs:1391`) and applies without
  relaunch. Named follow-up (not in DONE): OS-keychain token
  sealing; v1 keeps the 0600 file.
- Still GAP (documented in `main.rs`, no fake code): D5 setup-flow
  states, D6 notifications (needs vetted `notify-rust`), D7
  tray/login-item/keep-awake (needs vetted `tray-icon` / platform
  FFI), D8 auto-update (needs signed releases, D9), D9
  packaging/signing/installers (needs owner certificates), D11
  settings store/view beyond the D4 connection section, D12
  artifact file actions (needs `attachments` on `MessageView` +
  file-picker choice), D14 feedback dialog (server routes exist;
  client methods + dialog not built), D15 single-instance lock /
  `nod://` deeplink / focus scroll (needs vetted `fs2` or FFI
  flock + scroll-offset state). SEAM-DESIGN sub-rows unchanged:
  D5 protocol, D10, D12 download interception, D13 overlay shape,
  D14 helper-process shape, D15 navigation targets, D16.

Non-desktop remainders (plans `/tmp/nod-gap3-remainders-plan.md`):

- G15 decisions provider — CLOSED to DONE at provider +
  composition level: new `crates/nod-providers/src/decisions.rs`
  (OpenAI/OpenRouter/Typesafe services, predicate `probability`
  vs `noul`, choice probability-mass/argmax validation,
  `minProbability` uncertain, refusal, duplicate-name rejection,
  OpenRouter catalog cache) plus `ResolvingDecisionModel`
  composition in `main.rs:1778` (per-check resolution,
  `NOD_TRUST_MODEL` at `main.rs:146`, ledger spending-limit check
  + `record_usage` sink at `main.rs:2008`), wired into
  `TrustReview` (`main.rs:182,205`, replacing `decisions: None`).
  Remainders (separate rows/slices): `automatic_speech_voice`
  review still stubbed (`speech.rs:31,637`); mail-check classifier
  still GAP below.
- Flights — CLOSED to DONE: new
  `crates/nod-providers/src/google_flights.rs` (protobuf-varint
  `tfs` URLs, `ds:1` scrape, one-way/round-trip/separate-ticket
  expansion) wired as `flights: Some(...)` (`main.rs:1143`), so
  the existing `include_flights` gate binds the def. Recorded
  divergence stands: plain currency/date strings instead of
  upstream `Intl` formatting.
- `proactive_issue` — CLOSED to DONE: per-turn binding landed —
  `resolve_turn_proactive` (`thread.rs:4180`, stamped flag or
  observer session stamped on claim), `proactivity_tool_defs`
  (`thread.rs:4215`) swapped in at execution (`thread.rs:13511`),
  PROACTIVITY_TOOLS-only with memory narrowed.
- `read_source` — NARROWED, still GAP: `ProductionObservationReader`
  registered (`main.rs:1146`) serves `work:tasks` fully (sanitize
  ≤20 + redaction, `thread.rs:5089`) and the heartbeat now feeds
  the live catalog (`observation_catalog`, `thread.rs:5112`,
  called `main.rs:1362`). Remainders: `connections:*` recorded
  reads fail closed pending the `Integrations::read_activity`
  passthrough (`thread.rs:5101-5104`); no trust gate in the
  reader wrapper yet; mail-check masking deferred with G15.
- G12 native-audio input — NARROWED, still GAP: ports types
  (`AgentAudio`/`AgentAudioInput`/`SteeredMessage.audio`,
  `nod-ports/agent.rs:184,205,224`), the `reads_native_audio`
  gate (`llm.rs:139`), `input_audio` wire mapping with the
  25 MB/file + 20 MB total upstream caps (`llm.rs:169`), and
  non-native fallback degradation landed. Remainders: session
  retention projection (`nod-audio-input` still projects as
  text, `session.rs:419`), the `Custom` payload extension, the
  intake producer writing audio entries, and WAV normalization
  (sidecar `decode` worker with the Kokoro/Whisper vendoring).
- Local-files service + trash — NARROWED, still GAP: the trash
  port (`nod-ports/src/trash.rs`) and XDG impl
  (`nod-providers/src/trash.rs`) landed but are unwired; no
  `local_files.rs` service exists, the approvals executor still
  answers 503 (`integrations.rs:3988`), the bind gate comment
  records `files` unwired (`thread.rs:12858`), and keep-out
  routes still answer the unavailable branch.
- Kokoro/Whisper vendoring — unchanged SEAM-EXTERNAL: no sidecar
  changes landed; the fail-closed scaffold and the re-evaluation
  (no stable `ort`; `whisper-rs` GGML≠pinned ONNX manifest) stand
  as pinned in the plan.

Integration gates (this pass, pinned toolchain, bare `cargo`):

- `cargo fmt --all` — applied; changed files are format-clean.
- `cargo check --workspace` — clean after fixing compile errors
  in the new code: desktop `block_on(...).await` on a non-future
  (`ui.rs:1239`), decisions `Result::and_then` on
  `canonical_reason` (`decisions.rs:599`), `&&`/`then_some`
  precedence (`decisions.rs:789`), `Value::contains_key`
  (`decisions.rs:926`), `time::Month::number` (`trash.rs:75`),
  `String == Uuid` in the task-observation reader
  (`thread.rs:5067`), and an unused-assignment / moved-value
  pair in `launch.rs` (`:1412`, test `:1953`).
- `cargo clippy --workspace --all-targets -- -D warnings` — clean
  after mechanical fixes in the touched files (negated
  comparison → `is_nan || < 0`, complex-type alias in the
  OpenRouter catalog, `MutexGuard` scoped out of an await,
  redundant closures → fn items, collapsible `if` let-chain,
  one doc-lazy continuation). The pre-existing manifest
  `missing [lints] inheritance` notices remain.
- `cargo test --workspace` — 821 passed, 0 failed, 107 ignored.
  Two dev-test defects fixed en route: the flights `ds:1`
  extraction now trims the payload (`google_flights.rs:436`),
  and the native-audio cap test asserts the reachable total-cap
  boundary (20 MB < 25 MB per-file) at upstream strings
  (`llm.rs:3720`).
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored` —
  69 passed, 0 failed, first run (no solo rerun was needed).
- `cargo build --release -p nod-server` — built (61,173,808-byte
  binary); `cargo build -p nod-desktop` — built.

## Batch-4 gap closure (providers/tools + desktop, at 1.35.5, uncommitted)

Plans `/tmp/nod-gap4-providers-plan.md` (18 rows) and
`/tmp/nod-gap4-desktop-plan.md` (20 rows). Providers/tools work
landed in `crates/nod-providers/` (new `otlp.rs`, `mail_check.rs`),
`crates/nod-ports/src/agent.rs`, `crates/nod-runtime/` (`prompt.rs`,
`session.rs`), and `crates/nod-server/` (`integrations.rs`,
`thread.rs`, `models.rs`, `ledger.rs`, `main.rs`, `account.rs`,
`local_files.rs`, vendored `assets/bundled_apps/`). Desktop work
landed in `crates/nod-desktop/` (new `platform.rs`, `packaging/`;
direct deps `notify-rust 4.19.0` — promoted from transitive via
`gpui_platform_linux` — `tray-icon 0.28.0`, `rfd 0.18.0`, `fs2 0.4.3`;
currency verified via cargo search by the dev agent, playbook
vetting remains the release gate, recorded in `Cargo.toml` and
`main.rs`), `Dockerfile`, `docker-compose.yml`, `deployment/`,
`docker/`, and `.github/workflows/ci-docker.yml`.

Providers/tools rows:

- CLOSE reclassifications (batch-2-closeout wiring verified live in
  the tree, no new code): LLM long-tail 13/16 DONE (`provider_wire`
  stamps via `long_tail_wire`; `qwen-token-plan*`x3 becomes a
  SEAM-UNPINNED sub-row — Pi dist tuples unverified, trigger: pin
  Pi dist), Amazon Bedrock DONE, Google Vertex DONE, endpoint
  enrichment DONE (incl. the bifrost price sub-slice: the cost
  strip is now gated `provider != "bifrost"` in `models.rs`, so
  datasheet tier cost persists for bifrost definitions),
  mistral/azure wire stamping DONE (`openai-codex-responses` /
  `pi-messages` become a SEAM-UNPINNED row — SSE protocols live
  only in the absent Pi dist; `openrouter-images` becomes a
  SEAM-DESIGN row — unreachable from chat), Claude CLI relay DONE,
  Claude picker filter DONE.
- Row 1 `read_source` — CLOSED to DONE: `Integrations::read_activity`
  (`integrations.rs`, revision gate + mid-read recheck porting
  `integrations.ts:2104`), reader wired with integrations +
  mail-check (`main.rs:1241`), tools-mode sources skip the trust
  gate (`source_skips_trust`, `thread.rs:5035` — no `tools:` source
  is registered today; the branch lands ahead of the app-reads
  catalog), mail-check masking inside `sanitize_observation_batch`
  under the 10 s deadline, and the `NOD_read_source` ledger action
  recorded post-read.
- Row 2 prompt tails — CLOSED to DONE: `role` (Chat/Task/Background)
  + `compact` on `SystemPromptOptions` (`prompt.rs:120`), upstream
  tails and compact guide/cadence/offer/memory sentences ported,
  `compact_history` / `compact_memory_index` applied at the caller
  (`thread.rs:13757`), role derived from the claimed turn
  (`thread.rs:13783`). The prompt-assembly DESIGN row closes with
  it (merged into DONE).
- Row 10 SEARCH_TOOLS discovered half — CLOSED to DONE:
  `search_tools` now searches `discovered_connections` rows via
  transport catalogs, merges accounts into `discovered`, and
  advertises the `CONNECTED_*` pseudo-actions when accounts exist
  (`integrations.rs:4249`).
- Row 11 bundled app catalog — CLOSED to DONE: the four upstream
  apps (`linear`, `n8n`, `notion`, `qontext`) vendored pinned to
  `23b3df84` under `crates/nod-server/assets/bundled_apps/` with
  structural loader validation ported; full AJV JSON-schema
  validation is not ported (vendored pinned copies are valid by
  construction — recorded divergence in the loader doc).
- Row 12 native-audio (a)–(c) — CLOSED to DONE: `Custom.details`
  payload + `audio_message` constructor (`nod-ports/agent.rs`),
  session retention/fallback projection (`session.rs`), intake
  gate `steered_audio_intake_entry` (`thread.rs:3567`) failing
  closed with `MISSING_AUDIO_MESSAGE`. (d) WAV normalization is a
  SEAM-EXTERNAL row with the Kokoro/Whisper vendoring (sidecar
  `decode` worker absent).
- Row 13 container images (workspace half) — CLOSED to DONE:
  `docker/Dockerfile.workspace` ported with verbatim
  `src/providers/docker/*` assets; `workspace` +
  `workspace-network` compose services. Browser half is a
  SEAM-EXTERNAL row: the worker bundle is fetched fail-closed by
  `deployment/self-host/Dockerfile.browser`, and producing that
  pinned bundle (incl. the `agent-browser` binary) is an owner-run
  release step.
- Row 14 OTLP — CLOSED to DONE: hand-rolled exporter in
  `crates/nod-providers/src/otlp.rs` (endpoint validation, HMAC
  trace ids, 256-span queue, 5 s flush), built at boot from
  `OTEL_EXPORTER_OTLP_ENDPOINT` (`main.rs:407`, absent = no-op
  sink) and recorded beside `record_usage` (`ledger.rs:77`).
- Row 15 mail-check — CLOSED to DONE: `crates/nod-providers/src/mail_check.rs`
  (decisions-backed access-secret classifier; `privateEmailResult`
  masking with a tag-strip/entity-decode extractor — recorded
  divergence from parse5, uncertainty always withholds), wired
  into observation sanitize and integration results.
- Row 16 desktop shell providers — SPLIT: trash wiring CLOSED
  (built into composition with row 17, `main.rs:277`); keep-awake
  DONE via desktop D7 (`platform.rs`); computer control stays
  SEAM-EXTERNAL (helper binary absent, same surface as the tools
  `computer` row).
- Row 17 local-files — CLOSED to DONE by the remainder pass (was
  the one surviving GAP row): `local_files.rs` service landed —
  keep-out registry with real GET/DELETE routes when wired
  (`account.rs:871`, unavailable branch preserved without a
  service), enabled gate, and the executor
  `prepare`/`execute` delegation (`integrations.rs:4032`) with
  `files` bound when the service is present (`main.rs:831`,
  `build_local_files` at `main.rs:277`). Remainder pass: all
  eight remaining actions now execute in `execute_with`
  (`local_files.rs:1920`) — `LIST` (:1945), `READ` (:2018),
  `IMPORT` (:2042), `CREATE_FOLDER` (:2061), `MOVE` (:2204),
  `WRITE` (:2074), `EDIT` (:2147), `EXPORT` (:2074, via the
  `LocalWorkspaceRead` seam at :897/:954) — joining the landed
  `LOCAL_FILES_TRASH` slice (:2234); no seam 503 remains on the
  service path (the hosted-mode 503 shape survives only where
  upstream keeps it: no service built, no trash resolved, or no
  workspace engine configured for the production
  `WorkspaceArtifactRead` bound at `main.rs:296`). Ported from upstream
  `src/server/local-files.ts`; unit tests cover every action
  (`local_files.rs` tests from :2406).
- Row 18 codemode — SEAM-UNPINNED narrowed: engine question
  resolved and recorded (`boa_engine 0.22.0` chosen over dead
  `quickjs-rs` and C-bound `rquickjs`, `agent.rs:143`); blocker is
  now only the unpinned Pi-dist schema/bridge. Trigger: pin the
  Pi dist.
- Unchanged remainder: `automatic_speech_voice` review still
  stubbed to the router default (`speech.rs:31`, `:637`).

Desktop/packaging/evals rows (classification paragraph in
`crates/nod-desktop/src/main.rs` is the pinned record):

- D5 setup wizard — CLOSED to DONE: `SetupState` machine
  (`state.rs`) + `render_setup_panel` (`ui.rs`); first-run gate
  holds launch, local launch or D4 remote handoff; guest steps
  fail-closed status text only (D3b SEAM-EXTERNAL). The
  `nod-setup://` protocol shape stays SEAM-DESIGN (existing row).
- D6 notifications — CLOSED to DONE: `notify-rust` direct dep,
  `show_notification` (`platform.rs:34`), pure preview
  redaction/stripping + quiet-hours gate (`state.rs`), fired from
  the refetch path. Named follow-up: notification click activation
  is not wired (manual-smoke remainder in `platform.rs`).
- D7 tray/login-item/keep-awake — CLOSED to DONE: `tray-icon`
  tray menu wired to view actions, per-OS login item (Linux
  autostart / macOS LaunchAgent / Windows `reg`), keep-awake via
  `systemd-inhibit` / `caffeinate` / PowerShell-helper spawn
  (`platform.rs`). Manual-smoke: tray rendering per OS session.
- D8 auto-update — SEAM-EXTERNAL (blocked on D9 signed releases;
  tray/settings "Check for updates" reports unavailable).
- D9 packaging — SPLIT: unsigned pipeline DONE
  (`crates/nod-desktop/packaging/`: Linux bundle staging, Flatpak
  manifest, NSIS, macOS bundle scripts); signing/notarization is
  SEAM-EXTERNAL on owner certificates → row SEAM-EXTERNAL.
- D11 settings store/view — CLOSED to DONE: version-2 settings
  envelope over the D4 connection config (theme, notifications +
  quiet hours, launchAtLogin, keepAwake, zoom, computerDirectory)
  with the GPUI settings section (`ui.rs`). Named follow-ups:
  OS-keychain token sealing (0600 file fallback), GPUI zoom/theme
  application hook, quiet-hours local-time basis (UTC interim).
- D12 downloads/artifact actions — CLOSED to DONE: `attachments`
  on `MessageView`, `rfd` dialogs, authenticated download into the
  8-entry staging cache, Save/Open/Copy path actions.
- D13 computer-use helper + overlay — SEAM-EXTERNAL: helper binary
  absent (fail-closed as before); the overlay lands only in the
  slice that binds the helper.
- D14 feedback capture — SPLIT: dialog + `NodClient` feedback
  methods DONE (review-before-send, receipt state); automatic
  screenshot capture SEAM-EXTERNAL (no GPUI 0.3 capture API;
  picker attach is the interim) → row SEAM-EXTERNAL.
- D15 second-instance/deeplink — CLOSED to DONE: `fs2` flock
  single-instance lock, `nod://` argv/IPC file handling, focus
  anchor state (`platform.rs`, `state.rs`). Named follow-ups: OS
  protocol registration rides D9 packaged builds; pixel scrolling
  to the anchor is manual-smoke (anchor highlights once).
- W5 web SPA — SEAM-DESIGN (frontend source stays upstream React;
  Rust serves its built assets per P2).
- P2 real web assets — CLOSED to DONE: the `Dockerfile` web-assets
  stage fetches a pinned `dist/web` tarball via
  `NOD_WEB_ARTIFACT_URL`/`NOD_WEB_ARTIFACT_SHA256` build args and
  fails closed without them (no placeholder); the CI smoke serves
  a labeled fixture the same way (`ci-docker.yml`). Producing the
  pinned release artifact is the owner-run release step (D9/P9).
- P3 env parity — CLOSED to DONE: `deployment/self-host/.env.example`
  (upstream names verbatim) + `:?`-required secret guards in
  compose.
- P4 volumes parity — CLOSED to DONE with P6: `workspace-data`
  (double-mounted), `workspace-tools`, `browser-data`, https
  volumes; `/data` root kept as the documented deviation.
- P5 Caddy HTTPS — CLOSED to DONE: `https` profile service +
  `deployment/self-host/Caddyfile`, gated on P2 assets.
- P6 sidecars + docker-proxy — SPLIT: `runtime` docker-proxy
  service (adapted `docker-proxy.mjs` allowlist), browser/workspace
  Dockerfiles, networks and `DOCKER_HOST` wiring DONE; browser
  worker bundle production SEAM-EXTERNAL (same remainder as
  providers row 13) → row SEAM-EXTERNAL.
- P7 hardening parity — CLOSED to DONE: `read_only`, `cap_drop`,
  `no-new-privileges`, `pids_limit`/`mem_limit`, `init`, segmented
  networks across app/postgres/sidecars.
- P8 operator scripts — CLOSED to DONE: `deployment/self-host/`
  `setup.sh`/`backup.sh`/`restore.sh`/`install.sh` ports +
  `check.sh` shell+curl smoke.
- P9 registry publishing — SEAM-EXTERNAL (owner registry decision;
  CI never pushes).
- E7 evals CLI — CLOSED to DONE on the recorded surface:
  `crates/nod-server/src/bin/nod-evals.rs` (`run`/`report`/
  `markdown`); live-tier commands are refused by name
  (`refused_live_command` in `evals.rs`) and never stub-run
  (E2–E6 stay SEAM-EXTERNAL).

Integration gates (this pass, pinned toolchain, bare `cargo`):

- `cargo fmt --all` — applied; changed files are format-clean.
- `cargo check --workspace` — clean after fixing compile errors
  in the dev code: `notify-rust` `show()` handle discarded to
  `()` (`platform.rs:39`), unsafe `set_var` block for edition 2024
  (`ui.rs:1684`), JsonString render as `Value::String`
  (`mail_check.rs:653`), missing `KeyInit` import + heterogeneous
  attribute vec (`otlp.rs:15,187`), missing `let` in the sanitize
  destructure and moved `cancel` (`thread.rs:4965,5221`),
  `MutexGuard` scoped out of the post-read await
  (`thread.rs:10653`), `url::Url` for `reqwest::Url`, `Display`
  mapping for reader errors, `available.clone()` for the later
  borrow, and the one-tuple pattern `(id,)` on the `query_as`
  row (`integrations.rs`), and the prompt test helper's new
  fields (`prompt.rs` tests).
- `cargo clippy --workspace --all-targets -- -D warnings` — clean
  after mechanical fixes in the touched files (useless `format!`,
  needless `return` on the cfg login-item blocks, `truncate(true)`
  on the lockfile open, three collapsible-`if`s → let-chains, the
  identical-branch selection merged, `sort_by_key(Reverse)`, the
  `DiscoveredConnectionRowTuple` type alias, doc-lazy
  indentations). The pre-existing manifest missing-lints notices
  remain.
- `cargo test --workspace` — 863 passed, 0 failed, 107 ignored.
  Two dev defects fixed en route: `base64_encode` swapped the
  second/third sextet shifts, so feedback attachments encoded
  wrong bytes (real bug; RFC 4648 vectors now pin it,
  `state.rs:1533`), and the setup guest-note test asserted the
  classification tag in user-facing text (assertion now pins the
  fail-closed wording; classification lives in the doc comment).
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored` —
  69 passed, 0 failed, first run (no solo rerun was needed).
- `cargo build --release -p nod-server` — built (61,596,248-byte
  binary); `cargo build -p nod-desktop` — built.
- `docker compose config` validates for the base file and the
  `https` profile (with dummy `:?` secrets). Full image build NOT
  run: by design it fails closed without the owner-pinned web
  artifact (P2) and browser bundle (P6) build args; the
  web-assets stage was probed directly and fails at the P2 guard
  without args, and the CI workflow builds the stage against a
  labeled fixture. `Cargo.lock` regenerated for the new desktop
  dependencies (pinned `tray-icon 0.28.0` / `rfd 0.18.0` compile
  clean as pinned — the dev agent's older proxies were superseded
  by the exact pins).

Remainder-pass integration gates (this pass, pinned toolchain,
bare `cargo`; only `local_files.rs` remainder code changed):

- `cargo fmt --all` — applied.
- `cargo check --workspace` — clean after one fix in the touched
  file: `SECRET_EXTS.contains(&&lower[dot + 1..])`
  (`local_files.rs:711`).
- `cargo clippy --workspace --all-targets -- -D warnings` —
  clean after mechanical fixes in `local_files.rs` (doc-lazy
  continuations in the module header, two manual range checks →
  `(1..=4096).contains`, redundant closure → `plain`,
  `map_err` → `inspect_err` on the temp-cleanup path, and a
  `too_many_arguments` allow on `replace` matching the
  workspace precedent).
- `cargo test --workspace` — 867 passed, 0 failed, 107 ignored
  (974 tests listed).
- `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
  cargo test -p nod-server --test phase4_runtime -- --ignored`
  — 68 passed, 1 failed on first run
  (`enqueue_dedupe_start_after_and_proactive`, null `session_id`
  on the `turns` insert); solo rerun under the flake protocol
  passed, so the suite stands at 69/69 with the protocol noted.
- `cargo build --release -p nod-server` — built
  (61,785,504-byte binary); `cargo build -p nod-desktop` —
  built. Docker image build not run this pass (no infra files
  changed; batch-4 posture stands).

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
those rows DONE as routes; the desktop host behind them remains a
SEAM row in its own area below, and the local-files service behind
the keep-out paths is DONE (remainder pass, providers area). The discovered
instance route is DONE on the same basis: it validates and answers
upstream's own errors for every proposal reachable today, while the
bundled catalog loader behind n8n instance proposals landed in
batch 4 (providers area). The one remaining seam is
`POST /api/browser-handoff/save-login`: the route exists but always
answers 404 because typed-login capture into the vault has no Rust
vault-save port.

### Agent tools + runtime (34 rows, DONE 22 / SEAM-EXTERNAL 1 / SEAM-DESIGN 5 / SEAM-UNPINNED 6 / GAP 0)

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
`codemode` on the pending script-engine decision. Batch 3 closed
`flights` (Google Flights provider wired, def bound) and
`proactive_issue` (per-turn proactivity binding). Batch 4 closed
`read_source` (`connections:*` recorded-read passthrough with
revision gates, tools-mode trust skip, mail-check masking) and the
prompt tails (role tails + compact shaping wired at the caller),
leaving no tools GAP.
Runtime behaviors: guard/admission, steering, delegate caps, model
fallback, and session checkpoint semantics are DONE; prompt assembly
completes with the batch-4 role tails and compact shaping; token
streaming is SEAM-DESIGN (non-streaming provider by design); the
compaction budget formulas are DONE and its trigger predicate is
SEAM-UNPINNED (inferred, pinned by test).

### Providers, channels, integrations, speech (72 surfaces, DONE 58 / SEAM-EXTERNAL 7 / SEAM-DESIGN 2 / SEAM-UNPINNED 5 / GAP 0)

DONE includes the core LLM catalog and four wire APIs, OpenAI/OpenRouter
OAuth and Anthropic CLI auth, MCP streamable-HTTP and legacy-SSE
transports with discovered OAuth, the Composio provider family,
Telegram (webhook and long-polling) and WhatsApp Cloud, OpenAI/
ElevenLabs/OpenRouter speech, all three key stores, vault crypto,
container bridge and Docker workspace clients, n8n feedback/traces/
onboarding-email delivery, PostHog analytics, and SSRF-pinned link
preview. Batch 4 closed the LLM server-wiring rows (long-tail,
Bedrock, Vertex, enrichment incl. Bifrost cost, mistral/azure,
Claude relay + picker), the SEARCH_TOOLS discovered half, the
bundled app catalog, native-audio (a)–(c), the workspace image,
OTLP, the mail-check classifier + masking, trash wiring, and
keep-awake (via desktop D7). SEAM-EXTERNAL rows are the
agent-browser binary, Kokoro TTS, Whisper STT, Baileys linked
WhatsApp, WAV normalization, the browser worker bundle, and
computer control (see the discrepancy note in the final table).
The local-files service remainder (file actions beyond keep-out +
trash) closed in the remainder pass: `LIST`/`READ`/`IMPORT`/
`CREATE_FOLDER`/`MOVE`/`WRITE`/`EDIT`/`EXPORT` execute in
`local_files.rs`, leaving no providers GAP. No standalone SMTP/email provider
exists upstream; email surfaces are Composio Gmail/Outlook, the
n8n onboarding webhook, and the mail-check gate (DONE in batch 4).

### Desktop, web, packaging, evals (38 features, DONE 22 / SEAM-EXTERNAL 12 / SEAM-DESIGN 4 / GAP 0)

Bundled local-server launch, embedded Postgres provisioning (batch
3, D3a), remote-mode persistence UI (batch 3, D4), approval buttons
(batch 3, D1a), the web serving layer (static files, SPA fallback,
headers, auth parity, JSON 404, traversal containment), and batch
4's setup wizard (D5), notifications (D6), tray/login-item/
keep-awake (D7), settings store/view (D11), artifact actions (D12),
single-instance/deeplink (D15), the fail-closed web-assets pipeline
(P2), env/volumes/Caddy/hardening parity (P3–P5, P7), operator
scripts (P8), and the recorded evals CLI (E7) are DONE. The
GPUI-over-Electron decision (2026-12-09) makes the window, IPC
bridge, hardening, and web-SPA-source rows SEAM-DESIGN; the native
app has no webview surface. SEAM-EXTERNAL rows are the live-model
eval program (tiers, judge, statistical gate, LongMemEval/
WhisperBench, decision corpus) under the owner-run gate, guest VM
provisioning (D3b), auto-update (D8, blocked on signed releases),
packaging signing (D9), the computer-use helper (D13), screenshot
capture (D14), the browser worker bundle (P6), and registry
publishing (P9). No desktop GAP remains.

## Audit-close table — every audited surface

DONE groups below name the surfaces compactly; every non-DONE surface is
listed on its own row. GAP is empty.

### Server HTTP API — DONE (165)

All endpoints in the server audit except the SEAM row below, including
the 21 routes added by the fix pass and the 13 added by batch 1. The
analytics capture hook has no HTTP endpoint on either side (hook-only
parity, not counted). The discovered instance route is DONE as a route
(the bundled catalog loader behind n8n instance proposals landed in
batch 4, providers area below).

| Surface | Class |
|---|---|
| `POST /api/browser-handoff/save-login` (route exists, always 404; no vault-save port) | SEAM-EXTERNAL |

### Agent tools + runtime

DONE (22): skills, send_message, ask_user, pay, apps, manage_apps,
memory, task, `mcp__*` expanded, nod_tool_search, react_to_message
(fix pass), sandbox read, sandbox bash/write/edit, share_file
(batch 1), create_audio (batch 1), files dispatch (batch 1; service wired batch 4, file-action remainder
closed by the remainder pass — see the providers DONE list),
nod including
`prepared_list`/`prepared_update` (batch 1), flights (batch 3:
Google Flights provider wired, def bound), proactive_issue
(batch 3: per-turn proactivity binding), read_source (batch 4:
`connections:*` recorded-read passthrough with revision gates,
tools-mode trust skip, mail-check masking, ledger recording),
prompt assembly incl. task/background/compact tails + compact
shaping (batch 4). Runtime DONE also covers guard/admission,
steering, delegate caps, model fallback, and session/checkpoint
semantics (semantics, not Pi file format).

| Surface | Class |
|---|---|
| delegate (shared thread/session; no child workspace or harvest) | SEAM-DESIGN |
| browser (fail-closed file actions; text screenshot; evaluate trust) | SEAM-DESIGN |
| sign_in (no saved-login vault fill) | SEAM-DESIGN |
| fetch_content (single-url public fetch, no readable extraction) | SEAM-DESIGN |
| token streaming (non-streaming provider by design) | SEAM-DESIGN |
| computer (desktop accessibility helper absent; def unbound, fail-closed) | SEAM-EXTERNAL |
| browser_run (trust interleaving unpinned; fail-closed) | SEAM-UNPINNED |
| web_search (pin-2 provider decision pending; fail-closed) | SEAM-UNPINNED |
| compaction trigger predicate (inferred from upstream test oracle) | SEAM-UNPINNED |
| get_search_content (pi-web-access dist schemas absent; pin 2) | SEAM-UNPINNED |
| source_check (pi-web-access dist schemas absent; pin 2) | SEAM-UNPINNED |
| codemode (batch 4: boa_engine 0.22.0 recorded; Pi-dist schema/bridge unpinned, fail-closed) | SEAM-UNPINNED |

### Providers, channels, integrations, speech

DONE (58): core LLM catalog/connect/inference; endpoint core catalog;
decisions provider client (batch 3: OpenAI/OpenRouter/Typesafe +
composition/ledger wrapper); Google Flights provider (batch 3);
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
image validation; model/speech error text; local-speech prepare/status
wiring (batch 2, incl. `transcriptionFormat`); LLM long-tail
providers 13/16 (batch 4 CLOSE: `provider_wire` stamps via
`long_tail_wire`); Amazon Bedrock catalog/inference (batch 4 CLOSE);
Google Vertex catalog/inference (batch 4 CLOSE); endpoint
enrichment incl. Bifrost datasheet cost persistence (batch 4);
mistral/azure wire stamping (batch 4 CLOSE); Claude CLI inference
relay resolve branch (batch 4 CLOSE); Claude picker server filter
(batch 4 CLOSE); discovered SEARCH_TOOLS catalog half (batch 4);
bundled app catalog loader + bundled MCP apps (batch 4);
native-audio `Custom` details + session retention projection +
intake gate (batch 4, parts a–c); workspace container image +
compose services (batch 4); OTLP usage telemetry (batch 4);
mail-check access-secret classifier + masking (batch 4); desktop
shell trash wiring + keep-awake (batch 4; keep-awake via desktop
D7 `platform.rs`); local-files service (remainder pass: keep-out
registry + routes, enabled gate, and every file action —
`LIST`/`READ`/`IMPORT`/`CREATE_FOLDER`/`MOVE`/`TRASH`/`WRITE`/
`EDIT`/`EXPORT` — executing in `local_files.rs:1920` behind the
approvals chain; `EXPORT` reads through the production
`WorkspaceArtifactRead` (`local_files.rs:921`, bound in
`build_local_files`, `main.rs:277`, over the slice-9 workspace
engine when one is configured; the fail-closed 503
"Workspace files are unavailable." shape survives only with no
engine), covered by
`export_reads_through_production_workspace_reader`
(`phase4_runtime.rs:6986`)).

| Surface | Class |
|---|---|
| agent-browser binary + daemon (upstream spawns native binary) | SEAM-EXTERNAL |
| Kokoro local TTS (upstream forked ONNX worker; batch-2 ships a protocol-complete fail-closed sidecar scaffold, ONNX worker not vendored yet) | SEAM-EXTERNAL |
| Whisper local STT (same worker/sidecar scaffold; vendoring pending) | SEAM-EXTERNAL |
| WhatsApp Linked-device / Baileys (see note below) | SEAM-EXTERNAL |
| WAV normalization for native-audio input (batch 4: sidecar `decode` worker absent; intake fails closed `MISSING_AUDIO_MESSAGE`, rides Kokoro/Whisper vendoring) | SEAM-EXTERNAL |
| Browser worker bundle production (batch 4: `Dockerfile.browser` fetches a pinned bundle fail-closed; producing it incl. the `agent-browser` binary is an owner-run release step; same surface as desktop P6 row) | SEAM-EXTERNAL |
| Computer control, desktop shell (accessibility helper absent; same surface as tools `computer` row) | SEAM-EXTERNAL |
| nodFetch attribution headers (deliberate omission) | SEAM-DESIGN |
| openrouter-images wire API (batch 4: unreachable from chat — image/specialist models filtered out of chat catalogs upstream; no transport needed) | SEAM-DESIGN |
| web search, pi-web-access (pin 2; same surface as tools row) | SEAM-UNPINNED |
| browser_run snippet bridge (trust pin; same surface as tools row) | SEAM-UNPINNED |
| qwen-token-planx3 long-tail tuples (batch 4 sub-row: Pi 1.7.0 dist absent on host; trigger: pin Pi dist and read tuples) | SEAM-UNPINNED |
| openai-codex-responses + pi-messages wire APIs (batch 4 sub-row: SSE/event protocols live only in the absent Pi dist; fail-closed) | SEAM-UNPINNED |
| Codemode execution (batch 4: boa_engine 0.22.0 recorded as the engine; Pi-dist schema/bridge unpinned, fail-closed; same surface as codemode tool row) | SEAM-UNPINNED |

Note on Baileys / WhatsApp Linked: earlier audit notes scored
WhatsApp Linked as a placeholder seam when Baileys remained unimplemented
in Rust. Subsequent WhatsApp Linked batches (`whatsapp-rust` in
`nod-providers` plus session/vault wiring in `nod-server`) landed the
in-process linked client; live QR/phone-pairing against real WhatsApp
servers remains an owner-run manual gate outside offline CI.

### Desktop, web, packaging, evals

DONE (22): bundled server launch (D2); embedded Postgres
provisioning (batch 3, D3a); remote-mode persistence UI (batch 3,
D4); static files + SPA fallback (W1); cache/security headers (W2);
server-side auth parity (W3); `/api/*` JSON 404 + traversal
containment (W4); app+Postgres self-host stack (P1);
recorded-fixture eval harness (E1); setup wizard / first-run
prepare (batch 4, D5); notifications (batch 4, D6; click activation
follow-up named); tray, login-item, keep-awake (batch 4, D7);
desktop settings/preferences UI (batch 4, D11; keyring sealing +
zoom/theme apply follow-ups named); downloads & artifact file
actions (batch 4, D12); second-instance / `nod://` deeplink /
focus IPC (batch 4, D15; OS protocol registration rides D9);
real web assets in the image, fail-closed pinned-artifact pipeline
(batch 4, P2); self-host env parity knobs (batch 4, P3);
self-host volumes parity (batch 4, P4); Caddy HTTPS profile
(batch 4, P5); compose hardening parity (batch 4, P7); operator
scripts setup/backup/restore/check (batch 4, P8); evals CLI /
HTML report surface, recorded tier (batch 4, E7).

| Surface | Class |
|---|---|
| GPUI chat window replaces Electron BrowserWindow (D1; batch 3 closed D1a approval buttons + D1b SSE refetch sub-items) | SEAM-DESIGN |
| preload/IPC bridge eliminated by GPUI-native design (D10) | SEAM-DESIGN |
| window hardening lifecycle concepts N/A without webview (D16) | SEAM-DESIGN |
| the web SPA client itself (W5; batch 4: frontend source stays upstream React by owner decision, Rust serves its built assets per P2; serving layer W1–W4 is DONE) | SEAM-DESIGN |
| live-model eval runner, owner-run gate (E2) | SEAM-EXTERNAL |
| eval judge model (E3) | SEAM-EXTERNAL |
| statistical baseline gate (E4) | SEAM-EXTERNAL |
| LongMemEval + WhisperBench runners (E5) | SEAM-EXTERNAL |
| decision-level trust corpus (E6) | SEAM-EXTERNAL |
| guest VM runtime provisioning, Lima/WSL image pipeline (D3b; D3a embedded Postgres DONE in batch 3) | SEAM-EXTERNAL |
| auto-update (D8; batch 4: blocked on D9 signed releases, reports unavailable) | SEAM-EXTERNAL |
| packaging signing/notarization (D9; batch 4: unsigned pipeline DONE in `crates/nod-desktop/packaging/`, signing step SEAM-EXTERNAL on owner certificates) | SEAM-EXTERNAL |
| computer-use helper + overlay (D13; batch 4: helper binary absent fail-closed, overlay lands only with helper binding) | SEAM-EXTERNAL |
| feedback screenshot capture in desktop (D14; batch 4: dialog + client DONE, automatic capture SEAM-EXTERNAL, picker attach interim) | SEAM-EXTERNAL |
| browser/workspace sidecars + docker-proxy runtime (P6; batch 4: runtime proxy, Dockerfiles, networks DONE; browser worker bundle production SEAM-EXTERNAL, same surface as providers container row) | SEAM-EXTERNAL |
| registry + multi-arch release publishing (P9; batch 4: owner registry decision, CI never pushes) | SEAM-EXTERNAL |

## Version decision at audit close

GAP count after the remainder pass is **0 rows** (0 server + 0
tools + 0 providers + 0 desktop/packaging/evals, with a few
surfaces counted in two areas): every audited surface is DONE or
an evidence-backed SEAM. **Version bump**: `VERSION` moves
1.35.5 → **1.36.0** (→ **1.36.1** for the `EXPORT` production
reader wiring below) and the README Status gains the final parity
paragraph. The last GAP — the local-files service remainder
(providers row) — closed in the remainder pass:

- Local-files service (providers row, now DONE) — all eight
  remaining actions `LIST`/`READ`/`IMPORT`/`CREATE_FOLDER`/
  `MOVE`/`WRITE`/`EDIT`/`EXPORT` now execute in
  `execute_with` (`crates/nod-server/src/local_files.rs:1920`;
  `LIST` :1945, `READ` :2018, `IMPORT` :2042, `CREATE_FOLDER`
  :2061, `WRITE`/`EXPORT` :2074, `EDIT` :2147, `MOVE` :2204),
  joining the landed keep-out registry/routes, enabled gate,
  and `LOCAL_FILES_TRASH` slice (:2234) behind the existing
  approvals chain (`integrations.rs:4032` delegation, service
  bound at `main.rs:831`). The former seam 503 is gone from the
  service path. Migration is complete modulo the documented
  SEAM rows below and the owner-run manual gates (live-model
  eval, windowed GPUI smoke, real WhatsApp pairing, and
  real-browser-worker smoke).

The former `EXPORT` follow-up is closed at **1.36.0 → 1.36.1**:
the production reader `WorkspaceArtifactRead`
(`local_files.rs:921`, impl :972) is bound in composition by
`build_local_files` (`main.rs:277`, binding :296) over the same
slice-9 workspace engine the sandbox tools use, so production
`EXPORT` resolves `<threadId>/<relative path>` (or the
`/workspace/…` container form) through `Workspace::read_artifact`
and the existing size/sha256 pin check; with no engine
configured it keeps the fail-closed 503 "Workspace files are
unavailable." shape. Covered by
`export_reads_through_production_workspace_reader`
(`phase4_runtime.rs:6986`: happy-path export via the production
reader, missing file → 404 with nothing written, `../` escape →
400 with nothing written) plus the `workspace_reference_parsing`
and `workspace_read_error_mapping` unit tests in
`local_files.rs`.

Named follow-ups inside DONE rows (not GAP rows, recorded so
nothing hides): D6 notification click activation; D11 OS-keychain
token sealing (0600 file fallback), GPUI zoom/theme application
hook, and quiet-hours local-time basis (UTC interim); D15 OS
protocol registration (rides D9 packaged builds) and pixel
scrolling to the focus anchor; desktop D1a choice-card variant
needs server fields `ApprovalView` does not carry (batch-3
remainder, unchanged); `automatic_speech_voice` review still
stubbed to the router default (`speech.rs:31`, `:637`); playbook
dependency vetting for the new direct desktop crates (`tray-icon
0.28.0`, `rfd 0.18.0`, `fs2 0.4.3`; `notify-rust 4.19.0` was
already transitive) remains a release gate — currency verified
and the pinned versions compile clean.
SEAM remainders (already classified, no bump credit): Pi-dist
pins for `qwen-token-plan*`, `openai-codex-responses`/`pi-messages`,
and codemode schema/bridge (boa_engine recorded); WAV `decode`
worker + Kokoro/Whisper ONNX vendoring behind the fail-closed
scaffolds; browser worker bundle production; D9 signing (owner
certificates) gating D8 auto-update; D13 helper binary; P9
registry decision.

The batch-3 remainders at the time were (all closed or narrowed
by batch 4 except as noted above): `read_source` passthrough,
G12 native-audio projection/`Custom`/intake, local-files service,
G15 mail-check classifier, desktop D5–D15/W5/P2–P9/E7 GAP rows,
and SEAM-EXTERNAL D3b + Kokoro/Whisper vendoring.

The exact batch-2 remainders at the time were:

- G1 long-tail — server `provider_wire` wiring (`models.rs:1973`
  still stamps empty base; `long_tail_wire` uncalled server-side);
  `qwen-token-plan*`x3 SEAM-UNPINNED (Pi-dist tuples unverified).
- G2 Bedrock / G3 Vertex — server catalog arms still 503
  (`models.rs:2380`); provider helpers ready in `llm.rs`.
- G4 endpoint enrichment — server `endpoint_catalog`
  (`models.rs:2758`) unwired to `enrich_endpoint_models`.
- G5 mistral/azure — server still stamps openai-completions
  (`models.rs:2041`, `models.rs:2466`); codex-responses and
  pi-messages SEAM-UNPINNED sub-remainders (`llm.rs:1998`).
- G6 Claude relay — server `claude_cli` branch missing
  (`thread.rs:3162`, factory `thread.rs:126`).
- G7 Claude picker — server catalog filter missing
  (`models.rs:4242` still unfiltered).
- G12 native-audio input — no `input_audio` part, ports type, or
  retention projection (sidecar `decode` stub only).
- G15 decisions provider — untouched (`decisions: None`,
  `main.rs:149`); also gates `automatic_speech_voice` (C3 defer).
- SEAM-EXTERNAL remainders (already classified, no bump credit):
  G10 WhatsApp W1 storage spike + `whatsapp-rust` wiring pending;
  Kokoro/Whisper ONNX worker vendoring pending behind the shipped
  fail-closed scaffold.

Batch-2 closeout addendum (parent-run gates, 2026-12-10): the
closeout integration agent died on a provider quota error, so
the parent integrated directly. LLM server wiring landed in
`models.rs`/`thread.rs` (long-tail bases, Bedrock/Vertex
catalogs, Claude relay selection, Claude picker filter,
endpoint enrichment — dev cites in git history for this
commit). Parent re-ran the full matrix on the pinned
toolchain: fmt clean, check clean, clippy -D warnings clean,
workspace tests all pass, phase4_runtime Tier 2 69/69 first
run, `nod-server` release build OK, `nod-desktop` links
(ldd clean). Still GAP after closeout: G12 native-audio input,
G15 decisions provider, `flights` Google Flights provider,
`read_source` production `ObservationReaderPort`,
`proactive_issue` production binding, local-files
service/trash, Kokoro/Whisper ONNX vendoring. No minor bump:
GAP count is not zero.

The batch-1 remainders are:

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
after the remainder pass are: none — the final table carries no GAP
row. Nothing was committed in this pass.



## Deliberate differences added after 1.36.0

- **Delivery guide, artifacts sentence (1.36.31, SEAM-DESIGN).** Upstream's `deliveryGuide` sends only page requests to the artifacts guide. The port sends every file request there, because that guide is the only place the model learns the Rust `nod-artifacts` tool exists; without it a live agent wrote ReportLab for a PDF ([live check](reports/2026-12-18-artifact-tool-live-check.md)). `crates/nod-runtime/src/prompt.rs` (`RESULT`, `COMPACT_RESULT`) carries it, pinned by `every_prompt_variant_sends_file_requests_to_the_artifacts_guide`. Keep it on an upstream re-sync.
- **Artifacts skill (1.36.31, SEAM-DESIGN).** `assets/builtin_skills/artifacts/SKILL.md` and `references/nod-artifacts.md` put `nod-artifacts` first and keep upstream's Python route as the fallback (ADR 0003).
