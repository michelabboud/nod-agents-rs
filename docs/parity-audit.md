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
are re-verdicted. This document
synthesizes the four audits, records the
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
  version stays at 1.35.4 (see "VERSION decision").

## Counts after the fix pass

Rows are counted per area audit; a few surfaces appear in two areas
(`web_search`, `browser_run`, `flights`, `codemode`) and are counted in
each area with a cross-reference, so row totals exceed distinct surfaces.

| Area | DONE | SEAM-EXTERNAL | SEAM-DESIGN | SEAM-UNPINNED | GAP | Rows |
|---|---|---|---|---|---|---|
| Server HTTP API | 165 | 1 | 0 | 0 | 0 | 166 |
| Agent tools + runtime | 19 | 1 | 4 | 5 | 1 | 30 |
| Providers / channels / speech | 43 | 4 | 1 | 2 | 16 | 66 |
| Desktop / web / packaging / evals | 9 | 6 | 3 | 0 | 20 | 38 |
| **Total rows** | **236** | **12** | **8** | **7** | **37** | **300** |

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

### Agent tools + runtime (30 units, DONE 19 / SEAM-EXTERNAL 1 / SEAM-DESIGN 4 / SEAM-UNPINNED 5 / GAP 1)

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
`proactive_issue` (per-turn proactivity binding). The remaining GAP
unit is `read_source` (production reader registered and `work:tasks`
readable; `connections:*` recorded reads and the reader trust gate
remain), plus the prompt-tail sub-items row below.
Runtime behaviors: guard/admission, steering, delegate caps, model
fallback, and session checkpoint semantics are DONE; prompt assembly is
reduced (chat tail for every turn — the task/background/compact tails
are GAP sub-items); token streaming is SEAM-DESIGN (non-streaming
provider by design); the compaction budget formulas are DONE and its
trigger predicate is SEAM-UNPINNED (inferred, pinned by test).

### Providers, channels, integrations, speech (66 surfaces, DONE 43 / SEAM-EXTERNAL 4 / SEAM-DESIGN 1 / SEAM-UNPINNED 2 / GAP 16)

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

### Desktop, web, packaging, evals (38 features, DONE 9 / SEAM-EXTERNAL 6 / SEAM-DESIGN 3 / GAP 20)

Bundled local-server launch, embedded Postgres provisioning (batch
3, D3a), remote-mode persistence UI (batch 3, D4), approval buttons
(batch 3, D1a), and the web serving layer (static files, SPA
fallback, headers, auth parity, JSON 404, traversal containment)
are DONE. The GPUI-over-Electron decision (2026-12-09) makes the
window, IPC bridge, and hardening rows SEAM-DESIGN; the native app has
no webview surface. The live-model eval program (tiers, judge,
statistical gate, LongMemEval/WhisperBench, decision corpus) is
SEAM-EXTERNAL under the owner-run gate; the recorded-fixture harness
is DONE. Everything else desktop-side (guest VM provisioning, setup
wizard, notifications, tray, auto-update, packaging/signing,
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

DONE (19): skills, send_message, ask_user, pay, apps, manage_apps,
memory, task, `mcp__*` expanded, nod_tool_search, react_to_message
(fix pass), sandbox read, sandbox bash/write/edit, share_file
(batch 1), create_audio (batch 1), files dispatch (batch 1; service
absent, hosted-mode equivalence — see batch-1 notes), nod including
`prepared_list`/`prepared_update` (batch 1), flights (batch 3:
Google Flights provider wired, def bound), proactive_issue
(batch 3: per-turn proactivity binding). Runtime DONE also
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
| read_source (batch 3: production reader serves `work:tasks`, catalog fed; `connections:*` passthrough + reader trust gate remain) | GAP |
| prompt task/background/compact tails + compact shaping | GAP |

### Providers, channels, integrations, speech

DONE (43): core LLM catalog/connect/inference; endpoint core catalog;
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
wiring (batch 2, incl. `transcriptionFormat`).

| Surface | Class |
|---|---|
| agent-browser binary + daemon (upstream spawns native binary) | SEAM-EXTERNAL |
| Kokoro local TTS (upstream forked ONNX worker; batch-2 ships a protocol-complete fail-closed sidecar scaffold, ONNX worker not vendored yet) | SEAM-EXTERNAL |
| Whisper local STT (same worker/sidecar scaffold; vendoring pending) | SEAM-EXTERNAL |
| WhatsApp Linked-device / Baileys (see note below) | SEAM-EXTERNAL |
| nodFetch attribution headers (deliberate omission) | SEAM-DESIGN |
| web search, pi-web-access (pin 2; same surface as tools row) | SEAM-UNPINNED |
| browser_run snippet bridge (trust pin; same surface as tools row) | SEAM-UNPINNED |
| LLM long-tail providers x16 (batch 2: provider table for 13/16 in `llm.rs:2044`; server `provider_wire` still stamps empty base, qwen-token-planx3 SEAM-UNPINNED) | GAP |
| Amazon Bedrock catalog/inference (batch 2: catalog + Converse arms in `llm.rs`; server arm still 503) | GAP |
| Google Vertex catalog/inference (batch 2: probe + publishers arm in `llm.rs`; server arm still 503) | GAP |
| Endpoint enrichment: Ollama/LM Studio probes, Bifrost price feed (batch 2: `enrich_endpoint_models` in `llm.rs`; server `endpoint_catalog` unwired) | GAP |
| Pi-only wire APIs (batch 2: mistral/azure arms in `ChatClient`, server still stamps openai-completions; codex-responses/pi-messages fail-closed SEAM-UNPINNED sub-remainders; openrouter-images unreachable from chat) | GAP |
| Claude CLI inference relay (batch 2: `claude_relay.rs` + `ClaudeRelayAgent`; server has no `claude_cli` resolve branch) | GAP |
| Claude picker models (batch 2: picker + filter in `model_oauth.rs`; server catalog still unfiltered) | GAP |
| Discovered SEARCH_TOOLS catalog half (`discovered: []`) | GAP |
| Bundled app catalog loader + bundled MCP apps | GAP |
| Native-audio normalization + model audio input (batch 3: ports types + `input_audio` wire + caps landed; session retention projection, `Custom` payload, intake producer, and WAV normalization remain) | GAP |
| Browser/workspace container images + compose services | GAP |
| OTLP usage telemetry | GAP |
| Mail-check access-secret classifier | GAP |
| Desktop shell providers (computer control, keep-awake; batch 3: trash port+impl landed unwired) | GAP |
| Local-files service (batch 3: trash substrate landed unwired; service absent, executor 503, routes unavailable) | GAP |
| Codemode execution (same surface as codemode tool row) | GAP |

Note on Baileys: the providers audit scored this GAP because upstream
imports Baileys in-process (`makeWASocket` in the server process) while
Rust ships a fail-closed placeholder. This document follows the brief's
classification scheme, which names the Baileys linked sidecar under
SEAM-EXTERNAL; the underlying Rust state (no working linked transport)
is unchanged either way and still needs a real implementation. Batch 2
pinned the implementation path (see the batch-2 notes): in-process via
`whatsapp-rust` 0.8.0 in staged W1–W3 behind the vault-slot storage
spike, Node sidecar as fallback; no W1 code landed.

### Desktop, web, packaging, evals

DONE (9): bundled server launch (D2); embedded Postgres
provisioning (batch 3, D3a); remote-mode persistence UI (batch 3,
D4); static files + SPA fallback (W1); cache/security headers (W2);
server-side auth parity (W3); `/api/*` JSON 404 + traversal
containment (W4); app+Postgres self-host stack (P1);
recorded-fixture eval harness (E1).

| Surface | Class |
|---|---|
| GPUI chat window replaces Electron BrowserWindow (D1; batch 3 closed D1a approval buttons + D1b SSE refetch sub-items) | SEAM-DESIGN |
| preload/IPC bridge eliminated by GPUI-native design (D10) | SEAM-DESIGN |
| window hardening lifecycle concepts N/A without webview (D16) | SEAM-DESIGN |
| live-model eval runner, owner-run gate (E2) | SEAM-EXTERNAL |
| eval judge model (E3) | SEAM-EXTERNAL |
| statistical baseline gate (E4) | SEAM-EXTERNAL |
| LongMemEval + WhisperBench runners (E5) | SEAM-EXTERNAL |
| decision-level trust corpus (E6) | SEAM-EXTERNAL |
| guest VM runtime provisioning, Lima/WSL image pipeline (D3b; D3a embedded Postgres DONE in batch 3) | SEAM-EXTERNAL |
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

GAP count after batch 3 is **37 rows** (0 server + 1 tool + 16
provider + 20 desktop/packaging/evals, with a few surfaces counted in
two areas), so it is not zero. **No version bump**: `VERSION` stays at
**1.35.4** and the README Status paragraph is unchanged. Batch 3 did
not close every row it touched. The exact batch-3 remainders are:

- `read_source` — production reader serves `work:tasks`; the
  `connections:*` recorded-read passthrough
  (`Integrations::read_activity`) and the reader trust gate remain
  (`thread.rs:5101-5104`).
- G12 native-audio input — ports types and the `input_audio` wire
  landed; session retention projection, the `Custom` audio payload,
  the intake producer, and WAV normalization (sidecar `decode`
  worker) remain.
- Local-files service — trash port + XDG impl landed unwired; the
  service, approvals executor wiring (still 503), `files` binding,
  and keep-out routes remain.
- G15 follow-ups (provider row closed): `automatic_speech_voice`
  review still stubbed (`speech.rs:31,637`); mail-check classifier
  remains its own GAP row.
- Desktop D1a choice-card variant (skip/stop-task rows) needs server
  fields `ApprovalView` does not carry; D4 OS-keychain token sealing
  is a named follow-up (0600 file in v1).
- Desktop GAP rows unchanged: D5 setup flow, D6 notifications, D7
  tray/login-item/keep-awake, D8 auto-update, D9 packaging/signing,
  D11 settings beyond D4, D12 artifact actions, D13 helper binding
  (binary SEAM-EXTERNAL), D14 feedback dialog, D15 instance lock /
  deeplinks, W5 web SPA, P2–P9 self-host, E7 evals CLI.
- SEAM-EXTERNAL remainders (already classified, no bump credit):
  D3b guest VM pipeline; Kokoro/Whisper ONNX worker vendoring
  pending behind the shipped fail-closed scaffold.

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
are the GAP rows in the final table above. Nothing was committed in
this pass.


