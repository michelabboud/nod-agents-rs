# 03 — Architecture map, API and database inventory

## Codebase map (original → Rust target)

| Original | Responsibility | Rust target crate |
| --- | --- | --- |
| `src/shared/` | Browser-safe contracts (messages, configuration, models, trust, memory types) | `nod-shared` (serde types, no I/O) |
| `src/ports/` | Capability traits: `Agent`, `Computer`/`Workspace`, `IntegrationProvider`, `MessagingTransport`, `SpeechProvider`, `CredentialKeyStore`, `DecisionModel`, `MemoryCurator`, `FlightSearch`, `LinkPreviewProvider`, analytics/feedback/trace sinks, `PrivateObjectStore`, keep-awake/trash/desktop ports | `nod-ports` (traits + intent types + errors) |
| `src/providers/pi/` | Pi harness adapter: sessions, checkpoints, compaction policy, model catalog/fallback, usage, skills, Claude-CLI bridge, audio codec | Phase 1–3: Node sidecar behind `Agent` port. Phase 4: `nod-providers::pi` replaced by native harness in `nod-runtime` |
| `src/providers/docker/` | Workspace exec + artifact file programs + network sidecar scripts | `nod-providers::docker` via Bollard (Phase 4); CLI exec retained until then |
| `src/providers/container-browser/` + `agent-browser/` | Browser bridge/worker protocol over Unix socket; `agent-browser` binary driver; public-address SSRF guard | `nod-providers::browser` (Rust bridge/worker; same wire protocol, Phase 4) |
| `src/providers/composio/` | Composio ToolRouter client, proxy, downloads, identity, sent-mail readers | `nod-providers::composio` (plain HTTPS client, Phase 3) |
| `src/providers/chat-sdk/` | Telegram + WhatsApp Cloud + WhatsApp linked (Baileys) transports | `nod-providers::telegram` (raw Bot API over `reqwest`; teloxide rejected as stale), `::whatsapp` (HTTPS Cloud API, text/reaction-only inbound; linked mode sidecar until parity, Phase 3) |
| `src/providers/openai|elevenlabs|openrouter/` | Speech providers | `nod-providers::speech` over `reqwest` (Phase 3) |
| `src/providers/local-speech/` | Local Whisper/Kokoro via transformers.js workers; Spellophone phonemizer (GPL) | Sidecar process retained; native `whisper-rs` evaluated Phase 4 (no stable `ort`) |
| `src/providers/keychain|filesystem|environment/` | `CredentialKeyStore` implementations | `nod-providers::keystores` (`keyring` crate + env/file) (Phase 3) |
| `src/providers/discovered/` | Remote MCP/API/CLI transport + OAuth discovery | `nod-providers::discovered` (`rmcp` client + `oauth2`, Phase 3) |
| `src/providers/n8n|posthog|otlp/` | Feedback/onboarding/trace webhooks, PostHog analytics, OTLP telemetry | `nod-providers::telemetry` (reqwest + `opentelemetry`, Phase 3) |
| `src/providers/public-web/` | Link previews (icon/image/map tile) | `nod-providers::link_preview` (reqwest + SSRF guard, Phase 3) |
| `src/runtime/` | Turn loop, tools/codemode/tool-search, prompt assembly, browser-run diffing, time annotation | `nod-runtime` (Phase 4 native; sidecar-driven before) |
| `src/server/` | HTTP API, trust/vault/ledger policy, memory, schedules, proactivity, channels orchestration, composition root | `nod-server` (Axum binary; policy modules ported Phase 1–2) |
| `src/web/` | React client | Unchanged React build, served by Axum; Vite dev proxy in development |
| `src/apps/` | App definition JSON contracts + icons + guides | Data files, validated by `nod-server` at startup (Phase 1) |
| `desktop/` | Electron shell + embedded Postgres + packaging | Electron shell first (Phase 5a); Tauri 2 app behind flag (Phase 5b) |
| `evals/`, `tests/` | Eval harness; disposable-schema tests | `nod-evals` crate (Phase 6); Rust `testcontainers` suites per phase |

Import-boundary parity: the original's `check-architecture.mjs` table
(`web→web,shared`; `ports→ports,shared`; `runtime→runtime,ports,shared`;
`providers→providers,ports,shared`;
`server→server,ports,shared` + composition-only access to
runtime/providers) becomes Cargo's dependency graph. Vendor crates
(reqwest clients for Composio/Telegram/…, Bollard, teloxide) may appear
only in `nod-providers`; only `nod-server::composition` reads the
environment.

## HTTP API inventory

Base: `http://127.0.0.1:4310` (roughly 140 routes). All `/api` routes
require the owner key (header/cookie exchange via `POST /api/access`, or
the desktop per-launch token) except: verified webhooks at the literal
paths `/api/webhooks/composio`, `/api/webhooks/telegram`,
`/api/webhooks/whatsapp` (plus WhatsApp `GET` verification) — the
exemption is a fixed literal table, not a pattern, and must be pinned by
a test per provider id — well-formed OAuth callbacks, `POST /api/access`,
`GET /api/privacy`, and single-use app sign-in capability pages.
Responses are JSON; errors carry the specific cause (secret-redacted).
Route registration order is part of the contract (for example
`/api/schedules/ideas` must win over `/api/schedules/:id`, and
`/api/apps/mcp` over `/api/apps/:slug`). The `/api/events` SSE stream
sends an immediate refresh, a 15 s keepalive, and drops `working`
events. Grouped inventory (method + path):

- **System:** `GET /api/health`, `GET /api/desktop/status` (desktop
  only), `GET /api/configuration`, `GET /api/privacy`,
  `POST /api/access`, `GET /api/events` (SSE), `GET /api/session`.
- **Chat/state:** `GET /api/state`, `GET /api/messages`,
  `GET /api/messages/search`, `GET /api/messages/around/:id`,
  `POST /api/messages`, `POST /api/messages/audio`,
  `POST /api/messages/:id/reaction`, `POST /api/messages/:id/dismiss`,
  `POST /api/conversation/reset`,
  `POST /api/conversation/restart-context`, `POST /api/thread/stop`,
  `POST /api/interactions/:id/select`,
  `POST /api/interactions/:id/dismiss`.
- **Uploads/artifacts:** `POST /api/uploads`, `POST /api/uploads/renew`,
  `GET /api/artifacts`, `GET /api/artifacts/:id`,
  `GET /api/artifacts/:id/metadata`, `GET /api/artifacts/:id/versions`,
  `DELETE /api/artifacts/:id`.
- **Browser/handoff:** `GET /api/browser`, `GET /api/browser/screen`,
  `GET /api/browser-handoff/stream`,
  `POST /api/browser-handoff`, `POST /api/browser-handoff/done`,
  `POST /api/browser-handoff/frame-ack`,
  `POST /api/browser-handoff/save-login`,
  `POST /api/browser-handoff/navigate`.
- **Tasks:** `GET /api/tasks`, `GET /api/tasks/:id`,
  `PATCH /api/tasks/:id`, `PUT /api/tasks/:id/model`,
  `GET /api/tasks/:id/commands`, `POST /api/tasks/:id/stop`,
  `GET /api/tasks/:id/schedule-draft`.
- **Schedules:** `GET /api/schedules`, `POST /api/schedules`,
  `PATCH /api/schedules/:id`, `DELETE /api/schedules/:id`,
  `PUT /api/schedules/:id/model`, `POST /api/schedules/:id/preview`,
  `POST /api/schedules/:id/run`,
  `POST /api/schedules/:id/runs/:turnId/stop`, `GET /api/schedule-runs`,
  `POST /api/schedules/ideas` (client-side naming in web app).
- **Memory/personal:** `GET /api/memory`, `PATCH /api/memory`,
  `GET /api/memory/export`, `POST /api/memory/import`,
  `POST /api/memory/notes`, `PATCH /api/memory/notes/:area/:slug`,
  `DELETE /api/memory/notes/:area/:slug`,
  `POST /api/memory/notes/:area/:slug/archive`,
  `POST /api/memory/archive/restore`, `POST /api/memory/archive/forget`,
  `GET /api/memory/skills/:name/history`,
  `PATCH /api/memory/skills/:name`, `DELETE /api/memory/skills/:name`,
  `POST /api/memory/skills/:name/restore`, `GET /api/prepared/:id`,
  `GET /api/preferences` (via account/preferences routes),
  `GET /api/phone-offer`, `GET /api/sleep-notice`.
- **Vault/trust/usage:** `GET /api/vault`, `POST /api/vault`,
  `GET /api/vault/:id/details`, `GET /api/vault/:id/password`,
  `GET /api/vault/:id/card-number`, `GET /api/vault/:id/icon`,
  `PATCH /api/vault/:id`, `DELETE /api/vault/:id`,
  `POST /api/vault/import`, `GET /api/vault/activity`,
  `GET /api/payment-requests/:id`,
  `GET /api/payment-requests/:id/status`,
  `GET /api/trust`, `GET /api/trust/entries`,
  `GET /api/trust/entries/:id/steps`, `GET /api/trust/commands/:id`,
  `PUT /api/trust/limit`, `GET /api/trust/export`,
  `GET /api/usage/work`, `GET /api/turns/:id/trace`, `GET /api/traces`.
- **Apps/integrations:** `GET /api/apps`, `GET /api/apps/catalog`,
  `POST /api/apps/setup-status`, `POST /api/apps/setup-return`,
  `POST /api/apps/setup-cancel`, `GET /api/apps/catalog/:slug/icon`,
  `GET /api/apps/:id/icon`, `POST /api/apps/:slug/connect`,
  `GET /api/apps/callback`,
  `POST /api/apps/:slug/accounts/:connectionId/disconnect`,
  `POST /api/apps/connect/:capability`,
  `POST /api/apps/mcp`, `PATCH /api/apps/mcp/:service`,
  `GET /api/apps/discovery/:id`,
  `POST /api/apps/discovery/:id/instance`,
  `POST /api/apps/discovery/:id/authorize`,
  `POST /api/apps/discovery/:id/complete`.
- **Models:** `GET /api/models`, `POST /api/models/keys`,
  `GET /api/models/azure`, `POST /api/models/endpoints`,
  `PUT /api/models/selection`, `PUT /api/models/backups`,
  `PUT /api/models/routes`, `PATCH /api/models/connections/:id`,
  `POST /api/models/connections/:id/refresh`, `POST /api/models/oauth`,
  `GET /api/models/oauth/status/:attempt`, `DELETE /api/models/oauth/:attempt`,
  `POST /api/models/oauth/complete`, `GET /api/models/oauth/callback`.
- **Account/onboarding:** `POST /api/account/model-setup`,
  `PATCH /api/account`, `POST /api/account/survey-seen`,
  `POST /api/account/welcome`, `POST /api/onboarding/profile`,
  `POST /api/onboarding/updates-email`,
  `POST /api/onboarding/suggestions`.
- **Channels:** `GET /api/channels`, `GET /api/channel-settings`,
  `PATCH /api/channel-settings/:provider`,
  `POST /api/channel-settings/:provider/reconnect`,
  `POST /api/channel-settings/telegram/pairing`,
  `GET|POST|DELETE /api/channel-settings/whatsapp/pairing`,
  `POST /api/channel-settings/whatsapp/phone`,
  `POST /api/webhooks/:provider` (telegram/whatsapp; composio ingest at
  `/api/webhooks/composio`).
- **Speech:** `GET /api/speech`, `POST /api/speech/prepare`,
  `POST /api/speech/preview`, `POST /api/speech/voices/refresh`.
- **Computer/local files (desktop only):** `GET /api/computer-use`,
  `PATCH /api/computer-use`, `POST /api/computer-use/permission`,
  `DELETE /api/computer-use/keep-out`,
  `GET /api/local-files/keep-out`, `DELETE /api/local-files/keep-out`.
- **Feedback/misc:** `GET /api/feedback/context`, `POST /api/feedback`,
  `POST /api/feedback/report`, `GET /api/feedback/:id`,
  `POST /api/feedback/:id/retry`, `GET /api/feedback/drafts/:id`,
  `POST /api/feedback/drafts/:id/send`,
  `POST /api/link-preview/opened`.

Migration rule: routes move in the phase order of §05; Phase 0 ships
`/api/health` + `/api/configuration` only. Unknown `/api/*` returns 404
JSON; unknown non-API paths serve the SPA shell (original behaviour).

## Database inventory (PostgreSQL 17, 54 app tables + pg-boss schema)

The original creates tables with `CREATE TABLE IF NOT EXISTS` in module
`initialize*` functions (no migration framework). The Rust port keeps the
same DDL (applied by `sqlx` at startup in Phase 1) so a database is
shareable between implementations during the migration.

- **Core conversation:** `threads`, `turns` (lease + `fence_token`),
  `turn_events`, `model_call_traces`, `messages`, `approvals`,
  `card_offers`, `card_interactions`, `artifacts`, `audio_messages`,
  `preferences`, `nod_locks`.
- **Tasks/schedules:** `tasks`, `schedules`, `schedule_runs`,
  `schedule_ideas`, `first_briefs`.
- **Vault/payments:** `vault_entries`, `vault_cards`, `vault_key_check`,
  `vault_uses`, `vault_activity`, `vault_app_grants`, `vault_payments`.
- **Integrations:** `app_connections`, `app_setup_completions`,
  `app_setup_links`, `integration_events`, `integration_identities`,
  `discovered_connections`, `discovered_connection_proposals`.
- **Channels:** `channel_settings`, `channel_sessions`,
  `channel_session_keys`, `channel_inbox`, `channel_outbox`,
  `channel_poll_offsets` (Telegram polling cursors, created by the
  chat provider), `chat_verification_submissions`,
  `chat_verification_questions`.
- **Models/usage:** `model_connections`, `model_settings`,
  `model_usage` (sole cost ledger), `app_actions`, `spending_limits`,
  `preparation_reservations`.
- **Memory/proactivity:** `proactive_issues`, `proactive_closures`,
  `proactive_sources`, `proactive_evidence`, `analytics_task_categories`
  (memory notes themselves live as `MEMORY.md` in `private_objects`).
- **Account/feedback/misc:** `account_settings`,
  `onboarding_suggestions`, `feedback_drafts`, `feedback_submissions`,
  `private_objects` (versioned object store: artifacts, Pi session
  transcripts `.jsonl`, `memory/MEMORY.md`).

Queues: pg-boss `thread-drain` (turns), scheduler jobs, and memory/
schedule timers. The Rust worker claims over the same `turns` rows, so
no pg-boss schema compatibility is required — only `turns` semantics
(queued → running with lease/fence → terminal statuses
`completed|failed|waiting`, `withdrawn`, `context_exhausted`). Note the
original claim is a blocking `FOR UPDATE` transaction under a
single-concurrency sequential drain (see §02 W1); whether the Rust
worker replicates that blocking behaviour or deliberately changes it
(`SKIP LOCKED`) is an explicit Phase 1 decision with claim-matrix tests.

## Configuration (composition-only env reads)

Server env (`.env.example`): `PORT` (4310), `NOD_HOST`, `NOD_DATA_ROOT`,
`DATABASE_URL`, `DATABASE_POOL_MAX` (12), `LLM_PROVIDER`/`LLM_MODEL` +
keys for the 40 API-key providers, `NOD_TRUST_MODEL`, TTS/STT
model+voice, `NOD_VAULT_KEY`,
container names, analytics/OTEL/feedback toggles, Telegram/WhatsApp
settings. Desktop mode adds `NOD_DESKTOP=true`, `NOD_DESKTOP_OWNER_ID`,
`NOD_DESKTOP_AUTH_TOKEN`, absolute `NOD_DATA_ROOT`/`NOD_WEB_ROOT`.
The Rust `composition.rs` is the only module reading these (plus
`dotenvy` loading), mirroring the original rule.
