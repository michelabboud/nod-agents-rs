# 03 — Architecture map, API and database inventory

## Codebase map

[ARCHITECTURE.md](../ARCHITECTURE.md) shows the seven workspace crates and their
Cargo dependencies. The table maps the upstream directories to the Rust code.

| Original | Responsibility | Rust implementation |
| --- | --- | --- |
| `src/shared/` | Wire contracts for messages, settings, and agent operations | `nod-shared` |
| `src/ports/` | Runtime and provider interfaces | `nod-ports` |
| `src/providers/pi/` | Sessions, compaction, model access, and Claude relay | `nod-runtime`; `nod-providers::llm`, `model_oauth`, and `claude_relay` |
| `src/providers/docker/` | Workspace commands and files | `nod-providers::workspace` via `docker exec`; the workspace image also ships the standalone `nod-artifacts` command |
| `src/providers/container-browser/` | Browser bridge and worker | `nod-providers::browser`; the external worker still uses `agent-browser` |
| `src/providers/composio/` | App catalog, tool calls, downloads, identity, and activity | `nod-providers::composio`, `composio_provider`, `composio_files`, and `composio_activity` |
| `src/providers/chat-sdk/` | Telegram and WhatsApp | `nod-providers::telegram`, `whatsapp`, and the linked-device adapter using `whatsapp-rust` |
| `src/providers/openai/`, `elevenlabs/`, `openrouter/` | Hosted speech providers | `nod-providers::speech` |
| `src/providers/local-speech/` | Local Whisper and Kokoro worker | External worker protocol. The [included sidecar](../crates/nod-server/sidecars/local-speech/README.md) is a scaffold |
| Upstream key stores | Credential key storage | `nod-providers::key_stores`; environment, Linux file, and macOS Keychain stores |
| `src/providers/discovered/` | Remote Model Context Protocol (MCP), HTTP, and command-line integrations | `nod-providers::discovered`; `rmcp` client, legacy server-sent events, and OAuth discovery |
| `src/providers/n8n/`, `posthog/`, `otlp/` | Feedback, analytics, and telemetry delivery | `nod-providers::n8n`, `posthog`, and `otlp`; server composition disables upstream delivery |
| `src/providers/public-web/` | Public link previews | `nod-providers::public_web` |
| `src/runtime/` | Turn loop, tools, prompt assembly, and session handling | `nod-runtime`; `nod-server` wires tools to policy and providers |
| `src/server/`, `src/apps/` | HTTP endpoints, policy, storage, and app catalog | `nod-server` |
| `src/web/` | React client | Built from the pinned upstream checkout and served from `NOD_WEB_ROOT` |
| `desktop/` | Desktop app and local server launcher | `nod-desktop`, a native GPUI app, with [packaging scripts](../crates/nod-desktop/packaging/README.md) |
| `evals/`, `tests/` | Evaluations and integration tests | `nod-server::evals`, the `nod-evals` binary, and Cargo tests |

## HTTP API inventory

The local server defaults to `http://127.0.0.1:4310`.
Most API routes require an access-key cookie, a configured bearer token,
or a desktop per-launch token. [Server route registration](../crates/nod-server/src/lib.rs)
and the [access middleware](../crates/nod-server/src/access.rs) define the
exceptions, including health, access exchange, privacy, OAuth callbacks,
capability links, and channel and integration webhooks. Webhook handlers
apply their own verification.
The `/api/events` server-sent event stream sends an immediate refresh and a
15-second keepalive.

Main route groups (method and path):

- **System:** `GET /api/health`, `GET /api/desktop/status` (desktop
  only), `GET /api/configuration`, `GET /api/privacy`,
  `POST /api/access`, `GET /api/events` (SSE), `GET /api/session`.
- **Chat/state:** `GET /api/state`, `GET /api/messages`,
  `GET /api/messages/search`, `GET /api/messages/around/:id`,
  `POST /api/messages`, `POST /api/messages/audio`,
  `POST /api/messages/:id/reaction`, `POST /api/messages/:id/pass`,
  `POST /api/messages/:id/dismiss`,
  `POST /api/conversation/reset`,
  `POST /api/conversation/restart-context`, `POST /api/thread/stop`,
  `POST /api/interactions/:id/select`,
  `POST /api/interactions/:id/dismiss`.
- **Bots:** `POST /api/bots`, `PATCH|DELETE /api/bots/:id`,
  `GET /api/bots/:id/messages`.
- **Uploads/artifacts:** `POST /api/uploads`, `POST /api/uploads/renew`,
  `POST /api/artifacts/upload`, `POST /api/artifacts/renew`,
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
  `GET /api/schedules/ideas`.
- **Memory/personal:** `GET /api/memory`, `PATCH /api/memory`,
  `GET /api/memory/export`, `POST /api/memory/import`,
  `POST /api/memory/notes`, `PATCH /api/memory/notes/:area/:slug`,
  `DELETE /api/memory/notes/:area/:slug`,
  `POST /api/memory/notes/:area/:slug/archive`,
  `POST /api/memory/archive/restore`, `POST /api/memory/archive/forget`,
  `GET /api/memory/skills/:name/history`,
  `PATCH /api/memory/skills/:name`, `DELETE /api/memory/skills/:name`,
  `POST /api/memory/skills/:name/restore`, `GET /api/prepared/:id`,
  `GET|PATCH /api/preferences`, `POST /api/phone-offer`,
  `GET|POST /api/sleep-notice`, `POST /api/sleep-notice/seen`.
- **Skills:** `POST /api/memory/skills`, `POST /api/memory/skill-archive/restore`,
  `POST /api/memory/skill-archive/forget`,
  `GET /api/memory/added-skills/local`, `POST /api/memory/added-skills`,
  `POST /api/memory/added-skills/preview`,
  `POST /api/memory/added-skills/:name/confirm`,
  `DELETE /api/memory/added-skills/:name`. See
  [added_skills.rs](../crates/nod-server/src/added_skills.rs) and
  [learned_skills.rs](../crates/nod-server/src/learned_skills.rs).
- **Vault/trust/usage:** `GET /api/vault`, `POST /api/vault`,
  `POST /api/vault/:id/details`, `POST /api/vault/:id/password`,
  `POST /api/vault/:id/card-number`, `GET /api/vault/:id/icon`,
  `PATCH /api/vault/:id`, `DELETE /api/vault/:id`,
  `POST /api/vault/import`, `GET /api/vault/activity`,
  `GET|POST /api/payment-requests/:id`,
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
  `GET|POST /api/apps/connect/:capability`,
  `POST /api/apps/mcp`, `PATCH /api/apps/mcp/:service`,
  `GET /api/apps/discovery/:id`,
  `POST /api/apps/discovery/:id/instance`,
  `POST /api/apps/discovery/:id/authorize`,
  `POST /api/apps/discovery/:id/complete`.
- **Models:** `GET /api/models`, `POST /api/models/keys`,
  `GET /api/models/azure`, `POST /api/models/endpoints`,
  `PUT /api/models/selection`, `PUT /api/models/backups`,
  `PUT /api/models/routes`, `DELETE /api/models/connections/:id`,
  `POST /api/models/connections/:id/refresh`, `POST /api/models/oauth`,
  `GET /api/models/oauth/status/:attempt`, `DELETE /api/models/oauth/:attempt`,
  `POST /api/models/oauth/complete`, `GET /api/models/oauth/callback`.
- **Account/onboarding:** `POST /api/account/model-setup`,
  `PATCH /api/account`, `POST /api/account/survey-seen`,
  `POST /api/account/welcome`, `POST /api/onboarding/profile`,
  `POST /api/onboarding/updates-email`,
  `POST /api/onboarding/suggestions`.
- **Channels:** `GET /api/channels`, `GET /api/channel-settings`,
  `PUT|DELETE /api/channel-settings/:provider`,
  `POST /api/channel-settings/:provider/reconnect`,
  `POST /api/channel-settings/telegram/pairing`,
  `GET|POST|DELETE /api/channel-settings/whatsapp/pairing`,
  `POST /api/channel-settings/whatsapp/phone`,
  `GET|POST /api/webhooks/telegram`,
  `GET|POST /api/webhooks/whatsapp`, and the integration webhook
  `POST /api/webhooks/composio` when that integration is configured.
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

After access checks, the router returns a JSON 404 for unknown API paths. The
[web router](../crates/nod-server/src/web.rs) serves static files and
uses the single-page application entry point for browser navigation.

## Database inventory

The [schema initializer](../crates/nod-server/src/db.rs) applies the
PostgreSQL schema at startup. It records migrations and includes
Rust-specific state such as `session_appends`, `nod_jobs`, and
`nod_job_schedules`. These groups summarize application state.

- **Core conversation:** `threads`, `turns` (lease + `fence_token`),
  `turn_events`, `model_call_traces`, `messages`, `approvals`,
  `card_offers`, `card_interactions`, `artifacts`, `audio_messages`,
  `preferences`, `nod_locks`, `session_appends`.
- **Bots:** `bots` and bot references on messages, turns, and other records.
- **Tasks/schedules:** `tasks`, `schedules`, `schedule_runs`,
  `schedule_ideas`, `first_briefs`.
- **Vault/payments:** `vault_entries`, `vault_cards`, `vault_key_check`,
  `vault_uses`, `vault_activity`, `vault_app_grants`, `vault_payments`.
- **Integrations:** `app_connections`, `app_setup_completions`,
  `app_setup_links`, `integration_events`, `integration_identities`,
  `discovered_connections`, `discovered_connection_proposals`.
- **Channels:** `channel_settings`, `channel_sessions`,
  `channel_session_keys`, `channel_inbox`, `channel_outbox`,
  `channel_poll_offsets` (polling cursors), `chat_verification_submissions`,
  `chat_verification_questions`.
- **Models/usage:** `model_connections`, `model_settings`,
  `model_usage` (usage ledger), `app_actions`, `spending_limits`,
  `preparation_reservations`.
- **Memory/proactivity:** `proactive_issues`, `proactive_closures`,
  `proactive_sources`, `proactive_evidence`, `analytics_task_categories`
  (memory notes themselves live as `MEMORY.md` in `private_objects`).
- **Account/feedback/misc:** `account_settings`,
  `onboarding_suggestions`, `feedback_drafts`, `feedback_submissions`,
  `browser_cleanup_pending`, and `schema_migrations`.
- **Skills and private objects:** `added_skills`, `added_skill_drafts`,
  and `private_objects`, the versioned store for artifacts, JSON Lines
  session logs, and memory.

The [turn worker](../crates/nod-server/src/thread.rs) uses leases and
fence tokens on `turns`. The [background job worker](../crates/nod-server/src/jobs.rs)
uses `nod_job_queues`, `nod_jobs`, and `nod_job_schedules`.

## Configuration

The [development environment template](../.env.example) covers the
server, desktop launcher, integrations, and tests. The server's
[configuration loader](../crates/nod-server/src/composition.rs) reads
`.env` plus the process environment. Provider and tool setup in
[main.rs](../crates/nod-server/src/main.rs) reads additional settings.

- The development server binds to `127.0.0.1:4310` by default. Set
  `NOD_HOST` and `PORT` to change it. Set `DATABASE_URL` for PostgreSQL
  and `DATABASE_POOL_MAX` for the connection limit (default 12).
- `NOD_DATA_ROOT` defaults to `.local` and `NOD_WEB_ROOT` to `dist/web`.
  Set `NOD_PUBLIC_URL` when using a public HTTPS origin. Set
  `NOD_AUTH_TOKEN` to accept a bearer token. Without it, local browser
  sign-in uses the access key.
- The desktop launcher sets `NOD_DESKTOP=true`, `NOD_DESKTOP_OWNER_ID`,
  and `NOD_DESKTOP_AUTH_TOKEN` for its server. See the
  [desktop decision](desktop-decision.md) for local and remote modes.
- Configure model credentials through the app. The environment template
  lists provider, container, and speech settings. Set `NOD_DOCS_ROOT` to
  make a local documentation corpus available to the documentation tools.
  Export `OTEL_EXPORTER_OTLP_ENDPOINT` in the server process environment to
  enable OpenTelemetry usage export. The server initializes this exporter
  before loading `.env`.
- Public deployment uses the separate
  [self-host environment template](../deployment/self-host/.env.example).
