# 05 — Migration plan

Principle: **parity before optimisation.** Each phase ports behaviour
behind the original port boundaries, proves it with fixtures captured
from the TypeScript implementation, and only then deletes the Node
counterpart for that subsystem. The database schema and HTTP API never
fork: one PostgreSQL database and one API shape serve old and new code
throughout, so rollback is always "run the other binary".

## Sidecar policy (what stays Node, and when it dies)

Three components have no mature stable Rust equivalent today. They run
as local sidecar processes behind the same ports, speaking the existing
wire protocols, until their removal criteria are met:

| Sidecar | Interface | Removal criteria |
| --- | --- | --- |
| Pi agent harness (`pi-coding-agent`) | stdio JSON-RPC matching `src/ports/agent.ts` schemas | Native harness passes the eval subset (Phase 4 exit) incl. compaction/checkpoint fixtures |
| WhatsApp linked device (Baileys) | Existing `MessagingTransport` events over local socket/stdio | Proven Rust linked-device stack **or** an explicit product decision to drop linked mode |
| Local speech models + GPL phonemizer | Worker protocol (job JSON over stdio/IPC) | `ort` ships stable + Kokoro parity fixtures pass; phonemizer remains a separate process regardless (licence) |

Sidecars never see provider keys (same rule as containers) and are
launched only by the composition root.

## Phases

### Phase 0 — Scaffold and parity harness *(this slice)*

- Rust workspace mirroring the import boundaries (`nod-shared`,
  `nod-ports`, `nod-runtime`, `nod-providers`, `nod-server`).
- `nod-server` boots, reads configuration only in `composition.rs`,
  answers `GET /api/health` (real `SELECT 1`, 503 with redacted cause
  when the database is unreachable) and `GET /api/configuration`
  (unconfigured default, field-for-field the TS `Configuration`).
- Local `docker-compose.yaml` Postgres on the original port
  (`127.0.0.1:54329`), `cargo fmt/clippy/test` CI, this documentation.
- **Exit:** `cargo test --workspace` green; health parity test against a
  disposable Postgres passes (live check reported separately from unit
  tests, per upstream testing rules).

### Phase 1 — Server core parity

> **Status (0.2.0): Phase 1a landed.** Core schema init (threads, turns,
> messages, turn events, traces, preferences, locks, private objects),
> access control with literal exemption table, `/api/state`,
> `/api/messages`, `/api/thread/stop`, `/api/events` SSE, transactional
> intake with burst coalescing, bounded claim worker, and fenced stub
> settlement are implemented and live-verified. **Phase 1b remains:**
> remaining domain tables, uploads/artifacts, rate limiting
> (120/min on message POST), full Origin/fetch-site checks, account/
> session routes, and read-only retry + lease sweep.

- Apply the full original DDL (all tables/indexes in §03) idempotently
  at startup via SQLx; bind `owner_id` scoping on every query.
- Auth: access-key exchange (`POST /api/access`), desktop per-launch
  token, webhook/callback exemptions, host/origin checks.
- Chat core: `/api/state`, messages CRUD/search/around, reactions,
  dismiss, reset/restart-context, stop; `withTurnLock` equivalent
  (`nod_locks` row `thread:{owner}` + fence token transactions);
  thread-drain worker replicating the bounded original semantics
  (`localConcurrency: 1`, sequential drains, blocking `FOR UPDATE`
  claim, future-head session block) — or an explicitly accepted,
  claim-matrix-tested change to `SKIP LOCKED`; SSE `/api/events`
  (immediate refresh, 15 s keepalive, `working` dropped).
- **Oracle freeze before schedule cutover:** differential cron tests
  against live pg-boss 12 `previewSchedule` (DOM/DOW OR rule, DST
  gap/ambiguity, from-exclusivity) must pass before schedules move;
  freeze Jev vectors, Vault AAD-unicode fixtures, memory goldens and
  the claim matrix from the TS implementation in the same step.
- Uploads/artifacts + `private_objects` store; app-definition loading
  and validation (`src/apps/**` contracts).
- **Exit:** disposable-schema integration tests replay TS fixtures for
  state/messages/approvals read paths; fence refusal after stop/lease
  expiry covered; no live model/account calls in CI.

### Phase 2 — Domain policy (trust, Vault, ledger, memory, schedules)

- Trust check + approvals lifecycle (bound confirmations, uncertain
  semantics, chat-answer classifiers) behind the `DecisionModel` port
  (HTTP decision calls; JEV local classifier ported after parity).
- Vault: AES-256-GCM byte-compatible seal/open (`aes-gcm`), key stores
  (env/file first, platform keychain next), private-entry browser
  contract, payments + spending limits, `model_usage` ledger writes.
- Memory notes/skills endpoints + curator calls; preferences; tasks and
  schedules CRUD/preview/run/stop with the scheduler loop.
- **Exit:** cross-decrypt fixtures pass **both directions** (TS-sealed
  values open in Rust and vice versa); trust-decision fixture corpus
  (quote verification, rule precedence, background refusal) green;
  ledger totals match TS-computed expectations.

### Phase 3 — Providers (native HTTP)

- Integrations: Composio HTTPS client (catalog, connect/OAuth callback,
  tool search/execute, downloads, identity, sent-mail readers), discovered
  connections via `rmcp` client + OAuth, mail-check privacy screen.
- Channels: Telegram via raw Bot API over `reqwest` (polling offsets
  advance only after acceptance), WhatsApp Cloud via `reqwest`
  (text/reaction-only inbound preserved); channel settings/pairing
  endpoints; linked-WhatsApp sidecar behind the transport port, with a
  `whatsapp-rust` spike before any native claim.
- Speech cloud (OpenAI/ElevenLabs/OpenRouter), link previews, flights,
  keychain store via `keyring`, PostHog analytics, n8n
  feedback/trace/onboarding webhooks, OTLP telemetry.
- **Exit:** `wiremock` contract tests for every provider edge; SSRF
  guard tests (private/reserved/rebind addresses refused); channel
  delivery fixtures (approval buttons, reactions, media caps).

### Phase 4 — Agent runtime and computer (native)

- Native runtime behind the `Agent` port (own trait over `reqwest`;
  `genai`/`rig-core`/`async-openai` compared in a spike, none
  load-bearing): Pi-session equivalents (saved transcripts in
  `private_objects`, >8 MB rebase), compaction policy (65,536-token
  thresholds, checkpoint repair with exact upstream math), tool
  definitions + codemode + tool-search, turn guard (5-failure cutoff
  with a **fresh** tracker per delegate; delegate cap of 6 counts
  stop-check evaluations, not tool calls), time annotation for
  untrusted results.
- Browser: Rust bridge/worker speaking the existing container protocol
  (Unix socket, same action schemas), still driving the `agent-browser`
  binary; handoff streaming endpoints.
- Workspace via `bollard`: exec, artifact transfer programs replaced by
  API-level streaming with the same symlink/size guards; network
  sidecar behaviour preserved.
- Pi sidecar removed when the eval subset below passes; WhatsApp-linked
  and local-speech sidecars unaffected.
- **Exit:** capability evals (manual, live-model, reported separately)
  match the TS baseline on the agreed scenario subset; zero unsafe
  actions on the trust fixture corpus; context/compaction fixtures
  (cold-cache pruning, screenshot pruning) green.

### Phase 5 — Web serving and desktop

- Axum serves the React build (`ServeDir` + SPA fallback, `/api/*` 404
  JSON wins); development mode reverse-proxies to Vite like the
  original middleware, with the same `fs.deny` set.
- Desktop 5a: Electron shell unchanged, pointed at the Rust server
  (desktop-mode env contract + readiness messages preserved).
- Desktop 5b: Tauri 2 application (`tauri` 2.13.0) with embedded
  Postgres lifecycle, tray/notifications/updater parity; Electron
  removed only after all three OS builds pass release smoke tests.
- **Exit:** desktop install/update/uninstall smoke per OS; screenshot
  visual check of the five core pages (chat, tasks, vault, memory,
  browser) at desktop and narrow widths.

### Phase 6 — Evals, self-host and release

- Port the eval harness (`nod-evals`, `clap`): scenarios, judge, gate,
  LongMemEval/WhisperBench runners — scenario JSON stays compatible.
- Self-host bundle: multi-stage Rust Dockerfiles (via `cargo-chef`),
  Compose + Caddy parity, backup/restore scripts.
- Remove remaining sidecars whose criteria are met; document any that
  remain and why.
- **Exit:** `pnpm --dir evals`-equivalent gate green on the agreed
  subset; self-host install from a clean machine reaches `/api/health`
  `{ok:true}`; release notes credit n8n GmbH and upstream components.

## Parity testing strategy (carried over from upstream rules)

- Synthetic data + disposable database schemas only; never reset a real
  local database; never call live models/accounts/recipients from tests.
- Fixtures are generated **by the TypeScript code** (golden files:
  Vault ciphertexts, trust decisions, API responses, turn transcripts)
  and asserted by Rust — the oracle is independent of the port.
- Report unit fixtures, UI checks and live evals as separate lines,
  exactly as upstream requires.
- Tests that would catch real regressions only: harness (turns, fences,
  reset), sandbox isolation, approvals/Vault fencing, owner isolation,
  channel/schedule delivery. No tautological or copy/CSS tests.

## Risks and open questions

1. **Pi parity is the long pole.** Checkpoint repair, overflow
   compact-and-retry and codemode semantics are subtle; the Phase 4
   spike must budget a `rig-core` vs hand-rolled-on-`genai` comparison
   behind the `Agent` port before committing.
2. **No load-bearing LLM framework.** `genai` is solo-maintained with
   an alpha line; `rig-core` needs Rust 1.97.1 and churns pre-1.0. The
   Phase 4 spike compares both plus hand-rolled `reqwest` behind the
   `Agent` port; provider quirks stay in `nod-providers::llm` so the
   loser costs nothing to remove.
3. **WhatsApp linked mode** may never have a Rust equivalent; the
   sidecar is acceptable indefinitely, but packaging must keep it
   optional and clearly licensed (upstream Baileys path).
4. **`ort` instability** blocks native local speech; the sidecar covers
   it, and `whisper-rs` offers a partial STT-only escape hatch.
5. **Desktop signed updates** (notarisation, NSIS, Flatpak) are
   release-engineering heavy; hence Electron-first in Phase 5.
6. **pg-boss cron parity is gating, not routine.** All cron validation
   and next-fire math delegates to pg-boss 12 `previewSchedule`;
   `missedFires` assumes strictly advancing output. Differential tests
   against live pg-boss (DOM/DOW, DST, from-exclusivity) gate the
   schedule cutover (Phase 1 oracle freeze).
7. **Drain semantics can silently change behaviour.** Replacing the
   single-concurrency sequential drain + blocking claim with a
   `SKIP LOCKED` pool changes blocking, ordering and duplicate-wake
   behaviour. Replicate first; optimise only with the claim matrix
   green.
8. **Parity traps with no second oracle:** JS `JSON.stringify` AAD
   escaping vs Rust `serde_json` for Vault bindings with quotes/
   unicode; tldts public-suffix parity for credential origins; Jev
   `Math.fround` staging vs Rust `f32`; `Intl.Segmenter` behaviour in
   memory/trust facts. Each needs golden vectors from the TS code.

## Decisions needed from the owner

- WhatsApp Cloud: preserve text-only inbound, or deliberately extend
  to media (a product change, not a migration detail)?
- Webhook auth exemption: pin the literal three-path table (current
  behaviour) or generalise to verified provider ids?
- Drain worker: replicate bounded blocking semantics, or accept the
  `SKIP LOCKED` optimisation at cutover?
- Desktop end state: Tauri 2 replacement, or Electron shell retained?
- GPL phonemizer: permanent sidecar process, or a future Rust G2P
  replacement (quality risk per language)?

## Non-goals

- Rewriting the React client in a Rust frontend framework (Leptos/Yew/
  Dioxus) — explicitly deferred; the client contract is the API.
- Rewriting the Astro docs site.
- Changing the trust model, Vault format, schema or API shape for
  Rust-idiomatic preferences. Parity first; optimise inside the seams.
