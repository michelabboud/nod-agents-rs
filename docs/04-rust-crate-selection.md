# 04 — Rust crate selection (latest stable, verified 2026-12-09)

Versions below were verified against the crates.io API (`max_stable_version`)
on 2026-12-09 with Rust 1.98.1 as the local toolchain. Policy: pin the
latest **stable** release in the workspace lockfile; pre-releases and
release candidates are never selected. Re-check before each phase bump;
`cargo deny` (0.22.3) gates advisories/licences in CI.

## Selected crates per subsystem

| Subsystem (original dep) | Rust choice | Latest stable | Why / rejected alternative |
| --- | --- | --- | --- |
| Runtime (Node event loop) | `tokio` 1.54.1 (`rt-multi-thread`, `sync`, `time`, `process`, `net`, `signal`) | 1.54.1 | Default async runtime; signals/process/unix sockets cover desktop+workers. |
| HTTP server (Fastify 5) | `axum` 0.8.9 + `tower-http` 0.7.1 (`fs`, `trace`, `cors`, `compression-gzip/brotli`) | axum 0.8.9, tower-http 0.7.1 | Tokio-team framework; extractors map cleanly to route handlers; Actix (4.20.0) rejected — actor model fights the turn/lease design, ecosystem momentum is with Axum. |
| Rate limiting (`@fastify/rate-limit`) | `tower-governor` 0.8.0 (over `governor` 0.10.4) | 0.8.0 | Tower-native; per-owner key generator mirrors `keyGenerator: ownerId`. |
| Multipart/uploads (`@fastify/multipart`) | Axum `multipart` extractor | (axum 0.8.9) | Same 1-file/5-field/file-size limits as the original registration. |
| SSE (`/api/events`) | `axum::response::Sse` + `tokio::sync::broadcast` | (axum 0.8.9) | Original uses a custom event bus → `events.ts` refresh; broadcast channel is the direct port. |
| Database (`pg` + raw SQL) | `sqlx` 0.9.1 (Postgres, runtime-tokio, rustls TLS, `json`, `time`, `uuid`) | 0.9.1 | Compile-time checked queries with offline cache; keeps raw-SQL port 1:1. SeaORM 2.0.4 **rejected**: ORM rewrite of ~54k lines of hand SQL risks silent semantic drift (fences, partial indexes, `jsonb` projections) for no parity gain. `tokio-postgres` rejected — no pool/macros parity. |
| Job queue (pg-boss) | Custom `SKIP LOCKED` drain over `turns` (Phase 1); `apalis` 1.3.0 only if a spike proves parity | apalis 1.3.0 | pg-boss has no Rust port. The queue is one table + lease/fence semantics already in `turns`; a bespoke 100-line claim loop is easier to verify than bending a generic framework around fence tokens. |
| Serialisation (JSON everywhere) | `serde` 1.0.230 + `serde_json` 1.0.157, camelCase wire format | 1.0.230 / 1.0.157 | Wire parity with TS contracts (`llmReady`, timestamps ISO strings). `time` 0.3.55 is the storage time type (SQLx); `chrono` 0.4.45 only where formatting needs it. |
| Schemas (Zod + TypeBox) | `serde` derives for DTOs + `schemars` 1.2.3 (JSON Schema generation for tools/MCP/app contracts) + `validator` 0.21.0 for request validation | schemars 1.2.3 | TypeBox schemas become `JsonSchema` derives — one source for tool definitions and MCP. `garde` 0.23.0 rejected: derive-validator ergonomics are closer to Zod call sites being ported. |
| UUIDs (`node:crypto` randomUUID) | `uuid` 1.29.3 (`v4`, `serde`) | 1.29.3 | — |
| HTTP client (undici/fetch, provider SDKs) | `reqwest` 0.13.5 (rustls, `stream`, `multipart`, `socks` off by default) | 0.13.5 | One client with SSRF-guarded resolver for browser/web tools (public-address-only rule). Provider SDKs (Composio/PostHog/n8n webhooks) collapse to direct HTTPS calls. |
| LLM providers (Pi model catalog: 30+ providers) | `genai` 0.7.7 (stable; 0.8.0-alpha **rejected**) for native-protocol multi-provider chat + `async-openai` 0.43.0 where OpenAI-Responses fidelity matters | genai 0.7.7 | Widest native coverage (OpenAI/Anthropic/Gemini/xAI/Ollama/Groq/Bedrock/Vertex/Azure…). `rig-core` 0.47.2 **evaluated, deferred**: excellent agent ergonomics, but Nod needs Pi-exact session/checkpoint/compaction semantics first; revisit after the Phase 4 spike compares both behind the `Agent` port. |
| Agent harness (Pi coding-agent) | **Sidecar (Phases 1–3)** → native `nod-runtime` on `genai` (Phase 4) | — | No Rust equivalent of Pi's session store, compaction, codemode and tool-search extensions. Sidecar speaks the existing port schema over stdio JSON-RPC; removal criteria in §05. |
| MCP client (`@modelcontextprotocol/sdk`) | `rmcp` 3.13.0 (official Rust SDK; `client`, `transport-io`, `transport-streamable-http`) | 3.13.0 | Implements MCP 2026-07-28 + 2025-11-25 compatibility. `rust-mcp-sdk` 2.0.0 rejected — non-official, younger. |
| Docker workspace (`docker exec`) | `bollard` 0.22.0 (Docker Engine API) Phase 4; CLI exec retained in sidecar phase | 0.22.0 | Typed exec/attach/logs over the socket; container lifecycle + healthchecks become API calls instead of shell-outs. |
| Browser drive (`agent-browser` binary) | Keep `agent-browser` binary; Rust bridge/worker (`tokio` Unix socket, same protocol) Phase 4 | — | `agent-browser` is already a Rust binary upstream; `chromiumoxide` 0.9.1 **evaluated, deferred** — CDP-direct would rewrite snapshot/a11y semantics the trust check depends on. |
| Telegram (`chat` + adapter) | `teloxide` 0.17.0 (polling + webhook, `rustls`) | 0.17.0 | Mature typed Bot API client; callback/reactions/media map 1:1 to port types. |
| WhatsApp Cloud (`chat` adapter) | Direct HTTPS via `reqwest` (Cloud API) | reqwest 0.13.5 | Official API, webhook verification ported from `providers/chat-sdk`. |
| WhatsApp linked (Baileys/libsignal) | **Node sidecar retained** (Phases 1–5), behind `MessagingTransport` | — | No mature Rust linked-device implementation (Signal protocol + QR pairing + multi-device). Dropping linked mode is a product decision, not a migration optimisation; sidecar removal needs a proven Rust stack or an explicit product cut. |
| Speech cloud (OpenAI/ElevenLabs/OpenRouter) | `reqwest` streaming/multipart clients | reqwest 0.13.5 | No SDKs needed; usage reporting mirrors provider-usage events. |
| Local speech (transformers.js) | Sidecar process (Phase 1–4); `whisper-rs` 0.16.0 candidate for STT-only native path | whisper-rs 0.16.0 | `ort` has **no stable release** (2.0.0-rc.15 newest) — rejected by the stable-only policy. Kokoro ONNX stays sidecar until `ort` stabilises or a candle path is proven. GPL phonemizer stays a separate process permanently. |
| Vault crypto (Node `aes-256-gcm`) | `aes-gcm` 0.11.1 (RustCrypto, AES-256-GCM, AAD = JSON binding array) | 0.11.1 | Byte-compatible construction: `nonce(12) ‖ tag(16) ‖ ciphertext`, base64 — verified by cross-decrypt fixtures both directions (Phase 2 exit). |
| Key stores (keychain/file/env) | `keyring` 4.2.0 (platform keychain) + env/file stores | keyring 4.2.0 | Same `CredentialKeyStore` port; verify v4 credential-builder API at implementation time. |
| TOTP (authenticator) | `totp-rs` 6.0.0 | 6.0.0 | Standard TOTP/HOTP for Vault authenticator entries. |
| OAuth/JWT (model + app sign-in) | `oauth2` 5.0.0 + `jsonwebtoken` 12.0.0 (verify API at implementation) | 5.0.0 / 12.0.0 | Discovery/PKCE flows mirror `providers/discovered/oauth.ts` and Pi OAuth. |
| Config (dotenv + composed env) | `dotenvy` 0.15.7 loaded once in `composition.rs`, then a strict typed `Config::from_env` | dotenvy 0.15.7 | Keeps the "only composition reads env" rule auditable. `figment` 0.10.19 / `config` 0.15.27 rejected: layered config sources fight that rule and the desktop-mode hard requirements (absolute paths, token shape) fail earlier with direct validation. |
| Errors | `thiserror` 2.0.21 in libraries, `anyhow` 1.0.105 only at the binary edge | 2.0.21 / 1.0.105 | Errors state cause + specific provider status (upstream rule); no generic wrapping. |
| Logging/tracing | `tracing` 0.1.44 + `tracing-subscriber` 0.3.23 (JSON, redacting layer); `opentelemetry` 0.33.1 for OTLP | 0.1.44 / 0.33.1 | Replaces ad-hoc `logFailure` JSON lines; failure-log sink becomes a tracing layer. |
| CLI (evals/xtask) | `clap` 4.6.10 (derive) | 4.6.10 | Eval harness port (Phase 6). |
| Desktop (Electron 45) | Phase 5a: Electron shell unchanged. Phase 5b: `tauri` 2.13.0 | tauri 2.13.0 | Tauri is the Rust-native shell (smaller, system webviews, signed updaters); Electron-first avoids coupling desktop packaging risk to server parity. |
| Tests | `testcontainers` 0.28.0 (Postgres), `wiremock` 0.6.5 (provider fakes), `tokio` test utils | 0.28.0 / 0.6.5 | Mirrors upstream rules: disposable schemas, synthetic data, never live models/accounts in tests. |

## Optimisation notes (Rust-specific)

- **Compile-time boundary enforcement.** The original checks import
  directions with a script (`check-architecture.mjs`); Cargo makes
  `nod-providers` the only crate depending on vendor crates, so a stray
  `reqwest` import in policy code fails the build, not just lint.
- **Zero-copy hot paths.** Screenshot frames and artifact bytes move as
  `Bytes`/pooled buffers between bridge, worker and SSE; JSONB payloads
  stay `serde_json::Value` only at provider edges.
- **One binary, `cargo-chef` Docker builds.** Server image builds deps
  once per lockfile change; self-host bundle keeps the original
  container topology (server + browser + workspace + Postgres).
- **Release profile:** `lto = "thin"`, `codegen-units = 1` for the server
  binary only; panic = unwind (leases/fences rely on clean cancellation,
  not panic paths).
- **SQLx offline cache** (`.sqlx/`) lets CI compile without a database
  while macros still verify queries against the Phase 1 schema snapshot.
