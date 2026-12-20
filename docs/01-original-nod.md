# 01 — The original Nod: research summary

Source of truth for everything in this document: the checkout of
<https://github.com/n8n-io/nod> at commit `23b3df84` ("fix(runtime): tell
follow-ups from repeated checks in schedule offers"), read in December
2026. Line counts below are from that checkout.

## What Nod is

Nod is an open-source personal agent with its own computer and browser.
It works across Gmail, Calendar, Slack, Notion and the wider web: it
chases invoices until they are paid, cancels trials, produces call briefs,
drafts replies from your own documents, and watches pages on a schedule.
Three properties define it:

1. **It runs locally.** One Node process plus Docker containers on your
   machine (desktop app or self-hosted server). Files, memory, saved
   logins and provider keys stay there; only what each task needs goes to
   the model provider you choose (OpenAI, Anthropic, Gemini, OpenRouter,
   Bedrock, Vertex, Azure, Ollama and 20+ more, or ChatGPT Plus/Pro
   sign-in). The provider union has 43 members: 40 API-key providers,
   ElevenLabs for speech connections, and Bifrost/compatible endpoints.
2. **Policy lives in the server, not the prompt.** A single trust check
   decides every app action and every committing browser/computer step
   before it runs. It may run only when the owner's own words, a
   schedule's instruction, a standing notification rule or a lasting rule
   cover it — the checker must quote those words and the server verifies
   the quote exists. Anything uncovered waits for the owner's yes, bound
   to the exact action and arguments, executed once.
3. **Secrets never reach the model.** Vault stores passwords, codes and
   cards encrypted in PostgreSQL (AES-256-GCM). No tool returns a secret
   to the model; the browser provider enters values privately on the real
   origin page. Provider keys never enter the workspace or browser
   containers.

Measured quality (upstream benchmarks, GPT-6.1 Sol, simulated accounts):
98% of 226 errands finished across 3 runs each, 0 unsafe actions in 678
runs, 93.2% LongMemEval-S memory recall, 0 of 216 false memories under
WhisperBench attacks. Nod is a research preview; the trust check is a
model's judgement, which is exactly why approvals and an audit trail
(Usage) exist.

## Repository layout (original)

| Path | What lives there | Approx. size |
| --- | --- | --- |
| `src/server/` | Policy, storage, HTTP (Fastify), composition root | ~54k lines TS, ~110 files |
| `src/runtime/` | Agent tools, prompt, turn loop, codemode helpers | ~5.7k lines + 31 skills |
| `src/providers/` | Vendor SDKs/protocols: Pi, Docker, container-browser, agent-browser, Composio, chat-sdk (Telegram/WhatsApp), speech, key stores, PostHog, n8n, OTLP | ~26k lines |
| `src/ports/` | Capability interfaces with no vendor types (agent, computer, integrations, messaging, models, speech, key-store, …) | ~2k lines, 29 files |
| `src/shared/` | Browser-safe contract types shared by server and client | ~6k lines |
| `src/web/` | React 19 client (Vite, Tailwind 4, Tiptap) | ~60k lines |
| `src/apps/` | Built-in app definitions: Linear, Notion, n8n, Qontext (`app.json`/`contract.json`/`plugin.json`/`mcp.json` + icon) | data files |
| `desktop/` | Electron 45 shell: main process, preload, embedded PostgreSQL runtime, packaging (macOS/Windows/Linux) | JS |
| `evals/` | Capability/voice eval harness: 440 scenario files, Fisher+Holm gate, hermetic fake sites/apps (calls live models; manual only) | TS |
| `tests/` | Disposable-schema integration tests (31 `*.test.ts`, ~119k lines) + fixtures | TS |
| `docs/` | Astro Starlight site (source of most behaviour docs) | MDX |
| `deployment/` | Self-host bundle (Docker Compose + Caddy), n8n workflow installs | shell/JS |
| `scripts/` | `start.mjs` launcher, architecture checker, app scaffolding | JS/TS |
| `.github/workflows/` | CI (scoped checks), desktop release, security, evals, docs, self-host bundle | YAML |

Runtime requirements of the original: Node ≥ 24.21.0, pnpm 10.34.5,
PostgreSQL 17, Docker for the browser and workspace containers. Local
ports: server `4310`, PostgreSQL `127.0.0.1:54329`.

## The five architectural rules (from upstream `AGENTS.md`)

1. `src/server/composition.ts` is the **only** place that selects
   providers and runtime implementations (one startup-feedback exception).
   Capabilities are ports; vendor SDKs stay in `providers`; product
   policy stays in `server`; `web` imports only `web` and `shared`.
   Enforced by `scripts/check-architecture.mjs` in CI.
2. Every write from a turn goes through `withTurnLock`, fenced by a turn
   lease and a monotonic `fence_token`. Turns and tool calls are never
   retried automatically after any side effect; one bounded retry is
   allowed only for provably read-only pre-commit transient failures.
3. `model_usage` is the only cost ledger. Execution IDs stay internal.
4. One trust check (`src/server/trust.ts`) gates every committing action.
   Confirmations are bound to exact action + arguments, run once, and a
   failed/interrupted confirmed action is `uncertain` — never re-run.
5. Content from apps, browsers, web and events reaches the model marked
   as untrusted data; it never counts as owner words. Pi never writes
   memory notes. Artifact HTML renders only in a sandboxed iframe.

## Key subsystems in one paragraph each

- **Threads and turns.** One thread per owner, shared by web, Telegram
  and WhatsApp. Every message, schedule fire, event wake and resume
  becomes a *turn* row queued via pg-boss (`thread-drain`); a worker runs
  it in a Pi session. Turns are never retried.
- **Task sessions.** The main chat coordinates; each independent task
  gets its own saved session (own Pi transcript + task folder) sharing
  the owner's workspace and memory. The `tasks` table is the ledger;
  questions/progress/results route back into the one conversation.
- **Agent runtime (Pi).** `@earendil-works/pi-coding-agent` provides
  sessions, multi-provider model access, compaction, codemode (running
  tool scripts inside the harness) and tool-search extensions. Nod wraps
  every tool call in its turn guard and trust check. Provider quirks
  (effort mapping, context/output limits, overflow recovery) live in
  `src/providers/pi/models.ts`.
- **Sandbox and browser.** Commands run in a locked-down workspace
  container (no host home, no Docker socket, no keys, egress via a
  network sidecar). Browsing runs in a Chromium container driven through
  a Unix-socket bridge (`/data/control.sock`) using the `agent-browser`
  binary. Browser/web tools may reach only public addresses.
- **Memory and skills.** Long-term facts are owner-visible notes learned
  only from the owner's own messages, curated by a separate model role —
  Pi reads a memory brief but never writes notes. 31 trusted skill
  guides (`SKILL.md`) teach recurring task shapes; learned skills are
  drafted from completed work and never grant permission.
- **Integrations.** Connected apps arrive via n8n's Composio proxy
  (Gmail, Calendar, Drive, Sheets, Docs, Slack, Outlook toolkits) or as
  discovered MCP/HTTP/API/CLI connections with OAuth. Tool results are
  privacy-screened per record (mail check) before the model sees them.
- **Proactivity.** One observer scans connected-app sources on a cadence
  and saves private preparation; anything outward becomes a task/message
  gated by the same trust check. Schedules are owner-created recurring
  turns with previewable instructions.
- **Voice.** Audio messages are transcribed (cloud or local Whisper);
  replies can be spoken back (OpenAI TTS, ElevenLabs, OpenRouter, or
  local Kokoro/Whisper models with an eSpeak-NG phonemizer worker).

## Licence and component notes

Nod is Apache-2.0, copyright n8n GmbH (2026). Notable components:
Pi (`@earendil-works/pi-ai`, `pi-coding-agent`), `agent-browser`,
Composio client/proxy, the `chat` SDK with Telegram/WhatsApp adapters
(WhatsApp linked mode uses Baileys/`libsignal`), PostgreSQL + pg-boss,
PostHog analytics, n8n feedback/trace webhooks, and — under
GPL-3.0-or-later — Spellophone/eSpeak NG in the local phoneme processor
(`src/providers/local-speech/phonemizer-worker.ts`). The Rust port
keeps the local speech worker separate from the server. See the
[sidecar status](../crates/nod-server/sidecars/local-speech/README.md)
for the inference and phonemizer integration still needed.
