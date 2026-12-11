# nod-agents-rs — Nod in Rust

A Rust migration of [Nod](https://github.com/n8n-io/nod), the open-source
personal agent from [n8n](https://n8n.io). Nod chases invoices, preps calls
and cancels trials on real websites, runs on your own machine with the model
you choose, and asks before it acts for you.

This repository is an independent migration effort. It reimplements Nod's
server, agent runtime and providers in Rust, one subsystem at a time behind
the same port boundaries the original uses, with behaviour parity tests at
every phase. The original TypeScript codebase stays the reference
implementation until a subsystem proves parity here.

## Why this repo exists

- **One native binary.** Today Nod is a Node process plus a React build, a
  browser container, a workspace container and (on desktop) an embedded
  PostgreSQL. The Rust server ships as a single static binary next to the
  same PostgreSQL and containers, with millisecond startup and no Node
  runtime to manage.
- **Type safety where it matters most.** Nod's core value is a trust model:
  one server-side check quotes the owner's own words before any committing
  action runs, and secrets never reach the model. Rust makes those
  invariants structural — capabilities are traits, secrets are typed
  wrappers that cannot be serialised into a prompt by accident, and the
  port/provider boundary the original enforces with a lint script
  (`scripts/check-architecture.mjs`) becomes Cargo dependency rules the
  compiler enforces.
- **Performance headroom.** WebSocket-scale chat events, screenshot-heavy
  browser control, voice transcription and long-running background
  observers all get cheaper and more predictable without a GC.
- **Longevity.** A Rust core is easier to embed, cross-compile and run
  headless on a home server (Mac mini, mini-PC, VPS) for the always-on
  use cases Nod is built for.

What deliberately does **not** change: the product behaviour, the trust and
Vault security model, the PostgreSQL schema, the HTTP API shape, Vault
ciphertext compatibility, and the React web client (served as static assets
by the Rust server). See [docs/05-migration-plan.md](docs/05-migration-plan.md)
for the phased plan and exit criteria.

## Status

Phases 0-2 and the first Phase 3 slices are implemented
(checkpoint/1.35.0): core PostgreSQL schema, local access (file
access key → `POST /api/access` cookie exchange, desktop token, or
bearer token), transactional chat intake with bounded turn claiming
and SSE `refresh` events, the sealed credential vault, ledger and
usage forecasts, approvals, the trust engine with the vendored Jev
classifier, payments, memory (tree, reflection, recall, lint,
learning), schedules and tasks over an in-schema job queue, the
model-connections service with live catalog acquisition (API-key
and endpoint connect, refresh; OAuth sign-in for OpenAI
ChatGPT, OpenRouter, and Claude Code CLI delegation with lazy
credential refresh; Bedrock/Vertex catalogs still pending), native provider HTTP clients (Anthropic,
OpenAI, Google, OpenAI-compatible), the production memory curator,
the span-based secret redactor, the consent-gated analytics
service (PostHog delivery, per-owner revisions, route-table
capture), scrubbed model traces with n8n delivery, and the n8n
feedback/onboarding-email providers, and the SSRF-guarded
link-preview fetcher (pinned-IP public fetches, raster-validated
icons/images/map tiles, vault icon route), and the feedback service
(idempotent submission lifecycle with content-hash conflicts,
partial-repair retry, magic-byte-validated attachments, a diagnostic
report builder over bounded redacted collectors, and bug-report
drafts), the Telegram/WhatsApp provider clients with markdown
formatters, vault-sealed channel settings with pairing codes
and setup verification, and the Composio integrations provider
client (signed proxy transport with Ed25519 identity, service
catalog cache, tool-router sessions with search/execute/upload,
account identity and reconnect, Gmail inbox polling, and
Gmail/Calendar proactivity activity readers), and the server
integrations service (connection lifecycle with OAuth callback
claiming, catalog and setup-status routes, reconnect and
disconnect, webhook intake, and the DB-backed identity
checkpoint), the discovered remote-MCP transport over rmcp
(StreamableHTTP with legacy-SSE fallback, pooled clients, pinned
SSRF-safe fetch, schema-pattern normalization, and the sealed
discovered-OAuth state machine), the macOS Keychain credential
store, hardened vault file-store/CAS grant semantics, and the
cloud speech providers (OpenAI, OpenRouter, and ElevenLabs
transcription/synthesis over buffered raw HTTP, with the speech
settings service, voice catalog, router, and usage ledger).
Claimed web-chat turns now execute through the native runtime: a
multi-step tool loop over the `Agent` port (fenced settle, lease
heartbeat, one read-only retry) with the model-facing tool catalog
(21 builtins with conditional binding, the single-dispatch `apps`
tool, and `mcp__<namespace>__<tool>` expansion), TypeBox-equivalent
argument validation before any dispatch, an admission gate that
serializes non-read calls behind an owner ask, and the turn guard
(5-counted-failure cutoff with a fresh tracker per delegate, the
6-evaluation delegate stop cap, bounded tool output, and untrusted
results delimited and time-annotated); `shouldStop`/`nextMessages`
steering drains between steps behind the stop check, with no
production producer until the session slice. Prompt assembly is
split: the system prompt is still the minimal static text in the
runtime executor, while the prompt context (preferences and rules,
memory and learned-skills indexes, connected apps, last-10
approvals, time zone and locale) is assembled server-side in
`thread.rs` and prepended as data — there is no
`nod-runtime/prompt.rs`. With no model configured turns fail
closed with an explicit unavailable message — never a fake success. The production task runtime is now real
(transactional enqueue with `(owner_id, source_id)` dedupe on the
caller's connection, registry-backed cancellation, fenced
assistant inserts, resume, delayed wakes, and chat-context
clearing), so schedule dispatch and `run_now` create real turns
the worker executes instead of deferring; the fail-closed
unavailable runtime remains only in tests. Confirmed approvals now
execute exactly once through the trusted worker (integrations
`execute`/`prepare`/`executeApproved` plus discovered
binding-asserted token fetch and transport dispatch, with
`notRun` failures settling `expired` before dispatch and
post-dispatch failures settling `uncertain`), and resume turns
continue from the fixed outcome prompt; the remaining computer
and personal management action families fail closed `notRun`
until their slices wire handlers. Turns now load context from a native session
log: one append-only blob per `session_id` in `private_objects`
under CAS, seeded from Postgres when absent, while Postgres
`turns`/`messages` remain the product record. Opening a log repairs
checkpoints (completes malformed entries, drops a failed segment's
input and restores the prior compaction, closes interrupted tool
calls with unknown-outcome results), honors the context-restart
marker, and rebases past 8 MiB to current context only. Compaction
follows the upstream budget math with pre-request bounding and
older tool-result pruning, a summarizer instructed to preserve
exact paths, identifiers, and decisions, and a saved-context
fallback into `private_objects` artifacts; cross-model fallback
moves on only per the upstream predicate (a primary overflow never
moves, and backups must fit). The deferred background loops are
now live: the heartbeat job runs the real triage sweep and
proactivity due pass instead of deferring, checked tasks evaluate
their wake condition through a host file/URL port before resuming
(unchanged conditions reschedule quietly and repeated check
failures wake with a failure summary), integration events drain
into proactive signals that enqueue event turns, and the
integrations 5-second loop (drain, prune, sync watches, inbox
poll, activity poll) runs beside the job workers behind the
shared shutdown gate. Channel settings apply through a rebuilding
hook that swaps the applied environment (the concrete transports
landed with the channel slice below and are supervised against
that applied environment), feedback reports read the current model
selection live, schedule ideas see connected-app slugs, and
learned-skill overlay validation knows the built-in guide
catalog. Live channel transports and audio messages are wired:
Telegram (webhook and long-poll) and WhatsApp Cloud (webhook)
transports behind a server-local `MessagingTransport` trait feed a
single-flight inbox drain (pairing, commands, approval and
interaction taps routed through the approvals answer paths,
native-reply resolution, and `submit` intake in the caller's
transaction) and an outbox tick (discovery, claim, present, post,
sent), with a supervisor that hot-swaps the poll loop against
channel settings; unconfigured providers and bad secrets fail
closed with no turn created. `POST /api/messages/audio` accepts
one audio part (up to 25 MiB) plus one `message` field under the
120/min limiter, claims by content fingerprint (replay verbatim,
409 on reuse with different content), transcribes outside any
transaction under a `pause()` registry, and stores the artifact
and the replay receipt inside the submission transaction.
Recorded seams, not approximations: channel voice and media notes
are tombstoned `discarded` because normalization does not yet
carry a provider file id to download, so no transcript is
fabricated; the local speech sidecar is composition input
(`NOD_LOCAL_SPEECH_BIN`, absent means no local slot, fail-closed);
and the audio route has no verification-code pre-submit owner yet,
so a security-code transcript submits as an ordinary message while
the model-ready pre-check defers to the worker's fail-closed
settle. Configuration is read only in the composition root,
exactly as the original reads environment only in
`src/server/composition.ts`. Phase 4 Slice 8 lands the browser
bridge/worker core: the `Computer` port surface (21-action `act`,
credential/card/private-document methods, live `view`) and the
container-bridge client speaking newline-JSON to the in-container
`agent-browser` worker over `docker exec` stdio (no CDP from Rust),
with expectation checks before committing actions, secret masking
in observations, uncertainty fencing after mutating timeouts,
download guards (90 MiB cap, PDF sniff, name sanitising), and
upload/download chunking. The runtime `browser` tool and
`screenshot` dispatch preparation actions directly to the
configured engine, committing actions pause behind owner approval,
and confirmed `NOD_browser` approvals replay exactly once through
binding checks (origin/URL/target, controls, submit destination)
that fail closed `NotRun` on any mismatch; with no engine
configured (`NOD_BROWSER_CONTAINER` unset or unavailable) browser
tools and replays fail closed without touching a page. Recorded
seams: the SSRF loopback proxy stays container-side next to
Chromium (the host URL gate is enforced client-side), and
`browser_run` snippets and container assets are deferred
(handoff streaming endpoints and the payments browser adapter
landed in Slice 10). Phase 4 Slice 9 lands the workspace sandbox core: the
`Workspace` port over a `docker exec` subprocess client (no
Bollard; the transport decision is recorded in the workspace
transport module) driving the in-container Python supervisor
with byte caps, cancel frames, SIGTERM-to-SIGKILL escalation,
descendant-tree kill, and a stop-check recovery that latches
the workspace unavailable when process death cannot be proved.
Artifact reads and writes go through the container `O_NOFOLLOW`
programs with identity-pinned chunked reads and atomic writes,
and connected CLIs run as a separate Unix user. Confirmed
`NOD_workspace_command` approvals replay exactly once through
the approvals chain with workspace path confinement (escapes,
backslashes, NULs, and host drive paths are rejected before
any exec), and the pure-validation `NOD_vault_allow` handler
is always wired; with no workspace container configured
(`NOD_WORKSPACE_CONTAINER` unset or unavailable) sandbox
execution fails closed without blocking server startup.
Phase 4 is complete with Slice 10 (checkpoint/1.29.0): Pi sidecar
removal and the eval gate. Slices 1–10 delivered the native runtime
end to end — turn execution core over the `Agent` port with fenced
settle (Slice 1), a real transactional `TaskRuntime` and intake parity
(Slice 2), the confirm-to-execute-once approvals chain over
integrations and discovered connections (Slice 3), the model-facing
tool loop with admission gate, turn guard, tool-search and codemode
exposure (Slice 4), native sessions in `private_objects` with
compaction, checkpoint repair and cross-model fallback (Slice 5),
live deferred loops — triage heartbeat, wake checks, proactivity
chain and the channel apply hook (Slice 6), live Telegram and
WhatsApp Cloud channel transports with audio messages (Slice 7), the
Rust `Computer` browser bridge over `docker exec` to the
container-side `agent-browser` worker (Slice 8), and the `Workspace`
sandbox over `docker exec` with the behaviourally ported Python
supervisor and no Bollard (Slice 9). No Pi sidecar runtime exists in
`crates/` to remove: there are no `SessionManager`,
`@mariozechner`, `.pi/`, `pi-coding-agent` or host node/pi process
spawns, and no JS/Pi crate dependencies — the agent path is the
native `ChatClientAgent` over the `reqwest` `ChatClient`. WhatsApp-
linked and local-speech sidecars are unaffected, as planned.
Phase 5 slice 1 (checkpoint/1.30.0) lands production web serving:
the `web` module serves real files from `NOD_WEB_ROOT` (default
`dist/web`) with upstream security headers, falls back to
`index.html` for extension-less document paths, returns plain 404
for missing assets and traversal attempts, and keeps unknown
`/api/*` paths on the JSON 404 for every method; startup verifies
the shell (hard fail in desktop mode, warn-and-serve-API otherwise).
No desktop shell code ships here — the Electron-first vs Tauri
decision is recorded in `docs/desktop-decision.md` and remains
pending owner decision before any desktop slice starts.
Phase 5 slice 2 (checkpoint/1.31.0) completes the runtime-owned
tool families in production composition: `delegate` (spawner over
the composed registry), `task`, `manage_apps`
(list/discover/connect/propose), `memory_learn`, `history_search`,
`models_get`, `schedule_list`/`schedule_record_observation`,
`skills` (embedded builtin guides, learned read/save/patch, MCP
namespace guides), and the personal `NOD_*` writes through
`PersonalApprovalExecutor`. `send_message` finals now settle
terminally through `ToolDispatch::Final` (text, presentation, and
reply target persist on the single settle row), and
update/handoff presentations are normalized, schema-validated,
and persisted. `nod` `docs_search`/`docs_read` run over an
operator-configured corpus (`NOD_DOCS_ROOT`; no corpus is
vendored, so both fail closed unavailable until configured),
`channels_get` reads stored channel settings pool-direct, and
`bug_report_draft` inserts the draft and its card when feedback
is configured (delegate children are refused for both bug-report
actions). Recorded seams carried forward:
`prepared_list`/`prepared_update` stay fail-closed until the
proactivity subsystem is ported (pinned by test); fidelity
residues remain in `task` prior-ack dedupe/burst source,
`manage_apps discover` totals, the `memory_learn` origin proxy,
`models_get` and skills-list response shapes, thin personal
approval snapshots (no optimistic-concurrency revision checks),
and managed-environment channels without a settings row. The
Phase 4 seams recorded above for the families listed here are
superseded.
Phase 6 slice 1 (checkpoint/1.32.0) lands the deterministic eval
harness: `nod_server::evals` replays recorded scenarios through the
real turn executor against a recorded agent, a scripted tool
registry, and a scripted summarizer — no database, no network, and
no live model calls by construction (the module cannot construct a
provider client). The starter corpus in
`crates/nod-server/evals/fixtures/` (15 scenarios: simple reply,
tool loops, approval gate, overflow compaction, steering, delegate
turns and caps, transient/permanent failures, ask-user waiting, and
final-dispatch terminal) runs green as Tier 1 tests
(`tests/evals.rs`, `tests/evals_harness.rs`) with byte-identical
suite reports across runs; see `docs/evals.md` for the corpus format
and the three evidence lines (Tier 1 recorded, Tier 2 DB suites,
live-model gate), which are never merged into one number. The
live-model half is not built: it remains an explicit owner-run
manual gate (own credentials, recorded plan and result, never CI),
so no live eval result is claimed here and the [EVAL LINE] below
stays unfilled until a real owner run is recorded.
Phase 5 slice 3 (checkpoint/1.33.0) lands the native desktop shell:
`crates/nod-desktop` is a GPUI 0.3.0 application (`gpui` and
`gpui_platform` pinned exact, Wayland + X11 backends) with an async
HTTP client and a pure app state machine under a GPUI view layer —
one window with connection status, the server-resolved active
thread, the message list, and a compose row, polling
`GET /api/state` every 5s in place of SSE refetch for now. This
implements the owner decision in `docs/desktop-decision.md`
(Rust + GPUI over Electron/Tauri); the server-side desktop-mode
contract is unchanged and the web SPA remains the browser and
self-host UI. Building the shell links the system X11/Wayland
libraries (libxcb, libxkbcommon, and related libraries — install
the matching `-dev` packages and a C toolchain on Linux, and check
`ldd` on the built binary shows no missing libraries). The whole
workspace is pinned to Rust 1.100.0 by `rust-toolchain.toml`
because gpui-macros 0.3.0 uses `str::trim_prefix`, stabilized in
1.100 (see Toolchain below); with rustup, bare `cargo` commands
pick the pin up automatically. No windowed run is claimed here:
opening the window against a live server remains an owner-run
manual smoke test.
GPUI slice 2 (checkpoint/1.34.0) lands bundled local-server launch
for the desktop shell: in local mode the GPUI view spawns the
sibling `nod-server` binary (exe-sibling by default, overridable
with `NOD_SERVER_BIN`) via the new `crates/nod-desktop/src/launch.rs`
core — a persisted owner UUID under the profile root
(`NOD_DATA_ROOT` override, else the platform default), a probed
loopback port (never 0), a per-launch 43-character desktop token
held in memory only and redacted from debug output, and the
desktop-contract child environment (`NOD_DESKTOP=true`,
`NOD_HOST=127.0.0.1`, matching `NOD_PUBLIC_URL`, absolute
`NOD_DATA_ROOT`/`NOD_WEB_ROOT` with the web shell staged beside
the binary at `dist/web`, `NODE_ENV=production`, working
directory set to the profile root so a stray developer `.env`
cannot leak in, and any inherited `NOD_AUTH_TOKEN` stripped).
Readiness is the server health poll (`GET /api/health` answering
`ok: true`, so the database must answer too) with prompt failure
on early child exit, surfacing the captured output tail; quit
terminates the child (SIGTERM grace, then kill) and dropping the
process guard does the same as a backstop. The GPUI state machine
gains `StartingServer`/`ServerFailed` states with a single-flight
background launch and retry relaunch; remote mode (saved config
or env bearer token) spawns nothing. `DATABASE_URL` is passed
through from the desktop process environment when set — embedded
PostgreSQL provisioning is not part of this slice, so local mode
without a database cannot become ready. Launch behaviour is
covered against a stub server (spawn, health/session/state,
token rejection, early exit, never-ready timeout, shutdown and
drop); a real-database bundled launch and the windowed GUI run
remain owner-run manual smokes and are not claimed here.
Phase 6 slice 2 (checkpoint/1.35.0) lands self-host packaging:
a multi-stage `Dockerfile` (cargo-chef builder on the pinned
Rust 1.100.0 to a bookworm-slim runtime, non-root `nod` user,
glibc-dynamic binary, and a placeholder web shell so the image
serves API-only until a frontend build ships),
`docker-compose.yml` (app plus pinned `postgres:17-alpine`,
explicit `-f docker-compose.yml` because the dev compose file
wins precedence), `.dockerignore`, a Docker CI workflow
(`.github/workflows/ci-docker.yml`), and `docs/self-host.md`.
The first empty-volume boot exposed a fresh-database crash
from two stacked defects: migrations ran after services that
assume their tables exist (models `initialize()` failed on the
missing `model_settings` table), and one
`ALTER TABLE preferences ... ADD COLUMN rules` preceded its
`CREATE TABLE`. The fix runs `initialize_database` immediately
after pool creation, before any service composition (fail-fast
semantics preserved; an unset `DATABASE_URL` keeps the
stays-up 503 path), and moves the `preferences` ALTER to after
its CREATE. Regression coverage is
`crates/nod-server/tests/fresh_boot.rs`: the real binary boots
to `GET /api/health` `{"ok":true}` against a genuinely empty
database, and `initialize_database` succeeds twice on a fresh
schema. Empty-volume Docker smoke evidence (disposable
project, cleaned up afterwards): health answered `{"ok":true}`
HTTP 200 on the second poll, `/` served the placeholder shell,
`/api/session-shape` answered the expected 401 auth error,
SIGTERM stopped the app with exit 0, a bogus `DATABASE_URL`
exits 1 at `initialize database` while an unset one stays up
at 503, containers/volumes/images were removed, and the dev
Postgres on 127.0.0.1:54329 was untouched.
[EVAL LINE — integrator fills from the recorded report before applying:
manual live-model eval subset run on <date>, scenarios <list/link>,
result <pass/fail per scenario>, recorded at <link>; trust corpus
<result>. Until this line is recorded, Phase 4 exit is not claimed
met on eval evidence.]

Recorded seams carried forward from Phase 4:

- No token streaming: provider is explicitly non-streaming
  (`crates/nod-providers/src/agent.rs:1`, `llm.rs:882` "streaming stays
  out"); settle publishes `refresh()` only (plan §3.2 kept). The SSE
  `delta` variant exists (`crates/nod-server/src/events.rs:15,27`) but
  nothing emits token deltas.
- Runtime-owned model tools (`delegate`, `task`, `memory`,
  `skills`, `flights`, `send_message`, …) are bound into the
  model-facing definitions but the production registry answers
  `ToolDispatch::unavailable` for them, so in production these
  tools fail closed model-visible (`ask_user` is wired and pauses
  as a question). There is no production caller with
  `delegate_child=true`.
- `web_search` fail-closed until plan §5 pin 2 is resolved;
  `fetch_content` is public-fetch grade only.
- Personal slot: only `NOD_workspace_command` actually executes; every
  other `NOD_*` management action still fails closed `NotRun` "until
  the personal service slice wires `manage`".
- The compaction trigger predicate is inferred from the upstream test
  oracle, not the Pi-internal source — stated openly in
  `compaction.rs:1-12` ("the Pi-internal rule inferred from the upstream
  test oracle … pinned by test"). Plan §5 pin 1 remains only partially
  discharged.
- `on_task_done` stays unset (`tasks.rs:2045`) — recorded decision.
  Wake-checked tasks therefore get no done-callback follow-up.
- Linked WhatsApp (Baileys) has no process in this build —
  `LinkedWhatsAppTransport::sidecar_placeholder` fails closed.
- SSRF loopback proxy stays container-side; no Rust proxy surface exists.
  The browser-handoff streaming endpoints exist, but
  `POST /api/browser-handoff/save-login` answers 404 `Vault is
  unavailable.` — the typed-login capture that feeds it has no
  vault-save port yet, so `/done` resumes without a `savableLogin`
  offer.
- Browser/workspace slots are `None` (fail-closed `NotRun`/unavailable)
  when `NOD_BROWSER_CONTAINER` / `NOD_WORKSPACE_CONTAINER` are unset.
  Correct-by-default, but live execution needs the
  containers configured; nothing in-repo proves that deployment.

Remaining work: Phase 3e-3g provider
edges (discovered/direct apps service),
Phase 5 desktop (web serving landed in slice 1; GPUI shell landed
in slice 3 and bundled local-server launch in GPUI slice 2,
windowed and real-database smokes still owner-run),
and Phase 6 evals plus self-host release. The recorded seams above
carry forward into those phases. The plan is in
[docs/05-migration-plan.md](docs/05-migration-plan.md).

Parity audit complete (VERSION 1.36.0): the full-parity audit
against upstream Nod (`docs/parity-audit.md`) now counts GAP 0 —
every audited surface (310 area rows: 267 DONE, 21
SEAM-EXTERNAL, 11 SEAM-DESIGN, 11 SEAM-UNPINNED) is implemented
or carries an evidence-backed seam, with the local-files service
as the final closure (all file actions execute server-side
behind the approvals chain). The migration is complete modulo
the documented seams (external binaries and owner-run release
steps, the GPUI-over-Electron and non-streaming design
decisions, and the Pi-dist/web-search pins) and the owner-run
manual gates that CI cannot perform: live-model eval, the
windowed GPUI smoke, real WhatsApp pairing, and the
real-browser-worker smoke.

```sh
cargo run -p nod-server   # needs DATABASE_URL or the bundled compose Postgres
cargo test --workspace
```

**Toolchain:** the workspace is pinned to Rust 1.100.0 by
`rust-toolchain.toml` at the repo root, because GPUI 0.3.0
(`crates/nod-desktop`) needs `str::trim_prefix`, stabilized in 1.100.
With rustup installed, plain `cargo` commands pick the pin up
automatically; without rustup, use `cargo +1.100.0 ...` explicitly.

For a local database matching the original's port:

```sh
docker compose up -d postgres
DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo run -p nod-server
```

The server then listens on `127.0.0.1:4310` (`PORT`, `NOD_HOST`).

## Documentation

| Document | Contents |
| --- | --- |
| [docs/01-original-nod.md](docs/01-original-nod.md) | What Nod is, who built it, and how the original repo is laid out |
| [docs/02-workflows-and-diagrams.md](docs/02-workflows-and-diagrams.md) | Every user-visible workflow (W1–W14) with Mermaid diagrams |
| [docs/03-architecture-and-inventory.md](docs/03-architecture-and-inventory.md) | Ports/providers map, full `/api` route inventory, database tables |
| [docs/04-rust-crate-selection.md](docs/04-rust-crate-selection.md) | Latest-stable Rust crates chosen per subsystem, with rejected alternatives |
| [docs/05-migration-plan.md](docs/05-migration-plan.md) | Phased migration plan, sidecar policy, parity tests, risks |
| [docs/06-security-invariants.md](docs/06-security-invariants.md) | Trust/Vault/sandbox invariants that must survive migration verbatim |

## References

- Upstream source: <https://github.com/n8n-io/nod>
- Upstream docs: <https://nod.n8n.io/docs/>
- Architecture: <https://nod.n8n.io/docs/how-it-works/architecture/>
- Agent runtime: <https://nod.n8n.io/docs/how-it-works/agent-runtime/>
- Trust and Vault: <https://nod.n8n.io/docs/trust/>
- Security model: <https://nod.n8n.io/docs/trust/security-model/>
- Benchmarks: <https://nod.n8n.io/docs/how-it-works/benchmarks/>
- Pi agent harness (upstream): <https://github.com/earendil-works/pi>
- agent-browser (upstream): <https://github.com/vercel-labs/agent-browser>
- Model Context Protocol: <https://modelcontextprotocol.io>

## Credits

Nod was created by **[n8n GmbH](https://n8n.io)** and its contributors, and
is licensed under the Apache License 2.0. All design, product and code
credit for the original belongs to them. This migration exists because the
original is well-factored — its port/provider boundaries, documented trust
model and parity-friendly test suite make a faithful Rust port possible.
The upstream `LICENSE` and attribution notices are preserved in this repo
(see [LICENSE](LICENSE) and [NOTICE](NOTICE)); component attributions from
the original (including the GPL-3.0-or-later local phoneme processor, kept
as a separate process in the migration) are documented in
[docs/01-original-nod.md](docs/01-original-nod.md#licence-and-component-notes).

This is an independent migration effort and is not affiliated with or
endorsed by n8n GmbH. New code in this repository is licensed under the
Apache License 2.0, the same terms as the original.

## Licence

Apache-2.0 — see [LICENSE](LICENSE). Contributions are licensed under the
same terms.
