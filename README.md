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
(checkpoint/1.28.0): core PostgreSQL schema, local access (file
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
Chromium (the host URL gate is enforced client-side), and handoff
streaming endpoints, the payments browser adapter, `browser_run`
snippets, and container assets are deferred to follow-up Slice 8
parts. Phase 4 Slice 9 lands the workspace sandbox core: the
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
Recorded seams: the sandbox tool decorator
(`WorkspaceToolRegistry`) is implemented and unit-tested but
not yet composed into the live thread registry, so until that
follow-up lands model sandbox calls reach the server registry
and fail closed unavailable while confirmed workspace-command
replays already run through approvals; and this verification
ran against fake transports and fake workspaces only — no
real Docker workspace container was exercised, so a
live-container smoke run remains outstanding. Remaining work: Phase 3e-3g provider
edges (discovered/direct apps service),
the remaining Phase 4 native runtime slices,
Phase 5 web serving and desktop,
and Phase 6 evals plus self-host release. The plan is in
[docs/05-migration-plan.md](docs/05-migration-plan.md).

```sh
cargo run -p nod-server   # needs DATABASE_URL or the bundled compose Postgres
cargo test --workspace
```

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
