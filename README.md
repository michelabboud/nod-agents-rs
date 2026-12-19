# nod-agents-rs — Nod in Rust

A Rust migration of [Nod](https://github.com/n8n-io/nod), the open-source
personal agent from [n8n](https://n8n.io). Nod chases invoices, preps calls
and cancels trials on real websites, runs on your own machine with the model
you choose, and asks before it acts for you.

> [!WARNING]
> **Alpha version, not fully tested.** This port is still in alpha. Parts of
> it have only been checked by automated tests, not used in real life, and
> the desktop app has not been tested by hand on macOS or Windows. Expect
> bugs, do not trust it with important accounts or data yet, and report
> what breaks.

This repository is an independent migration effort. It reimplements Nod's
server, agent runtime and providers in Rust, subsystem by subsystem, with
behavior parity against the TypeScript original as the acceptance bar. The
upstream codebase remains the reference implementation; this repo is not
affiliated with or endorsed by n8n GmbH.

## Why this repo exists

- **One native binary.** The Rust server ships as a single binary next to
  the same PostgreSQL and containers, with no Node runtime to manage.
- **Type safety where it matters most.** Nod's value is a trust model: one
  server-side check quotes the owner's own words before any committing
  action runs, and secrets never reach the model. Rust makes those
  invariants structural — capabilities are traits, and the port/provider
  boundary the original enforces with a lint script becomes Cargo
  dependency rules the compiler enforces.
- **Performance headroom.** Chat events, browser control, voice
  transcription and long-running background observers get cheaper and
  more predictable without a GC.
- **Longevity.** A Rust core is easier to embed, cross-compile and run
  headless on a home server for the always-on use cases Nod is built for.

What deliberately does not change: the product behavior, the trust and
Vault security model, the PostgreSQL schema, the HTTP API shape, Vault
ciphertext compatibility, and the web client (served as static assets by
the Rust server).

## Status

Current version: **1.36.37** (`VERSION`). Development stage: mvp
(default; the owner decides when to promote to `production` — graduation
criteria are in [docs/release-checklist.md](docs/release-checklist.md)). The
migration is complete by the parity standard recorded in
[docs/parity-audit.md](docs/parity-audit.md): 310 audited upstream
surfaces — 267 done in Rust, 43 carried as evidence-backed seams, zero
gaps. A done surface means the route exists; 1.36.9 found one that ignored
a request field, so the audit's done rows are being re-checked against the
web client's requests (see the correction at the top of the audit).

Version 1.36.8 fixes the findings of the
[1.36.6 code review](docs/code-review-1.36.6.md). The fixes were reviewed
themselves, and what those reviews found was fixed too
([docs/reviews](docs/reviews/)). Known open items are in
[BACKLOG.md](BACKLOG.md).

- **Nothing is sent to the upstream vendor.** Analytics, trace sharing,
  feedback and onboarding email are off, whatever older saved settings or
  environment variables say. Usage metrics go out only if you set
  `OTEL_EXPORTER_OTLP_ENDPOINT`, and only to the collector you name.
- **Conversations and actions survive crashes.** An answer and its session
  history are saved together. An action whose result is unknown is reported,
  not repeated.

What ships today:

| Area | State |
| --- | --- |
| Server + API | Full route surface, local access and desktop modes, fresh-database boot |
| Agent runtime | Turn loop, tool catalog and validation, guard, approvals chain, steering |
| Sessions | Append-only session logs, checkpoint repair, compaction, cross-model fallback |
| Providers | LLM catalogs (incl. Bedrock/Vertex), model OAuth, Claude CLI relay, MCP (rmcp + legacy SSE), Composio, n8n |
| Channels | Telegram (webhook + long-poll), WhatsApp Cloud and Linked, audio messages |
| Browser + workspace | `agent-browser` worker bridge and Python-supervisor sandbox over `docker exec` |
| Desktop | Native GPUI app (`crates/nod-desktop`) with bundled local-server launch |
| Self-host | Multi-stage Dockerfile, compose stack, Caddy HTTPS profile, operator scripts |
| Evals | Deterministic recorded-scenario harness (15 fixtures, byte-identical reports) |

Recorded seams — behavior kept fail-closed on purpose, never faked:

- **External binaries:** `agent-browser`, Kokoro TTS and Whisper STT stay
  separate processes, matching how upstream spawns them. Live execution
  needs the containers configured (`NOD_BROWSER_CONTAINER`,
  `NOD_WORKSPACE_CONTAINER`).
- **Design decisions:** the desktop shell is native GPUI instead of
  Electron (owner decision, [docs/desktop-decision.md](docs/desktop-decision.md)),
  and the model provider is non-streaming, so the UI refreshes on settle
  instead of receiving token deltas.
- **Unpinned upstream internals:** `web_search`, `browser_run`, the Pi
  compaction trigger predicate and the codemode JS engine stay
  fail-closed until their upstream internals are pinned; guessing them
  would fake parity.

Owner-run manual gates (CI cannot perform them, and no result is claimed
until recorded): the live-model eval subset (see
[docs/evals.md](docs/evals.md)), the windowed GPUI smoke, a real
WhatsApp pairing, and the real-browser-worker smoke. Runbook and
sign-off template: [docs/release-checklist.md](docs/release-checklist.md).

## Run it

**Toolchain:** the workspace is pinned to Rust 1.100.0 by
`rust-toolchain.toml`, because GPUI 0.3.0 needs `str::trim_prefix`
(stabilized in 1.100). With rustup, plain `cargo` picks the pin up
automatically; without it, use `cargo +1.100.0 ...`.

```sh
# dev database on 127.0.0.1:54329
docker compose -f docker-compose.yaml up -d postgres
DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo run --locked -p nod-server --bin nod-server
cargo test --workspace
```

The server then listens on `127.0.0.1:4310` (`PORT`, `NOD_HOST`). That
port is claimed for this project in the machine's port registry with
[troll](https://github.com/michelabboud/troll), the port manager; run
`troll explain 4310` to see who holds it before you pick another. The
self-host installer builds the Compose stack using the checkout's `VERSION`
for the image tag and OCI version. [Self-host setup and artifact inputs](docs/self-host.md)

The desktop app builds with `cargo build --locked -p nod-desktop` and
needs the system X11/Wayland libraries on Linux.

## Documentation

| Document | Contents |
| --- | --- |
| [ARCHITECTURE.md](ARCHITECTURE.md) | How this codebase is put together, and where to look first |
| [CHANGELOG.md](CHANGELOG.md) | What changed in each version |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development setup and the checks a change must pass |
| [docs/01-original-nod.md](docs/01-original-nod.md) | What Nod is, who built it, and how the original repo is laid out |
| [docs/02-workflows-and-diagrams.md](docs/02-workflows-and-diagrams.md) | Every user-visible workflow (W1–W14) with Mermaid diagrams |
| [docs/03-architecture-and-inventory.md](docs/03-architecture-and-inventory.md) | Ports/providers map, full `/api` route inventory, database tables |
| [docs/04-rust-crate-selection.md](docs/04-rust-crate-selection.md) | Latest-stable Rust crates chosen per subsystem, with rejected alternatives |
| [docs/05-migration-plan.md](docs/05-migration-plan.md) | Phased migration plan, sidecar policy, parity tests, risks |
| [docs/06-security-invariants.md](docs/06-security-invariants.md) | Trust/Vault/sandbox invariants that must survive migration verbatim |
| [docs/parity-audit.md](docs/parity-audit.md) | Full-parity audit vs upstream: per-surface verdicts and seam evidence |
| [docs/desktop-decision.md](docs/desktop-decision.md) | Desktop shell decision: native GPUI over Electron/Tauri |
| [docs/self-host.md](docs/self-host.md) | Self-host quickstart, env table, volumes and backups |
| [docs/evals.md](docs/evals.md) | Eval harness, corpus format, and the owner-run live-model gate |
| [docs/release-checklist.md](docs/release-checklist.md) | Owner manual QA runbook, pre-`v*` review gate, and governance sign-off |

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
