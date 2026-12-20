<p align="center">
  <img src="docs/assets/hero.webp" width="840" alt="A white robot nods at its desk beside cards for an invoice, a scheduled call, a trial cancellation, and Approve and Decline buttons.">
</p>

# nod-agents-rs — Nod in Rust

Nod is a personal AI agent that follows up on invoices, prepares for calls, and asks before it acts for you.

[![CI status on main](https://github.com/michelabboud/nod-agents-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/michelabboud/nod-agents-rs/actions/workflows/ci.yml)
[![License Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Rust toolchain 1.100.0](https://img.shields.io/badge/Rust-1.100.0-CE422B)](rust-toolchain.toml)

> [!WARNING]
> **Alpha version, not fully tested.** This port is still in alpha. Parts of
> it have only been checked by automated tests, not used in real life, and
> the desktop app has not been tested by hand on macOS or Windows. Expect
> bugs, do not trust it with important accounts or data yet, and report
> what breaks.

This repository is an independent Rust port of [Nod](https://github.com/n8n-io/nod),
the open-source personal agent from [n8n](https://n8n.io). It runs on your
machine with the model you choose. The TypeScript original is the reference
for behavior. This repository has no affiliation with or endorsement from
n8n GmbH.

## Why this repo exists

- **A native server.** Run `nod-server` alongside PostgreSQL and the
  containers for the tools you use.
- **Typed capability boundaries.** The runtime calls traits defined in
  `nod-ports`. The server composes the runtime and providers and owns
  the approval policy.

The port follows the original HTTP application programming interface
(API), PostgreSQL data model, and trust and Vault design. The Rust
server serves the upstream web client as static assets. See the
[parity audit](docs/parity-audit.md) and
[security invariants](docs/06-security-invariants.md) for the scope and
known limitations.

## Status

The checkout's version is in [VERSION](VERSION). The development stage is
minimum viable product (`mvp`), and current work is tracked in
[PLAN.md](PLAN.md). The [port audit](docs/parity-audit.md) classified 310
rows when the migration closed, including cross-references between areas.
Later checks found gaps in some of the audited features.
See [BACKLOG.md](BACKLOG.md) for open work and the
[release checklist](docs/release-checklist.md) for release gates.

- **Upstream analytics, trace sharing, feedback delivery and onboarding
  email are disabled** regardless of saved settings or environment
  flags. Optional usage telemetry goes to the OpenTelemetry collector
  specified by `OTEL_EXPORTER_OTLP_ENDPOINT`.
- **Durable session history.** The server saves the answer and the pending
  session append in the same transaction. Recovery can finish writing that
  append. The runtime reports an uncertain tool outcome and stops retrying it.

What ships today:

| Area | State |
| --- | --- |
| Server + API | Local access and desktop modes, fresh-database boot, and the [route inventory](docs/03-architecture-and-inventory.md#http-api-inventory) |
| Agent runtime | Turn loop, tool catalog and validation, guard, approvals chain, steering |
| Sessions | Append-only session logs, checkpoint repair, compaction, cross-model fallback |
| Providers | Large language model catalogs (including Bedrock and Vertex), model OAuth sign-in, Claude command-line relay, Model Context Protocol (MCP) over Streamable HTTP and legacy server-sent events, Composio, n8n |
| Channels | Telegram (webhook + long-poll), WhatsApp Cloud and Linked, audio messages |
| Browser + workspace | `agent-browser` worker bridge, workspace supervisor over `docker exec`, and the Rust-first `nod-artifacts` tool in the workspace image |
| Desktop | Native GPUI app (`crates/nod-desktop`) with bundled local-server launch |
| Self-host | Multi-stage Dockerfile, compose stack, Caddy HTTPS profile, operator scripts |
| Evals | Deterministic recorded-scenario harness (15 fixtures, byte-identical reports) |

Integration requirements and limits:

- **External workers:** set `NOD_BROWSER_CONTAINER` and
  `NOD_WORKSPACE_CONTAINER` for a local development server that uses
  those tools. The self-host stack supplies its container names. The
  [local speech sidecar](crates/nod-server/sidecars/local-speech/README.md)
  implements the worker protocol and still needs a real inference bundle.
- **Desktop and chat:** the desktop uses [GPUI](docs/desktop-decision.md).
  Model replies appear as a whole when the turn finishes. ChatGPT
  subscription connections still lack a working transport. See
  [BACKLOG.md](BACKLOG.md#defects-and-limits).
- **Unpinned upstream internals:** `web_search`, `browser_run`, the Pi
  compaction trigger predicate and the JavaScript code mode engine
  remain unavailable until their upstream behavior can be implemented
  and verified.

Owner-run manual gates (CI cannot perform them, and no result is claimed
until recorded): the live-model eval subset (see
[docs/evals.md](docs/evals.md)), the windowed GPUI smoke, a real
WhatsApp pairing, and the real-browser-worker smoke. Runbook and
sign-off template: [docs/release-checklist.md](docs/release-checklist.md).

## Run it

**Toolchain:** the workspace is pinned to Rust 1.100.0 by
`rust-toolchain.toml`, because GPUI 0.3.0 needs `str::trim_prefix`
(stabilized in 1.100). Install Rust with rustup so plain `cargo` uses
the repository's pin automatically.

```sh
# dev database on 127.0.0.1:54329
docker compose -f docker-compose.yaml up -d --wait postgres
DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo run --locked -p nod-server --bin nod-server
cargo test --locked --workspace
```

The server listens on `127.0.0.1:4310` by default. Set `NOD_HOST` or
`PORT` to change that. If you use the [troll](https://github.com/michelabboud/troll)
port manager, run `troll explain 4310` to check the port claim. The
[self-host installer](docs/self-host.md) uses the checkout's `VERSION` for
the image tag and Open Container Initiative (OCI) version label.

For the browser client, point `NOD_WEB_ROOT` at the built upstream web
bundle (default `dist/web`). The local server can serve the API without
it. See [the deployment guide](deployment/self-host/README.md) for the
bundle layout.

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
| [docs/03-architecture-and-inventory.md](docs/03-architecture-and-inventory.md) | Ports and providers, API route owners, and database tables |
| [docs/04-rust-crate-selection.md](docs/04-rust-crate-selection.md) | Dependencies in use and the original crate selection |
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
the original (including the GPL-3.0-or-later local phoneme processor) are documented in
[docs/01-original-nod.md](docs/01-original-nod.md#licence-and-component-notes).

New code in this repository is licensed under the Apache License 2.0,
the same terms as the original.

## Licence

Apache-2.0 — see [LICENSE](LICENSE). Contributions are licensed under the
same terms.
