# Architecture

nod-agents-rs is a personal agent server for one owner, with a web client and a native desktop client. This page is the map. The full inventory of ports, routes and tables is in [docs/03-architecture-and-inventory.md](docs/03-architecture-and-inventory.md), and decisions are in [docs/adr](docs/adr/README.md).

## Crates

```mermaid
graph TD
  desktop[nod-desktop<br/>GPUI client] --> shared
  server[nod-server<br/>HTTP API, policy, storage] --> runtime & providers & ports & shared
  runtime[nod-runtime<br/>turn loop, tools, sessions] --> ports & shared
  providers[nod-providers<br/>models, channels, containers] --> ports & shared
  ports[nod-ports<br/>traits without vendor types] --> shared[nod-shared<br/>wire contracts]
```

Cargo enforces these arrows. Vendor SDKs stay in `nod-providers`, product policy stays in `nod-server`, and the runtime sees capabilities only as traits. The desktop app talks to the server over HTTP and, in local mode, starts its own server and PostgreSQL.

## How one message becomes an answer

1. **Intake** (`lib.rs`, `thread.rs`): the message, its attachments and a queued turn are written in one transaction under the thread lock.
2. **Claim**: a worker takes the turn with a lease and a fence token. Every later write from that turn checks the fence, so a stopped or expired turn cannot write.
3. **Run** (`nod-runtime`): the executor loads the session, calls the model and runs tools. An action that commits the owner to something needs their approval first. When a write was sent but its result is unknown, the turn records that and does not repeat it.
4. **Settle**: the answer, attachments, usage and the new session entries (table `session_appends`) are committed together.
5. **Append**: queued entries are added to the session log and removed from the queue in one transaction. A crash between 4 and 5 loses nothing; the next load applies them ([ADR 0001](docs/adr/0001-durable-session-append.md)).

## State

| What | Where |
|---|---|
| Messages, turns, tasks, schedules, jobs, artifact rows | PostgreSQL. The schema is applied at boot and is safe to repeat |
| Session logs | PostgreSQL table `private_objects`, compare-and-swap on a version |
| Credentials | Vault table, encrypted; the key comes from `NOD_VAULT_KEY` or the key store |
| Uploaded files, access key, workspaces | `NOD_DATA_ROOT` |
| Background jobs | Table `nod_jobs`. A claim has a token and a lease that is renewed while the handler runs |

## Concurrency rules

- One lock per owner, a row in `nod_locks`, orders changes to the thread. Account and model settings have their own locks.
- The in-memory model cache is replaced only by newer database state.
- Job handlers can be dropped when their claim is lost, so their effects must be transactional or safe to repeat.

## Outside the process

Browser, workspace sandbox, local speech and the Claude CLI run as separate processes or containers. Each is unavailable, with a clear error, until it is configured. Security rules that must survive any change are in [docs/06-security-invariants.md](docs/06-security-invariants.md).
