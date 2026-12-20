# Architecture

nod-agents-rs is a personal agent server for one owner, with a web client and a native desktop client. See the [port, route, and table inventory](docs/03-architecture-and-inventory.md) and the [architecture decisions](docs/adr/README.md).

## Crates

```mermaid
graph TD
  desktop[nod-desktop<br/>GPUI client] --> ports & shared
  server[nod-server<br/>HTTP API, policy, storage] --> runtime & providers & ports & shared
  runtime[nod-runtime<br/>turn loop, tools, sessions] --> ports & shared
  providers[nod-providers<br/>models, channels, containers] --> ports & shared
  ports[nod-ports<br/>traits without vendor types] --> shared[nod-shared<br/>wire contracts]
  artifacts[nod-artifacts<br/>artifact command-line tool]
```

The arrows show direct dependencies between workspace crates. Product policy lives in `nod-server`, and the runtime uses capability traits from `nod-ports`. The desktop talks to the server over HTTP. In local mode it starts a server and uses a supplied PostgreSQL connection or starts its bundled PostgreSQL. The workspace image builds and installs `nod-artifacts` as a standalone command ([artifact tool decision](docs/adr/0003-rust-artifact-tool-in-workspace.md)).

## How one message becomes an answer

1. **Intake.** The [server](crates/nod-server/src/lib.rs) and [thread service](crates/nod-server/src/thread.rs) write the message, its attachments and a queued turn in one transaction under the thread lock.
2. **Claim.** The worker gets a lease and a fence token. The token guards turn writes and settlement against a worker that has lost its claim.
3. **Run.** The `nod-runtime` executor loads the session, calls the model, and runs tools. Server policy checks whether the owner authorized a committing action. The runtime reports an uncertain tool outcome and stops retrying it.
4. **Settle.** The terminal transaction saves the answer, attachments, usage, and a durable record of the pending session append in `session_appends`.
5. **Append**: queued entries are added to the session log and removed from the queue in one transaction. A crash between 4 and 5 loses nothing; the next load applies them ([ADR 0001](docs/adr/0001-durable-session-append.md)).

## State

| What | Where |
|---|---|
| Messages, turns, tasks, schedules, jobs, artifact rows | PostgreSQL. The schema is applied at boot and is safe to repeat |
| Session logs | PostgreSQL table `private_objects`, compare-and-swap on a version |
| Credentials | Encrypted Vault rows. `NOD_VAULT_KEY` takes precedence over the platform key store. The local desktop launcher passes its profile key in this variable |
| Uploaded files, access key, workspaces | `NOD_DATA_ROOT` (default `.local`). The server creates the access-key file in local access mode |
| Background jobs | Table `nod_jobs`. A claim has a token and a lease that is renewed while the handler runs |

## Concurrency rules

- One lock per owner, a row in `nod_locks`, orders changes to the thread. Account and model settings have their own locks.
- The in-memory model cache is replaced only by newer database state.
- Job handlers can be dropped when their claim is lost, so their effects must be transactional or safe to repeat.

## Outside the process

The browser and workspace sandbox run in separate containers. The Claude command-line relay runs the installed Claude process, and local speech needs an external worker with an inference bundle. See the [security invariants](docs/06-security-invariants.md) for the boundaries these components must preserve.
