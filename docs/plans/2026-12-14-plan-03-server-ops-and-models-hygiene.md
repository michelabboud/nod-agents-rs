# Plan 03: Server Ops, Models Endpoints & Storage Hygiene

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` lines 7–11, 20, 32, 33 (8 items)
- **Upstream reference (for Slice 3B):** `/home/michel/projects/nod` (`src/providers/pi/models.ts:279, 399-401, 1361, 1525-1527`, `src/server/models.ts:1622-1641, 1847-1858`)

## Execution Order

- **Independent slices:** **3E** (`schedules.rs`) can run independently in parallel with any other slice.
- **Shared-file sequencing:**
  - `models.rs` is touched by **3B** then **3C** (run **3B → 3C** sequentially).
  - `main.rs` is touched by **3A**, **3B**, and **3D** in non-overlapping functions (`1551-1593`, `2261-2275`, `1422-1433`); run sequentially if a single lane owns `main.rs`.

---

## Slice 3A: Bounded Graceful SIGTERM Shutdown (`BACKLOG.md:20`)

- **Owned files:**
  - `crates/nod-server/src/events.rs` (`45-81`)
  - `crates/nod-server/src/lib.rs` (`1512-1559`, `AppState`)
  - `crates/nod-server/src/browser_handoff.rs` (`874-971`)
  - `crates/nod-server/src/main.rs` (`1551-1593`)
  - `crates/nod-server/tests/phase1.rs` (shutdown SSE test)

- **Problem & root cause:**
  - `main.rs:1551-1553` runs `axum::serve(listener, app).with_graceful_shutdown(shutdown_signal()).await` and only calls `shutdown.store(true, SeqCst)`, `speech.pause()`, and `registry.cancel_all()` *after* `axum::serve` returns (`main.rs:1559-1567`).
  - `GET /api/events` (`EventStream`, `lib.rs:1512-1559`) and `GET /api/browser-handoff/stream` (`handoff_stream`, `browser_handoff.rs:874-971`) hold open connections indefinitely because `EventBus` (`events.rs:45-81`) has no close/shutdown notification and `handoff_stream` creates an unlinked `CancellationToken::new()` (`browser_handoff.rs:895`). Open browser tabs block `SIGTERM` until `SIGKILL`.

- **Exact changes:**
  1. Add a shared `shutdown_token: tokio_util::sync::CancellationToken` (already a workspace dep used in `browser_handoff.rs:895`) on `AppState` (initialized in `main.rs` and test helpers) AND/OR a `close(&self)` / `watch::Sender<bool>` on `EventBus` (`events.rs:45-81`).
  2. In `EventStream` (`lib.rs:1512-1544`), race `poll_recv` against the shutdown signal/token so the SSE stream yields `Poll::Ready(None)` immediately on shutdown.
  3. In `handoff_stream` (`browser_handoff.rs:895`), derive `state.shutdown_token.child_token()` instead of `CancellationToken::new()` so active handoff streams stop when the server shuts down.
  4. In `main.rs:1551-1593`:
     - When `shutdown_signal()` resolves on `SIGTERM` or `SIGINT`, **immediately** trigger `shutdown_token.cancel()`, `shutdown.store(true, SeqCst)`, `speech.pause()`, and `registry.cancel_all()` inside the signal task (or via a `tokio::select!` / notified wrapper around `with_graceful_shutdown`), so running work and open SSE/handoff streams stop right when the signal arrives.
     - Bound `axum::serve(...).with_graceful_shutdown(...)` (or post-signal drain) with a `10s` timeout (`tokio::time::timeout(Duration::from_secs(10), ...)`), well under `docker-compose.yml`'s `stop_grace_period: 15s`, logging a warning if forced drain triggers and still running final pool/worker cleanup before process exit.

- **Tests to add:**
  - Server integration test: bind an axum router on `127.0.0.1:0`, open a real HTTP `GET /api/events` SSE stream (keeping the client socket open), trigger the shutdown token, and assert the SSE stream closes and `serve` exits within `2s`.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server sse_closes_on_shutdown -- --ignored
  ```

---

## Slice 3B: Keyless Local Model Servers & Explicit Custom-Server Key Removal (`BACKLOG.md:7, 32`)

- **Owned files:**
  - `crates/nod-server/src/models.rs` (`2412-2457`, `3373-3443`, `5283-5290`, tests)
  - `crates/nod-server/src/curator.rs` (`144-154`)
  - `crates/nod-server/src/main.rs` (`2261-2275`)
  - `crates/nod-providers/src/llm.rs` (`1315-1317`, `1492`, `1750`, `2044`)

- **Exact changes:**
  1. **Keyless local endpoints (`BACKLOG.md:7`):**
     - In `models::chat_candidate` (`models.rs:2442-2444`), allow an empty `credential_key` when `credential_type == "endpoint"`:
       ```rust
       if credential_type != "endpoint" && credential_key(credential).trim().is_empty() {
           return None;
       }
       ```
       (Note `Some("claude_cli")` already returns before `:2442`.)
     - In `ModelCurator::resolve` (`curator.rs:152-154`), allow empty `api_key` when the credential type is `"endpoint"` (skip the `if api_key.is_empty()` rejection for `"endpoint"`).
     - In the review/trust model resolver (`main.rs:2273-2275`), allow empty `api_key` when the credential type is `"endpoint"`.
     - In `crates/nod-providers/src/llm.rs`: guard `auth_header()` usage in `complete_tools_chat` (`:1492`), `complete_chat_at` (`:1750`), and `list_openai` (`:2044`) with `if !self.api_key.trim().is_empty()` so keyless endpoints do NOT receive a malformed `Authorization: Bearer ` header (matching `list_endpoint_models:2946` and `endpoint_server_json:3063`).
  2. **Explicit saved-key removal (`BACKLOG.md:32`):**
     - In `Models::add_endpoint` (`models.rs:3373-3443`):
       - Extend allowed request keys (`:3376-3381`) from `["url", "key", "provider"]` to `["url", "key", "provider", "clearKey"]`.
       - Validate `clearKey`: if present, it MUST be `Value::Bool(true)` (return `400 Bad Request` on `false` or non-bool); if `clearKey: true` AND a non-empty `key` are both submitted, return `400 Bad Request`.
       - Reject non-string `provider` or non-string `key` (unless `null`/omitted? Wait: reject non-string `provider` and non-string `key` when present — check existing callers/tests first; keep `None`/omitted `key` meaning "keep existing").
       - At `:3416-3424`: when `clear_key` is `true`, do **not** fall back to `existing`'s saved key — store `{ "type": "endpoint", "url": ..., ... }` with no `"key"` field, clear `keyEnding` on the connection row, and save via `save_connection_catalog` (`vault::grant_put_on` updates vault so the old key is removed). When `clearKey` is omitted and `key` is blank/omitted, keep existing behavior (reuse `existing`'s saved key).

- **Tests to add:**
  - `models.rs` / `phase1.rs`:
    1. Adding an Ollama/LM Studio endpoint with no `key` produces `onboarding_usable().is_ok()` and `configuration_for(...).llm_ready == true`.
    2. Submitting `{ "url": ..., "clearKey": true }` removes the saved key (`keyEnding` becomes `None`, vault grant has no `key`) without deleting the connection or losing selected models; `{ "url": ..., "clearKey": false }` and `{ "url": ..., "key": "sk-1", "clearKey": true }` return `400`.
    3. Keep existing `blank_key_at_a_new_endpoint_never_sends_or_saves_the_other_endpoints_key` (`models.rs:6435-6512`) passing.
  - `llm.rs`: mock HTTP test verifying `complete_chat` and `complete_with_tools` with `api_key = ""` omit the `Authorization` header completely.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-providers llm::
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server models:: -- --ignored
  ```

---

## Slice 3C: Durable OAuth Refresh Token Persistence (`BACKLOG.md:10`)

- **Owned files:**
  - `crates/nod-server/src/models.rs` (`521-534`, `714-857`, `4580-4685`, tests `6624-6730`)

- **Problem & root cause:**
  - `Models::read_and_refresh` (`models.rs:4598-4685`) calls `self.oauth.openai_refresh(&current).await` (`:4645`) inside `change_versioned` (`:714-857`), holding a Postgres transaction open across the network exchange.
  - After OpenAI consumes and rotates the single-use refresh token, `read_and_refresh` stores `{ original, replacement }` only in RAM (`pending_oauth_refreshes`, `:4651-4661`), and only commits `vault::grant_put_on` at `:841` (`tx.commit().await?`). A crash/SIGTERM between `:4645` and `:841` loses the rotated token.

- **Exact changes:**
  1. Refactor `Models::read_and_refresh` (`:4598-4685`) so the OpenAI token exchange does NOT hold a long-lived `change_versioned` transaction open across network I/O and catalog updates:
     - First, under a short lock/read (`read_state`), inspect whether refresh is needed and capture `(connection_id, current_credential, version)`. (Also check `pending_oauth_refreshes` in case an earlier commit failed transiently.)
     - Perform `self.oauth.openai_refresh(&current).await` outside the `change_versioned` transaction (serialized per-connection/owner via an in-process async mutex/singleflight guard so concurrent callers don't double-refresh the same single-use token!).
     - Immediately upon `Ok(next)`: record in `pending_oauth_refreshes` AND persist the rotated credential to `vault_app_grants` (plus `model_connections` metadata if needed) in a dedicated, minimal immediate transaction (`begin` -> `vault::grant_put_on` -> `commit`) before any further state work.
     - Only remove from `pending_oauth_refreshes` after the commit succeeds; if the immediate commit fails transiently (e.g. lock timeout), keep it in `pending_oauth_refreshes` so the in-process retry reuses `replacement` without re-exchanging `original`.
     - If another caller changed/deleted the credential concurrently while the HTTP refresh was in flight, preserve safe conflict handling (do not overwrite a newer credential).
  2. Keep `rotated_token_survives_failed_vault_write_and_is_reused_without_an_exchange` (`models.rs:6624-6730`) passing (or update setup only if method signature requires, keeping the exact invariant tested).

- **Tests to add:**
  - Verify rotated refresh token is committed to `vault_app_grants` immediately upon exchange even if a downstream catalog/settings operation fails afterward.
  - Verify concurrent `Models::read` calls on an expiring OpenAI credential trigger only one `openai_refresh` HTTP call.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server rotated_token -- --ignored
  ```

---

## Slice 3D: Scheduled Artifact Sweep, Session Archive Pruning & `.nod-*.tmp` Cleanup (`BACKLOG.md:8, 9, 33`)

- **Owned files:**
  - `crates/nod-server/src/main.rs` (`1371-1482`, specifically `sweep_phase` at `1422-1433` and `memory-maintenance` at `1404-1410`)
  - `crates/nod-server/src/db.rs` (`286-289` `private_objects` schema/migration)
  - `crates/nod-server/src/objects.rs` (`205-237`)
  - `crates/nod-server/src/thread.rs` (`4056-4087`)
  - `crates/nod-server/src/local_files.rs` (`1750-1757`)

- **Exact changes (all retention bounds locked):**
  1. **Scheduled artifact sweep (`BACKLOG.md:9`):**
     - In `main.rs:1422-1433` (`sweep_phase`, invoked every 5 minutes by the `"heartbeat"` cron schedule): call `crate::artifacts::sweep_eligible(&pool, &owner_id).await`, logging any `Err` with `tracing::warn!` (and debug-logging nonzero deleted counts) without aborting `tasks.wake_due()`.
  2. **Archived session retention (`BACKLOG.md:8`):**
     - In `crates/nod-server/src/db.rs:286-289`, add `created_at timestamptz NOT NULL DEFAULT now()` to `private_objects` and run idempotent `ALTER TABLE private_objects ADD COLUMN IF NOT EXISTS created_at timestamptz NOT NULL DEFAULT now();` in DB initialization/migrations.
     - In `crates/nod-server/src/objects.rs`, add `pub async fn prune_session_archives(executor, owner_id: &str, session_id: Option<Uuid>, keep_latest: i64, max_age_days: i32) -> Result<u64, sqlx::Error>`:
       - Targets **only** archive rows matching `object_key LIKE 'sessions/%/%.jsonl'` (or `'sessions/' || session_id || '/%.jsonl'` when scoped) — **never** the live key `sessions/{session_id}.jsonl` (`LIKE 'sessions/%/%.jsonl'` strictly requires a `/` between `sessions/` and `.jsonl`).
       - For each `session_id` (grouping by `split_part(object_key, '/', 2)`): retain the newest `keep_latest = 5` archives that are `< max_age_days = 30` days old (always keeping at least the newest `1`? Wait: lock the policy cleanly — keep up to the newest **5** per session, and delete any archive ranked `> 5` OR older than **30 days**).
     - Call `objects::prune_session_archives(..., Some(session_id), 5, 30)` right after archival inside `load_session_in_tx` (`thread.rs:4056-4087`), and call `objects::prune_session_archives(&pool, &owner_id, None, 5, 30)` inside the hourly `"memory-maintenance"` worker (`main.rs:1404-1410`).
  3. **Full-disk `.nod-*.tmp` cleanup (`BACKLOG.md:33`):**
     - In `crates/nod-server/src/local_files.rs:1750-1757` (`write_new_file`), if `file.write_all(data)` returns `Err(error)`, drop `file` and call `let _ = std::fs::remove_file(path);` before returning `Err(error)`.

- **Tests to add:**
  - `artifacts` / `fresh_boot.rs`: `sweep_eligible` invoked via `sweep_phase` removes expired unreferenced upload.
  - `objects.rs` / `fresh_boot.rs`: archive pruning keeps the 5 newest archives within 30 days, deletes older/excess ones, and never deletes `sessions/{id}.jsonl`.
  - `local_files.rs`: failing `write_new_file` (or read-only/failing writer simulation) leaves zero `.nod-*.tmp` files in the folder.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server local_files -- --nocapture
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server --test fresh_boot -- --ignored
  ```

---

## Slice 3E: Schedule Post-Run Browser Cleanup Cancellation Safety (`BACKLOG.md:11`)

- **Owned files:**
  - `crates/nod-server/src/schedules.rs` (`1920-1951`, `2007-2014`, `2115-2120`, tests)

- **Problem & root cause:**
  - `jobs::process_one` (`jobs.rs:666-670`) races `renew_claim` against `handler.handle(&job)` in `tokio::select!`.
  - In `Schedules::dispatch_due` (`schedules.rs:2115-2120`, and similarly `stop_run:1920-1926` / `cancel_waiting_run:1931-1951`), once `tx.commit()` marks the waiting run cancelled in DB, `finish_waiting_run_cancellation(cancelled).await` awaits `self.runtime.clear_browser(*session).await` (`:2010`) in the caller future. If `process_one` drops that future on claim loss/shutdown, `clear_browser` is aborted mid-cleanup and never retried.

- **Exact changes (`schedules.rs:2007-2014`):**
  - Inside `finish_waiting_run_cancellation` (or a detached helper called post-commit):
    1. Call `self.runtime.abort_turns(&cancelled.ids);` synchronously (non-async).
    2. If `!cancelled.browsers.is_empty()`, clone `runtime = Arc::clone(&self.runtime)` and `browsers = cancelled.browsers` and run the `clear_browser` loop inside `tokio::spawn(async move { ... })` (detached from caller cancellation), and in non-cancellable callers optionally await the `JoinHandle` if desired — wait: `tokio::spawn` returns a `JoinHandle` which continues running even if dropped! So awaiting the `JoinHandle` keeps normal callers waiting for cleanup completion while guaranteeing `clear_browser` finishes even if the outer `process_one` / request future is cancelled!
    - Also put a bounded `tokio::time::timeout(Duration::from_secs(15), ...)` around each `clear_browser` call inside the spawned task so a wedged browser cannot leak a forever-stuck task.

- **Tests to add in `schedules.rs` / `phase1.rs`:**
  - Mock `TaskRuntime::clear_browser` waiting on a `Notify` barrier; cancel/drop the `dispatch_due` future immediately after DB commit and assert `clear_browser` is still driven to completion.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server schedules_tasks_flow -- --ignored
  ```
  Then run the full standard gate in [README.md](README.md).

---

## Stop / Escalate If

- `EventStream` / `handoff_stream` shutdown breaks any client reconnect test or leaves `nod-server` hanging > 10s.
- Existing tests in `models.rs` rely on blank `"key"` clearing or `auth_header` always emitting `Bearer ` on empty keys (check and report before altering unrelated tests).
- `db.rs` migration on `private_objects` encounters a table lock or schema incompatibility on existing local DBs.
