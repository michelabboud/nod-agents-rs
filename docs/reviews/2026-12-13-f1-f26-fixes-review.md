# Deep and mechanical review of the F1–F26 fixes

| | |
|---|---|
| Target / base | `23fec2105d3db70a3d6f730909e002e05a2b1de0` / `dc3f905f299a277c23f41582aba3ffc4492f996a` |
| Date | 2026-12-13 |
| Deep reviewers | GPT-6.2 Sol, effort xhigh, through hexe: two separate lanes, one scope each (part A, part B) |
| Mechanical reviewer | Claude Haiku 5.5, effort high, through hexe (profile `fox-haiku`). Partial: about a quarter of the files |
| Instrument failures | GPT-6 Luna at max effort stopped on a transient sandbox mount error before reporting; a fresh lane completed later, and its report is at the end. Part B hit the same error at its last cross-check, after its findings were written |
| Validation | Claude Opus 5.5, against source, with the full test run on the same commit |
| Project stage | MVP |

## Validation

**Verdict: the target does not ship.**

CONFIRMED against source: artifact sweep race; message hidden when its last attachment is deleted although text remains; `create_audio` commit failure reported as "did not run"; the separate version read in oversized-session recovery; session recovery by message order; the initial access token reused after a lazy refresh; cache generation ordering in `reload()`; the superseded credential written back by the catalog refresh; detached job heartbeat; the notification-preferences tool writing outside the preferences lock; malformed catalog entries accepted as an empty catalog; `"usage": {}` counted as an expectation; the first-brief backfill on established databases; desktop `sending` cleared by a poll; desktop merge gap and string timestamp order; `Path::exists()` hiding metadata errors; the Docker smoke fixture bound to loopback; the Compose default version.

Added by the coordinator:

- `jobs.rs` `process_one`: `notify_waiters` stores no permit. If the handler finishes while a heartbeat write is in progress, the stop signal is lost and settlement waits up to one more interval (15 s).
- `db.rs`: startup drops and re-creates the `turns_session` trigger in two commits. A turn inserted in between fails with a null `session_id`. This predates the change under review, and it failed `enqueued_turn_executes_through_worker` in the full run.

NOT TAKEN as defects: the OTLP exporter and the app-connection broker. Both are reached only by explicit owner configuration or action and are outside the owner's instruction to stop default data sharing.

Test run on the target: workspace tests 3 failed (two eval unit tests broken by the new rule that a scenario must have expectations; one desktop port test that passed 5 of 5 when repeated alone); PostgreSQL suite 1 failed (above); recorded evals passed; strict lint and formatting failed.

**Late mechanical report (Luna).** It arrived after this verdict and repeats, independently, 13 of the defects above. Two items are its own: timestamp-only history cursors skip messages that share a timestamp (known; kept on purpose for clients that send only a timestamp; the desktop sends timestamp and id), and the desktop test that calls the send function instead of the button (CONFIRMED, fixed in round 2).

---

# Part A — message, turn and session path

**Hold `23fec2105d3d`.** The patch fixes composite pagination and the reported backup-selection case. It still allows session history to be lost, duplicated, or overwritten, and an unconfirmed write can still trigger a full-turn restart.

**UNVERIFIED:** Build, test, and runtime results. This was a read-only source review of `dc3f905f299a..23fec2105d3d`.

## Finding dispositions

**F2 · PARTIAL · BLOCKING — The artifact sweep can delete a successfully claimed upload.** Structured intake now persists `displayText`, `replyToMessageId`, `questionAnswer`, and attachments in the message transaction. If an upload expires while that transaction holds its row lock, the sweep can select the still-unclaimed row. Its later update waits for the submit to commit, then marks the artifact for deletion by ID alone. The successful message points to a missing file. Recheck eligibility in the sweep’s conditional update and unlink only when it returns a row. `lib.rs:1246` · `thread.rs:1234` · `artifacts.rs:569`

**F3 · PARTIAL · BLOCKING — Final settlement can attach a file the owner already deleted.** Update and final messages now save attachments in the message insert, and successful settlement releases staging after commit. If the owner deletes a staged report from the artifact library before `send_message` settles, deletion scrubs only existing messages. Settlement then writes the cached attachment and reports success. Lock and revalidate staged artifact rows in the same transaction as publication. Report an unavailable file if validation fails, including for an attachment-only final. `thread.rs:10182` · `thread.rs:13534` · `thread.rs:14382` · `artifacts.rs:507`

**F4 · PARTIAL · BLOCKING — An unconfirmed commit can still trigger a full-turn restart.** The overflow guard blocks restarts after a write returns `Completed`. If `create_audio` commits the assistant audio row and loses the commit acknowledgement, it returns `Failed` with “The action did not run.” The executor leaves `ran_non_read_tool` clear. If the next model step overflows and compaction succeeds, the turn can restart and publish the audio again. Carry a typed uncertain-write outcome and block both overflow restarts and transient retries when a write may have committed. `thread.rs:12360` · `executor.rs:1088` · `thread.rs:14178`

**F5 · PARTIAL · BLOCKING — History returns the visual payload, but the desktop still omits the answer content.** State, pagination, and search now project the structured fields. The desktop decodes them. For the presentation-only facts fixture, the desktop renders the type and title and drops the order reference, which is the answer. Render the facts content from `presentation` and assert that the reference appears on screen. `thread.rs:2887` · `thread.rs:2927` · `ui.rs:3049` · `phase4_runtime.rs:6463`

**F6 · PARTIAL · BLOCKING — Session recovery guesses from message order.** It reconstructs a simple missing tail, but settlement still commits before the session append, with no durable record of the pending append. Record the session entries with settlement, keyed by session and turn, and apply them in order before context loading. Preserve the applied checkpoint across compaction and rebase. `thread.rs:13553` · `thread.rs:14387`

- **A reply can be lost permanently.** Queue B before A finishes, then crash after A settles. B’s source timestamp precedes A’s reply, so B’s recovery query excludes it. Once B appends its own reply, subsequent loads take B as the last recorded row and skip A’s reply. A summary-only rebased log also provides no matching row, so recovery declines to append anything. `thread.rs:3859` · `thread.rs:3980`
- **A reply can be duplicated or brought back after compaction.** Let B recover A as `msg:<message ID>` while A’s worker pauses after settlement. A’s late append uses `assistant:<turn ID>`, which passes the exact-ID deduplication check. If B compacted the recovered reply in the meantime, the late append places the reply after the summary and makes it visible again. `thread.rs:3838` · `thread.rs:4209`

**F7 · PARTIAL · BLOCKING — Oversized recovery can overwrite a healthy session.** The write path enforces the size cap. The read path treats every object-read error as recoverable and fetches the version separately. If recovery reads oversized V1 and a concurrent writer installs healthy V2 before the version query, recovery compares against V2 and can overwrite it with a 30-message seed. Even without a race, the append path can replace a readable-in-principle oversized log with only the newest turn, losing summaries and tool results. Return the rejected version from the same database read, propagate database errors, and preserve the old object until a bounded repair can retain its context. `objects.rs:115` · `thread.rs:3799` · `thread.rs:4053`

**F13 · PARTIAL · BLOCKING — Dispatch can time out without recording whether a write took effect.** The select observes deadline, cancellation, and lease loss for yielding tools. If an `update` message insert commits while its acknowledgement is pending, the timeout drops the future and the server persists a generic model failure telling the owner to try again. The tool call gets no uncertain-outcome event. Record the write attempt and its outcome by claim and call ID so the record survives a fence change, and surface uncertainty in settlement. Also check the deadline before polling dispatch and move blocking file operations off the executor. A stalled synchronous `share_file` read currently holds the select past every signal. `executor.rs:1024` · `thread.rs:12037` · `thread.rs:14291`

**F18 · FIXED for the server.** `/api/state` supplies initial `hasMore`. The composite cursor uses the same timestamp and ID ordering as the query, including timestamp ties. `lib.rs:351` · `lib.rs:384` · `thread.rs:2807`

**F23 · FIXED.** After a structured failure, the loop scans past an undersized backup to a fitting later candidate, while preserving the primary-overflow rule. `thread.rs:3480` · `thread.rs:3547`

**F24 · PARTIAL · BLOCKING — The turn’s agent and context budget use different snapshots.** The worker captures the agent before spawning the turn, then session loading and compaction independently read the live model. If the owner switches from a 128k model to a 32k model between those reads, the current turn can persist truncation under the 32k budget while it still runs the 128k agent. Resolve the agent and budget together from one snapshot of the usable candidates and pass that budget through the turn. `thread.rs:15008` · `thread.rs:13876` · `thread.rs:4249`

## Additional regressions

- **BLOCKING — Deleting a file can hide the entire message.** Deleting the last attachment from a newly supported structured submission or final reply sets `hidden_at` even when the message still has text or a presentation. Preserve visibility whenever any message content survives the scrub. `thread.rs:13534` · `artifacts.rs:550`
- **BLOCKING — Lazy OAuth refresh can reuse the expired token on the next model step.** With an expired token, step one refreshes it and can return tool calls. Step two sees the fresh cache and skips refresh, then sends the old `initial_access` token and can fail authentication after the tool ran. Resolve access from the current cache for the turn’s selected candidate after the optional refresh on every step. `thread.rs:112` · `models.rs:4457`

## Tests that miss the claimed behavior

- **MINOR · F4.** The write→overflow test uses `SessionRuntime::default()`, which disables compaction. Removing the guard would still leave the test’s third step unreachable. Configure a working summarizer and window, and use a read-only overflow case to prove the fixture can restart. `phase4_runtime.rs:7329` · `thread.rs:13800`
- **MINOR · F6/F7.** The compacted-history test never inserts the missing settled turn described in its comment. The oversized test would pass with an unconditional overwrite because it checks only that the resulting version changed. Insert a settled turn absent from the rebased blob and assert exactly-once recovery, then interleave a newer valid write and assert it survives recovery. `phase4_runtime.rs:7433` · `phase4_runtime.rs:7482` · `phase4_runtime.rs:7550`

---

# Part B — accounts, models, jobs, schema, providers, desktop, evals, CI

ESCALATE: The filesystem sandbox failed to mount during the final source cross-check. I stopped repository access at that boundary. The completed review below identifies release blockers in `23fec2105d3db70a3d6f730909e002e05a2b1de0`.

**Do not ship this revision.** Catalog refresh can overwrite a rotated OAuth credential, a cancelled worker can leave a job heartbeating indefinitely, and the upgrade can record a first brief that never ran. This was a read-only review against `dc3f905f299a277c23f41582aba3ffc4492f996a`. Build, test, PostgreSQL, Docker, and hosted CI execution are **UNVERIFIED**.

## Finding verdicts

| Finding | Verdict | Evidence and remaining gap |
|---|---|---|
| F1 | **FIXED** | Settings reads and writes force both flags off, startup clears persisted `true` values, and runtime synchronization disables both services. `account.rs:66`, `db.rs:158`, `analytics.rs:1144` |
| F8 | **FIXED** | The session reads adapter availability. Production constructs traces without a delivery adapter. `account.rs:582`, `main.rs:605` |
| F9 | **PARTIAL · BLOCKING** | The typed path rejects disconnected rows. The database-only path still accepts a connected selected row with no usable credential or transport spec. The typed loader also drops historical bare definitions. Use a single eligibility check, normalize supported legacy definitions, and fail closed when model access is unavailable. `account.rs:633`, `account.rs:642`, `models.rs:125` |
| F10 | **PARTIAL · BLOCKING** | A missing array errors. A response such as `{"data":[{"id":42}]}` still becomes a successful empty catalog and replaces the saved working list. Reject malformed entries before committing and preserve the distinct handling of a genuinely empty response. `llm.rs:2050`, `llm.rs:2061`, `models.rs:3312` |
| F11 | **PARTIAL · BLOCKING** | The configuration endpoint is live. If the primary goes to `reconnect` while a backup remains usable, chat can use the backup while interaction selection returns `model_required`. An open desktop also keeps its boot-time configuration after the owner connects a model in the browser. Share candidate eligibility with the agent factory and refresh desktop configuration on server updates. `models.rs:2366`, `thread.rs:150`, `lib.rs:839`, `ui.rs:2082` |
| F12 | **PARTIAL · BLOCKING** | Fresh claim tokens fence completion, both failure branches, deferral, and heartbeat. Expiry reclaim holds the row lock while invalidating the token. The heartbeat and handler lifetimes still allow stranded work and work after ownership loss. See below. `jobs.rs:459`, `jobs.rs:526`, `jobs.rs:650` |
| F14 | **PARTIAL · BLOCKING** | `change()` builds its snapshot under the writer lock and avoids the old post-commit reload error. An unlocked `reload()` can still supersede a newer database state. See below. `models.rs:658`, `models.rs:765`, `models.rs:831` |
| F15 | **PARTIAL · BLOCKING** | Account PATCH, survey acknowledgement, and welcome now serialize. The notification-preferences tool and local-file keep-out writer still bypass the preferences lock. See below. `account.rs:689`, `account.rs:824`, `main.rs:3016`, `local_files.rs:1093` |
| F16 | **PARTIAL · BLOCKING** | The transaction commits the backfill and marker together. Two target-version initializers serialize on the existing session lock. The upgrade treats established unmarked databases as interrupted installs. See below. `db.rs:20`, `db.rs:54` |
| F17 | **PARTIAL · BLOCKING** | The immutable outgoing draft preserves newer edits and supplies the echo text. A state refresh can still clear the in-flight send flag before the POST settles. See below. `state.rs:313`, `state.rs:366`, `state.rs:390` |
| F18, desktop | **PARTIAL · BLOCKING** | The desktop consumes initial `hasMore` and sends the composite cursor. Its merge can still lose history or mix threads. See below. `state.rs:226`, `state.rs:288`, `state.rs:321` |
| F19 | **FIXED** | The desktop disables the send action and guards its handler. The production delivery factory is disabled. The factory comment should describe drafts as local and new submissions as unavailable. `ui.rs:1852`, `ui.rs:2433`, `feedback.rs:743` |
| F20 | **PARTIAL · BLOCKING** | A readable corrupt state file and a visible `PG_VERSION` stop regeneration. An inaccessible cluster can still be mistaken for a fresh profile. See below. `launch.rs:1185` |
| F21 | **PARTIAL · BLOCKING** | Empty directories, duplicate IDs, unknown expectation fields, and `"expect": {}` are rejected. A fixture containing only `"expect": {"usage": {}}` passes validation and contributes zero assertions. Require at least one effective assertion and test the CLI exit status. `evals.rs:371`, `evals.rs:502`, `evals.rs:1284` |
| F22 | **PARTIAL · BLOCKING** | Survey persistence is asserted and missing Python prerequisites fail explicitly. The new success test observes fetched history after the pending echo is cleared. The heartbeat test can pass with renewal disabled. The desktop visual branch still renders a label for a presentation-only message. See below. `phase1.rs:418`, `launch.rs:2278`, `ui.rs:3779`, `phase1.rs:5231`, `ui.rs:3049` |
| F25 | **PARTIAL · BLOCKING** | The Docker job adds container probes, but the build fixture is unreachable through the default Linux Docker bridge. The new step also bypasses Compose and never writes and reopens application state. See below. `.github/workflows/ci-docker.yml:50`, `.github/workflows/ci-docker.yml:74` |
| F26 | **PARTIAL · BLOCKING** | The quick start names the binary and macOS packaging reads `VERSION`. The self-host guide now promises a `1.36.7` default, but invoking Compose without `NOD_VERSION` tags and labels the `1.36.7` build as `1.35.5`. Resolve `VERSION` in the documented launch path and use it for both the image tag and build argument. `README.md:91`, `build-macos-app.sh:29`, `docs/self-host.md:77`, `docker-compose.yml:172` |

## Defects and failure scenarios

- **BLOCKING · Catalog refresh can restore a superseded credential.** Catalog refresh reads credential A and starts discovery outside the model lock. A turn refreshes A to B and commits the rotated token. When discovery finishes, the catalog writer stores A again and marks the connection `connected`. Once A expires, the next refresh can require a new sign-in. Fence catalog writes by the credential version used for discovery, including the sign-in catalog writer. Apply discovered credential fields only if that version is still current. `models.rs:3293`, `models.rs:3312`, `models.rs:4452`, `models.rs:4599`

- **BLOCKING · A turn can send an expired credential after another turn refreshes it.** Two agents are created with expired credential A. The first agent refreshes it to B. The second checks the current cache, sees B is fresh, and sends its captured A. Compaction has a related gap: its summarizer resolves cached access and calls the transport without lazy refresh. Resolve and use one current access snapshot through a shared async path for chat candidates and summarization. The database lock does serialize refresh exchanges and rechecks freshness under that lock. `thread.rs:113`, `thread.rs:136`, `thread.rs:3261`, `models.rs:658`

- **BLOCKING · A successful token exchange can outlive its database write.** If the provider consumes a refresh token and returns a replacement, a vault write or commit failure leaves the consumed token stored. The next call can then mark the connection for reconnect. Keep the returned credential in an owned refresh operation and retry persistence, against the original credential version, before exchanging again. A process crash across the provider and database boundary still needs provider-supported recovery or explicit reconnect. `model_oauth.rs:839`, `models.rs:704`, `models.rs:769`

- **MINOR · Valid fractional expiry triggers needless refresh.** Provider credentials accept a fractional epoch-millisecond value, but both server freshness checks read it as an integer and substitute zero. Such a credential refreshes even when its expiry is far away. Compare the typed parsed expiry against the refresh margin in both callers. `model_oauth.rs:199`, `models.rs:2463`, `models.rs:4439`

- **BLOCKING · Job renewal can survive the worker and ownership loss can survive renewal.** If a handler panics or `process_one` is cancelled after the spawn, the detached task keeps extending the claim and prevents reclaim. In the other direction, after an expired claim is reclaimed, the heartbeat can observe `LostClaim` and exit while the old handler keeps running. Tie renewal to the lifetime of the worker future, stop the handler on ownership loss, and fence durable effects or use stable idempotency keys where an already-started effect can finish. Queue-level cancellation already blocks settlement through its state change. `jobs.rs:267`, `jobs.rs:657`, `jobs.rs:665`, `jobs.rs:672`

- **BLOCKING · Cache generations can rank stale reads above committed writes.** A mutation allocates generation N and awaits commit. A concurrent `reload()` allocates N+1 and reads the pre-commit rows. If it publishes that snapshot, the committed mutation’s publication is rejected. A reload can also read connections, credentials, and selection across different commits. Acquire the existing owner lock before reading and assigning the reload generation. The new test injects generations directly and only proves numeric comparison. `models.rs:567`, `models.rs:765`, `models.rs:821`, `models.rs:831`, `models.rs:6097`

- **BLOCKING · A preferences patch can erase a file-access safeguard.** A locale PATCH reads the current keep-out list. The keep-out tool then commits a new excluded folder. The PATCH writes its stale full preferences row, removing the exclusion even though both operations report success. The notification-preferences tool can similarly overwrite disjoint edits. Use field-specific updates or share one transaction lock across every writer. The current 32-bit hash can serialize unrelated advisory-lock users on a collision. I found no concrete collision-driven failure in this single-owner scope. `account.rs:135`, `account.rs:319`, `account.rs:827`, `local_files.rs:1093`, `main.rs:3016`

- **BLOCKING · Upgrade writes false first-brief completion records.** An established database can have messages and an existing `first_briefs` table with no row for the owner. The first target-version boot inserts that row, although the owner’s brief never ran. The planner treats row presence as settled. Make table creation, fresh-install backfill, and the marker atomic. Preserve existing unmarked tables by default and repair known interrupted legacy installs using explicit evidence. The live invocation of the planner is **UNVERIFIED**. `db.rs:37`, `db.rs:63`, `schedules.rs:3493`

- **BLOCKING · A desktop poll reopens send admission during a POST.** A poll completes while the first send is pending and clears `sending`. The user can now submit again. For unchanged text, the requests share an idempotency key, but an earlier request’s late failure can still replace the success UI with an error. For edited text, the second request gets its own key and can arrive ahead of the first. Track the pending POST separately from state confirmation and let only its matching completion settle it. `state.rs:313`, `state.rs:366`, `ui.rs:1270`

- **BLOCKING · Desktop history merges assume continuous coverage and a matching thread.** If the desktop has loaded messages 1–100 and a later state refresh returns 150–300, it keeps both ranges and retains the old `has_more_older=false`. Messages 101–149 become inaccessible through pagination. The merge also compares timestamp strings, so a whole-second timestamp can sort after a later fractional-second timestamp and be discarded. An older-page response from thread A arriving after a switch to B can prepend A’s messages to B’s and relabel the view. Merge parsed keys, track coverage across disjoint windows, and discard page responses for a superseded thread. `state.rs:288`, `state.rs:321`, `thread.rs:2897`

- **BLOCKING · Desktop can mint credentials while an existing cluster is inaccessible.** If `state.json` is missing and the existing data directory is temporarily unreadable, `Path::exists()` treats the metadata error as absence. The desktop writes new state before Postgres setup fails. Once access is restored, the new password fails against the existing cluster. Propagate metadata errors, create state exclusively after positively establishing a fresh profile, and direct recovery toward restoring state rather than deleting the database directory. `launch.rs:1187`, `launch.rs:1205`, `launch.rs:1511`

- **BLOCKING · The new tests miss their advertised outcomes.** The heartbeat test checks for expiry at 1.5 seconds and finishes at 2.2 seconds with a 3-second expiry, so disabling heartbeats leaves every assertion intact. Hold the handler past its original expiry and reclaim while it is still running. The desktop echo test inspects server-supplied history, so removing optimistic echo creation would also leave its assertions intact. Hold the state response until the test observes the echo. A presentation-only answer currently renders a type/title label. Assert the actual presentation content reaches a desktop renderer. `phase1.rs:5231`, `phase1.rs:5250`, `ui.rs:3779`, `ui.rs:3049`

- **BLOCKING · The Docker smoke cannot reach its fixture with the default bridge.** The fixture listens on host loopback, while the build connects to the host’s bridge address. The runner’s loopback probe can pass and the Dockerfile download still fails before any new smoke assertion runs. Serve the fixture on an address reachable from the build, then use the real Compose stack with an authenticated configuration probe and a write/restart/read assertion. Ordinary CI is configured for pull requests and `main` pushes. This Docker job is configured for `main` pushes and manual dispatch. Its hosted run and the configuration probe’s auth exemption remain **UNVERIFIED**. `.github/workflows/ci-docker.yml:18`, `.github/workflows/ci-docker.yml:50`, `.github/workflows/ci-docker.yml:84`, `.github/workflows/ci.yml:3`, [Docker host-gateway documentation](https://docs.docker.com/reference/cli/dockerd/#configure-host-gateway-ip)

## Outbound delivery

**The four named production adapters are disabled by inspection.** PostHog receives no provider, conversation traces have no delivery adapter, onboarding email has no provider, and the feedback factory disables custom endpoints as well as its default. `main.rs:592`, `main.rs:605`, `main.rs:613`, `feedback.rs:746`

**The broader no-vendor-egress claim remains partial.** The separately configured OTLP exporter still sends provider, model, token, and cost metadata to its configured destination, including a vendor collector if one is configured. The owner-initiated integration pairing path still defaults to the vendor-hosted broker. If the directive covers those paths, enforce it at their configuration boundaries. Network behavior of the externally supplied web bundle is **UNVERIFIED**. `main.rs:418`, `otlp.rs:183`, `otlp.rs:266`, `composio.rs:496`, `composio.rs:1544`

---

# Mechanical review (Haiku 5.5, partial)

# Partial review: F1–F26 fixes, mechanical scope

**This report is partial.** I stopped with about 7 minutes left on the lane clock rather than covering the whole diff. I made no repository changes and ran no builds or tests. The only file I created is `/tmp/hexe-review-scope.diff`, outside the repo.

## Coverage

I did not cover every file. I read or searched these:

- `docs/code-review-1.36.6.md`: header, Resolution Summary (lines 1–140), and F1–F12 (lines 142–300).
- Whole-diff grep for `unwrap`, `expect`, `let _ =`, `.ok()`, `unwrap_or`, `remove_dir_all`, and temp-dir patterns.
- `.github/workflows/ci.yml` and `ci-docker.yml` (diff).
- `crates/nod-desktop/packaging/build-macos-app.sh` and `stage-linux-bundle.sh` (diff).
- `crates/nod-server/src/evals.rs`: serde attributes on the diff, plus lines 506 and 516.
- `crates/nod-server/tests/evals.rs` (the new test).
- `crates/nod-server/src/jobs.rs`: claim SQL in the diff, plus lines 79, 453–478, 606–622, and 657–675.
- A key-name scan of `crates/nod-server/evals/fixtures/*.json`, not a full parse of every fixture.
- Greps of `composition.rs` (lines 14–15, 120, 199) and `lib.rs` (lines 268, 283, 641, 720, 790).

**Not read:** `thread.rs`, `lib.rs` (logic), `account.rs`, `models.rs`, `db.rs`, `main.rs`, `objects.rs`, `schedules.rs`, `feedback.rs`, `analytics.rs`, `executor.rs`, `llm.rs`, `tools.rs`, `session.rs`, `state.rs`, `ui.rs`, `launch.rs`, `client.rs`, the `nod-shared` crate, `phase1.rs`, `phase4_runtime.rs`, `fresh_boot.rs`, `evals_harness.rs`, `README.md`, `docs/self-host.md`, `docs/parity-audit.md`. Verdicts on F1–F11 and F13–F20 are therefore **not made here**. The blockers F1–F4 are outside my mechanical scope, and I did not check them.

## Finding status (my scope only)

- **F21 (eval CLI passes with no checks): FIXED at the loader level, CLI exit path UNVERIFIED.** `evals.rs:506` rejects an empty fixture directory, and `evals.rs:516` rejects duplicate IDs. I did not read the `nod-evals` binary, so I cannot confirm it exits non-zero on these errors.
- **F12 (job completion ownership): mostly FIXED in the SQL.** Complete, fail, retry, and heartbeat are all fenced on `claim_id IS NOT DISTINCT FROM $n`, and each checks `rows_affected() != 1`. I counted the bind placeholders on the retry paths and they match. `reclaim_expired` (`jobs.rs:453`) runs `SELECT … FOR UPDATE` in a transaction, so it does not race a completion. The remaining defect is below.
- **F22 (weak tests): PARTIAL.** The new eval test asserts the actual error substrings. I did not audit the other test files.
- **F25 (Docker smoke): PARTIAL.** The env names in `ci-docker.yml` (`DATABASE_URL`, `NOD_HOST`, `PORT`) match `composition.rs:14–15, 120, 199`. The smoke now runs the real container, but it does not exercise any turn or session. Whether `lib.rs:720` is the `/api/health` handler is UNVERIFIED.
- **F26 (docs and release metadata): NOT SUPPORTED.** `docs/code-review-1.36.6.md:28` says all 26 fixes were "verified against unit suites, Tier 2 Postgres tests, eval fixtures, and desktop/server builds." The commit is labelled `WIP … (unverified snapshot)`, and `VERSION` is still `1.36.7`. Treat that sentence as an unverified claim until someone runs the suites.

## Defects

**1. MINOR — swallowed decode error on the claim token.** `crates/nod-server/src/jobs.rs:79`: `claim_id: row.try_get("claim_id").unwrap_or(None)`.
- Failure scenario: a row's `claim_id` fails to decode. `Job.claim_id` becomes `None`. The next `heartbeat` (`jobs.rs:606`) and `complete` return `LostClaim`, but the handler keeps running. The job expires, `reclaim_expired` (`jobs.rs:453`) re-queues it, and a second worker runs it. That is a duplicated side effect.
- Fix: propagate the error with `try_get::<Option<Uuid>, _>("claim_id")?`. This means making `Job::from_row` fallible and updating its callers.

**2. INFO, needs a read — heartbeat task outcome discarded.** `jobs.rs:675`: `let _ = hb_handle.await;`.
- Failure scenario: the heartbeat task panics. The `JoinError` is dropped, so the job stops renewing its lease without any signal, then expires and is re-run.
- Fix: match on the `JoinError` and fail or log the job explicitly. I read only part of the loop body (`jobs.rs:657–675`), so confirm this before acting on it.

**3. MINOR — packaging scripts now refuse to overwrite, a behaviour change.** `build-macos-app.sh:35` replaced `rm -rf "$app_path"`. `stage-linux-bundle.sh:30–31` did the same for the output directory and tarball.
- Failure scenario: a rerun on a developer machine fails with "refusing to overwrite" until someone removes the old bundle by hand. It is not data loss, and CI on a fresh checkout is unaffected.
- Fix: keep the refusal but print the exact removal command, or stage into a temp directory and rename atomically at the end.

**4. MINOR — test temp directories leak on assertion failure.** `crates/nod-server/tests/evals.rs:115`, and `tests/phase4_runtime.rs:6928, 7132, 7234, 7291`. Each `remove_dir_all` runs as the last line, so any earlier panic leaves a UUID-named directory in `temp_dir()`.
- Fix: wrap the temp root in a `Drop` guard.

**5. INFO — `TEST_DATABASE_URL` footgun.** `ci.yml` runs `cargo test -p nod-server -- --ignored` against whatever `TEST_DATABASE_URL` points at. The tests create schema there, and I did not verify whether they drop or truncate. CI is safe because the database is a throwaway service container. A developer who points the variable at a real database could lose data.
- Fix: have the Tier 2 tests refuse any database name that is not explicitly disposable.

**6. INFO — the Postgres password in `ci.yml` is a literal in the workflow.** It is a throwaway CI-only credential. I have not quoted it here.

## Checked and holding

- `build-macos-app.sh:41`: the heredoc changed from quoted `<<'EOF'` to unquoted `<<EOF`. I checked lines 41–60 of the script: the only `$` or backtick that expands is `$app_version` on line 51. No other expansion occurs.
- `evals.rs` `deny_unknown_fields`: every fixture key I sampled exists in the structs. The CI corpus step will catch any miss, but I have not run it.
- `jobs.rs` SQL bind order: the retry-with-delay path has 6 placeholders and 6 binds. The other fenced paths also match.

## What remains

1. Read the remaining ~24 files in the diff, starting with `thread.rs`, `lib.rs`, `account.rs`, `models.rs`, `executor.rs`, and `state.rs`. Assign F1–F20 verdicts from those reads.
2. Run `cargo test` and the eval corpus to settle the UNVERIFIED items.
3. Fix defects 1 and 4 before any release. Defect 2 needs the full loop read first.

Next: run `cargo test -p nod-server --locked -- --ignored` against a disposable Postgres, and paste the first failing line if any test fails.

---

# Mechanical review (Luna, complete)

## Code review report

**Target:** `23fec2105d3db70a3d6f730909e002e05a2b1de0` against `dc3f905f299a277c23f41582aba3ffc4492f996a`

**Method:** Static review only. I did not edit files, build, run Cargo, or run tests. Test and runtime outcomes are **UNVERIFIED**. Under your severity definition, unresolved findings claimed fixed are marked **BLOCKING**.

### F1–F26 disposition

| Finding | Status | Evidence and what remains |
|---|---|---|
| F1 | **FIXED** | Legacy settings read as disabled and production analytics is constructed without a provider: `account.rs:66`, `main.rs:593`. |
| F2 | **FIXED** | HTTP intake forwards structured fields and commits them in the same transaction: `lib.rs:1277`, `lib.rs:1315`. |
| F3 | **FIXED** | Final dispatch carries staged attachments; settlement inserts them with the assistant message and releases staging after success: `thread.rs:10219`, `thread.rs:13535`, `thread.rs:14382`. |
| F4 | **FIXED** | Overflow retry stops after a non-read tool ran: `thread.rs:14184`. |
| F5 | **PARTIAL** | Server history includes presentation data, but desktop renders only its type and title: `thread.rs:2808`, `ui.rs:3049`, `ui.rs:3073`. Structured visual content remains invisible. |
| F6 | **PARTIAL** | Reconciliation skips unmatched database rows whenever the session contains a compaction entry: `thread.rs:3981`, `thread.rs:3989`. |
| F7 | **PARTIAL** | Oversized or unreadable blobs become an empty entry list and can be replaced at their existing CAS version: `thread.rs:3799`, `thread.rs:3814`, `thread.rs:3926`. Existing session history can still be lost. |
| F8 | **FIXED** | The session capability uses actual trace availability, and production creates traces without a delivery provider: `account.rs:588`, `main.rs:605`. |
| F9 | **FIXED** | Onboarding checks connection status, credentials, selected model and base URL: `models.rs:2300`, `models.rs:2343`. |
| F10 | **PARTIAL** | Missing catalog arrays error, but malformed entries inside an array can still yield an empty successful result; refresh saves it as connected: `llm.rs:2052`, `llm.rs:2095`, `models.rs:3312`. |
| F11 | **FIXED** | Configuration is derived from the current model cache and used by readiness-gated routes: `lib.rs:290`, `models.rs:2359`, `lib.rs:839`. |
| F12 | **PARTIAL** | Claim tokens fence database transitions, but losing the claim does not stop the old handler: `jobs.rs:665`, `jobs.rs:672`. |
| F13 | **FIXED** | Tool dispatch is bounded by the absolute deadline and lease/cancel signals: `executor.rs:1024`, `executor.rs:1038`. |
| F14 | **PARTIAL** | Generation ordering can give a reload of an older database snapshot priority over a committed mutation: `models.rs:765`, `models.rs:770`, `models.rs:831`. |
| F15 | **PARTIAL** | Account routes lock preference RMW, but the production notification-preferences tool reads and writes separately without that lock: `main.rs:3017`, `main.rs:3022`, `account.rs:824`. |
| F16 | **FIXED** | The backfill and completion marker are committed together: `db.rs:54`, `db.rs:80`. |
| F17 | **FIXED** | Sending snapshots a draft revision and clears only the submitted revision: `state.rs:366`, `state.rs:399`. |
| F18 | **PARTIAL** | Desktop sends a composite cursor, but the server still accepts timestamp-only cursors, which cannot paginate equal-timestamp messages safely: `state.rs:229`, `lib.rs:384`, `thread.rs:2812`. |
| F19 | **FIXED** | Feedback capability gates the send handler and removes its click action when disabled: `ui.rs:1853`, `ui.rs:2451`. |
| F20 | **PARTIAL** | `Path::exists()` treats metadata errors like absence, so an inaccessible existing `PG_VERSION` may be missed: `launch.rs:1187`, `launch.rs:1205`. |
| F21 | **PARTIAL** | Empty arrays count as declared expectations, while the corresponding evaluator loops make zero checks: `evals.rs:371`, `evals.rs:385`, `evals.rs:1361`. |
| F22 | **PARTIAL** | The successful “button path” test calls `send_draft` directly, so it does not verify button event wiring: `ui.rs:3717`, `ui.rs:3781`. |
| F23 | **FIXED** | Fallback checks later candidates for a fit before returning the failure: `thread.rs:3565`, `thread.rs:3578`. |
| F24 | **PARTIAL** | Context window is resolved dynamically, but separately from the agent’s selection snapshot: `thread.rs:15009`, `thread.rs:13877`, `thread.rs:3211`. |
| F25 | **PARTIAL** | A runtime container smoke was added, but the build fixture address is inconsistent and persistence/restart are not tested: `ci-docker.yml:50`, `ci-docker.yml:60`, `ci-docker.yml:93`. |
| F26 | **PARTIAL** | The documented self-host quickstart and image version still disagree with the build requirements and Compose defaults: `docs/self-host.md:44`, `docs/self-host.md:77`, `Dockerfile:27`, `docker-compose.yml:177`. |

### Remaining and new defects

- **BLOCKING — F5, presentation payload is still lost in the desktop UI.** `ui.rs:3049`, `ui.rs:3073`, `phase4_runtime.rs:5993`. With an empty-text `facts` presentation containing `reference.value = "A1"`, the desktop displays `[facts] Order` and omits `A1`. Render the supported presentation fields in the message bubble.

- **BLOCKING — F6, compaction recovery can still omit a settled turn.** `thread.rs:3983`, `thread.rs:3989`, `compaction.rs:183`. After keep-nothing compaction, suppose the blob has a compaction entry but no message IDs; settlement commits, then the process crashes before session append. The next load sees no matched row and skips reconciliation. Persist a durable reconciliation watermark or pending message IDs with settlement, then test this compacted crash case.

- **BLOCKING — F7, recovery replaces unreadable history with a partial reseed.** `thread.rs:3799`, `thread.rs:3811`, `thread.rs:3926`, `thread.rs:3945`. An oversized blob, or a transient read error followed by a successful version read, is treated as empty and replaced from bounded product-message rows; tool exchanges and older context disappear. Distinguish missing, oversized/corrupt, and database errors; preserve the original until full recovery has been written successfully.

- **BLOCKING — F10, malformed catalog entries can erase valid models.** `llm.rs:2059`, `llm.rs:2095`, `models.rs:3319`. A response like `{"data":[{}]}` parses as `Ok([])`; refresh then stores the empty list and marks the connection connected. Reject non-empty arrays with no valid entries and preserve the existing catalog on parse failure.

- **BLOCKING — F12, a handler can continue after losing its claim.** `jobs.rs:665`, `jobs.rs:672`, `schedules.rs:2949`. If worker A’s claim expires while its handler is running, worker B can reclaim and dispatch the same scheduled job; A’s heartbeat then breaks, but A’s handler is still awaited. Both can perform the side effect. Cancel or fence the in-flight handler on claim loss, and make externally visible job effects idempotent.

- **BLOCKING — F14, a higher generation can publish older model state.** `models.rs:765`, `models.rs:769`, `models.rs:831`, `models.rs:839`. A mutation assigns generation N before commit; concurrent reload gets N+1 and reads the old committed rows; after commit, N is rejected and the stale reload wins. Serialize reload with the model transaction lock or derive publication order from committed state.

- **BLOCKING — F15, notification preference updates still race.** `main.rs:3017`, `main.rs:3022`, `account.rs:304`. The tool reads the full preferences row, then later upserts it without the account lock. If it reads first, a concurrent API patch changes `speech_voice`, and the tool then writes its stale snapshot, that voice change is lost. Make this tool patch read and write inside the same locked transaction.

- **BLOCKING — F18, legacy timestamp-only pagination still skips ties.** `lib.rs:391`, `thread.rs:2812`. An older client requests the next page with only the boundary timestamp; messages at that same timestamp are excluded because no ID tie-break is available. Require a composite cursor or define a safe compatibility contract.

- **MINOR — F18 merge can misorder RFC3339 timestamps with different precision.** `state.rs:294`, `state.rs:299`, `thread.rs:2898`. After refresh, a previously loaded row at `12:00:00Z` is chronologically older than an incoming boundary at `12:00:00.500Z`, but lexicographic string comparison orders `Z` after `.` and drops the older row. Parse timestamps before comparison or compare canonical numeric timestamps.

- **BLOCKING — F20, inaccessible database metadata can trigger fresh credentials.** `launch.rs:1187`, `launch.rs:1205`, `launch.rs:1216`. With no state file, a writable database root, and an existing but inaccessible `data/PG_VERSION`, `exists()` can report false and the loader writes a new password. Once permissions are restored, that existing cluster no longer matches the saved password. Use error-reporting existence checks and refuse fresh state when metadata cannot be inspected.

- **BLOCKING — F21, empty-list expectations pass without checks.** `evals.rs:371`, `evals.rs:1361`, `evals.rs:1422`. A scenario with `history_contains: []` passes validation but runs zero checks. Reject empty expectation arrays and empty needles for substring expectations.

- **BLOCKING — F22, the renamed UI test still bypasses button wiring.** `ui.rs:3717`, `ui.rs:3781`. The test calls `send_draft` directly; a broken or missing button callback would not fail it. Trigger the actual button action in the test.

- **BLOCKING — F24, agent and context window can come from different selections.** `thread.rs:15009`, `thread.rs:13877`, `thread.rs:3213`. If the owner switches models between agent construction and session loading, one turn can run model A with model B’s context budget. Resolve both from and pass the same per-turn snapshot.

- **BLOCKING — F25, the added Docker workflow’s asset fixture is unreachable through the build URL.** `ci-docker.yml:50`, `ci-docker.yml:60`, `Dockerfile:31`. The server binds host loopback, while Docker build fetches via `host.docker.internal` mapped to the host-gateway address. The local `curl 127.0.0.1` check does not establish that path. The workflow was not run (**UNVERIFIED**); statically, the bind and fetch addresses conflict. Bind the fixture to a build-reachable host interface or use an explicit build network. The runtime smoke also has no volume/restart check, so an app that loses `/data` on recreation would still pass.

- **BLOCKING — F26, documented self-host build does not satisfy current Dockerfile requirements.** `docs/self-host.md:37`, `docs/self-host.md:44`, `Dockerfile:27`, `docs/self-host.md:176`. Following the documented quickstart creates an `.env` with only the Postgres password, then builds; the Dockerfile exits when the pinned web-artifact URL or SHA is empty, while the docs still describe a placeholder. Supply the required artifact inputs in the quickstart and remove the stale placeholder description. Also align the docs’ `1.36.7` default with Compose’s `1.35.5` fallback: `docs/self-host.md:77`, `docker-compose.yml:177`.

### Files read

Changed-file diffs reviewed: `.github/workflows/ci-docker.yml`, `.github/workflows/ci.yml`, `README.md`, `crates/nod-desktop/packaging/build-macos-app.sh`, `crates/nod-desktop/packaging/stage-linux-bundle.sh`, `crates/nod-desktop/src/client.rs`, `crates/nod-desktop/src/launch.rs`, `crates/nod-desktop/src/state.rs`, `crates/nod-desktop/src/ui.rs`, `crates/nod-providers/src/llm.rs`, `crates/nod-runtime/src/executor.rs`, `crates/nod-runtime/src/tools.rs`, `crates/nod-server/src/account.rs`, `crates/nod-server/src/analytics.rs`, `crates/nod-server/src/db.rs`, `crates/nod-server/src/evals.rs`, `crates/nod-server/src/feedback.rs`, `crates/nod-server/src/jobs.rs`, `crates/nod-server/src/lib.rs`, `crates/nod-server/src/main.rs`, `crates/nod-server/src/models.rs`, `crates/nod-server/src/objects.rs`, `crates/nod-server/src/schedules.rs`, `crates/nod-server/src/thread.rs`, `crates/nod-server/tests/evals.rs`, `crates/nod-server/tests/evals_harness.rs`, `crates/nod-server/tests/fresh_boot.rs`, `crates/nod-server/tests/phase1.rs`, `crates/nod-server/tests/phase4_runtime.rs`, `docs/code-review-1.36.6.md`, `docs/parity-audit.md`, and `docs/self-host.md`.

Additional context read: `Dockerfile`, `docker-compose.yml`, `deployment/self-host/setup.sh`, `deployment/self-host/.env.example`, `deployment/self-host/README.md`, `Cargo.toml`, `VERSION`, and `crates/nod-runtime/src/compaction.rs`.

The checkout remained clean at the target commit. The change’s claim that all findings were “resolved and verified” is not supported: the static issues above remain, and execution was not performed.
