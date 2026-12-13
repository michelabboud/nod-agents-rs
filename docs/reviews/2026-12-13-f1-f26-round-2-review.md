# Round 2 review of the F1–F26 fixes

| | |
|---|---|
| Target / base | `e86197efabad80082164306eda22f30f12d1cf6b` / `d5b1cbf` |
| Date | 2026-12-13 |
| Deep reviewers | Claude Opus 5.5, effort xhigh, through hexe: two separate lanes, one scope each (part A: messages, turns, sessions; part B: accounts, models, jobs, desktop, deployment) |
| Mechanical reviewers | GPT-6 Luna at max effort and Claude Haiku 5.5 at high effort, through hexe, on one identical brief per part |
| Instrument failures | Luna part B stopped once on a transient sandbox mount error; a fresh lane completed. Both Haiku lanes stopped at their time limit and reported partial coverage |
| Validation | Claude Opus 5.5, against source |
| Project stage | MVP |

## Validation

**Verdict: the target does not ship.** Three blockers were confirmed, and all confirmed findings went to the round 3 fix lanes.

| Finding | Source | Verdict |
|---|---|---|
| A stopped, cancelled or crashed turn never reaches the session log, so the model forgets it and may repeat an action whose result was unknown | Opus A, Luna A | CONFIRMED, blocker |
| A failed read is recorded as a possible write, so the turn refuses to continue | Opus A | CONFIRMED, blocker |
| llama.cpp servers are refused, because their model list carries both `data` and `models` | Opus B | CONFIRMED, blocker |
| Opus A's remaining findings M1–M6, Opus B's remaining findings M1–M5 | Opus A, Opus B | CONFIRMED |
| Speech is generated again when saving the first result fails | Luna A | CONFIRMED |
| A file whose metadata cannot be read leaves the turn unsettled | Luna A | CONFIRMED |
| Reading the tail of a large session drops a complete first record | Luna A | CONFIRMED |
| A Mistral list without `capabilities` empties the saved catalog | Luna B | CONFIRMED; the same hole was found in the Google parser |
| The Claude relay removes its temporary folder before the child has exited | Luna B | CONFIRMED, minor |
| The desktop reports the crate version `0.5.0`, not the product version | Luna B | CONFIRMED, minor |
| The artifact sweep stops at the first file it cannot delete | Haiku A | CONFIRMED |
| The README claims all findings are "resolved and verified" | Opus B, Luna B | CONFIRMED |
| First-brief backfill regression | Haiku | REFUTED: the code preserves an established table on purpose |
| A missing attachment is dropped without a word | Haiku | REFUTED: a notice is appended to the message |
| The desktop can overwrite an existing database cluster | Haiku | REFUTED: the rename refuses a directory that is not empty |

Noted, not a defect of this change: keyless local model servers connect but are never usable, and archived session copies are never deleted. Both are in [BACKLOG.md](../../BACKLOG.md).

**Mechanical reviewers compared.** Luna: 7 defects reported in two reports, 7 confirmed, 1 of them also found by a deep reviewer. Haiku: partial coverage in both parts, 1 confirmed defect nobody else found, 3 refuted.

---

# Part A — Opus 5.5

## Review: second round of fixes, part A (settlement, sessions, tools, schema)

**Do not ship yet: two blocking regressions, both introduced by this change.**

1. A turn ended by Stop, cancel, crash or lease expiry no longer enters the model's memory.
2. A failed connected-app *read* is reported as an action that "may have completed". That hides the real error and blocks most tools for the rest of the turn.

The core of the work is sound: the settlement queue, compare-and-swap, lock order and startup serialization all held up.

This was a read-only review of `d5b1cbf..e86197e`. I ran no build and no test, so all runtime behaviour is UNVERIFIED. Line numbers are at the target commit, and `thread.rs`, `db.rs`, `artifacts.rs`, `approvals.rs`, `integrations.rs`, `main.rs`, `tasks.rs`, `objects.rs` and `lib.rs` are under `crates/nod-server/src/`.

### Verdicts

| Finding | Verdict | What decides it |
|---|---|---|
| **F2** artifact sweep vs. claim | FIXED | The sweep rechecks eligibility in the conditional update (`artifacts.rs:592-617`). Intake locks, rejects and retains (`lib.rs:1254-1324`). |
| **F3** attachments at publication | FIXED | Settlement (`thread.rs:13720`) and the `send_message` update (`thread.rs:10263-10282`) lock and recheck in the publishing transaction. |
| **F4** retry after a write | FIXED for the turn's own tools | A delegated child can still slip through (M4). |
| **F6** session durability | **PARTIAL** | Normal settlement is durable and ordered. Turns ended any other way are lost from context (B1). |
| **F7** oversized session, CAS | FIXED, with one lost safeguard | Version and payload come from one row (`objects.rs:122-161`). Archive and replacement share one transaction (`objects.rs:204-265`). See M3. |
| **F13** deadline, cancel, unknown writes | **PARTIAL** | Deadline, cancel and lease loss are handled. The uncertain-outcome handling fires far too often (B2, M1, M2). |
| **F16** startup and migration | FIXED | Create, backfill and marker are one transaction (`db.rs:49-78`). The trigger is replaced in one block (`db.rs:207-210`). |
| **F24** model and context window | FIXED | Both come from one resolved snapshot per turn (`thread.rs:15383-15389`). |
| Schema changes | OK | Additive and safe on an existing database. Concurrent starters serialize on an advisory lock. |

### BLOCKING

#### B1. Turns that do not settle normally disappear from the model's context (F6, regression)

**Where:**
- `load_session_in_tx` seeds from `messages` only when no session blob exists (`thread.rs:3961`, `3974`). The base version also appended newer unrecorded message rows to an existing blob; that step is gone.
- The replacement, `queue_session_append`, is called only from the two settle functions (`thread.rs:13805`, `13958`).
- These paths end a running turn and queue nothing:
  - `stop_thread_with_registry` (`thread.rs:14760-14783`)
  - `cancel_turns_core` (`thread.rs:2426-2440`)
  - `fail_turn` (`thread.rs:14830-14905`), used by startup recovery and the lease sweep
  - `tasks.rs:447`
  - the turn cancel in `approvals.rs` (about line 3040)
- The executor's own cancelled settlement cannot cover this, because the stop has already raised the fence.

**Scenario:**
1. In an established chat the owner asks for X. The turn runs a write.
2. The owner presses Stop, or the server restarts.
3. The chat shows the request and "An action may have completed. Check its result before repeating it."
4. The owner types "continue".
5. The model's history holds neither the request, the tool calls nor the warning. It either does not know what to continue, or repeats the write when the owner restates the request.

**Smallest fix:** in each of those transactions, queue a `session_appends` row for every running turn being ended. It should hold the turn's user rows plus the notice or an "interrupted" entry. One shared helper is enough. Add tests for Stop, then load, and for startup recovery, then load.

#### B2. Failed reads are reported as writes that may have happened (F13, regression)

**Where:** `dispatch_through_approvals` turns any error without `not_run` into an unknown write (`thread.rs:10368-10371`). `unknown_write` then discards the error text and logs only its type name (`thread.rs:13304-13313`). The base returned the real message as an ordinary failure.

On this path the approvals service executes directly only when the action was judged read-only (`allowed`, `thread.rs:10341-10353`). Everything else goes to a confirmation first. So an error here means either a read failed or nothing ran. Many errors raised before execution also lack `not_run`, for example `approvals.rs:1602`, `1669`, `1714`, `1807`, `2105-2117` and `2168-2170`. The last of those even says "This action did not run."

**Scenario 1, an ordinary provider error:** the owner asks "check my inbox and summarise".
1. The Gmail read returns 403, 429 or 503 (`integrations.rs:4158-4196`).
2. The model sees only "GMAIL_… may have completed". The reason is lost, including the reconnect guidance for a 403.
3. Every later call to a tool not marked read-only is refused for the rest of the turn (`executor.rs:1035-1047`). That covers `apps`, `bash`, `browser`, `memory`, `ask_user` and `send_message`.
4. The owner's answer gets the false warning appended (`thread.rs:14554-14560`), and the automatic retry is disabled.

**Scenario 2, happens every time:** a `CONNECTED_HTTP` call that needs confirmation always fails in the presenter, because `details` is always `None` (`thread.rs:10360`, `main.rs:2508-2516`). Nothing ran, yet it is reported as possibly completed.

**Same pattern elsewhere:**
- Definite sign-in refusals, such as "supports up to ten connected accounts", in `manage_apps` (`thread.rs:9927-9950`).
- Every payment service error (`thread.rs:12995`).

**Smallest fix:**
- In `dispatch_through_approvals`, return `Failed(error.message)` when `allowed` is true, and set `not_run` on every error raised before execution.
- Keep "unknown" for a failure after a non-read action has started, and include the original error text in that message.
- For sign-in and payments, use the 408 or ≥500 rule that `write_service_error` already applies (`thread.rs:13315`).

### MINOR

#### M1. After a genuine unknown write, the model cannot check the result or deliver a full answer
The block at `executor.rs:1035` depends on the tool's definition, not the action. The notice says "check its result", but `apps`, `bash`, `browser`, `files` and `memory` reads are all refused. So are `ask_user` and `send_message`.

**Scenario:** a calendar create times out after the model has prepared an attachment. The model can neither list the calendar nor send the attachment; only plain text gets through.

**Fix:** exempt `send_message`, `ask_user` and read actions, or block only a repeat of the same call.

#### M2. Stop shows a false "may have completed" notice after almost any tool call
Outcomes stay in memory until the executor returns (`thread.rs:14489-14495`). Stop, cancel and the sweep therefore still see `tool_write_pending` for finished calls (`thread.rs:14777`, `2440`, `14876`). Pure reads such as a memory search or browser snapshot are journalled as writes too.

**Scenario:** the model searches memory, starts writing, and the owner presses Stop. The chat warns about an action that never existed, so owners learn to ignore the real warning.

**Fix:** save each outcome right after its dispatch, and journal only actions that can write.

#### M3. A session blob with nothing usable in it is no longer rebuilt
`had_blob` is now "a row exists" (`thread.rs:3961`). Before, it was "the blob has entries".

**Scenario:** a damaged blob salvages to zero entries. The model starts with empty context although the whole chat is still in `messages`.

**Fix:** also seed when the entries are empty after salvage and the context was not deliberately restarted.

#### M4. A delegated child's completed write can be repeated
The delegate path drops the child's "ran a non-read tool" flag (`executor.rs:1962-1988`). The parent then records no effect. This gap existed before the change, and F4/F13 left it open.

**Scenario:** a child saves a memory or records an observation, then hits a model error. The parent's next transient error triggers the automatic retry, and the child's write runs twice.

**Fix:** when the failed child ran a non-read tool, return `OutcomeUnknown` or count it as a completed write.

#### M5. The automatic retry is lost after the owner answers a question
The retry gate checks the whole parent chain for completed writes (`thread.rs:15071-15087`), and `ask_user` itself counts as one.

**Scenario:** the owner answers a question and the first model call hits a rate limit. The turn fails, where the base retried once.

**Fix:** exclude `ask_user` and reads from the journal, or check only the current turn.

#### M6. One undeletable file stops artifact cleanup
The sweep takes the oldest 100 rows and returns on the first unlink error other than "not found" (`artifacts.rs:606-610`).

**Scenario:** one file has wrong permissions. Every later pass fails at the same row, and nothing after it is ever cleaned.

**Fix:** log the error and continue.

### INFO

- The sweep runs only from the delete endpoint (`artifacts.rs:1017-1023`), so uploads expire only when somebody deletes something.
- A pending append that cannot be parsed, or that would exceed 64 MiB, fails every later load of that session (`thread.rs:4016-4027`). This is unlikely.
- A database error between the executor finishing and settlement (`thread.rs:14496-14498`) drops a finished answer to the lease sweep.
- A cancel during `begin_write` can leave a pending row for a call that never started.
- One failed heartbeat query cancels the turn (`thread.rs:14009-14014`). The base did the same.
- Running the old version after this one, then upgrading again, could duplicate a reply in context, because the two versions use different entry ids.
- The summarizer still uses the live model selection, not the turn's snapshot.
- One-off background sessions keep their `session_appends` row forever, because nothing loads them again.

### What held

- **Queue:** entries are written in the settlement transaction, applied in id order under the thread lock, and deleted in the same transaction as the blob write. I found no lost, duplicated or reordered turn from a crash between settle and apply.
- **Compaction and restart:** the model call runs outside the thread lock (`thread.rs:4217-4318`). Only parsing and repairing the blob, up to 64 MiB, runs inside it.
- **Previous version:** it ignores the new table, and queued rows wait safely until the new version loads the session.
- **Lock order:** I found no cycle across settlement, intake, cancel, sweep, session load, artifact delete, file sharing and audio creation.

### Tests that miss or overstate

All are in `phase4_runtime.rs` unless noted.

- **No test covers B1 or B2.** Nothing loads context after a Stop or crash, and nothing exercises a failed read through approvals.
- `a_late_apply_cannot_resurrect_an_append_compacted_by_the_next_turn` (line 7922) settles the turn again instead of running a late apply, so it does not prove its name.
- `owner_cancel_fences…` (line 7712) covers only a truly uncertain write, so it misses the false notice in M2.
- The sweep test at line 7350 pins the stop-on-error behaviour in M6 and must change with that fix.
- `create_audio_returns_unknown_when_commit_is_unconfirmed` (`fresh_boot.rs:489`) forces a definite rollback, not a lost commit reply. The conservative result is still acceptable.
- `artifact_sweep_rechecks_an_upload_claimed_while_it_waits` (line 7293) does interleave the two operations as its name says.

### Coverage

I covered the whole scope, with two gaps. I did not check how the desktop displays the new `turn_events` types, and I read the first 440 lines of `fresh_boot.rs` only in part. Still needing execution: every scenario above, and the two-server startup.

---

# Part B — Opus 5.5

## Deep review, part B: accounts, models, jobs, providers, desktop, self-host

Target `e86197ef`, base `d5b1cbfe`. This was read-only, and the whole scope was read. I ran no builds, tests or cargo. I did render the Compose files with `docker compose config`, which builds nothing.

**Result: one blocker.** The new strict catalog parser rejects every llama.cpp server. The other 13 findings in scope are fixed.

### Verdicts

| Finding | Verdict | What decides it |
|---|---|---|
| F5 desktop | FIXED | `ui.rs:3223` and `ui/presentation.rs` render every presentation type the server accepts. The test at `ui.rs:3821` checks that the order reference is painted. |
| F9 | FIXED | Setup and readiness share one candidate rule (`models.rs:2362`, `:2448`). The path that only checked the database is gone (`account.rs:596`). |
| F10 | **PARTIAL** | Malformed catalogs no longer erase a saved list, but valid catalogs are now refused too. See B1, M2 and M3. |
| F11 | FIXED | The server computes readiness live (`lib.rs:294`, `:632`, `:847`). The desktop refetches configuration on every refresh (`ui.rs:2214`), with a test at `ui.rs:4055`. |
| F12 | FIXED | Renewal runs beside the handler and stops it when the claim is lost (`jobs.rs:650-699`). `phase1.rs:5465` waits past the original expiry, so it would fail without renewal. |
| F14 | FIXED | The cache generation is assigned under the owner lock, and older ones are refused (`models.rs:676`, `:880`). |
| F15 | FIXED | Every writer of the shared settings takes the account lock (`account.rs:122`, `:636`, `:697`, `:719`, `:782`; `local_files.rs:1094`, `:1131`). |
| F17 | FIXED | The send flag belongs to its own POST attempt, and late completions are ignored (`state.rs:459-512`). |
| F18 desktop | FIXED | Disjoint history windows, timestamp order and pages from an old thread are all handled (`state.rs:364-425`, `ui.rs:1312`). |
| F20 | FIXED | Credentials are created only in an empty directory, and exclusively (`launch.rs:1206-1262`). See M5 for a side effect. |
| F21 | FIXED | Ineffective expectations are rejected (`evals.rs:371`). The tests run the real CLI and check its exit code. |
| F22 | FIXED | The survey, heartbeat, echo and missing-Python tests now prove what their names say. |
| F25 | FIXED in code | The workflow uses the real Compose stack, checks for 401 without a token, and writes, recreates and reads back. Hosted execution is UNVERIFIED. |
| F26 | FIXED | My render gives `1.36.7` for the build argument and all four image tags. `compose.sh` still resolved the app tag to `1.36.7` with a stale `NOD_VERSION=0.0.0` in the env file. |

**Three related fixes:**
- Catalog refresh can no longer restore an old credential (`models.rs:3385`).
- Fractional token expiry is handled.
- The rotated token survives a failed database write, but one gap remains (M1).

**Dropped job handlers:** I found nothing left half done. Schedule dispatch, memory learning and proactivity each commit in one transaction, or re-check their progress marker before writing. The exception is the un-fenced cancel already on your known list.

**Locks:** I found no deadlock or nested lock-order problem in `account.rs` or `models.rs`.

### Blocking

#### B1. llama.cpp servers can no longer be connected or refreshed
`crates/nod-providers/src/llm.rs:2058-2070`

- **Cause:** the parser reads both `data` and `models`, and fails if any entry lacks an `id` or `slug`. llama.cpp's `/v1/models` returns valid entries in `data`. It also returns an Ollama-style `models` array whose entries have only `name` and `model`. I confirmed that shape in the current upstream source (`get_res_models` in `server-context.cpp`).
- **Scenario:** an owner adds `http://host:8080/v1` with a key. At base, the `models` entries were skipped and the server connected. Now they see "Model discovery failed: model catalog has a missing or invalid 'id' field". Existing llama.cpp connections keep working but can no longer refresh.
- **Smallest fix:** when `data` is present, use it and ignore `models`. Read `models` only when `data` is absent. Add a test fixture with the llama.cpp shape.

### Minor

#### M1. Pressing Stop during a token refresh can still lose the login
`models.rs:4529-4546`, `nod-runtime/src/executor.rs:811-815`

- **Scenario:** a turn starts when the ChatGPT token is due, and the owner presses Stop while the exchange is in flight. The executor drops the model call, and the refresh with it. If the provider has already consumed the old token, its replacement was never recorded. The next refresh is refused and the owner must sign in again.
- **Why it matters:** the comment at `:4536` says cancellation is covered. That is true only after the response arrives.
- **Fix:** run the exchange in its own spawned task, and have that task record the replacement.

#### M2. One bad third-party entry in models.dev disables unrelated providers
`llm.rs:3546`, `:3572-3580`

- **Scenario:** one provider out of about 330 publishes an entry without a `models` object, and the whole snapshot is rejected.
  - Bedrock, Vertex, the Azure picker, other providers that rely on the snapshot, and the catalog step of Claude-plan sign-in then fail.
  - Other providers lose prices and context sizes with only a debug log.
- **Today:** no live entry breaks the rule (checked 2026-12-13).
- **Fix:** drop the whole-snapshot check. `models_dev_provider_models` already validates the provider being requested.

#### M3. One Google model without `supportedGenerationMethods` fails the whole Google catalog
`llm.rs:2000`

- **Scenario:** Google's JSON format can omit empty lists, so a model with no methods may arrive without the field. Base skipped such a model; now the whole refresh fails. Whether Google returns one today is UNVERIFIED.
- **Fix:** treat a missing field as "not a chat model" and skip it.

#### M4. The API key of a custom server cannot be replaced
`models.rs:3219-3225`, with URL-only matching at `:1805-1808`

- **Scenario:** an owner rotates the key on a LiteLLM or vLLM server and adds the same URL with the new key. They get 409 "This model connection changed during discovery. Try again.", and retrying never works. They must remove the connection, which loses its selection and backups.
- **Why not blocking:** base was also wrong. It reported success and silently kept the old key.
- **Fix:** for `endpoint` credentials submitted by the owner, store the new credential instead of comparing it.

#### M5. A crash in the first moments of first launch blocks the desktop permanently
`launch.rs:1240-1253`

- **Scenario:** power is lost after the temporary `.write-<uuid>` file is created but before `state.json` is published. Every later launch finds a non-empty directory. It tells the owner to restore a `state.json` that never existed. Base would have started normally.
- **Fix:** ignore `.write-*` files in the emptiness check.

### Info

- **Keyless local servers:** they connect but are never usable for chat, because both readiness and the agent require a key (`models.rs:2391`, `thread.rs` `resolve_chat_access`). This predates the change. The owner gets no explanation.
- **Docker workflow trigger:** it runs only on a push to `main` or by hand, so a broken image is found after merge.
- **Stale text:**
  - `launch.rs:1532` still says a corrupt state file regenerates the password.
  - `deployment/self-host/README.md:87` still calls the Docker workflow "build-only".
  - `README.md:41-43` says all 26 findings are "resolved and verified", which B1 contradicts for F10.

### Does `docs/self-host.md` still cover what the stack needs?

Mostly yes. It covers setup, required secrets, artifact inputs, HTTPS, the port rule, and backup and restore. The old text it dropped described a stack that no longer exists.

Four things are missing. The scripts enforce the first, but the guide should state them all:
1. Restore needs a fresh checkout at the recorded commit, with no `.env` in it.
2. The backup folder contains a copy of `.env`, so it holds every secret.
3. Backup stops the app, browser and workspace while it runs.
4. `down --volumes` deletes all data. The old guide warned about this.

### UNVERIFIED: needs execution

- All Rust tests, including the PostgreSQL job and account tests.
- The Docker workflow on a hosted runner, in particular whether the build can reach the fixture through `host-gateway`, and whether the app starts healthy without its sidecars. I found no startup step that requires them.
- The packaging refusal script.
- OpenRouter's signed-in decisions catalog. The strict parser fits the public list, but the real URL needs a login.

I changed nothing in the repository. My scratch files are in `/tmp/hexe-44e177bb/` and `/tmp/hexe-44e177bb-models-base.rs`.

---

# Part A — Luna

Five findings are fixed; **F4, F6, and F7 are partial**. The main remaining risk is retrying speech generation after it succeeds but before its result is stored.

### Finding dispositions

| Finding | Status | Evidence and remaining gap |
|---|---|---|
| F2 | **FIXED** | The sweep rechecks eligibility in its conditional update and only unlinks a returned row. The race test covers a claim that commits while the sweep waits. `artifacts.rs:592`, `phase4_runtime.rs:7293` |
| F3 | **FIXED** for the deleted or missing staged file case | Settlement locks and validates staged rows before publishing, and adds an unavailable notice when a file is missing. A different filesystem error path is listed below. `artifacts.rs:625`, `thread.rs:13720` |
| F4 | **PARTIAL** | An unconfirmed database commit returns `OutcomeUnknown` and blocks overflow retries. But a successful speech generation followed by a database error still returns `Failed`, which the executor records as `NoEffect`; see BLOCKING defect 1. `thread.rs:12409`, `executor.rs:1090` |
| F6 | **PARTIAL** | Normal settlement queues session entries atomically. The stop and direct failure paths can terminalize a turn without queuing them; an existing session log then skips database seeding. See BLOCKING defect 2. `thread.rs:14768`, `thread.rs:3961` |
| F7 | **PARTIAL** | The same-read version and compare-and-swap archive address the overwrite race. For objects larger than `FILE_BYTES`, recovery always drops the first line of the returned tail, even when that line is complete; see MINOR defect 4. The new “oversized” test stays below `FILE_BYTES`. `objects.rs:136`, `thread.rs:3771`, `phase4_runtime.rs:8101` |
| F13 | **FIXED** | Writes are journaled before dispatch, uncertain outcomes survive fence changes, the deadline is checked before dispatch, and `share_file` reads asynchronously. `executor.rs:1066`, `thread.rs:13238`, `thread.rs:13083` |
| F16 | **FIXED** | Creating `first_briefs`, backfilling, and recording the marker are atomic. An established unmarked table is preserved without backfill. `db.rs:58`, `fresh_boot.rs:375` |
| F24 | **FIXED** | The turn agent and window come from the same model snapshot; the worker passes that resolved window into context loading. `thread.rs:138`, `thread.rs:15383` |

### Defects

1. **BLOCKING — A failed audio save can repeat a completed speech generation.** `create_audio` calls the speech provider successfully, then can return `Failed` if saving the assistant message fails. The executor maps that result to `NoEffect` and leaves the overflow retry gate open. If the next model step overflows and compaction succeeds, the retried turn can generate the same audio again, incurring another provider operation or charge. `thread.rs:12322`, `thread.rs:12392`, `executor.rs:1098`, `executor.rs:844`. Return a non-retryable effect outcome after synthesis succeeds, even if publication fails.

2. **BLOCKING — Stop can leave the model without the cancellation or uncertainty record.** With an existing session log, the owner stops a running turn whose write outcome is unknown. `stop_thread_with_registry` marks it cancelled and writes the warning, then the executor’s settlement sees the changed status and returns without queuing a session append. The next load sees an existing blob and does not seed the warning from messages. If the owner asks to retry, the model may repeat an action that already succeeded. `thread.rs:14768`, `thread.rs:13707`, `thread.rs:3961`. Queue terminal stop and stranded-failure entries durably, or reconcile terminal messages before loading an existing session log.

3. **MINOR — Filesystem validation errors do not become an unavailable attachment result.** If `metadata` returns `PermissionDenied` or another error besides `NotFound`, the helper propagates it. Settlement exits with an error; the worker logs it instead of settling with the unavailable notice. `artifacts.rs:645`, `thread.rs:13720`, `thread.rs:15412`. Treat failed file validation as unavailable while retaining the I/O cause in logs.

4. **MINOR — Bounded session recovery can discard a complete first record.** When the returned tail starts exactly at a JSONL record boundary, `read_session_blob` still discards through its first newline. If that record is a compaction summary, the repaired active session loses the summary, though the original is archived. `thread.rs:3771`. Include a byte before the tail, or return a boundary flag, and drop the first line only when the slice starts mid-record.

The server’s camelCase attachment fields match the desktop attachment shape; I found no mismatch in the inspected JSON fields. No tests, builds, or Cargo commands were run; runtime behavior remains **UNVERIFIED**.

### Files read

**Review scope:** `thread.rs`, `artifacts.rs`, `db.rs`, `objects.rs`, `executor.rs`, `tools.rs`, `phase4_runtime.rs`, and `fresh_boot.rs`.

**Supporting excerpts:** `crates/nod-server/src/lib.rs`, `crates/nod-server/src/schedules.rs`, `crates/nod-server/src/speech.rs`, `crates/nod-runtime/src/session.rs`, `crates/nod-desktop/src/client.rs`, and the referenced review, plan, ADR, and original review documents.

No files were changed.

---

# Part B — Luna

## Part B review — `e86197e` against `d5b1cbf`

Read-only source review. I did not run Cargo, builds, tests, or hosted CI; execution results are **UNVERIFIED**.

### Finding dispositions

| Finding | Status | Evidence and remaining gap |
|---|---|---|
| F5 | **FIXED** | The desktop decodes `presentation`, renders its content, and has a UI test checking the order reference on screen. `client.rs:151`, `ui.rs:3223`, `ui.rs:3821` |
| F9 | **FIXED** | Model setup now requires the live `Models` service and checks its usable candidate; the in-scope tests cover disconnected and nested model definitions. `account.rs:615`, `models.rs:2448`, `phase1.rs:5066` |
| F10 | **PARTIAL · BLOCKING** | Catalog parsing rejects many malformed envelopes and entries, but Mistral still accepts a missing required `capabilities` object as “no supported capabilities.” That can return an empty list and replace the saved catalog. `llm.rs:2188`, `models.rs:3387` |
| F11 | **FIXED** | The server derives configuration from live model state, and the desktop refreshes configuration with its state polling. `lib.rs:294`, `ui.rs:2214` |
| F12 | **FIXED** | Renewal runs alongside the handler; claim loss drops the handler. Completion, failure, and deferral are fenced by `claim_id` and check affected rows. `jobs.rs:535`, `jobs.rs:665`, `phase1.rs:5465` |
| F14 | **FIXED** | Reload reads and allocates its generation under the same owner lock as mutations. A barrier test checks that reload waits for the writer. `models.rs:890`, `models.rs:6534` |
| F15 | **FIXED** | Preferences PATCH, notification tool, and keep-out writers share the account transaction lock. The new test covers concurrent updates. `account.rs:773`, `local_files.rs:1093`, `main.rs:3090` |
| F17 | **FIXED** | A POST attempt has its own identity and remains pending across state polls; only its matching completion can settle it. `state.rs:459`, `ui.rs:1289` |
| F18 | **FIXED** | History ordering compares parsed instants and IDs; older pages are rejected after a thread or cursor change. The client URL-encodes the composite cursor. `state.rs:123`, `state.rs:364`, `ui.rs:1331`, `client.rs:462` |
| F20 | **FIXED** | PostgreSQL state creation distinguishes missing files from metadata/read errors, checks the data directory, and creates state exclusively. `launch.rs:1206` |
| F21 | **FIXED** | Empty effective expectations are rejected; CLI tests assert failure status and diagnostics for empty usage and other no-op expectations. `evals.rs:370`, `evals.rs:163` |
| F22 | **FIXED in Part B scope** | The survey test checks persisted values, the presentation test checks the rendered answer, and missing Python prerequisites fail explicitly. The `phase4_runtime.rs` portion is outside this review’s scope. `phase1.rs:418`, `ui.rs:3821`, `launch.rs:2379` |
| F25 | **FIXED** | The fixture listens on a Docker-reachable address; the workflow builds the app, starts the Compose app and database, submits a message, recreates both containers, and verifies persistence. Hosted execution is **UNVERIFIED**. `ci-docker.yml:45`, `ci-docker.yml:71` |
| F26 | **PARTIAL · BLOCKING** | The documented Compose path and macOS bundle use `VERSION`, but the version scheme is still unclear: README calls `1.36.7` the current version while the Cargo workspace is `0.5.0`, and desktop feedback construction uses `CARGO_PKG_VERSION`. No release check verifies the quick-start/version mapping. `README.md:37`, `Cargo.toml:15`, `ui.rs:2017` |

### Defects

- **BLOCKING · F10 — Missing Mistral capabilities can still erase the saved catalog.** If a successful but malformed Mistral response contains `{"data":[{"id":"mistral-large-latest"}]}`, the parser treats missing capabilities as false flags, skips the model, and returns an empty catalog. `store_discovered_catalog` then stores that empty list and marks the connection connected. The Mistral schema marks `capabilities` required. `llm.rs:2188`, `models.rs:3381`, [Mistral model API schema](https://docs.mistral.ai/api/endpoint/models). **Smallest fix:** return a decode error when `capabilities` is missing; add a regression case proving the saved catalog remains unchanged.

- **MINOR · Claude relay cancellation can leave temporary files behind.** If the caller cancels while the CLI child is still running, `Drop` sends `start_kill()` and immediately removes the directory containing the child’s current working directory. If removal races ahead of process exit, it can fail; the code only logs that error and never retries. `claude_relay.rs:1085`, `claude_relay.rs:1395`. **Smallest fix:** finish child termination before removing its working directory, including on cancellation.

- **BLOCKING · F26 — The release identity remains ambiguous despite the README’s fixed-findings claim.** A build can carry product version `1.36.7` in its bundle while Cargo-derived metadata is `0.5.0`; the docs do not say whether these are intentionally separate versions or which one identifies a product release. That leaves release/support metadata difficult to map, while the README says all findings are resolved and verified. `build-macos-app.sh:31`, `ui.rs:2017`, `README.md:43`. **Smallest fix:** document the distinction and make product-facing metadata use the documented release version; add a CI assertion for the documented quick start.

### Files read

**CI and packaging:** `.github/scripts/check-packaging-refusal.py`, `.github/workflows/ci-docker.yml`, `.github/workflows/ci.yml`, `README.md`, `crates/nod-desktop/packaging/build-macos-app.sh`, `crates/nod-desktop/packaging/stage-linux-bundle.sh`.

**Desktop:** `crates/nod-desktop/src/client.rs`, `launch.rs`, `state.rs`, `ui.rs`, `ui/presentation.rs`.

**Providers:** `crates/nod-providers/src/claude_relay.rs`, `composio_provider.rs`, `decisions.rs`, `llm.rs`, `model_oauth.rs`.

**Server:** `crates/nod-server/src/account.rs`, `channel_transports.rs`, `evals.rs`, `feedback.rs`, `jobs.rs`, `lib.rs`, `local_files.rs`, `main.rs`, `models.rs`, `schedules.rs`, `tests/evals.rs`, `tests/health.rs`, `tests/phase1.rs`.

**Deployment and docs:** `deployment/self-host/README.md`, `check.sh`, `compose.sh`, `install.sh`, `restore.sh`, `setup.sh`, `docker-compose.yml`, `docs/self-host.md`.

**Review references:** `docs/reviews/2026-12-13-f1-f26-fixes-review.md`, `docs/code-review-1.36.6.md`, `docs/plans/2026-12-13-review-fixes-round-2.md`, `docs/adr/0001-durable-session-append.md`, `Cargo.toml`, and `VERSION`.

---

# Part A — Haiku 5.5, partial

## Mechanical review, part A: `crates/nod-server/src/{thread,objects,db,artifacts}.rs`, `crates/nod-runtime/src/{executor,tools}.rs`, tests

**Target:** `e86197efabad80082164306eda22f30f12d1cf6b`, base `d5b1cbf`. Read-only. Nothing was built, run or edited.

**Coverage is partial.** `thread.rs` (17,371 lines, most of a 1,471-line diff) and `executor.rs` were spot-read at the lines below, not reviewed in full. `phase4_runtime.rs` and `fresh_boot.rs` were grepped for temp-dir handling only. Every verdict marked UNVERIFIED is one I could not settle by reading. The `thread.rs` and `executor.rs` remainder, and the test bodies, still need a reviewer.

### Findings

**1. BLOCKING · db.rs (`first_briefs` gate) · F16 regression**
- Location: `crates/nod-server/src/db.rs`, the `to_regclass('first_briefs')` branch in `initialize_locked`, about lines 55–70 (approximate; from the hunk).
- The backfill is now gated on whether the table exists, not on the `first_briefs_seed_v1` marker. The marker is inserted unconditionally.
- Failure scenario: an install built before this change ran `CREATE TABLE first_briefs` outside the seed transaction, and then died before the seed committed. That state is reachable in the old code. On the next boot, `to_regclass` is non-null, so the `INSERT … SELECT` backfill is skipped and the marker is written. Owners who already had messages never get a `first_briefs` row, so the first-brief path fires again for them. That is a duplicated side effect and the lost safeguard F16 claimed to fix.
- Smallest fix: keep the marker as the gate. Run `CREATE TABLE IF NOT EXISTS first_briefs`, the backfill, and the marker insert in one transaction. The backfill is idempotent (`ON CONFLICT DO NOTHING`), so re-running it on an unmarked table is safe.

**2. MINOR · db.rs · connection handling**
- `conn.close_on_drop()` means every boot closes its connection rather than returning it to the pool, and the explicit advisory unlock is gone.
- UNVERIFIED: I did not check that `PoolConnection::close_on_drop` exists in the sqlx version pinned here.

**3. MINOR · thread.rs ~13720–13735 (recovery settlement) · F3 partial**
- `lock_publishable_attachments` silently drops missing staged files. The recovery caller only fails when the answer is attachment-only (`lost_answer`).
- Failure scenario: a final with text and a staged report is settled after the owner deleted the report. The message posts without the file and reports success. The publish path at ~10264–10278 does report it; this path does not.
- UNVERIFIED: whether the text gets an appended notice. I did not read that code.

**4. MINOR · artifacts.rs `sweep_eligible` (~587–624)**
- `tokio::fs::remove_file(path).await?` returns on any non-NotFound error, aborting the loop for that pass.
- Failure scenario: one file with EACCES at the head of the candidate list makes every sweep return `Err`. The other eligible rows for that owner are never processed.

**5. MINOR · objects.rs `write_object_in_tx` archive + thread.rs ~4050 · F7 growth**
- The archive row is written with a UUID key, so collisions are not a concern. Nothing ever deletes archive rows.
- Failure scenario: a session repeatedly oversizes and recovers. Each recovery copies up to `FILE_BYTES` into `private_objects`, indefinitely.

**6. BLOCKING if the scenario holds · executor.rs ~1088–1112 with registry return · F4 UNVERIFIED**
- The executor marks a write `Unknown` only on `ToolDispatch::OutcomeUnknown`, or on an `Err` after dispatch was entered. A `ToolDispatch::Failed` maps to `NoEffect`.
- Failure scenario from F4: `create_audio` commits, loses the acknowledgement, and returns `Failed("The action did not run.")`. The executor records `NoEffect`, so `ran_non_read_tool` stays clear and a later overflow can restart the turn and publish the audio again.
- I did not confirm what `create_audio` returns on that path. It is only blocking if it returns `Failed`. The registry does emit `OutcomeUnknown` at thread.rs ~13310, which is the path to check.

**7. MINOR · thread.rs `flush_tool_writes` (~13270, called ~14494) · F13 durability**
- `finish_write` appends outcomes to an in-memory `Vec`. Nothing durable is written until the flush.
- Failure scenario: the process dies after dispatch but before the flush. The `tool_write_pending` event has no resolution. How recovery treats a pending row is UNVERIFIED.

**8. PARTIAL · F13 · tools.rs and executor.rs**
- Deadline, cancel and lease checks run inside the `select!` (executor.rs ~1070–1100). Deadline is rechecked after `begin_write`. An `entered_dispatch` flag makes a dropped dispatch `Unknown`. That part holds.
- F13 also asks to move blocking file work off the executor, for the synchronous `share_file` read. The `tools.rs` diff does not touch it. I did not find the change elsewhere in my files. UNVERIFIED location.

**9. INFO · delete_artifact (artifacts.rs ~520–570) · behaviour change**
- `hidden_at` is now set only when the message is empty of text and other content. The old rule hid any message whose attachments became empty, even with text.
- This is a behaviour change not named in the plan as far as I can see. Confirm it is intended.

**10. INFO · objects.rs ~122–150**
- `max_bytes as i32` is bound to SQL. `valid_limit` caps at `FILE_BYTES`. The cast is only safe if `FILE_BYTES ≤ i32::MAX`. I did not check the constant.

### Verdicts

| Finding | Verdict | Basis |
|---|---|---|
| F2 | PARTIAL (sweep side holds) | artifacts.rs sweep: candidate ids, then per-id tx with `UPDATE … WHERE thread_id IS NULL AND NOT EXISTS(message)` and `RETURNING storage_path`. The unlink only happens when the row was claimed. Claim-side locking is UNVERIFIED (not read). |
| F3 | PARTIAL | publish path reports unavailable (thread.rs ~10264–10278). Recovery path silently drops partial attachments (finding 3). |
| F4 | PARTIAL / UNVERIFIED | finding 6. |
| F6 | UNVERIFIED | `session_appends` table and index added (db.rs schema); load path deletes applied entries `id <= last_id` (thread.rs ~4057). Settlement ordering not read. |
| F7 | FIXED (in my scope) | read path returns version and bounded tail from one row (objects.rs `read_object_bounded`, thread.rs ~3760); oversized blob archived in the same transaction before replacement (thread.rs ~4050). Growth issue in finding 5. |
| F13 | PARTIAL | finding 8, and finding 7 on durability. |
| F16 | NOT FIXED (regression) | finding 1. |
| F24 | UNVERIFIED | turn snapshot passed as `sessions.context_window` (thread.rs ~14167); candidate window built from one selection list (thread.rs ~150–176). The compaction path at ~4226–4262 takes its budget from `sessions.context_window`, but I did not trace where that value comes from. |

### Schema and test checks

- **Holding:**
  - `session_appends` (db.rs): bigserial primary key, `turn_id` foreign key with cascade, pending index on `(owner_id, session_id, id)`.
  - The turns trigger replacement is a single `DO` block, so drop and create are atomic.
  - The `messages_hidden_thread` index is now created before the old index is dropped.
  - `object_store_connect_lazy` test (objects.rs ~334–344): the pool is closed, so a pool error would surface as `Db`, not `InvalidKey`. The test discriminates correctly.
- **Temp dirs:** `TempDir` with `Drop` at fresh_boot.rs:26–30 and phase4_runtime.rs:47–55. A grep found no other direct `temp_dir()` use in phase4. Whether the `Drop` covers every path is not checked.
- **Not checked:** the body of the F4 test (phase4 ~7329), the F6/F7 tests (~7433–7550), and whether `fresh_boot` exercises the first-briefs path. The finding-1 regression is not covered by any test I saw.

### Files read

- Full diffs: `db.rs`, `objects.rs`, `tools.rs`, `artifacts.rs`.
- `thread.rs` at 150–176, 3755–3800, 4030–4075, 4226–4262, 10255–10290, 13228–13275, 13715–13735, 13868–13882, 14160–14170, 15000–15012, plus grep hits.
- `executor.rs` at 1060–1112, plus grep hits.
- Review doc `docs/reviews/2026-12-13-f1-f26-fixes-review.md` (F2, F3, F4, F6, F7, F13, F16, F24 entries) and `docs/code-review-1.36.6.md` (F2–F24 entries).

Not run: `cargo`, tests, clippy. Everything above is from reading the code, not from execution.

---

# Part B — Haiku 5.5, partial

## Review: part B mechanical scope at `e86197e` (partial, deadline-limited)

I made no changes, ran no builds or tests, and created no files. The 10-minute lane clock did not allow a full read of the scope, so most verdicts below are from targeted reads and greps. Anything that only execution can settle is marked UNVERIFIED.

### Files read

- `crates/nod-server/src/jobs.rs`: lines 72–84, 255–300, 640–690, plus greps for `unwrap_or(None)`, `let _ =`, `LostClaim`.
- `crates/nod-server/src/models.rs`: lines 880–905 (`reload`), 3293–3330 (`add_endpoint`), plus greps for locks and `reload`.
- `crates/nod-providers/src/llm.rs`: lines 2040–2070 (`parse_openai_models`).
- `crates/nod-desktop/src/state.rs`: lines 300–400, plus greps for `pending_send`.
- `crates/nod-server/src/account.rs`: `lock_account_tx` (122–128) and its call sites.
- `crates/nod-server/src/main.rs`, `local_files.rs`: greps for the preferences and lock paths.
- `crates/nod-server/src/evals.rs`: lines 500–520 and the `is_empty` region, 371–397 (partial).
- `crates/nod-desktop/src/launch.rs`: `ensure_pg_data`, lines 1276–1292 (`ensure_pg_data` was reached by grep, and the full read is partial).
- `docker-compose.yml`, `deployment/self-host/compose.sh`, `README.md`, `docs/self-host.md`, `crates/nod-desktop/packaging/build-macos-app.sh`: greps.
- `.github/workflows/ci-docker.yml`: greps and lines 82–101.
- `VERSION`.

**Not read:** `account.rs` (beyond the lock helper), `llm.rs` `model_catalog_identifier`, `model_oauth.rs`, `decisions.rs`, `composio_provider.rs`, `claude_relay.rs`, `schedules.rs`, `client.rs`, `ui.rs`, `ui/presentation.rs`, `stage-linux-bundle.sh`, `ci.yml`, the test bodies in `nod-server/tests/evals.rs` and `phase1.rs`. Nothing in these was checked.

### Finding status (my scope)

| Finding | Verdict | Evidence |
|---|---|---|
| F9 | UNVERIFIED | `account.rs:633/642` not read. |
| F10 | PARTIAL, likely fixed | `llm.rs:2050–2061` returns `ProviderError::Decode` when neither `data` nor `models` exists, and validates each entry with `model_catalog_identifier(...)?`. Whether `{"id":42}` errors depends on that function's body, which I did not read. |
| F11 | UNVERIFIED | Not read in this pass. |
| F12 | MOSTLY FIXED, runtime UNVERIFIED | `jobs.rs:81` now uses `try_get("claim_id")?`. The old `unwrap_or(None)` is gone. The heartbeat is now a `select!` branch in the worker future (`jobs.rs:280–286`), so a dropped handler stops renewal and renewal stops when the handler is dropped. `let _ = hb_handle.await` no longer exists. Ownership-loss tests not run. |
| F14 | FIXED in code, UNVERIFIED | `models.rs:890–903`: `reload()` now starts `begin_model_transaction()` (which takes the owner lock, `models.rs:670`) before reading state, and takes the generation under that lock. The test at `models.rs:6534` exists but was not run. |
| F15 | PARTIAL, notification path UNVERIFIED | `local_files.rs:1094` and `:1131` use `lock_account_tx`, so the keep-out writer is now locked. The notification-preferences tool (`main.rs:3018–3020`) calls `account::update_preferences`, and I did not confirm that function takes the lock. The test at `main.rs:3090` asserts the shared lock but was not run. |
| F17 | FIXED | `state.rs:484–487` and `:508–509` clear `pending_send` only when the attempt ID matches. `apply_state` (`state.rs:364–395`) does not touch `pending_send`, so a state refresh cannot clear the in-flight flag. |
| F18 (desktop) | UNVERIFIED | `apply_state` reads `has_more`. The merge logic was read, but I did not check it against the thread-mixing claim. |
| F20 | PARTIAL, new defect found | See defect 1 below. |
| F21 | UNVERIFIED | `evals.rs:371–397` covers text expectations. I did not confirm that `"expect": {"usage": {}}` counts as empty. The empty-directory and duplicate-ID checks near `:506`/`:516` were not read in full. |
| F22 | UNVERIFIED | Test bodies not audited. |
| F25 | PARTIAL | `ci-docker.yml:82–97` now brings up the real stack through Compose, checks `/api/health`, checks that unauthenticated `/api/configuration` returns 401, posts a message, force-recreates Postgres and the app, then reads `/api/state`. That covers the "never writes and reopens" gap. Whether the build fixture is reachable from the default bridge (`:50`) was not checked. |
| F26 | MOSTLY FIXED | `VERSION` is `1.36.7`. `README.md:37` and `docs/self-host.md` agree. `compose.sh:5–7` exports `NOD_VERSION` from `VERSION`. See defect 2 for the remaining drift risk. |

### New defects

**1. MINOR, leaning BLOCKING if reachable: `ensure_pg_data` treats an unreadable cluster as absent.** `crates/nod-desktop/src/launch.rs:1279`: `if data.join("PG_VERSION").is_file() { return Ok(data); }`.
- Failure scenario: `data/` exists and is owned by another user, or its mode denies traversal. `Path::is_file()` returns `false` on any stat error, not just on "not found". The guard then falls through to create `data.<suffix>.tmp` and initialize a new cluster. Whether that clobbers the existing directory depends on the rename step below line 1292, which I did not read.
- Smallest fix: `match fs::metadata(data.join("PG_VERSION")) { Ok(m) if m.is_file() => return Ok(data), Ok(_) => {}, Err(e) if e.kind() == io::ErrorKind::NotFound => {}, Err(e) => return Err(...) }`. Fail closed on any other error.
- Severity: I rate it MINOR until the rename and initdb path is read. If that path reaches a rename over an existing `data`, it becomes BLOCKING, because that is data loss.

**2. MINOR: the version default is duplicated and will drift.** `docker-compose.yml:84,120,143,171,176` hard-code `${NOD_VERSION:-1.36.7}`. This is the same literal as `VERSION`. The next bump will leave the Compose default stale for any caller that bypasses `compose.sh`. Fix: have the Compose invocation always go through `compose.sh`, and make the Compose default fail loudly, for example `${NOD_VERSION:?set NOD_VERSION}`.

### Claims that hold

- The `unwrap_or(None)` claim-ID swallow from the earlier review is removed at `jobs.rs:81`.
- The detached heartbeat from the earlier review is tied to the worker future at `jobs.rs:280–286`.
- The desktop send-flag clearing is fenced by attempt ID (F17).
- `local_files.rs` keep-out writes now take the account lock.

### Not done (the lane clock ran out)

- Read `account.rs:600–850`, `models.rs` catalog and credential paths, `llm.rs` `model_catalog_identifier`, `state.rs` merge logic (F18), `ui.rs` / `presentation.rs` (F5, F22), `launch.rs` rename path (F20), `schedules.rs`, `ci.yml`, `stage-linux-bundle.sh` (the earlier overwrite-refusal behaviour change), and the test-temp-dir cleanup.
- Run `cargo test` and the eval corpus. Nothing above is verified by execution.

**Next:** read `crates/nod-desktop/src/launch.rs` lines 1290–1340 to settle whether defect 1 can overwrite an existing cluster.

