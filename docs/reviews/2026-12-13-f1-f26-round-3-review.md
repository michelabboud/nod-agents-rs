# Round 3 review of the F1–F26 fixes

| | |
|---|---|
| Target / base, part A (messages, turns, approvals) | `c55b90c` / `e86197e` |
| Target / base, part B (accounts, models, jobs, desktop, deployment) | `238f2cf` / `e86197e` |
| Target / base, corrections | `9b6745d` / `c55b90c` |
| Target / base, last corrections | `7f54624` / `9b6745d` |
| Date | 2026-12-13 |
| Deep reviewers | Claude Opus 5.5, effort xhigh, through hexe: one lane per part, and a fresh lane for each set of corrections |
| Mechanical reviewer | GPT-6 Luna at max effort, through hexe, part B |
| Instrument failures | Luna part A stopped twice on a sandbox mount error. Claude Haiku 5.5 part B stopped on its cost limit. None of them returned findings, so part A had no mechanical review in this round |
| Brief error | The brief for the corrections named `9b6745d` as target and as base. The reviewer took `c55b90c` as base from the cited lines, which was the intended one |
| Developer of the reviewed code | GPT-6.2 Sol, through hexe |
| Validation | Claude Opus 5.5, against source |
| Project stage | MVP |

## Validation

**Verdict: none of the reviewed commits shipped as it was.** Parts A and B had blockers. The corrections had no blocker but four minor findings. The fixes for those weakened a payment warning, which the last review caught. That was fixed in `fcf9b91`, which the coordinator checked against source and with PostgreSQL tests. It had no further independent review.

| Finding | Source | Verdict |
|---|---|---|
| Settlement drops the record of every tool call when a turn ends interrupted or with an uncertain action | Opus A | CONFIRMED, blocker, fixed |
| After Stop, a restart or a lease sweep, the model does not learn which actions completed | Opus A | CONFIRMED, blocker, fixed |
| The documents describe fixes that were not merged yet | Opus B | CONFIRMED, blocker, cleared by the merge |
| The confirmation of a connected HTTP request hides the end of a long body and the account | Opus A | CONFIRMED, fixed |
| A damaged session log is not rebuilt in a chat that was ever cleared | Opus A | CONFIRMED, fixed |
| A subagent that acted and then timed out does not report the action | Opus A | CONFIRMED, fixed |
| Every local-file error is reported as "did not run" | Opus A | CONFIRMED, fixed |
| A mixed Mistral or Google list erases the saved catalog | Opus B | CONFIRMED, fixed |
| Adding a custom server again with a blank key erases its key | Opus B | CONFIRMED, fixed |
| Shutdown can leave the Claude relay's prompt folder behind | Opus B | CONFIRMED, fixed |
| The documented database command starts the wrong Compose stack, and the version instructions are incomplete | Opus B | CONFIRMED, fixed |
| Usage metrics can leave the server when an OTLP endpoint is set, and the README said they cannot | Luna B | CONFIRMED, README corrected |
| An undecidable Mistral entry next to a usable one must reject the whole list | Luna B, as blocker | REFUTED: skipping one entry is deliberate, one odd model must not disable the provider |
| M-A to M-D of the corrections | Opus, corrections | CONFIRMED, minor, fixed |
| N1: Stop after the owner submitted a payment removes the warning to check before paying again | Opus, last corrections | CONFIRMED, blocker, fixed |
| N2 to N5: the request preview hides a plain `key=`, shows credentials in nested addresses, masks very short configured values and has no work limit | Opus, last corrections | CONFIRMED, minor, fixed |

**Found by the PostgreSQL tests, not by a reviewer:** a held confirmation was never closed in the session log, and models of custom servers offered the effort `none`, which selection refuses. Both fixed.

**Found by hosted CI on an empty database:** the Vault key check read the UUID of a saved grant as text, got an empty value and refused the correct key. Older than this work. Fixed by the coordinator, not independently reviewed.

**Found by the coordinator:** the effort setting of a model is never sent to a provider. Older than this work, recorded in [BACKLOG.md](../../BACKLOG.md).

**Mechanical reviewer compared.** Luna, part B: 3 reported, 2 confirmed (one of them not found by the deep reviewer), 1 refuted.

---

# Part A — Opus 5.5

## Round 3 deep review, part A: interrupted turns, reads and writes, approvals

**Do not ship yet: two blocking findings, both about what the model is told a turn already did.** Everything else in scope is fixed or contained.

1. When a turn ends with an uncertain action, settlement now throws away the record of every tool call in that turn. This is a regression.
2. After Stop, a restart or a lease sweep, the model learns that the turn stopped, but not which actions had already completed. This is round 2's B1, half fixed.

This was a read-only review of `e86197e..c55b90c`. I ran no build and no test, so all runtime behaviour is UNVERIFIED. Paths are under `crates/nod-server/src/` unless they start with `crates/`. `executor.rs` is `crates/nod-runtime/src/executor.rs`, and `phase4_runtime.rs` and `fresh_boot.rs` are in `crates/nod-server/tests/`.

### Round 2 findings

| Finding | Verdict | What decides it |
|---|---|---|
| **F2, F3** artifact sweep, attachments at publication | FIXED | Safeguards intact. |
| **F4** retry after a write | FIXED | See M4 for the timeout text. |
| **F6 / B1, Luna 2** ended turns missing from the model's memory | **PARTIAL** | Request, visible messages and notices are now queued (`thread.rs:4261-4315`, `15047-15084`). Completed actions are not (blocking 2). |
| **F7** session durability | FIXED | Except for M3. |
| **F13 / B2** failed reads reported as possible writes | FIXED | Per-call read/write verdict (`thread.rs:13252-13307`) and the split request (`approvals.rs:1915-1936`). Blocking 1 is a new defect beside it. |
| **F16, F24** | FIXED | Not touched by this change. |
| **M1** model cannot check after an unknown write | FIXED | Reads, `send_message` and `ask_user` still work. `bash` stays blocked (see INFO). |
| **M2** false "may have completed" after Stop | FIXED | The outcome is saved right after each call, and reads are not journalled (`thread.rs:13486-13511`). |
| **M3** damaged session log not rebuilt | **PARTIAL** | Not rebuilt in a chat that was ever cleared (`thread.rs:3994`). |
| **M4** a child's completed write can be repeated | **PARTIAL** | The automatic retry is blocked, but the timeout path hides the write (`executor.rs:2043-2054`). |
| **M5** retry lost after the owner answers a question | FIXED | `ask_user` is no longer journalled. |
| **M6 / Haiku** sweep stops at one undeletable file | FIXED | It logs, rolls back and continues (`artifacts.rs:669-676`, `686`). |
| **Luna 1** speech generated twice | FIXED | Save failures return `FailedAfterWrite` (`thread.rs:13528`, `executor.rs:1116`). |
| **Luna 3** unreadable file metadata leaves the turn unsettled | FIXED | Logged and treated as unavailable (`artifacts.rs:717-719`). |
| **Luna 4** session tail drops a complete first record | FIXED | One extra byte marks the boundary (`objects.rs:140`). |

### BLOCKING

#### 1. Settlement discards the tool calls it is holding (regression)

**Where:** `thread.rs:14056-14059`.

Settlement calls `queue_interrupted_turn` instead of `queue_session_append` in two cases:
- the error text is "Interrupted."
- the reply text is exactly the uncertain-action notice

The second case covers every failed turn with an uncertain write (`thread.rs:14733-14734`). It also covers a successful turn that has an uncertain write and no text.

`queue_interrupted_turn` reads only chat messages, so the turn's tool calls and results are dropped. The base commit always queued them. The helper is meant for endings that have no such record, but settlement has one in `append`.

**Failure scenario:**
1. A turn reads several sources and completes action 1.
2. Action 2 times out with an unknown outcome, and the turn fails.
3. The owner types "continue".
4. The model sees only the request and "An action may have completed. Check its result…". It does not know which action is uncertain, that action 1 succeeded, or what the reads found. It can repeat action 1.

One failed lease-heartbeat query (`thread.rs:14236-14255`) causes the same loss through the "Interrupted." case.

**Smallest fix:** use `queue_session_append` for both cases. It already adds the failure or assistant message, and loading the log already closes unanswered calls.

#### 2. After Stop, a restart or a lease sweep, completed actions are not reported (B1 is PARTIAL)

**Where:** `thread.rs:4261-4315`, reached from `15047-15084` and `15210`.

Only non-empty chat messages and "This turn was stopped." are queued. The tool journal already records which tools completed, but nothing reads it here. The M2 fix also correctly removed the old false warning, so nothing now hints that an action ran.

**Failure scenario:**
1. The owner asks "make an audio of this, then summarise it".
2. `create_audio` completes. Its chat message has empty text (`thread.rs:12528`, approximate), so the `m.text <> ''` filter drops it.
3. The owner presses Stop during the summary, then types "continue".
4. The model sees the request and "stopped", so it generates and posts the audio again. The speech provider is paid twice.

`share_file`, `task` replies and updates, and delegated work have the same gap.

**Limits of the exposure:**
- Actions the owner approved are protected, because `stopped_outcomes` reports them on the next turn (`approvals.rs:2823`, `thread.rs:14462`).
- Starting a task leaves a visible message.
- Memory and skill saves are close to harmless when repeated.

**Smallest fix:** in `queue_interrupted_turn`, read the turn's `tool_write_complete` rows and name those tools in the model-only notice, for example "Already completed: create_audio."

### MINOR

#### M1. The confirmation for a connected HTTP request hides the end of a long body
**Where:** `main.rs:2533`.

- **Problem:** the preview stops at 500 characters with no sign that it was cut, but the full body is sent. The question also does not name the connected account (`main.rs:2528`). The cut is older code, but this change makes the path work for the first time.
- **Scenario:** text on an untrusted page steers the model to a POST whose first 500 characters look harmless, with extra recipients after them. The owner approves something they never saw.
- **Fix:** state how much is missing, or show the whole body, and name the account.

#### M2. A damaged log is not rebuilt in a chat that was ever cleared (round 2's M3)
**Where:** `thread.rs:3994`.

- **Problem:** rebuilding requires `restarted_at.is_none()`.
- **Scenario:** the owner used `/clear` once, weeks ago, and the log later becomes unreadable. The model restarts with only the clear marker and loses everything said since.
- **Fix:** rebuild whenever the log was rejected and holds no usable context. `fetch_seed_rows` already respects the clear point.

#### M3. A subagent that acted and then timed out reports nothing about the action (round 2's M4)
**Where:** `executor.rs:2043-2054`, which returns before the check at `2067`.

- **Scenario:** a child posts a proactive issue and then times out. The parent model reads "Timed out… try one quick lookup" and may post the issue again.
- **Contained:** approval-backed tools refuse inside a child, so only reactions, proactive issues and browser navigation remain.
- **Fix:** add "A subagent action already ran." when the flag is set.

#### M4. Every local-file error is reported as "did not run" (older than this change)
**Where:** `integrations.rs:4121`.

- **Scenario:** replacing a file moves the original to the Trash, then fails to save the new version. The model is told nothing was done. A partly completed multi-file move has the same problem.
- **Fix:** keep the file service's own "not run" flag instead of overwriting it.

### INFO

- **Redirects:** `crates/nod-providers/src/discovered/fetch.rs:124-214` (unchanged) follows up to five redirects. It strips credentials across hosts, but a 307 or 308 resends the confirmed body to the new host. Only the connected service itself can cause this.
- **Late notice after `/clear`:** an uncertain-action notice can appear in the chat after a clear. The model's context is protected.
- **Duplicate text in the log:** a turn that waits for the owner records its messages twice, once as chat rows and once inside the tool calls.
- **`bash` after an unknown write:** it stays blocked even for read-only commands, because `classify_read_only` gives it no verdict.
- **Error texts:** several direct database and service errors reach the model unfiltered (for example `thread.rs:9135`, `9169`, `9987`, `12477`). I found no secret in them.
- **Speech provider failure or timeout:** the text says "The action did not run", although the provider may have charged (older).
- **Failed browser `open` or `reload`:** recorded as having no effect (`executor.rs:1439-1451`, older).
- **Dismissed question:** the model is not told that the owner dismissed it (`lib.rs:1423`).

### What held

- **Read/write classification:** I traced every action classed as a read, and none of them writes. An unclear trust verdict counts as a write, which is the safe direction. The verdict and the call read the same arguments.
- **"Not run" on approvals and integrations:** nothing is sent before that boundary, except for local files (M4 above). Transport failures stay uncertain.
- **Payments:** I found no way to repeat a request. Nothing reaches a shop before the commit, only a definite rollback counts as not run, and an unclear commit blocks a repeat.
- **Confirmed HTTP request:** the confirmed address, method and account are the ones used, and they are checked again before sending. Secret fields show as `[redacted]`.
- **`finish_write`:** limited to 5 seconds. A failure makes the outcome uncertain, never "done".
- **Lock order:** I found no deadlock. Approvals, intake and schedule retirement all take the thread lock first.
- **Ending a turn:** Stop racing settlement records the turn once. Withdrawn messages do not return, and an old conversation does not enter a cleared one.
- **Telegram taps:** the stored choice is submitted, expired questions are refused, and a double tap cannot answer twice.

### Tests that miss or overstate

- **`phase4_runtime.rs:9122`** claims that Stop keeps the completed write. It uses only `send_message`, whose text is already a chat message, so it passes despite blocking 2. Add a case with `create_audio`.
- **No test covers blocking 1.** Add one that completes a write, leaves a second uncertain, settles, and checks that the next turn's context holds both calls.
- **`phase4_runtime.rs:9313`** covers the damaged log only in a chat that was never cleared.
- **`phase4_runtime.rs:9352`** forces the read verdict through a wrapper. No test runs `classify_read_only` on the production tool registry.

### UNVERIFIED: needs execution

- Whether the code builds and the new tests pass.
- Both blocking scenarios. I traced them in source but did not reproduce them.
- The absence of deadlocks under real concurrent load.

I finished the whole part A scope and changed no files.

---

# Part B — Opus 5.5

## Review, part B: round 3 fixes, `e86197e..238f2cf`

**Verdict: not ready as it stands. There is one blocker, and it is in the documents and the merge state, not in this scope's code.** Every round 2 part B code finding is fixed, one of them only partly. However, the README, CHANGELOG and PROGRESS state that everything is fixed, while both part A blockers are still in the code at this commit.

I read code and git objects, and ran `docker compose config`, which starts nothing. I ran no build, test or cargo command, so runtime behaviour is UNVERIFIED.

### Verdicts on the round 2 findings

| Finding | Verdict | What decides it |
|---|---|---|
| B1, llama.cpp lists refused | **FIXED** | `crates/nod-providers/src/llm.rs:2065` uses `data` when present and reads `models` only otherwise. |
| M1, Stop during a token refresh loses the login | **FIXED** | `crates/nod-server/src/models.rs:4555` runs the exchange and its write in an owned task. The exchange holds the owner lock, so there is one at a time and no credential can be replaced under it. Errors reach the caller. |
| M2, one bad models.dev entry disables other providers | **FIXED** | `llm.rs:3555` and `llm.rs:3603` validate each provider only when it is requested. |
| M3, one Google model without methods fails the list | **FIXED** | `llm.rs:2006` skips that model. |
| M4, the key of a custom server cannot be replaced | **FIXED** | `models.rs:3391` records the vault version before discovery, and `models.rs:3275` compares it under the lock. A racing discovery gets 409, even after a change from key A to B and back to A. See defect 3 for a side effect. |
| M5, first launch blocked by leftovers | **FIXED** | `crates/nod-desktop/src/launch.rs:1247` ignores only regular files named `.write-<uuid>`. Other content is still refused. |
| Mistral list without capabilities empties the catalog | **PARTIAL** | The reported case is refused at `llm.rs:2249`. A mixed list still empties it (defect 2). |
| Relay folder removed before the child exits | **FIXED** for cancel and error | `crates/nod-providers/src/claude_relay.rs:1076` kills the child, reaps it, then removes the folder. Shutdown is worse than before (defect 4). |
| Desktop reports version 0.5.0 | **FIXED** | `crates/nod-desktop/src/ui.rs:2018`. All six crates now inherit 1.36.8. |
| README claims all findings are resolved | **NOT FIXED** | Defect 1. |
| `PG_VERSION` read errors treated as "no database" | **FIXED** | `launch.rs:1286` reports them. |
| Deployment README calls the Docker workflow "build-only" | **FIXED** | The text now describes the smoke test. |

#### Integration merge and the rest of the scope

| Area | Verdict | What decides it |
|---|---|---|
| Card selection | **FIXED** | `crates/nod-server/src/lib.rs:842` answers 404 for a malformed id. The row is locked at `lib.rs:887` and `lib.rs:1458`. The test covers order, replay and dismiss. |
| Schedule dispatch ownership | **FIXED** | `crates/nod-server/src/schedules.rs:2081` checks the job claim, cancels the waiting run and accepts the new one in a single transaction. The lock order matches update, remove and run-now. I found no cycle. |
| Model eligibility | **FIXED** | `models.rs:2395` is the one rule behind readiness, the shown configuration and the agent factory. A backup without a primary works. |
| Sign-in again to an existing subscription | **Holds** | `models.rs:4667` replaces the credential in place, and the catalog write then sees an equal credential. |
| Empty eval checks | **FIXED** | `crates/nod-server/src/evals.rs:393`. |
| Secrets in configuration errors | **Holds** | `crates/nod-server/src/composition.rs:155` names the key and never the value. |
| `account.rs`, `jobs.rs` | No change in this range | |

### New or remaining defects

#### 1. BLOCKING: the documents claim fixes that are not in this commit

**Where**
- `README.md:44-46`: "what those reviews found was fixed too".
- `README.md:52`: "Conversations and actions survive crashes".
- `CHANGELOG.md:10`: "a crash can no longer lose a turn".
- `PROGRESS.md:7`: three rounds, "Done".
- `docs/code-review-1.36.6.md:34`: round 3 fixed the "Blockers and the remaining confirmed findings".

**What the code does**
- **Interrupted turns:** session entries are still queued only by the two settle functions (`crates/nod-server/src/thread.rs:13763`, `thread.rs:13916`). Stop (`thread.rs:14727`) and recovery (`thread.rs:14818`) queue nothing.
- **Failed reads:** `thread.rs:10324-10329` still turns any unconfirmed approval error into "may have completed", even when the action was judged read-only.

**Scenario**
1. The owner stops a turn after a write, or the server restarts during it.
2. The owner types "continue".
3. The model's history contains neither the request nor the warning, so it can repeat the write. The release notes say this cannot happen.

**Fix:** merge the runtime lane before tagging 1.36.8, or reword these lines. Commit `98bbea4` on `hexe/run-3a808439` describes exactly that work. It is not an ancestor of the target, and I did not review it.

#### 2. MINOR: a mixed Mistral or Google list still erases the saved catalog

**Where:** `llm.rs:2249` (Mistral), `llm.rs:2033` (Google), stored without an empty check at `models.rs:3444`.

**Scenario**
1. Mistral stops sending `function_calling`, but its list still contains an embedding model with `completion_chat: false`.
2. That one ineligible entry switches the guard off, so the parser returns an empty list without an error.
3. The owner presses refresh. The saved models are replaced by nothing, the connection shows "connected", and chat has no model.

Google behaves the same way when only an embedding model keeps its methods. Two tests lock this in: the third cases at `llm.rs:3857` and `llm.rs:3904`.

**Fix:** return an error when no model is eligible and at least one entry could not be decided. Change those two test cases to match.

#### 3. MINOR: adding the same server again with an empty key erases its saved key

**Where:** `models.rs:3353` builds a credential without a key, and `models.rs:3283` stores it over the old one. Before this change the request got 409.

**Scenario**
1. The owner connected Ollama with a dummy key, because connections without a key never become usable (already in the backlog).
2. They add the same address again to pick up new models and leave the key box empty.
3. Ollama lists its models without a key, so discovery succeeds and the saved key is gone.
4. `chat_candidate` (`models.rs:2395`) now rejects the connection, and chat reports that no model is set up.

**Fix:** when the submission has no key and the saved connection has one, keep the saved key, or refuse with a clear message.

#### 4. MINOR: shutdown during a Claude turn can leave the system prompt on disk

**Where:** `claude_relay.rs:1151-1165`. The folder is created at `claude_relay.rs:1207` with default permissions.

**Scenario**
1. The server or desktop quits while a Claude turn runs.
2. The runtime refuses or discards the queued cleanup. The fallback then starts a detached thread, and `main` returns without waiting for it.
3. `nod-claude-turn-*` stays in the system temp folder with `system.md`, which holds the assistant's instructions and the owner's context. With a usual umask, other local accounts can read it.

The base removed the folder directly during drop. Nothing sweeps old folders at startup. How often the thread loses the race is UNVERIFIED. The tests cover a dropped turn and a missing runtime, but not a runtime that is shutting down.

**Fix:** in that fallback, wait briefly for the killed child and remove the folder inline. Creating the folder with mode 0700 limits the exposure in any case.

#### 5. MINOR: the documented development setup fails at its second command

**Where:** `CONTRIBUTING.md:9`, `.env.example:8` and `README.md:98` all say `docker compose up -d postgres`. `docker-compose.yml:6-7` and `docs/self-host.md:9-11` say Compose picks `docker-compose.yaml` by default.

**What happens:** Compose picks `docker-compose.yml`, the self-host stack. I confirmed this with `docker compose config`, which names the chosen file. With `.env.example` as the environment file, it stops on the missing `NOD_AUTH_TOKEN` and `NOD_VAULT_KEY`. If a contributor sets both, they get the self-host database, which publishes no port, so `127.0.0.1:54329` refuses connections.

The README line is older than this change. `CONTRIBUTING.md` and the `.env.example` comment are new and repeat it.

**Fix:** write `docker compose -f docker-compose.yaml up -d postgres` in all three places and correct the two precedence statements.

#### 6. MINOR: the version instructions miss two files that CI checks

**Where:** `CONTRIBUTING.md:32`, `.github/workflows/ci.yml:65`.

**Scenario:** a contributor updates `VERSION`, the Compose defaults and `CHANGELOG.md`, as told. CI then fails, because it also compares every crate version. The sentence also says CI checks the changelog, which it does not.

**Fix:** add `Cargo.toml` and `Cargo.lock` to the list, and drop the changelog from the CI claim.

### INFO

- **Token refresh at shutdown:** the backlog says only "a crash" can lose a refreshed token. An ordinary restart can too, because `crates/nod-server/src/main.rs` does not wait for a running refresh.
- **Locks:** `ARCHITECTURE.md:38` says the thread uses an advisory lock. It is a row lock in `nod_locks` (`thread.rs:282`).
- **Round count:** `CHANGELOG.md:7` says two rounds, `PROGRESS.md:7` says three and "Done", and `PLAN.md:7` still says round 2 is "running".

### Are the documents and CI check true for the code?

| File | Result |
|---|---|
| `.env.example` | Names and defaults match the code. Only the database command is wrong (defect 5). |
| `docs/self-host.md` | Backup and restore match `backup.sh` and `restore.sh`: stopped services, the `.env` copy, the `source-commit` check, and no existing `.env`. Only the default-file statement is wrong. |
| `ARCHITECTURE.md` | The crate arrows match every `Cargo.toml`. The lock sentence is wrong. |
| CI version check | True. It compares all six crates and the Compose versions with `VERSION`, and it fails if cargo fails. |

### Tests

The new database tests for refresh after a dropped caller, key replacement with a racing discovery, card selection and stale dispatch do prove what their names say, as read. The gaps are the two catalog tests in defect 2 and the missing shutdown case in defect 4.

### UNVERIFIED: needs execution

- All test results, including the database tests marked `#[ignore]`.
- How often defect 4 leaves the folder behind. I read tokio 1.54.2 for this; the lock file pins 1.54.1.
- Whether the live Mistral and Google lists ever take the shape in defect 2.

The whole scope was covered. Nothing in the repository was changed.

---

# Part B — Luna

## Review report — `238f2cf` against `e86197e`

Read-only static review. I did not build, run tests, or use Cargo; test, runtime, and hosted CI results are **UNVERIFIED**.

### Finding dispositions

| Finding | Verdict | Evidence and remaining gap |
|---|---|---|
| F5 desktop presentation | **FIXED** | `ui.rs:1903` renders presentation content; `ui.rs:3823` checks that a facts reference is painted. |
| F9 model setup eligibility | **FIXED** | `account.rs:621` delegates to the model service; `models.rs:2481` uses the same chat-candidate rule as readiness and the factory. |
| F10 catalog integrity | **PARTIAL · BLOCKING** | The llama.cpp, models.dev, and Google cases are addressed. Mistral can still accept an incomplete response and replace the saved catalog with a partial list; see defect 1. |
| F11 live readiness | **FIXED** | `lib.rs:294` derives configuration from live model state; `ui.rs:2225` refreshes configuration with state. |
| F12 job claim renewal and loss | **FIXED in code** | `jobs.rs:666` runs renewal alongside the handler; `jobs.rs:679` stops work on lost or unconfirmed ownership. Execution is **UNVERIFIED**. |
| F14 model cache generations | **FIXED** | `models.rs:913` reads and assigns generations under the model transaction lock. |
| F15 account settings serialization | **FIXED** | Writers share the account lock, including `account.rs:782` and `local_files.rs:1094`. |
| F17 desktop send attempts | **FIXED** | `state.rs:484` and `state.rs:508` settle only the matching POST attempt. |
| F18 desktop history | **FIXED** | `state.rs:364` merges same-thread windows; `ui.rs:1334` rejects a page after its thread or cursor changes. |
| F20 PostgreSQL state creation | **FIXED** | `launch.rs:1242` recognizes valid abandoned atomic-write files; `launch.rs:1290` fails closed on metadata errors. |
| F21 eval expectations | **FIXED** | `evals.rs:371` rejects empty expectations; `tests/evals.rs:178` covers empty substring checks. |
| F22 tests that missed their claims | **FIXED in test source** | The desktop tests click the rendered button (`ui.rs:3881`); the job tests cover renewal and ownership loss (`phase1.rs:5749`, `phase1.rs:5805`). Execution is **UNVERIFIED**. |
| F25 Docker smoke workflow | **FIXED in workflow source** | `ci-docker.yml:71` exercises authenticated chat and persistence. Hosted execution is **UNVERIFIED**. |
| F26 product version | **FIXED in source** | `VERSION:1` and the crate-version check at `ci.yml:63` align product and Cargo versions; Compose defaults are checked at `ci.yml:70`. |
| Card selection | **FIXED in code and test source** | UUID validation and transactional selection are in `lib.rs:842` and `lib.rs:1009`; `phase1.rs:5230` checks one persisted answer and idempotent replay. |
| Schedule dispatch ownership | **FIXED in code and test source** | `schedules.rs:2144` checks the active claim token; `schedules.rs:4075` covers stale dispatch after reclaim. |
| Model eligibility integration | **FIXED for chat candidates and backups** | `models.rs:2395` defines eligibility; `thread.rs:3355` uses it in the agent factory. The Mistral catalog defect is separate and remains under F10. |

#### Other round-two part B findings

| Finding | Verdict | Evidence |
|---|---|---|
| B1 llama.cpp catalog | **FIXED** | `llm.rs:2065` prefers `data`; `llm.rs:3771` tests the mixed listing. |
| Cancelled OAuth refresh | **FIXED for caller cancellation** | `models.rs:4555` runs the exchange and write in an owned task; `phase1.rs:5879` covers a dropped caller. |
| models.dev rejects unrelated providers | **FIXED** | `llm.rs:3555` validates the top-level provider map and defers validation to the requested provider at `llm.rs:3603`. |
| Google missing generation methods | **FIXED** | `llm.rs:2006` skips entries without the field and rejects a list where all entries lack it at `llm.rs:2033`. |
| Custom endpoint key replacement | **FIXED** | `models.rs:3391` captures the prior vault version; `models.rs:3276` rejects stale discovery. |
| First-launch abandoned state file | **FIXED** | `launch.rs:1242` accepts only a regular file with a valid random UUID name. |
| Claude relay cleanup race | **FIXED in code** | `claude_relay.rs:1126` waits for child exit before removing the temporary directory. |
| Self-host guide omissions | **FIXED** | `docs/self-host.md:75` documents backup contents, stopped services, restore checkout requirements, and volume deletion. |
| Unreadable PostgreSQL metadata | **FIXED** | `launch.rs:1290` distinguishes `NotFound` from other metadata errors. |
| Duplicated Compose version defaults | **FIXED with a CI check** | `ci.yml:70` checks defaults and launcher resolution against `VERSION`. |
| Stale claims that the Docker job is build-only or fixes were tested | **FIXED** | `deployment/self-host/README.md:86` describes its smoke test; the README no longer says the findings were “resolved and verified.” |

### Defects

1. **BLOCKING — Incomplete Mistral entries can truncate the saved catalog.** At `llm.rs:2223`, an entry missing required capability fields is skipped. The parser errors only when there are no eligible models at `llm.rs:2249`. If an existing catalog contains models A and B, and a refresh returns one valid eligible model plus an incomplete entry, parsing succeeds with only the valid model. `models.rs:3462` replaces the saved definitions with that partial list. The new test at `llm.rs:3924` explicitly expects this incomplete mixed response to succeed. **Smallest fix:** reject any response with missing required capabilities, regardless of other entries, and change the mixed-entry test to expect a decode error.

2. **MINOR — README’s telemetry claim conflicts with the active OTLP setting.** If `OTEL_EXPORTER_OTLP_ENDPOINT` is set to a vendor collector, `main.rs:418` initializes the exporter and `otlp.rs:363` reads the endpoint. Usage records include provider, model, token counts, and cost (`otlp.rs:35`). That contradicts the README’s claim at `README.md:49` that trace sharing is off regardless of environment variables. **Smallest fix:** clarify that export is off by default and that setting the endpoint sends usage metadata to that collector, or disable the exporter if the intended guarantee is unconditional.

3. **INFO — The changelog round count is inconsistent.** `CHANGELOG.md:7` says fixes were done in two rounds, while `PROGRESS.md:7` says three. Update the changelog count so the release history agrees.

No other in-scope code regression found by static review.

### Files read

**Providers:** `crates/nod-providers/src/llm.rs`, `crates/nod-providers/src/claude_relay.rs`, `crates/nod-providers/src/otlp.rs`.

**Desktop:** `crates/nod-desktop/src/launch.rs`, `crates/nod-desktop/src/ui.rs`, `crates/nod-desktop/src/ui/presentation.rs`, `crates/nod-desktop/src/state.rs`, `crates/nod-desktop/src/client.rs`.

**Server and tests:** `crates/nod-server/src/account.rs`, `composition.rs`, `evals.rs`, `jobs.rs`, `lib.rs`, `local_files.rs`, `main.rs`, `models.rs`, `schedules.rs`, `thread.rs`, `tasks.rs`, `db.rs`; `crates/nod-server/tests/evals.rs`, `crates/nod-server/tests/phase1.rs`.

**CI, deployment, environment, and docs:** `.env.example`, `.github/workflows/ci.yml`, `.github/workflows/ci-docker.yml`, `docker-compose.yml`, `deployment/self-host/README.md`, `deployment/self-host/compose.sh`, `docs/self-host.md`, `ARCHITECTURE.md`, `BACKLOG.md`, `CHANGELOG.md`, `CONTRIBUTING.md`, `PLAN.md`, `PROGRESS.md`, `README.md`, `SECURITY.md`, `VERSION`, `docs/code-review-1.36.6.md`, `docs/reviews/2026-12-13-f1-f26-fixes-review.md`, `docs/reviews/2026-12-13-f1-f26-round-2-review.md`, `Cargo.toml`.

---

# Corrections — Opus 5.5

## Code review: nod-agents-rs, corrections after the third review round

**Verdict:** I found no blocking defect. All nine findings are fixed. The change adds four MINOR defects; fix M-A and M-B before this is used for real work.

**Range reviewed:** `c55b90c..9b6745d` (15 files, +1929/−384).
- The brief gives `9b6745dee73f98175d465ebd8ebfc985e012ee14` as both base and target, so the literal diff is empty.
- I took `c55b90c` as the base because every line number cited in the findings matches that commit.
- If you meant another base, tell me, because the range would change.

**Method:** I read the code only. Nothing was built, run or changed. All line numbers are at `9b6745d`.

### 1. Findings in scope

| Finding | Verdict | What decides it |
|---|---|---|
| **Blocking 1**: settlement drops the tool calls it holds | **FIXED** | `thread.rs:14195-14204` sends every non-empty exchange to `queue_session_append`. `preserve_failure` (`thread.rs:14926-14932`) stops the next load from dropping it. Partial results survive early exits (`executor.rs:961-967`, `1164-1176`). |
| **Blocking 2**: completed actions not reported after Stop, restart or sweep | **FIXED**, with a side effect (M-A) | `interrupted_tool_notice` (`thread.rs:4342-4376`) is used by `queue_interrupted_turn`. Stop reaches it at `thread.rs:15231`; startup recovery and the lease sweep reach it at `thread.rs:15360`. |
| **M1**: HTTP confirmation hides the body's end and the account | **FIXED**, with side effects (M-B, M-C) | The whole body is shown or the request is refused (`main.rs:2514-2561`). The account is named (`integrations.rs:4855-4859`). |
| **M2**: damaged log not rebuilt after a clear | **FIXED** | `thread.rs:3964-3995` rebuilds from chat rows no older than the clear. |
| **M3**: a timed-out subagent hides its action | **FIXED** | `executor.rs:2097-2111` returns `AfterWrite` with "A subagent action already ran." |
| **M4**: every local-file error says "did not run" | **FIXED**, but a few errors now err the other way (M-D) | `integrations.rs:4111-4119` passes the file service's own flag through. |
| **M5**: a held call never gets its "unknown" result | **FIXED** | Written at settlement (`thread.rs:4216-4251`). Older logs are handled at `session.rs:370-394`. |
| **Models 1**: undecidable list erases the saved catalog | **FIXED** | `llm.rs:2033` (Google) and `llm.rs:2247` (Mistral) now return an error. |
| **Models 2**: a blank key erases the saved key | **FIXED** | `models.rs:3408-3424`. |
| **Models 3**: relay prompt folder left behind | **FIXED** | `Drop` waits up to 2 seconds, then removes the folder (`claude_relay.rs:1116-1160`). The folder is created owner-only (`claude_relay.rs:1164`). |
| **Models 4**: effort `none` offered but refused | **FIXED** | Changed to `off` on discovery (`models.rs:3218`) and on reading saved catalogs (`models.rs:657`). |

### 2. New defects

#### M-A · MINOR · Stop tells the model that a paused payment or sign-in is "Already completed"

**Where:** `executor.rs:1147-1149`, `thread.rs:4347-4352`

A tool that only pauses for the owner is recorded as `tool_write_complete`. The notice leaves out only pauses whose reason is `approval`. These pauses use other reasons and are therefore listed as completed:
- `pay` (`thread.rs:13264`)
- `manage_apps` connect and propose (`thread.rs:10204`, `10336`)
- `sign_in` and browser handoff (`executor.rs:1652`, `1551`)

**Scenario:**
1. The model calls `pay`. This creates a payment request and waits for the owner's private form.
2. The owner presses Stop without filling it in.
3. The next turn reads "pay: … outcome is unknown", then "Already completed: pay."
4. The owner asks whether the payment went through, and the model can answer yes.

The base commit made no such claim. I rate it MINOR because no action is repeated and no money moves.

**Smallest fix:** remove `AND w.summary='approval'` at `thread.rs:4351`, so any call that paused is left out. Add a Stop test for a paused `pay`.

#### M-B · MINOR · Legitimate connected HTTP requests can no longer be approved

**Where:** `integrations.rs:5393-5443`, `main.rs:2514-2521`, `main.rs:2556-2561`

Refusing an incomplete preview is a deliberate and sound choice. The check also refuses requests that hide nothing:

1. **A text field that contains JSON.** For `{"payload": "{\"a\":1}"}`, the redactor returns the parsed object (`redaction.rs:525`). The comparison then sees text against an object and fails. Even `"metadata": "{}"` is refused.
2. **Ordinary brackets.** `[2026-12-13] Deploy finished`, `[10:30]`, `[[Page]]` and `[0-9]` become "[invalid structured data omitted]" (`redaction.rs:500`). The owner is told that the request cannot be shown "with secrets redacted".
3. **Long bodies on every channel.** The 3,500-unit Telegram limit also applies on the desktop. A desktop owner can never approve a body longer than about 3,400 characters.

At the base commit the owner could approve all three. Now there is no way to proceed. The request fails closed with an explanation, so I rate it contained. It is still the closest of the four to your "behaviour change nobody asked for" line, so promote it if such bodies are expected.

**Smallest fix:**
- Compare a text field with its parsed form when the redactor parsed it.
- Do not treat "invalid structured data" as hidden content. Redact that fragment as plain text instead.
- Pass the channel to the presenter and apply the limit only to Telegram. Today the channel is `None` for HTTP (`approvals.rs:2122-2126`).

#### M-C · MINOR · A preview marked complete can hide what the request does

**Where:** `integrations.rs:5429-5440`, with `redaction.rs:147-160`

Masked text passes the completeness check even when it is not a secret. Everything after `/approvals/`, `/vault/` or `/credentials/` in an address is masked. So are the values of `state=`, `code=` and `key=`.

**Scenario:** the model prepares `POST https://hr.example/v1/approvals/expense-9/approve`. The owner sees `…/approvals/[redacted]` and cannot tell which item it is, or whether it approves or rejects. `?state=closed` is hidden the same way.

The masking is older than this change and is visible to the owner. What is new is that the request is declared complete.

**Smallest fix:** for this preview, mask only known secret values and token shapes in the address. Otherwise, treat a masked path or query value as incomplete.

#### M-D · MINOR · Two file errors that changed nothing are now reported as uncertain

**Where:** `local_files.rs:2246-2251`, `local_files.rs:2156-2162`

- Editing a file that does not exist returns a 404 without the "did not run" mark.
- Creating a folder without permission has the same gap.

**Scenario:**
1. The owner approves an edit of `notes.txt`, but the file is called `Notes.txt`. The check before approval covers only the parent folder.
2. The approval is stored as `uncertain` (`approvals.rs:2793`), and the model is told the outcome is uncertain.
3. If the model then creates `notes.txt` and retries the same edit, it is refused with "already has a pending or uncertain outcome" (`approvals.rs:1808`).

At the base commit this said "did not run" and could be retried.

**Smallest fix:** wrap the 404 in `not_run(...)`, and mark every `create_dir` error the same way, since a failed `create_dir` creates nothing.

#### INFO

- **The notice names only the tool.** A turn with two connected actions can read "Already completed: apps. Outcome unknown: apps.", without saying which action is which (`thread.rs:4363-4374`).
- **A lost journal update hides a known result.** If `finish_write` fails or times out, the model gets "outcome unknown" instead of the result the tool returned (`executor.rs:1158-1176`). This is safe, but the base commit kept the content.
- **A saved endpoint key can no longer be cleared by resubmitting.** Blank now means "keep", so the owner must remove the connection instead.

### 3. Answers to the scope questions

1. **Turn endings:** apart from M-A, I found nothing lost, doubled or out of order.
   - The saved log reaches the model as text only, so unmatched calls or results there cannot break a provider request.
   - Removing the `text` argument or the `ask_user` call is safe for the same reason.
2. **Another action after Stop:** no. Cancellation and lease are checked before classification and again before dispatch (`executor.rs:1049-1059`, `1116-1139`).
3. **New journal types:** every query on the older types is still right.
   - The automatic-retry guard includes both new types (`thread.rs:15541`).
   - No action becomes retryable or loses its warning.
4. **HTTP confirmation:** the method, address, account and body shown come from the request that runs. The exceptions are M-B and M-C. I found no unmasked secret in the preview.
5. **`not_run` after a change:** I found no case where the owner's file had changed. If the disk fills while the temporary copy is written, a hidden `.nod-*.tmp` file can stay behind. That leftover is older than this change.
6. **Rebuilding a damaged log:** nothing from before `/clear` returns, and withdrawn messages are filtered out.
7. **Models:**
   - **Saved key:** it is reused only when the address matches exactly (`models.rs:1843-1846`), so it cannot go to another host.
   - **Effort:** normalisation is consistent on discovery and on load.
   - **Relay folder:** cleanup holds, except that the folder stays if the child process cannot be killed or does not exit in time. It is still readable only by its owner.

### 4. Tests

The new tests I read prove what their names say, and I found no weakened assertion. These cases have no test:
- Stop on a paused `pay`, `sign_in` or `manage_apps` (M-A).
- JSON text, brackets or a long desktop body in an HTTP request (M-B).
- Editing a missing file after approval (M-D).
- Adding an endpoint at a **different** address with a blank key. The code is right, but nothing guards it.

### 5. UNVERIFIED

- That the code compiles, and that any test passes. Many of the new tests need a PostgreSQL database and are ignored by default.
- The 2-second relay cleanup under a real shutdown.
- How a real model words its answer after the M-A notice. The notice text itself is confirmed from the code.

---

# Last corrections — Opus 5.5

## Code review: nod-agents-rs, last corrections (`9b6745d..7f54624`)

**Do not accept yet: one BLOCKING defect, with a one-query fix.** If Stop lands after the owner has submitted a payment, the model is told the turn was only "waiting for the owner". The old warning to check before paying again is gone.

M-B and M-D are fixed. M-A and M-C are partly fixed. There are also four MINOR items.

This was a read-only review. I built and ran nothing, so every test result is UNVERIFIED.

### 1. The four findings

| Finding | Verdict | Deciding lines | What is missing |
|---|---|---|---|
| **M-A** paused action listed as "Already completed" | **PARTIAL** | `executor.rs:1147-1150`, `thread.rs:13654`, `thread.rs:4352-4356` | The unfinished pause is fixed, including for old journal rows. The new Stop text is false once the owner has finished the step (N1). |
| **M-B** approvals wrongly refused | **FIXED** | `redaction.rs:504-531`, `redaction.rs:667-763`, `main.rs:2559-2582`, `approvals.rs:2121` | Nothing. The length limit now applies only to Telegram and WhatsApp. |
| **M-C** "complete" preview hides part of the request | **PARTIAL** | `redaction.rs:605`, `integrations.rs:4868` | Routes, `state=` and `code=` are shown. `key=` is still hidden (N2). |
| **M-D** edit 404 and `create_dir` not marked `not_run` | **FIXED** | `local_files.rs:2156`, `local_files.rs:2241-2245` | Nothing. `place_fail` (`local_files.rs:1371`) keeps the "already exists" message. |

### 2. Defects

#### N1 (BLOCKING): Stop after a submitted payment removes the warning against paying twice
`thread.rs:4441-4463`

**Scenario**
1. `pay` pauses. The turn becomes `waiting`, and its stored result says the outcome is unknown and to check before doing it again (`thread.rs:4216-4237`).
2. The owner submits the private card form. The payment row becomes `consumed`, the checkout is submitted, and a resume turn is queued (`payments.rs`, `prepare` / `perform` / `complete`).
3. That resume turn runs in the observer session (`thread.rs:1328-1337`). Nothing closes the paused turn, so it stays `waiting`.
4. Stop cancels every `waiting` turn (`thread.rs:15192`) and replaces the stored result with "This turn was stopped while waiting for the owner."
5. The history still contains "Nod has not submitted the payment." If Stop also cancels the resume turn, nothing in this session says that it was submitted.

**Result:** the model can tell the owner that nothing was paid, or open `pay` again. The same happens if Stop lands while the card is being entered, or after "Done" on a browser sign-in (`browser_handoff.rs:637`).

**Why it is a regression:** at base the unknown-outcome warning stayed in place. The approval branch of the same query already has a guard for actions that started. The new branch has none.

**What limits it**
- A second payment still needs the owner to fill in the private form again.
- The desktop shows its Stop button only while a sent message is unconfirmed (`ui.rs:2804`), so that route is narrow.
- The other routes are `POST /api/thread/stop`, `POST /api/tasks/{id}/stop` and the agent's own task stop (`tasks.rs:2857`).

I still rate it BLOCKING because it removes a safeguard on a payment.

**Smallest fix:** for reasons other than `approval`, replace the result only when both of these are true. Otherwise keep the unknown-outcome text.
- No `source='resume'` child of the turn exists.
- No `vault_payments` row for the turn is `consumed`.

**Test gap:** `check_stopped_payment` covers only a payment that was never submitted; its `fill` panics if called. Add a case for Stop after submit.

#### N2 (MINOR): `key=` is still hidden in a preview marked complete
`redaction.rs:605`, `integrations.rs:4868`

- **Scenario:** `DELETE …/issues?key=PROJ-12` is shown as `?key=[redacted]`, so the owner approves a deletion without seeing its target.
- **Why MINOR:** the gap is visible, so the owner can decline. This is unchanged from base, and no test covers a plain `key=`.
- **Fix:** remove `"key"` from the list. Google keys are already caught by their token shape.

#### N3 (MINOR): secrets inside a nested URL are now shown
`redaction.rs:546-559`, `redaction.rs:566-585`, `redaction.rs:801-806`

- **Scenario:** these were masked at base and are now shown in full:
  - `?callback=https://hooks.test/in?token=<secret>`
  - `?target=https://user:<password>@host`
- **Exposure:** the text is saved in `messages` and `approvals.details`, and sent through Telegram or WhatsApp. Anyone who can read that chat or the database gets the secret.
- **Not affected:** known token shapes and configured secrets are still caught.
- **Fix:** apply the userinfo and query checks inside query values too.

#### N4 (MINOR): very short configured secrets damage the preview
`redaction.rs:450`, `redaction.rs:1156-1162`, `redaction.rs:1190-1203`

- **Cause:** the minimum secret length dropped from 8 to 1. The list includes the `DATABASE_URL` password and any environment variable matching the name pattern, which includes `PWD`.
- **Scenario:** with the database password `nod`, `/v1/nodes/5` is shown as `/v1/[redacted]es/5`. With `PWD=/`, every slash is masked.
- **Fix:** restore a minimum length and exclude `PWD`.

#### N5 (MINOR): the preview has no work limit on model-written text
`redaction.rs:515-530`, `redaction.rs:1025-1066`

- **Scenario:** a body made of many `[`, then `x`, then as many `]` is re-scanned from every opening bracket, so the cost grows with the square of the length. The body has no size limit.
- **Effect:** this runs directly on a server worker thread, and Stop cannot interrupt it. I estimate about 5·10⁹ steps for 200 KB; the real time is UNVERIFIED.
- **Base:** limited to 64,000 bytes, 32 fragments and 512,000 bytes scanned in total.
- **Fix:** add a total work limit that refuses with the existing "cannot be shown" error.

#### INFO
- A text field holding JSON with a broken surrogate escape is still refused (`redaction.rs:693`).
- Malformed embedded JSON, such as one with a trailing comma, can now show a secret that base left out entirely.
- On Telegram and WhatsApp, a request containing `/payments`, `/approvals`, `/vault`, `/credentials`, `/browser` or `localhost` is refused outright (`main.rs:2576`). At base the question stayed approvable from the desktop. The message does not suggest using the desktop.

### 3. The four scope questions

1. **Redaction preview**
   - **Can a secret appear?** Yes, in nested URLs (N3).
   - **Can something harmless be hidden silently?** No; every hidden part shows `[redacted]`.
   - **Can it panic?** I found no way: offsets stay on character boundaries, and escapes and surrogate pairs map correctly.
   - **Can it take very long?** Yes (N5).
   - **General redactor:** it behaves as before.
2. **Is the approved request the one that runs?** Yes.
   - The method, URL builder, body rule and pinned connection are the same on both sides.
   - The desktop shows the whole question, and chat questions fit in one message.
   - `ApprovalDescription.channel` is read only by the connected-HTTP presenter, so nothing else changes.
3. **`tool_waiting_for_owner`**
   - **After Stop:** true if the owner had not acted, false if they had (N1).
   - **After recovery or the lease sweep:** turns that ended before they settled as waiting correctly say "Was waiting for the owner".
   - **Automatic repetition:** not possible. The retry check covers the new event across the whole parent chain (`thread.rs:15563-15564`), and `ran_non_read_tool` includes it (`executor.rs:1221-1226`).
4. **`not_run` marks:** none is set after a change. The presenter refusal, preview failure, missing file and failed `create_dir` all happen before anything is written.

### 4. Not verified
- Whether the changed tests pass. The new payment tests are `#[ignore]` and need `TEST_DATABASE_URL`, so check that they were actually run.
- The real duration of N5.
- N1 end to end. I traced it through the code and did not run it.
