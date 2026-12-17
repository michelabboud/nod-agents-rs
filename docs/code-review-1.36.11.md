<!--
Provenance: Opus 5.5 fallback review, Astra unavailable, by Michel's word
2026-10-09 (Ari's Codex allowance has run out until 2026-12-19 06:02, so no hexe
profile could run). Six parallel read-only Opus 5.5 review lanes (Claude Code
subagents, general-purpose) plus an Opus 5.5 coordinator synthesis. The
coordinator re-read the decisive lines of each blocker and of the top
verification findings. Commit 29d91db (checkpoint/1.36.11, VERSION 1.36.11),
2026-12-17. Receipt: hexe lane 6d9269d0-95cc-4e1f-8aba-59fb4ff9badf
(coordinator). No builds, no tests and no containers were run, as the brief
instructed. Every runtime result is UNVERIFIED.
-->

# Full code review — nod-agents-rs 1.36.11

**Recommendation: do not ship this revision.** Two blockers stand.

- **Card security codes sent through Telegram or WhatsApp skip every verification-code safeguard.** They are stored verbatim and passed to the model. The web route itself tells users to send the code there.
- **A follow-up message sent while the assistant writes its final answer is never answered.** Later history then records it as answered.

Thirteen major findings follow. Most sit in the verification-code gate added in 1.36.11, in Stop and cancellation, and in usage accounting.

| Review scope | Result |
|---|---|
| Commit | `29d91db` (`checkpoint/1.36.11`) |
| Version | `1.36.11` |
| Upstream compared | n8n-io/nod `6cd4e579` (Plan 06 catch-up target), `23b3df84` (parity-audit baseline) |
| Method | Static source, documentation, test and deployment review in six lanes |
| Findings | **2 blockers, 18 major, 18 minor, 9 nits, 2 notes** (code: 2 / 13 / 14 / 8; tests §7: 0 / 5 / 4 / 1) |
| Repository changes | This report only |
| Builds, tests, containers | None, as instructed |
| Runtime results | **UNVERIFIED** |

Confidence labels:
- **CONFIRMED** means a lane read the code path end to end.
- **PLAUSIBLE** means the code gap is real but the runtime consequence depends on conditions not verified.

Paths are relative to `crates/nod-server/src/` unless stated otherwise.

---

## 1. Blockers

### B1. Telegram and WhatsApp messages bypass verification-code screening; the code is stored and shown to the model
*Lane: security. CONFIRMED (the coordinator re-checked that `channels.rs` contains no verification screening).*

- **Evidence:**
  - `channels.rs:205-335` (`ChannelDrain::accept_message`) has no code screening.
  - Line 289 stores the raw `msg.text` in `channel_inbox`.
  - Line 313 calls `thread::submit_user_message_on_conn(..., &msg.text, ...)`, which writes `messages.text` and starts a turn with that text.
  - Line 268 first sends the raw text to the approval classifier (`try_accept_answer`).
  - `grep -i verif channels.rs` finds only the WhatsApp webhook handshake.
- **Upstream:**
  - `src/server/channels.ts:988-1113` screens with `classifyVerificationReply || securityCodeIn` and runs `acceptVerification`.
  - It stores only the masked text (`:1031`).
  - A refused code is answered with a `verification_refused` reply that carries no text.
- **Our own route sends users there:**
  - A payment's channel comes from `turns.channel` (`db.rs:855-861`).
  - The web route then answers `WRONG_CHANNEL`: "Send the code in the app where the payment started." (`chat_verification.rs:459-460`).
- **Failure:**
  1. The owner starts a payment from Telegram and replies "739" there.
  2. The CVV lands in `channel_inbox` and `messages`, in plain text.
  3. It also enters the model's context, and from there memory learning, traces and later prompts.
- **Recorded?** No. BACKLOG records only the audio route, and the security test design does not mention channels.

### B2. A follow-up message sent during a running turn's last step is never answered
*Lane: server core. CONFIRMED (the coordinator re-read `executor.rs:12-18` and `thread.rs:1349-1360`).*

- **Evidence:**
  - `thread.rs:1349-1372`: a plain main-session message sent while a same-channel turn is running becomes a *steer*. It inserts no turn row and binds the message to the running turn.
  - `thread.rs:1018-1022` pushes the text onto the turn's in-memory steer queue.
  - The executor drains the queue only between tool rounds (`crates/nod-runtime/src/executor.rs:1426`). Its module doc says: "after a terminal text step, the queue is not drained — steered messages arriving that late are dropped for this turn" (`executor.rs:14-17`).
  - At settle, `queue_session_append` (`thread.rs:4714-4777`) writes every user row bound to the turn *before* the assistant answer.
  - The single-shot path used when the tool registry fails to build (`thread.rs:16785-16792`) never drains at all.
- **Failure:**
  1. A text-only reply is one model step.
  2. "Also check X", sent while the reply is generating, gets no answer and no queued turn.
  3. Session history shows it as already answered, so the model later behaves as if it had replied.
  4. The same happens when the turn ends waiting, failed or stopped.
- **Upstream:** these messages are queued turns. The running turn pulls them under a lock (`takeQueuedMessages`, `thread.ts:2055-2090`), and anything it does not pull still runs as its own turn.
- **Recorded?** No.
- **Fix direction:** port the queued-turn pull. It also fixes M1.

---

## 2. Major

### Server core

**M1. Burst coalescing delays quick messages but never merges them.** CONFIRMED.
- **Evidence:**
  - `thread.rs:1373-1384` sets `start_after = now + burst_coalesce_ms`.
  - Neither `claim_turns` (`thread.rs:3497-3558`) nor `load_turn_context_detailed` (`thread.rs:5339-5451`) absorbs the other queued same-session user turns.
  - Upstream absorbs them at claim time (`thread.ts:2759-2775`).
- **Failure:**
  - Three quick messages become three sequential turns, each delayed 900 ms.
  - The first reply answers only the first message.

**M2. Stop skips the shared cancel path.** CONFIRMED for the missing calls.
- **Evidence:**
  - `stop_chat` (`lib.rs:2157-2215`) and `stop_thread_scoped` (`thread.rs:17153-17187`) run their own `UPDATE turns SET status='cancelled'` plus `record_cancelled_turns`.
  - Neither calls `cancel_turns_core` (`thread.rs:2651-2774`).
  - Upstream stops through `cancelTurns(actor='owner')` and then clears browsers (`thread.ts:1261-1269`, `app.ts:1022-1027`).
- **What the Rust Stop skips:**
  - The owner's words are not withdrawn (`withdraw_on_conn`), so the stopped request stays in session context and the next turn can pick it back up.
  - Linked open tasks are not closed. PLAUSIBLE: the heartbeat's `wake_due` may resume them.
  - Task browser sessions are not cleared.

**M3. A confirmed approval can still execute after the owner presses Stop.** CONFIRMED (narrow window).
- **Evidence:**
  - `Approvals::execute_confirmed` (`approvals.rs:2717-2797`) locks only the approval row (`FOR UPDATE OF a`).
  - It never checks that the execution turn is still `running`, nor its fence or lease.
  - `executor.execute` (`approvals.rs:2858`) runs with no cancellation token.
  - The existing `turn_lock` (`approvals.rs:1152-1171`) would check this, but this path does not use it.
  - Upstream claims under `withTurnLock` and checks the abort signal before and after (`approvals.ts:1021-1050`, `thread.ts:438-470`).
- **Failure:** the owner presses Stop between the resume turn's claim and `execute_confirmed` (`thread.rs:16464-16553`). The turn is cancelled, but the email, HTTP call or payment step still runs.

**M4. A database error after the model finishes discards the answer and blames a restart.** CONFIRMED for the code path. Timing is UNVERIFIED.
- **Evidence:**
  - Every step after the model call propagates errors with `?` (`thread.rs:16822-16824`, and `thread.rs:15971` inside settle).
  - The worker only logs the error (`thread.rs:17867-17889`).
  - The turn stays `running` until the 300 s lease sweep (`thread.rs:17691`).
  - The sweep then fails it with "It stopped partway because Nod was closed or restarted" (`thread.rs:17435-17442`).
- **Failure:**
  - One transient database error loses a completed answer and its session append.
  - The session is blocked for up to about 6 minutes.
  - The owner is shown a false cause, and `release_staged` is skipped (`thread.rs:17077-17081`).

**M5. Photos, files and voice notes from chat channels are silently dropped.** CONFIRMED.
- **Evidence:**
  - `channels.rs:221-235` discards caption-less media with only a `tracing::warn`, and the owner gets no notice.
  - Captioned media is submitted as text only.
  - `attachments_json` (`channels.rs:766-780`) stores metadata, and the attachments are never passed into the message.
  - Upstream downloads and transcribes the media and posts a failure notice when it cannot (`channels.ts:878-1021`).
- **Recorded?** A code comment calls this intentional, but it is not in BACKLOG.

### Verification-code gate (1.36.11)

**M6. Text that mentions "code" and a 3–4 digit number, or any bare 5–8 digit number, gets a 409 even with no payment waiting.** CONFIRMED (the coordinator re-read `chat_verification.rs:268-273`).
- **Evidence:**
  - `chat_verification.rs:261-273` screens code-like text with `code_bearing_payment_reply`.
  - When `security_code_in` extracts nothing, it returns `Err(conflict(SECURITY_CODE_ONLY))` before any pending-payment lookup.
  - A code sent with attachments is refused unconditionally (`:268`).
- **Upstream** (`chat-verification.ts:128-262`) falls through to `persistOrdinary` when nothing is waiting.
- **The repo's own design document says the same:** `docs/plans/2026-12-15-verification-accept-security-test-design.md` §2.6 ("nothing waiting falls through to ordinary submit"), row T12.
- **Failure:** "what does HTTP code 404 mean" or a pasted order number is refused with "Send just the card's security code."

**M7. The "recent payment" window is keyed on payment creation, so a code sent to the wrong chat after 10 minutes is stored verbatim.** CONFIRMED (the coordinator re-read `db.rs:850-861`).
- **Evidence:**
  - `db.rs:850-861` filters on `p.created_at >= now() - interval '10 minutes'`.
  - Upstream (`chat-verification.ts:228-245`) keys on the turn: `u.status IN ('queued','running','waiting') OR COALESCE(u.finished_at,u.created_at) > now()-interval '10 minutes'`.
  - Rust is also owner-wide where upstream is thread-scoped, and it lacks upstream's `($4::boolean OR u.channel=$2)` term.
- **Failure:**
  1. A payment waits more than 10 minutes.
  2. The owner sends the code in a bot chat instead of the main chat.
  3. Rust finds nothing recent (`chat_verification.rs:456-457`), so the code goes through ordinary intake: stored and shown to the model.
  4. Upstream would have answered 409.

**M8. The audio route screens differently from text in both directions.** CONFIRMED.
- **Too weak:**
  - `speech.rs:1317-1324` diverts a transcript only for `Code`, `Wrapped` or `security_code_in`.
  - It has no `code_bearing_payment_reply` equivalent.
  - `classify_verification_reply` (`payments.rs:409-411`) marks "my code is 739" or "pin 1234 thanks" as `Invalid`.
  - Such voice notes are stored verbatim and reach the model. The same words typed would get a 409.
- **Too strong:**
  - `speech.rs:1312-1334, 1928-2006` masks every `Wrapped` or code-like transcript as "Security code sent securely." and drops it, even when no payment is pending.
  - Upstream `audio-messages.ts:221-255` uses `receiptOnly` and submits such a voice note as an ordinary message when no request matches.
  - So "meet me at gate 1204" loses its content.
- **BACKLOG:** its audio line ("masked, never entered", a fail-closed divergence) understates both effects.
- **Stale comment:** `speech.rs:1294-1304` says the shared accept service "does not exist on this base". It does now (`chat_verification.rs`).

### Sandbox and deployment

**M9. `share_file` checks a path, then reopens it by name, so a symlink swap on a middle path component can publish another bot's private `.home` file.** PLAUSIBLE: the gap is confirmed, but whether the race can be won is unverified.
- **Evidence:**
  - `thread.rs:13883-13910` canonicalizes the path and re-checks `bot_home_share_denied`.
  - It then calls `read_share_file(&canonical_path)` (`thread.rs:14982-14993`), a plain `metadata` plus `File::open` that follows symlinks at every component.
  - The comment at `13865-13866` ("a late symlink swap does not redirect the bytes") holds only for the final component.
- **Attack:**
  1. Bot A creates `bots/A/d/.gitconfig` and calls `share_file` on it.
  2. In a loop, bot A replaces `bots/A/d` with a symlink to `../B/.home`.
- **Condition:** the server uid can traverse B's 700 home. That is the case the denial exists for (`thread.rs:9744-9746`).
- **Fix direction:** open with `openat2(RESOLVE_NO_SYMLINKS|RESOLVE_BENEATH)`, or open first and check where the open file descriptor points.

**M10. Compose builds a trimmed workspace image that lacks tools the model is told exist.** CONFIRMED.
- **Evidence:**
  - `docker-compose.yml:119` and `:142` build `deployment/self-host/Dockerfile.workspace`. That image is apt-only: no `/opt/nod-artifacts` virtualenv, no yt-dlp, no `rtk`, no `save-video`.
  - `crates/nod-providers/src/workspace/client.rs:60` (`DEFAULT_INSTRUCTIONS`) tells the model pypdf, pdfplumber, openpyxl, python-docx, python-pptx and yt-dlp are installed.
  - `protocol.rs:102` and `docker-proxy.mjs:226` put `/opt/nod-artifacts/bin` on every bot's PATH.
  - The complete, hash-pinned port `docker/Dockerfile.workspace:7-19` is unused.
  - The self-host README (lines 50-54) says the tools wait for an extraction that already exists.
- **Failure:** on self-host, PDF, Office and video tasks fail with module-not-found or command-not-found.

**M11. The browser sidecar has unfiltered egress to private ranges and cloud metadata.** PLAUSIBLE.
- **Evidence:**
  - `docker-compose.yml:100` puts `browser` on the non-internal `browser` network (`:278`).
  - Only the workspace gets the iptables guard for RFC 1918 and 169.254/16 (`workspace-network.sh:15-16`).
- **Attack:** a prompt-injected page drives Chromium to `169.254.169.254` or to a LAN admin panel and reads the result back through page text or screenshots.
- **Caveats:**
  - Upstream `compose.yaml` has the same shape.
  - The external browser-worker bundle's own URL filtering is unverified.

### Usage accounting

**M12. Cached prompt tokens are charged twice on OpenAI Chat, OpenAI Responses and Google.** CONFIRMED against upstream.
- **Evidence:**
  - `crates/nod-providers/src/llm.rs:1665-1667`, `:1799-1801`, `:1938-1940` and the duplicate parsers at `:2183`, `:2897`, `:2967`, `:3007` set `input_tokens: prompt_tokens` and `cache_read_tokens: cached_tokens`.
  - The cost formula (`llm.rs:428-431`) then adds both terms.
  - These providers include cached tokens in the prompt count. pi-ai subtracts them (`openai-completions.js:1140`, `openai-responses-shared.js:525`, `google-generative-ai.js:174`).
  - The Rust decisions path already subtracts them (`decisions.rs:858-860`).
- **Effect:**
  - The automatic preparation allowance runs out several times too early on cache-heavy turns.
  - The owner's Usage figures are inflated (`thread.rs:136-146`).
  - The error is in the safe direction, but the accounting is materially wrong.

**M13. Gemini thinking tokens are never counted, so settlement understates real spend.** CONFIRMED against upstream.
- **Evidence:**
  - `llm.rs:1939` and `:3008` read only `candidatesTokenCount`.
  - Upstream `google-generative-ai.js:175` adds `thoughtsTokenCount`.
- **Effect:**
  - This is the unsafe direction. At high effort, a Gemini 2.5 observer turn releases most of its hold, so repeated turns let real spend pass the monthly allowance.
  - The per-request reserve still bounds each single call.
- **Priority:** fix this first among the accounting items.

---

## 3. Minor

| # | Finding | Evidence | Confidence |
|---|---|---|---|
| m1 | A steer is pushed into the running turn before its transaction commits. A rollback in the channel path leaves the model having seen text that is then redelivered. | `thread.rs:1018-1022`, `channels.rs:310-331` | PLAUSIBLE |
| m2 | The pinned public-web client does not call `.no_proxy()`. If `HTTP(S)_PROXY` is set, the proxy resolves the hostname and the SSRF pin is bypassed. The `pinned_client` in `discovered/fetch.rs:334-336` does call it. No deployment sets a proxy today. | `public_web.rs:223-231` | PLAUSIBLE |
| m3 | Without payments or vault keys wired, code-like text is stored as an ordinary message. This fails open on a configuration gap; the risk is low because no payments exist without keys. | `lib.rs:1744-1754` | CONFIRMED |
| m4 | Unbound pending-payment matching ignores the channel. A web-typed code is entered for a payment waiting on a Telegram turn; upstream requires `u.channel='web'`. | `db.rs:821-828` vs `chat-verification.ts:213-218` | CONFIRMED (predicate) |
| m5 | The CHANGELOG says the three-attempt cap is "recorded in BACKLOG.md notes", but no such line exists. The design's open question 4 has no recorded ruling. | `CHANGELOG.md` 1.36.11; `chat_verification.rs:10-15` | CONFIRMED |
| m6 | No "model has no price" preparation pause. The mail-check pause (`main.rs:289`) does not pause for an unpriced model, unlike upstream `composition.ts:1643-1649`. Per-request reserve still fails closed. | `main.rs:2085-2120` | PLAUSIBLE |
| m7 | When audio is downgraded, `max_tokens` is reset to `None`. The estimate then falls back to `max_output_tokens.unwrap_or(0)` and admits an input-only reservation with no output cap; upstream yields NaN and refuses. | `llm.rs:2508`, `:1609`, `:408` | PLAUSIBLE |
| m8 | Chat preparation reservation rows are never released. Release runs inside `run_turn`, before the tagged row is written, and nothing releases at scope end. Totals stay correct (`GREATEST`), but the rows accumulate per month and slow every reserve's correlated sum. | `agent.rs:85-94`, `thread.rs:254-273`, `ledger.rs:441-444, 535-537` | CONFIRMED |
| m9 | The "settle/release exactly once" port contract is false when the executor's biased `select!` drops `run_turn`; the handles have no `Drop`. The database effect today is the safe direction. | `executor.rs:846-851`, `nod-ports/src/agent.rs:1056-1064` | CONFIRMED |
| m10 | The Claude CLI relay estimate omits the CLI's own system prompt and tool schemas, so short prompts are under-reserved at admission. Settlement corrects it afterwards. | `agent.rs:666-686`, `claude_relay.rs:804` | PLAUSIBLE |
| m11 | The self-host `.env` (auth token, vault key, Postgres password) enters the build context and the `build` stage layer. `.dockerignore` only matches `/.env` at the root. It leaks through `--target build` or a cache export. Fix: `**/.env`, `**/.env.*`. | `.dockerignore`, `Dockerfile:69` | CONFIRMED |
| m12 | Desktop "Turn off" and second-instance `--quit` stop the local processes but leave the app running, with no confirmation of in-flight work. Upstream confirms via `/api/desktop/status`, then quits. | `crates/nod-desktop` `ui.rs:1633-1652`; upstream `main.mjs:2414-2429, 3804` | CONFIRMED |
| m13 | The desktop settings file holding the remote token: `.mode(0o600)` applies only on create, so a pre-existing 0644 file stays world-readable. The write is truncate-then-write, so a crash mid-write corrupts the file. | `ui.rs:3570-3579` | CONFIRMED |
| m14 | The desktop HTTP client has no timeouts. Artifact downloads are fully buffered before the 90 MB check. | `client.rs:351`, `:535-543`; `ui.rs:1759, 1801` | CONFIRMED |

## 4. Nits

| # | Finding | Evidence |
|---|---|---|
| n1 | `CardFill` and `CardSecret` derive `Debug`, so the card number and CVV would print if ever logged with `{:?}`. No such use was found. | `payments.rs:600-601`, `vault.rs:939-940` |
| n2 | The Docker proxy does not bind a bot uid to that bot's home, which matters only as defence in depth behind the server. | `deployment/.../docker-proxy.mjs:95, 208-229` |
| n3 | Several 409 messages are worded differently from upstream. `security_code_in` accepts only one or two spaces, where upstream accepts `security\s+code`. | `chat_verification.rs:39-55` vs `chat-verification.ts:25-31` |
| n4 | The tagged usage row prices input and output only, while settlement adds cache terms. The owner-facing "spent" omits cache cost, which is a second reason the rows in m8 persist. | `thread.rs:136-146` vs `llm.rs:417-434` |
| n5 | The `docker-proxy.mjs` header and the README claim "unmodified" upstream behaviour, but the bot-user branch was added. | `docker-proxy.mjs:1-5, 93-96, 201-228` |
| n6 | The README lists `read_only` for the workspace container, but compose does not set it (same as upstream). | README P7 line 72, `docker-compose.yml:116-137` |
| n7 | The macOS login-item plist interpolates the executable path without XML escaping. | `platform.rs:141-150` |
| n8 | `nod-evals` silently ignores extra arguments and misparses `--out` ordering. | `nod-evals.rs:55, 95-101` |

## 5. Notes (match upstream, recorded for awareness)

- **Desktop database wipe.** Embedded PostgreSQL wipes its data directory when `PG_VERSION` is missing (`launch.rs:1384-1392`, as upstream `database.mjs:213,246`). Moving it aside would be safer.
- **Runtime proxy runs as root.** It runs as root with the Docker socket mounted read-write (`docker-compose.yml:57-73`, as upstream), mitigated by `cap_drop` and `no-new-privileges`.

## 6. BACKLOG accuracy

| BACKLOG line | Verdict |
|---|---|
| Refresh-commit crash window | Accurate (`models.rs:5034-5047`) |
| Timestamp-only history requests | Accurate (`bots.rs:1003`) |
| No built-in `thinkingLevelMap` source | Accurate (`thread.rs:3798`, `models.rs:2527`) |
| Audio-route verification codes masked | **Understated.** See M8: ordinary voice notes lose content, and some spoken codes are stored verbatim. The sub-items (no `verification_failure` hook, shutdown token as cancel) are accurate. |
| Bot shared reads by design | Accurate (`7760194`, `acb9439`, `workspace/client.rs:1147`). The TOCTOU in M9 is not covered by the line. |
| Operator-built web bundle; owner-only manual checks; high deep review before `v*`; themes picker; private vulnerability reporting | Accurate |
| *(missing)* | B1, M6, M7, and the attempt-cap ruling (m5) |

## 7. Tests and robustness

Every test outcome here is a static reading.

**Major**

- **T1. CI runs the database tests in parallel, against the QA plan.** CONFIRMED (mismatch); PLAUSIBLE (flake).
  - `.github/workflows/ci.yml` Tier 2 runs `cargo test -p nod-server --locked -- --ignored`. `docs/qa-plan.md:180-197` requires `--test-threads=1` and a gate that fails on zero selected tests; CI has neither.
  - About 258 database tests share one Postgres.
  - The job-lease tests use a 3 s lease renewed every second (`phase1.rs:5669`, `jobs.rs:680`), so database load can cause a reclaim. This is the 1.36.9 flake family; the earlier fix (`phase1.rs:5803-5810`) addressed only the test's own clock check.
- **T2. Job leases mix two clocks.** CONFIRMED in code; production impact PLAUSIBLE, since it needs skew between the app and database hosts.
  - `started_at`/`heartbeat_at` are first stamped from the app clock (`jobs.rs:520`).
  - Renewal stamps the database `now()` (`jobs.rs:617`).
  - Expiry compares against the app clock (`jobs.rs:469`, `:656`).
  - If the database clock runs behind, live jobs are reclaimed mid-run. If it runs ahead, dead jobs stay stuck.
- **T3. The verification-code test design is partly implemented.** CONFIRMED.
  - Only the HTTP tier exists (`tests/verification_accept.rs`); `src/chat_verification.rs` has no tests.
  - T13 (question-answer screen) is missing, and so are the cancellation case and the service-level tier.
  - T7 lacks the in-memory tracing writer, and its database scan covers only the T1 owner.
- **T4. The "wrong code entered" path is untested.** CONFIRMED.
  - T2 and T3 (`verification_accept.rs:542-596`) seed a payment with no card, so the browser never receives a code.
  - Attempt counting after a real failed entry, the realistic guessing path, is unproven.
- **T5. Preparation-reserve tests are missing on the money and failure paths.** CONFIRMED.
  - Missing: T4a, T5b, T5d (database failure fails closed), T6a, T6b (spent and reserved making the allowance exhausted), T6e (month rollover), T7c (`set_on_choice_changed`, `models.rs:622`, has no test caller) and T8d.
  - T3a–c are pinned only at predicate level (`thread.rs:20469-20488`).

**Minor**

- **t1.** `models.rs:7728` calls `std::env::set_var("NOD_CLAUDE_PATH")` in a parallel unit test.
  - It is restored only on success (`:7752`), and it races `resolve_claude_cli()` elsewhere.
  - Fix: pass an `env_get` closure, as in `model_oauth.rs:1483`.
- **t2.** `main.rs:4229-4249` relies on a 50 ms real-time margin with an unbiased `select!` (`main.rs:1876/1894`). This is a PLAUSIBLE flake under load; `start_paused` would make it deterministic.
- **t3.** The fingerprint claims to be "byte-identical to upstream" (`chat_verification.rs:180-184`), but no known-answer test vector pins it. `fingerprints_equal`, `hex_32` and `code_bearing_payment_reply` have no unit tests.
- **t4.** Stale numbers:
  - `docs/qa-plan.md:60-71` lists 108 ignored tests; the tree has about 258.
  - The design's command `--test chat_verification` names a file that does not exist.

**Nit**

- **t5.** 18 "database down" tests use `connect_lazy` against port 1 with no explicit `acquire_timeout`. They may each wait about 30 s (PLAUSIBLE).

**Ignored-test inventory**
- About 249 `#[ignore]` tests, all in `nod-server`, all needing a disposable Postgres (6 also need `CREATE DATABASE`, 1 needs event triggers).
- CI's Tier 2 runs all of them.
- No ignored tests sit outside `nod-server`, and none are gated on a feature CI does not enable.

**Designed cases mapped to real tests**

| Design | Implemented | Partial | Missing |
|---|---|---|---|
| Verification codes (13 cases) | 9 (T1, T3, T5, T6, T8–T12) | 3: T2 (no entry path), T4 (sub-case (b) checks missing), T7 (no tracing check) | 1: T13, plus the service tier |
| Preparation reserve (25 cases) | 13 | 4 | 8 (T4a, T5b, T5d, T6a, T6b, T6e, T7c, T8d) |

**Checked and clean**
- `fresh_boot` uses its own databases.
- `initialize_database` serializes callers through an advisory lock.
- The 1.36.9 follow-up I6 is tested (`phase1.rs:6491-6513`).

## 8. Checked and found sound

- **Settle fencing:** both settle paths lock the thread and check status and fence before writing. Assistant rows are deduplicated by `stream_id`, and attachments are locked in the same transaction.
- **Claiming turns:** claims allow one running turn per session and bump the fence.
- **Leases:** heartbeat fence-loss cancels the turn, `fail_turn` and the stranded-turn sweep cannot settle twice, and a read-only retry requeue checks the whole chain.
- **Startup wiring (`main.rs`):** approvals sweep before publishing, late executor slots are filled before the worker starts, the burst setting is applied before the channel drain copies it, and a failed tool-registry build fails closed.
- **Verification on the text route:**
  - Only an HMAC fingerprint is stored (domain subkey, JSON `[owner, channel, clientMessageId, code]`), compared in constant time.
  - A key failure returns a fixed 503 before any insert.
  - The pending message and fingerprint are reserved and committed under the thread lock, and payment entry is claimed once (`UPDATE ... status='pending'`).
  - Error bodies are fixed text, and the browser-failure prompt is scrubbed of the code.
  - Screening runs before the approvals fast path.
- **SSRF guard:**
  - It blocks private, reserved, IPv4-mapped and IPv4-compatible IPv6, NAT64 (by embedded IPv4), 6to4, Teredo and documentation addresses.
  - Every DNS answer must be public, only ports 80 and 443 are allowed, and URLs with credentials are rejected.
  - Each redirect hop re-runs the guard.
- **Preparation gate fails closed:**
  - These all map to `preparation_limit` before dispatch: a missing prepared body, an unpriced model, a non-finite estimate, and an unavailable or declined reserve.
  - Fallback to another model does not move past `preparation_limit`.
  - The ledger reserves under a per-owner advisory lock.
  - Pauses fail closed on a read error.
- **Effort clamping and the Claude relay:**
  - Clamping uses saturating budget arithmetic and matches pi-ai.
  - Streaming reassembly handles split tool-call arguments and usage that arrives only at the end.
  - Cancel-while-queued, child process reaping, and the single-admission rule with one retry on 401 are correct.
- **Tool executor:** cancel, lease loss and the deadline are checked before and after `begin_write`, and an interrupted write is marked outcome-unknown.
- **Docker proxy:**
  - Exec is allowed only on named containers.
  - It refuses privileged mode, `Tty`, `Detach` and unknown body keys, and refuses root or empty users.
  - Bot users need the exact five-entry environment and a pinned working directory.
  - Container create, run and mount endpoints are unreachable, and bodies are capped at 64 KB.
- **Compose:**
  - The app is published on loopback by default, and the backend and control networks are internal.
  - Capabilities are dropped, with pids and memory limits.
  - Images are pinned by digest, and the web and browser artifacts are checked by sha256.
- **Desktop:** remote URLs must be https or loopback http, tokens never go on argv, the PostgreSQL password goes through a 0600 pwfile, and every client endpoint exists in the server router.
- **Plan slices:** no slice marked done had missing or unwired code.

## 9. Ship recommendation

**Do not ship.** Fix B1 and B2 first.
- **B1** is a direct breach of the invariant that security codes never persist or reach the model, on a path our own error message routes users to.
- **B2** silently loses owner messages in normal chat use.

Then fix the 1.36.11 verification gate as one lane:
- **M6 and M7** in `chat_verification.rs` and `db.rs`.
- **M8** in `speech.rs`.
- Correct the BACKLOG audio line and the CHANGELOG attempt-cap pointer.

M13 (Gemini thinking tokens) is the only accounting defect that lets real spend exceed the allowance and should land with them.

Those fixes need the missing tests T3/T4 (verification) and T5 (reserve) written alongside them. T1 (serial DB tests in CI) and T2 (single clock for job leases) should land before any CI result is trusted as release evidence. M1–M5, M9–M12 can follow as a second batch. The high deep review before the first `v*` release (BACKLOG) remains owed and should run on Astra once Ari's allowance returns.
