# Plan 04: Runtime Safety, Tool Outcomes & UX Messages

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` lines 23–31, 34 (10 items from the Round 3 review)
- **Review source:** [../reviews/2026-12-13-f1-f26-round-3-review.md](../reviews/2026-12-13-f1-f26-round-3-review.md)

## Execution Order

Run Slices **4A → 4B → 4C** sequentially (all three touch distinct line blocks of `crates/nod-server/src/thread.rs` and test files).

---

## Slice 4A: Read-Only `bash`, Unknown-Outcome Parity & Tool Notice Precision (`BACKLOG.md:23, 25, 26, 29, 31`)

- **Owned files:**
  - `crates/nod-runtime/src/executor.rs` (`1495-1504`, `1601-1630`)
  - `crates/nod-server/src/speech.rs` (`117-124`, `260-304`, `638-697`)
  - `crates/nod-server/src/thread.rs` (`4342-4391`, `12587-12648`, `13166-13180`, `13420-13535`, `13624-13651`, `15266-15310`, `16366-16391`)
  - `crates/nod-server/tests/phase4_runtime.rs` (`8555-8614`, `9731-9779`)

- **Exact changes:**
  1. **`bash` read-only classification (`BACKLOG.md:23`):**
     - In `ServerToolRegistry::classify_read_only` (`thread.rs:13420-13476`), add a `"bash"` arm that builds the **exact same** `NOD_workspace_command` argument object as `dispatch_workspace_committing`: clone `call.arguments.as_object()` (returning `Some(false)` if not an object) and overwrite `args.insert("tool".to_string(), Value::String("bash".to_string()))` so a model-supplied `"tool"` field cannot spoof the trust classifier. Return `Some(self.approval_read_only("NOD_workspace_command", &Value::Object(args)).await)`.
     - Keep `"write" | "edit"` returning `None` / `Some(false)` (never read-only).
     - Update `dispatch_classified` (`thread.rs:13530`) to pass `read_only` into `dispatch_workspace_committing(call, ctx, read_only)` -> `dispatch_approval_with_verdict("NOD_workspace_command", Value::Object(args), ctx, read_only)` so dispatch and classification share one verdict and identical args.
     - **Required existing test update:** `thread.rs:16366-16391` currently asserts `classify_read_only(&bash_call) == None` when `trust: None`. With `"bash"` classified via `approval_read_only`, `trust: None` returns `Some(false)` (matching `"apps"` and `"files"`). Update that assertion to `Some(false)` and add a test proving a read-only trust verdict allows `"bash"` to run after `*write_outcome_unknown == true`.

  2. **Speech failure/timeout outcome (`BACKLOG.md:25`):**
     - In `crates/nod-server/src/speech.rs` (`:117-124`, `260-304`, `638-697`): preserve a clean pre-send `not_run` distinction on `SpeechError` (e.g. `SpeechError::Setup`, `SpeechError::Validation`, `SpeechError::Message(m) if m == SPENDING_LIMIT_REACHED`, `SpeechProviderError::NotConfigured`, and `SpeechRouter`'s pre-send `VOICE_UNAVAILABLE_MESSAGE` at `:276, 297` should NOT be collapsed into a post-send provider failure).
     - In `ServerToolRegistry::dispatch_create_audio` (`thread.rs:12587-12648`):
       - Return `ToolDispatch::Failed(...)` (`"did not run"`) **only** for definitely pre-send errors (`is_not_run()`).
       - For post-send provider failures, timeouts, invalid audio after request dispatch, or post-send cancellation, return `ToolDispatch::OutcomeUnknown(...)` (sanitized via `safe_tool_error`) with text stating the request was sent to the speech provider and **may have been charged** — never `"The action did not run."`.
     - Verify `thread.rs:17234-17252` (`gap_tools_fail_closed_when_unwired`) and `tests/fresh_boot.rs:489` still pass.

  3. **Browser `open`/`reload` failed outcome (`BACKLOG.md:26`):**
     - In `crates/nod-runtime/src/executor.rs:1495-1504` & `:1601-1604`, pass `action` (or `is_navigation_write = matches!(action, "open" | "reload" | "back" | "forward")`) into `browser_engine_failed(action, &error)`:
       - When `!error.not_run && !matches!(error.code, BrowserErrorCode::Unavailable)` AND `matches!(action, "open" | "reload" | "back" | "forward")`, return `ToolDispatch::OutcomeUnknown(...)` noting that the page may already have loaded/navigated and advising the model to run `snapshot` before retrying.
       - Keep read-only actions (`snapshot`, `tab_list`, `screenshot`) and failures with `error.not_run == true` or `BrowserErrorCode::Unavailable` returning `ToolDispatch::Failed(...)`.

  4. **No late uncertain-action notice after `/clear` (`BACKLOG.md:29`):**
     - In `warn_cancelled_tool_writes` (`thread.rs:15266-15310`, specifically `:15276-15285`), join `threads th ON th.id = u.thread_id AND th.owner_id = u.owner_id` and add predicate `AND th.chat_restarted_at IS NOT DISTINCT FROM $5` (binding `context_restarted_at`), so a cancelled turn from before `/clear` never inserts `WRITE_OUTCOME_UNKNOWN_TEXT` into the newly cleared chat.
     - **Required existing test update:** `crates/nod-server/tests/phase4_runtime.rs:8555-8614` currently asserts `texts.len() == 2` containing `WRITE_OUTCOME_UNKNOWN_TEXT` even when `clear_before_settlement == true` (`:8599-8606`). Update the `clear_before_settlement == true` branch to assert `WRITE_OUTCOME_UNKNOWN_TEXT` is **not** inserted into the cleared chat (keeping `clear_before_settlement == false` asserting it IS inserted).

  5. **Distinguish actions in interrupted-tool notices (`BACKLOG.md:31`):**
     - Keep `summary = &call.name` unchanged in `JournaledToolRegistry::begin_write` (`thread.rs:13624-13651`) so all existing `summary <> 'ask_user'` SQL predicates (`:4353, 4366, 13691, 15284, 15573`) and `phase4_runtime.rs:9731-9732` keep passing.
     - Add `tool_write_label(call: &ToolCall) -> Option<String>` stored inside `command` JSONB (`jsonb_build_object('fenceToken', $6::integer, 'label', $7::text)`):
       - `"apps"`: via `parse_apps_call(&call.arguments)` -> `"apps (<TOOL_SLUG>)"`, or for `"CONNECTED_HTTP"` -> `"apps (CONNECTED_HTTP <METHOD> <host/path>)"` (omitting query/secrets, passed through `safe_tool_error` / redactor).
       - Multi-action tools (`"files"`, `"task"`, `"browser"`, `"memory"`, `"nod"`, `"skills"`, `"manage_apps"`, `"proactive_issue"`): `"<tool> (<action>)"` from `arguments["action"]` (or `arguments["input"]["action"]` for `"proactive_issue"`).
       - Single-action tools (`"create_audio"`, `"send_message"`, `"share_file"`, `"pay"`, `"bash"`, `"write"`, `"edit"`, MCP tools): `None` (falls back to `summary`).
     - Update `interrupted_tool_notice` (`thread.rs:4352-4367`) to select `DISTINCT COALESCE(e.command->>'label', e.summary)`.
     - Add test with two `apps` calls in one turn (one completed, one unknown) asserting the notice names both distinct actions.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-runtime
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server --test phase4_runtime -- --ignored
  ```

---

## Slice 4B: Owner Question Dismissal & Waiting-Turn Session Deduplication (`BACKLOG.md:27, 28`)

- **Owned files:**
  - `crates/nod-server/src/lib.rs` (`1360-1435`, `dismiss_message`)
  - `crates/nod-server/src/thread.rs` (`4097-4287` `queue_session_append`, `4294-4339`, `4441-4474`)
  - `crates/nod-server/tests/phase1.rs` (`1600-1630`)
  - `crates/nod-server/tests/phase4_runtime.rs`

- **Exact changes:**
  1. **Tell the model when the owner dismisses its question (`BACKLOG.md:27`):**
     - Add a `pub(crate)` helper in `thread.rs` (e.g. `record_dismissed_turns`) mirroring `queue_interrupted_turn` (`:4441-4474`).
     - In `dismiss_message` (`lib.rs:1422-1429`), update the `UPDATE turns` statement to `SET status='cancelled', finished_at=now(), fence_token=fence_token+1 ... RETURNING id, waiting_reason` (so an older worker cannot append after dismissal), and call `thread::record_dismissed_turns(tx.as_mut(), &state.owner_id, session_id, &dismissed_turns).await?`.
     - For each dismissed turn, queue `SessionEntry::message(format!("turn-dismissed:{turn_id}"), Some(turn_id), SessionMessage::assistant("The owner dismissed this question.", Some("aborted")))` (and emit `waiting_result_id(turn_id)` error tool result if needed so pending tool-call IDs stay balanced, matching `queue_interrupted_turn`) via `queue_session_entries(..., SessionAppendContext::Current)`.
     - Add DB test in `phase1.rs` / `phase4_runtime.rs` verifying the next turn's `SessionLoad` includes `"The owner dismissed this question."`.

  2. **Deduplicate waiting-turn text & empty rows in session log (`BACKLOG.md:28`):**
     - In `queue_session_append` (`thread.rs:4119-4198`):
       - Filter out empty-text assistant rows in the SQL query at `:4119-4122` (`AND text <> ''`) so `create_audio`, `bug_report_draft`, and presentation-only `send_message` turns do not write empty `SessionMessage::assistant("", ...)` rows.
       - Extend argument stripping (`:4175-4189`):
         - For `browser` when `args["action"] == "handoff"` and `args["text"]` matches a published entry in `assistant_rows`: strip `"text"` from the logged tool call args (consistent with `send_message`).
         - For `sign_in` when `args["message"]` matches a published entry in `assistant_rows`: strip `"message"` from the logged tool call args.
         - For `send_message` when `args["text"]` was stripped and `args["presentation"]` is present for a published message: strip `"presentation"` (or replace with compact `{"omitted": true}` marker) so large presentation payloads aren't stored twice.
       - Add tests in `phase4_runtime.rs` covering `browser(action="handoff")`, `sign_in`, `send_message(update)` + waiting, and verifying `waiting_withdrawal_removes_the_request_and_keeps_the_published_question_once` (`phase4_runtime.rs:10747-10808`) still passes.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server waiting_withdrawal -- --ignored
  ```

---

## Slice 4C: Redirect Safety, Error Sanitization & Desktop-Approval Refusal Hint (`BACKLOG.md:24, 30, 34`)

- **Owned files:**
  - `crates/nod-providers/src/discovered/fetch.rs` (`129-214`, unit tests)
  - `crates/nod-server/src/thread.rs` (error call sites in `9274-13741`)
  - `crates/nod-server/src/main.rs` (`2576-2581`, `3237-3266`)

- **Exact changes:**
  1. **Block cross-origin body/mutating redirects (`BACKLOG.md:30`):**
     - In `PinnedFetch::fetch` (`crates/nod-providers/src/discovered/fetch.rs:191-212`), before following a redirect to `next`:
       - If `!same_origin(&next, &url)` AND (`!matches!(method.as_str(), "GET" | "HEAD")` || `body.is_some()`), **refuse the redirect** immediately with a clear error (`not_run: false`, because the initial request already reached the first host) instead of resending the confirmed method/body on `307`/`308`/`301`/`302`.
       - Keep cross-origin `GET`/`HEAD` redirects (with `body == None`) working with credentials stripped (`198-205`).
     - Add unit tests in `fetch.rs`: cross-origin `307`/`308` with body is refused; same-origin `307`/`308` with body succeeds; cross-origin `302` `GET` strips `Authorization`/`Cookie`.

  2. **Sanitize DB & service errors before reaching the model (`BACKLOG.md:24`):**
     - In `crates/nod-server/src/thread.rs` around `13714-13741`:
       - Add `fn db_tool_error(action: &str, error: &sqlx::Error) -> ToolDispatch` and `fn db_unknown_write(action: &str, error: &sqlx::Error, turn_id: Uuid) -> ToolDispatch`: log full `error` via `tracing::error!` / `tracing::warn!` and return a clean non-SQL message (`"{action} failed due to an internal storage error. The action did not run."` / uncertain-write equivalent).
       - Update all raw `sqlx::Error` interpolations in `thread.rs` (`9274-9275`, `9416-9419`, `9618-9620`, `9774-9816`, `9854-9871`, `10284-10360`, `10516-10602`, `10855-10991`, `11105-11250`, `11537-12217`, `12410-12568`, `12652-12714`) to use `db_tool_error` / `db_unknown_write` (and `audio_save_failed` at `13698-13703` to return `"The audio was generated, but could not be saved due to a storage error."` while logging the raw DB/IO error).
       - Update `write_service_error` (`thread.rs:13739`) and all raw service error returns (`9303`, `9337`, `9401`, `9562`, `9600`, `9717`, `9949`, `10066`, `10155`, `10174`, `10311`, `10332`, `11223`, `11260`, `12644`, `12797`, `13220`, `13240`) to pass through `safe_tool_error(...)`.

  3. **Suggest desktop app when chat-app approval is refused (`BACKLOG.md:34`):**
     - In `DeterministicPresenter::present` (`crates/nod-server/src/main.rs:2576-2581`):
       - Line `2577`: `"The HTTP request contains a link that cannot be shown on this channel. Open the Nod desktop app to approve it there. The request was not sent."`
       - Line `2580`: `"The HTTP request is too long to show in one confirmation message. Open the Nod desktop app to approve it there. The request was not sent."`
       - *(Preserves existing asserted substrings `"a link that cannot be shown on this channel"`, `"too long to show in one confirmation message"`, and `"request was not sent"`.)*
     - Update `http_confirmation_refuses_questions_blocked_by_the_chat_transport` (`main.rs:3237-3266`) and the length-refusal test (`main.rs:3205-3215`) to also assert `"desktop app"`.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 cargo test --locked -p nod-providers discovered::fetch
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server http_confirmation_refuses -- --nocapture
  ```
  Then run the full standard gate in [README.md](README.md).

---

## Stop / Escalate If

- Any test in `phase4_runtime.rs` outside the explicitly updated ones (`8555-8614` and `thread.rs:16366-16391`) fails due to changing `summary` vs `command->>'label'` or tool error text.
- `dismiss_message` encounters an unresolvable tool-call / tool-result pairing mismatch on `SessionLoad` for non-question waiting turns.
