# Backlog

Work that was found or postponed and is not done. One line per item: date, source, status. A line leaves this file only when the work is done or the owner drops it.

## Defects and limits

- 2026-12-13 · round 2 review · open — **Local model servers without a key** (Ollama, LM Studio, llama.cpp) can be connected but never become usable, because the model check requires a credential.
- 2026-12-13 · round 2 review · open — **Archived session copies are never deleted.** Each repair of an oversized session keeps the old copy in `private_objects`. Decide how many to keep and for how long.
- 2026-12-13 · round 1 review · open — **The artifact sweep only runs when the owner deletes a file.** Uploads that were never sent stay on disk until then. Run it on a schedule.
- 2026-12-13 · models lane · open — **A crash or restart during a token refresh can still need a new sign-in.** If the process ends after the provider accepted the old refresh token and before the new one is saved, the new one is lost. Stop and cancel are handled.
- 2026-12-13 · services lane · open — **Schedules: a cancellation during the cleanup after a run** can leave the browser session uncleared until the next run.
- 2026-12-13 · round 1 review · accepted — **History requests with only a timestamp** skip messages that share that exact timestamp. Clients that send timestamp and id are not affected.
- 2026-12-14 · coordinator · open — **Request fields may be ignored in other routes.** `PATCH /api/account` accepted `onboardingCompleted` without acting on it, and the parity audit had marked it done. Compare every request of the web client with the fields its Rust handler reads, and refuse unknown ones.
- 2026-12-14 · 1.36.9 review (I1) · open — **The greeting can be lost.** Upstream writes it inside the PATCH that finishes setup; Rust writes it only when the web chat opens empty and calls `/api/account/welcome`. If the tab closes in between, or setup is finished from a client that never calls `/welcome`, no greeting is written. After the commit, when setup completes now, call `onboarding_suggestions.complete(None)` (it is safe to repeat) and log a failure without failing the PATCH.
- 2026-12-14 · 1.36.9 review (M1) · open — **`PATCH /api/account` is not fully strict yet.** `null` for `theme`, `usageData` or `traces` is accepted as a no-op where upstream's schema refuses it. `usageData: true` and `traces: true` are accepted and forced off (the no-sharing directive); decide whether they should be refused instead.
- 2026-12-14 · 1.36.9 review (M2) · open — **The greeting never uses the owner's name.** Upstream takes it from the first connected Gmail account (`composition.ts`); Rust has the same data in `app_connections.account_name` but greets with "Hi!". The comment at `account.rs` that says the route cannot know the name is wrong.
- 2026-12-14 · 1.36.9 review (I5) · open — **Duplicate spending-limit constant.** `account.rs` adds `NEW_OWNER_MONTHLY_USD: i32 = 200` while `ledger::NEW_OWNER_MONTHLY_USD: f64 = 200.0` exists for the same purpose and is unused. Use the ledger's, or move the insert into `ledger.rs`.
- 2026-12-14 · 1.36.9 review (I6) · open — **Onboarding test gaps.** Untested: an owner who removed the limit before finishing (the only case that tells "seed on first completion" from "seed every time"), `welcome` with a non-empty body, `welcome` after setup with no usable model, and completion when a limit row already exists.
- 2026-12-14 · 1.36.9 gate · open — **`running_job_renews_beyond_original_expiry` fails now and then.** It failed once in a full database run (`now > original_expiry`, `tests/phase1.rs:5735`) and passed alone and in the next full run. `claim_next` stamps `started_at` with the host wall clock, and the test sleeps on the monotonic clock and then asserts on the wall clock, which WSL2 can step back under load. Wait in a loop until the wall clock is past the expiry, and check the sibling lease tests for the same pattern. The fix lane could not run: the Codex allowance is empty until 2026-12-19.
- 2026-12-13 · coordinator · open — **The server does not stop while the app is open.** On SIGTERM it waits for the live-update connection of every open browser tab, and only then cancels its running work, so it waits until the tab closes. It had to be killed during the 1.36.8 restart. Stop those streams and the running work when the signal arrives, with a time limit.
- 2026-12-13 · coordinator · open — **The original project has moved on.** The port follows n8n-io/nod at `23b3df84`; 45 later commits are not ported, the largest being bots with their own chats, memory and folders.
- 2026-12-13 · coordinator · open, next task — **The effort setting has no effect.** The level a user picks for a model is checked, saved and shown, but no provider request carries it, so every turn runs at the provider's default. Each request format needs its own field. Older than 1.36.6.
- 2026-12-13 · round 3 review · open — **`bash` stays blocked after an action with an unknown result**, even for commands that only read. Other reading tools work.
- 2026-12-13 · round 3 review · open — **Some database and service errors reach the model in their original wording.** No secret was found in them.
- 2026-12-13 · round 3 review · open — **A speech request that fails or times out is reported as "did not run"**, although the provider may have charged for it.
- 2026-12-13 · round 3 review · open — **A failed browser `open` or `reload` is recorded as having no effect**, although the page may have loaded.
- 2026-12-13 · round 3 review · open — **The model is not told when the owner dismisses its question.**
- 2026-12-13 · round 3 review · open — **A turn that waits for the owner records its messages twice in the session log**, as chat rows and inside the tool calls.
- 2026-12-13 · round 3 review · open — **A notice about an uncertain action can appear in a chat just after it was cleared.** The model does not see it.
- 2026-12-13 · round 3 review · open — **A connected service can redirect a confirmed request, body included, to another host.** Credentials are removed first.
- 2026-12-13 · round 3 review · open — **The notice about completed and uncertain actions names only the tool.** Two connected-app actions in one turn both read "apps".
- 2026-12-13 · round 3 review · open — **The saved key of a custom server can only be removed by removing the connection.** A blank key means "keep the saved one".
- 2026-12-13 · round 3 review · open — **A full disk while a local file is saved can leave a hidden `.nod-*.tmp` file** beside it.
- 2026-12-13 · round 3 review · open — **A connected request whose text contains `/payments`, `/approvals`, `/vault`, `/credentials`, `/browser` or `localhost` is refused in chat apps.** It can be approved from the desktop, but the message does not say so.

## Verification gaps

- 2026-12-13 · round 2 review · open — **The Docker workflow only runs after a push to `main`.** A pull request that breaks the image is noticed after the merge.
- 2026-12-13 · client lane · open — **The Docker smoke test does not start the browser worker.** It needs the separately pinned browser bundle.
- 2026-12-11 · README · open — **Manual checks only the owner can run:** live model evals, the desktop window, a real WhatsApp pairing, a real browser worker.
- 2026-12-13 · coordinator · open — **Before the first `v*` release, run a high deep review** of everything since the port. `checkpoint/*` tags do not need one.

## Ideas

- 2026-12-13 · coordinator · open — Turn on GitHub private vulnerability reporting for this repository. `SECURITY.md` refers to it.
- 2026-12-13 · coordinator · open — Declare a development stage for the project. Reviews currently assume MVP.
