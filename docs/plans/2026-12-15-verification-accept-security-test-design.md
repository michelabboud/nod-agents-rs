# Verification-code acceptance: security + test design

Status: design research only (no code change in this slice). Base commit:
`705df8b` on `main`. Invariants from [README.md](README.md): no upstream
sharing (analytics/trace/feedback forced off), fail-closed security, no
weakened tests (assertions may change only where a slice explicitly
instructs it), no new crate dependencies without escalating.

Scope: the unwired `verification.accept` leg behind
`POST /api/messages` ([BACKLOG.md](../../BACKLOG.md) line 10: a presented
`verificationRequestId` always answers 409 today; upstream masks the code
in a receipt instead).

## 1. Current Rust state (verified at `705df8b`)

- `submit_message` in [lib.rs](../../crates/nod-server/src/lib.rs) lines
  1682-1694: any `verificationRequestId` returns
  `409 "This verification request is no longer available."` before the
  approvals fast path. Mutual exclusions already return 400:
  `questionAnswer`/`approvalAnswer`/`cardChoice` combined with
  `verificationRequestId` (lines 1654-1681).
- `SubmitResponse` (lib.rs 1517-1523) carries only
  `messageId`/`turnId`/`threadId`; there is no `messageText` or
  `verificationStatus`. The audio route already emits `messageText`
  (`speech.rs` lines 1540, 1873).
- Schema exists but is never written by Rust:
  `chat_verification_submissions(message_id, request_id, status,
  code_fingerprint)` and `chat_verification_questions(message_id,
  request_id)` in [db.rs](../../crates/nod-server/src/db.rs) lines
  475-476. No Rust code inserts into either table (search confirms).
- Payment target exists:
  `Payments::submit_code(turn_id, code, payment_id, cancelled)` in
  [payments.rs](../../crates/nod-server/src/payments.rs) lines
  1184-1226, scoped by `open()` (lines 864-886): owner, unarchived
  thread, current turn, `status='pending'`. Entry claims exactly once:
  `UPDATE vault_payments SET status='consumed' WHERE ... AND
  status='pending'` (lines 1358-1369) inside the vault-use claim
  transaction ([vault_use.rs](../../crates/nod-server/src/vault_use.rs)
  `run`, lines 165-255). Missing card or failed open returns
  `unavailable` before any claim, leaving the payment `pending`.
- Classifiers exist and are tested:
  `classify_verification_reply` (payments.rs 393-418) and
  `security_code_in` (payments.rs 422-498), ported from upstream
  `src/shared/verification-code.ts`; unit tests at payments.rs
  1981-2050.
- Key source exists: `AppState.vault_keys:
  Option<Arc<CheckedKeyStore>>` (lib.rs 114) beside
  `AppState.payments` (lib.rs 116), both wired in
  [main.rs](../../crates/nod-server/src/main.rs) lines 616-618 and
  998-1010 from the same `Arc`. `CheckedKeyStore::get_key` verifies
  once against `vault_key_check` and caches only on success
  ([vault.rs](../../crates/nod-server/src/vault.rs) lines 631-650).
- Existing pin that must not weaken:
  [route_strictness.rs](../../crates/nod-server/tests/route_strictness.rs)
  lines 89-101 assert a random `verificationRequestId` with ordinary
  text `hello` answers 409, and line 163 asserts
  `approvalAnswer` + `verificationRequestId` is 400.

## 2. Upstream mitigations (bodies opened)

Upstream source fetched from `n8n-io/nod@main`:
`src/server/chat-verification.ts` (355 lines),
`src/shared/verification-code.ts`, `src/server/payments.ts`,
`src/server/turn-chain.ts`, and `tests/vault-chat-code.test.ts`.

`createChatVerification` / `accept` (chat-verification.ts 124-352):

1. Gate (129-135): divert only when the reply is a bare code
   (`classifyVerificationReply`), code-like (`securityCodeIn` or
   `codeBearingPaymentReply`, a 3-4 digit number labelled
   code/pin/otp/passcode/verification/cvv/cvc, lines 38-45), or a
   `verificationRequestId` is presented. Otherwise return `undefined`
   and the text submits as an ordinary message. A presented id with
   no extractable code, or with attachments, is
   `409 "Send just the card's security code."` (`securityCodeOnly`).
2. Thread lock + pin (137-141): `lockThread(owner)` serializes
   reserves per owner; a `threadId` pin naming another thread is 409.
3. Replay by `clientMessageId` (142-185): a previous message row is
   matched on owner (message and turn), channel, thread,
   `replyToMessageId`, presented `request_id`, and attachment
   incompatibility, then the code fingerprint is compared with
   `timingSafeEqual` after a length check (169-170). Any mismatch is
   `409 "This message ID is already in use. Send this as a new
   message."`; a match returns the stored receipt without re-entry.
4. Fingerprint (91-110): subkey
   `HMAC-SHA256(master, "nod:chat-verification:fingerprint:v1")`,
   then `HMAC-SHA256(subkey, JSON[ownerId, channel, clientMessageId,
   code])` as hex. Master must be a 32-byte `Buffer` from
   `CredentialKeyStore.getKey`; failure is a constant-message 503 and
   resets the cached promise. The code itself is never stored.
5. Reply binding (188-212): the reply target must belong to the
   owner, channel, and locked thread. A target bound in
   `chat_verification_questions` fixes `requestId`; a mismatched
   presented id is 409. An unbound target with a presented id, or
   with any payment row for that turn, is 409 (codes cannot be
   attached to an arbitrary turn).
6. Pending match (213-262): exactly the owner's `pending` payments
   on `waiting` credentials turns in the locked thread, filtered by
   turn (from reply), presented id, and
   `bot_id IS NOT DISTINCT FROM input.botId`, `LIMIT 2`. More than
   one is 409 ("Reply to the payment request you want to
   complete."). Zero with a presented id is 409 `unavailableMessage`.
   Zero without an id checks for a recent (10 minute) waiting payment
   elsewhere: wrong channel or wrong bot is 409 with a directing
   message; nothing waiting falls through to ordinary submit.
7. Reserve-then-act (263-352): inside the transaction it inserts the
   user message with text `texts.pending` ("Security code received
   securely.") and the submission row (`pending`, fingerprint only),
   commits, and only then calls `submitPayment(turnId, code,
   requestId)` outside any transaction. The code exists solely in
   the in-memory `reserved` value. Afterwards one `UPDATE` sets the
   submission status and the message text to `texts.masked`
   ("Security code sent securely.") or `texts.cancelled`; the
   response is `{threadId, turnId, messageId, messageText:
   masked|cancelled, verificationStatus}` — never the code.
8. `waitingTurnSql` (turn-chain.ts): `status='waiting' AND
   waiting_reason='credentials' AND thread not archived AND NOT
   EXISTS(newer turn with started_at >= this.started_at)`.
   `pending()` uses the same predicate (chat-verification.ts
   112-122).

Downstream `submitCode` (payments.ts 400-415): `open()` re-checks
owner/thread/current-turn/`pending`; `enter()` claims
`pending -> consumed` atomically before filling the browser form,
records activity with reason `code_typed` (no code), and resumes the
turn with a fixed prompt (no code).

## 3. Threats and locked Rust requirements

| Threat | Upstream bound | Rust port requirement |
|---|---|---|
| Brute force / code spraying | Authenticated single owner; 120/min route limit; exactly-one pending match; first reserve consumes the payment at entry claim | Keep all three. Add counter §4. Code-like text with no match is held back 409, never routed ordinary while a payment waits |
| Timing (fingerprint) | Length check then `timingSafeEqual` (chat-verification.ts 169-170) | Constant-time compare §5; no `==` on fingerprints or codes |
| Code persisted | Message stores only pending/masked/cancelled constants; submission stores HMAC fingerprint; code only in memory between reserve commit and `submitPayment` | Identical. No code in prompts, turns, activity, analytics, errors, or logs §6 |
| Echo in receipt/response | `messageText` is a constant; failure presentation input is `{kind:'verification_failure', verification:'payment'}` with no code | Identical constants and response fields §7 |
| Expiry | Derived, no TTL: payment `pending` + turn waiting-on-credentials + current + unarchived thread + card still present | Port `waitingTurnSql`, do not reuse `CURRENT_TURN_SQL` blindly (§8) |
| Cross-owner | Every query joins owner on payment, turn, thread, message | Owner predicate on every new query; other-owner id gets the same 409 as a missing id (no existence oracle) |
| Cross-thread / cross-bot | Locked active thread; pin check; `thread_id` and `bot_id IS NOT DISTINCT FROM` filters; elsewhere-branch directing 409s | Identical filters; wrong thread pin 409; wrong bot 409 "chat that asked" |
| Replay after success | `clientMessageId` + fingerprint match returns stored receipt; mismatch 409; entry claim is exactly once | Identical. Replay never re-enters, never falls through to ordinary |
| Key unavailable | Constant 503, no ordinary routing, no plain persistence | Fail closed 503 before any insert (§5) |
| Ambiguity | `LIMIT 2`; more than one pending match is 409 | Identical |

## 4. Attempt cap (intentional, recorded divergence)

Upstream has **no numeric attempt counter** in
`chat-verification.ts` or `payments.ts::submitCode`: the first
code-bearing reserve calls `submitPayment`, and the entry claim
consumes the payment, so a second distinct code cannot reach the
shop. The server also cannot judge a CVV "wrong" itself (the shop
decides, with an uncertain outcome), so upstream counts nothing.

The Rust port adds a fail-closed cap at the accept layer as
defense-in-depth for paths that leave the payment `pending`
(`Payments::submit_code` returns `unavailable` before claiming when
the card is missing or the turn is no longer current, payments.rs
1191-1201; vault-use aborts before the claim commit roll back,
vault_use.rs 177-179, 205-222):

- `MAX_RESERVE_ATTEMPTS = 3` distinct reserves per `request_id`,
  counted as rows in `chat_verification_submissions` for that
  request. No schema change; replays (same `clientMessageId`) never
  increment because the previous-branch returns first.
- Count is read inside the reserve transaction **after**
  `thread::lock_thread` (thread.rs 300-305; re-locking in one
  transaction is a no-op, thread.rs 338-349), so concurrent distinct
  attempts serialize and count exactly.
- Each reserve insert is one attempt regardless of outcome.
- Finalize: when the outcome is not `submitted` and the attempt
  count for the request is at the cap, expire the request in the
  same transaction that writes the final status:
  `UPDATE vault_payments SET status='superseded' WHERE id=$1 AND
  owner_id=$2 AND status='pending'`. A later attempt then matches
  no pending request and answers 409 `unavailableMessage` without
  calling `submitPayment`.
- In production the first attempt normally consumes the payment at
  the entry claim, so the cap binds only non-consuming failures and
  concurrent spray (bounded to 3 submissions; the claim picks one
  winner). This is stricter than upstream and is permitted by the
  fail-closed invariant; it must be recorded in the implementing
  slice's close-out, not silently presented as parity.

## 5. Timing and fingerprint in Rust

- No new dependencies: `nod-server` already depends on `sha2`
  (Cargo.toml line 24) and has a private hand-rolled
  `hmac_sha256` in [traces.rs](../../crates/nod-server/src/traces.rs)
  lines 138-152. Extract that helper into a shared
  `pub(crate)` location (e.g. in `vault.rs` beside the key types)
  and call it from `traces.rs`; do not add `hmac`/`subtle` crates
  (README rule 2). `hmac` exists only in `nod-providers`.
- Derivation must match upstream byte-for-byte:
  `subkey = HMAC(master, b"nod:chat-verification:fingerprint:v1")`;
  `fp = hex(HMAC(subkey, serde_json::to_vec(&[owner_id, channel,
  client_message_id.to_string(), code])))`.
- Master key: `state.vault_keys.get_key()` (verified, cached,
  vault.rs 631-650). Derive the subkey per call (two HMACs over
  ≤64-byte inputs). Any error, missing service, or non-32-byte key
  is a constant 503 `"Verification is temporarily unavailable. Try
  again."` raised **before** any message or submission insert and
  before ordinary fall-through.
- Compare: hex-decode both fingerprints to `[u8; 32]`; reject on
  decode/length mismatch (length is not secret); then a
  constant-time XOR fold over all 32 bytes with no early exit.
  Never apply `==` to fingerprint strings, and never branch on
  partial matches. The classification/extraction helpers are
  regex-free scans over owner-supplied text (payments.rs 351-498)
  and need no timing treatment.
- The informative 409 texts for wrong channel/bot are upstream
  behaviour for the authenticated owner and are not an oracle:
  cross-owner ids always produce the same
  `unavailableMessage` as absent ids because every query is
  owner-scoped.

## 6. Code never persisted, logged, or echoed

- The extracted code lives only in the local reserve result between
  the reserve commit and the `submitPayment` call. DB writes are:
  message text ∈ {pending, masked, cancelled constants},
  submission `(request_id, status, code_fingerprint)`, activity
  rows from `Payments` (no code field exists).
- `TextRedactor::new` defaults to a minimum secret length of 8
  (redaction.rs 488-490; `secret_variants` drops shorter secrets,
  lines 451-480), so a 3-4 digit code would **not** be redacted by
  default. Wherever downstream text could carry the code back
  (browser error detail in `Payments::fail`, payments.rs
  1152-1179, or any `Display` error crossing `ApiError::internal`,
  which logs the error at lib.rs 251-254), the accept path must map
  to constant strings first and, for the fail-detail path, scrub
  with `TextRedactor::with_minimum(&[code], 3)`.
- The new module must contain no `tracing::` call that interpolates
  user text, codes, fingerprints, or downstream error details.
  `events.refresh()` / `wake.notify_waiters()` carry no payload.
- Analytics: `capture_secure_entry` in payments entry records only
  kind/status mappings (payments.rs 661-668). The accept port adds
  no analytics event and never includes code, fingerprint, or text.

## 7. Response contract

Extend `SubmitResponse` (lib.rs 1517-1523) with
`message_text: Option<String>` and
`verification_status: Option<String>`, both
`skip_serializing_if = "Option::is_none"`, so ordinary responses
keep today's exact shape. Accept responses set:

- in-flight duplicate (stored status `pending`):
  `verificationStatus="pending"`, `messageText=pending` constant;
- entered: `"submitted"` + masked constant;
- unavailable/not-entered/cancelled-at-entry: `"unavailable"` +
  masked constant, except a known not-entered/aborted-before-entry
  outcome maps to the cancelled constant with
  `verificationStatus="unavailable"` (upstream lines 297-322,
  415-447 of the upstream test).

409 bodies use only the upstream constants: `securityCodeOnly`,
`unavailableMessage`, already-in-use, reset, more-than-one,
channel/bot directing texts. No body may contain the submitted
text or code (upstream test asserts `!response.body.includes(text)`
for wrapped codes).

## 8. Expiry and binding SQL (port faithfully)

Expiry is derived; no TTL column is added. A request is live only
while all of the following hold, evaluated under the thread lock:

- `vault_payments.status='pending'` and `owner_id` matches on the
  payment, its turn, and its thread;
- the turn is `waiting` with `waiting_reason='credentials'`, its
  thread is not archived, and it is not superseded by a newer turn
  (`started_at >=`, upstream `waitingTurnSql`). Rust's existing
  `CURRENT_TURN_SQL` (payments.rs 674: running/waiting, no newer
  `source='user'` turn by `created_at`) is **not** this predicate;
  the implementer adds a `WAITING_CREDENTIALS_SQL` fragment for the
  accept queries and leaves `CURRENT_TURN_SQL` for `open()`/entry;
- `thread_id` equals the locked active thread and `bot_id IS NOT
  DISTINCT FROM` the submitted `botId` (absent bot matches only
  main-chat turns);
- at entry time, `Payments::open` + card presence re-check the
  same liveness (payments.rs 864-886, 1191-1201).

Binding of the question message: `bind_question(turn_id,
message_id)` mirrors upstream `bindQuestion` (owner, assistant
role, `pending` payment, waiting-credentials turn, exactly one
pending row). The implementing slice must call it wherever the
credentials waiting question is published (thread settle path),
not only in tests; without it, replies resolve a turn but no
bound request (accept then 409s by the §2.5 rule).

Ordering in `submit_message`: run accept screening after the
existing refinements (lib.rs 1654-1681) and **before** the
approvals fast path (lib.rs 1698), because a bare code must never
reach question/approval intake as ordinary text. Two recorded
risks for the implementer, not decided here:

- `questionAnswer` interplay: upstream screens custom-choice
  answers carrying a code (409) while an exact visible choice
  selection stays ordinary (upstream test lines 191-325). Rust
  already 400s `questionAnswer + verificationRequestId`; the
  bare-code + `questionAnswer` without an id needs the upstream
  `app.ts` ordering, which this slice did not open. Recommendation:
  screening runs first; only a `choiceIds`-only answer whose reply
  target is the question message (not a bound payment question)
  bypasses screening. Test T13 below pins whichever rule lands.
- Cancellation: upstream uses a per-request `AbortSignal`. Rust
  `submit_message` has no request signal; `Payments::submit_code`
  takes a `cancelled` closure (payments.rs 1189). Pass
  `state.shutdown_token.is_cancelled` for this port and record the
  per-request signal as a follow-up gap beside the audio-route gap
  (speech.rs 1579-1584), unless the implementer wires a drop token.

Unwired services: when `payments` or `vault_keys` is `None`, keep
today's behaviour exactly (presented id → 409 at lib.rs 1689-1694;
code-like text ordinary). Production composition wires both from
one `Arc` (main.rs 616-618, 998-1010). The audio route's
`receiptOnly`/`persistVerification` hooks are out of scope here;
the service signature should still carry them as options so the
audio slice does not reshape the API.

## 9. Regression tests to implement

New ignored integration suite
`crates/nod-server/tests/chat_verification.rs`, modelled on
[route_strictness.rs](../../crates/nod-server/tests/route_strictness.rs)
(one `#[ignore]` suite function, `TEST_DATABASE_URL` pool, unique
owner per case via `db::initialize_database`). Two levels, both
required:

- **Service level:** call the new accept service directly with a
  fake `submitPayment` closure (call log + gate), a fixed-key
  `CheckedKeyStore`, and direct SQL seeding (thread, waiting
  credentials turn, pending `vault_payments` row, bound question).
  This is where attempt-cap, cancellation, and key-failure cases
  are deterministic.
- **HTTP level:** `POST /api/messages` through `router(state)` with
  real `Payments` over a fake `PaymentBrowser` (fill captures
  entered codes; presenter/resume fakes), mirroring the payment
  fixtures in `tests/phase4_runtime.rs`. This proves routing,
  response shape, and no-code-in-response.

Fixture discipline: wipe per case with
`DELETE FROM chat_verification_submissions; DELETE FROM
messages; DELETE FROM vault_payments; DELETE FROM turns; DELETE
FROM threads` for the test owner (upstream `reset()`), and use a
distinctive code (`7395`) that collides with no amount/date/id in
seeded rows. A card must be seeded through the vault helpers so
`Payments::cards()` finds it; a missing card is itself case T4c.

| ID | Case (prompt name) | Decisive assertions |
|---|---|---|
| T1 | match masks | Hold `submitPayment` open: DB message text == pending constant; duplicate during entry → 200 `verificationStatus=pending`. Release: response `messageText` == masked constant, `verificationStatus=submitted`, DB text == masked, fill log == `[code]` once |
| T2 | wrong code counts attempt | Fake returns unavailable/not-entered. Distinct `clientMessageId`, code A → calls `[A]`, submissions for request == 1. Code B (new id) → calls `[A,B]`, count == 2. Payment still `pending` |
| T3 | exceeds attempts expires | Third distinct code C → calls == 3; payment flipped `superseded`. Fourth code D (even the "correct" one) with id → 409 `unavailableMessage`, calls stay 3, no new submission row |
| T4 | expired request 409 | (a) payment `superseded`; (b) turn superseded by a newer succeeded turn (upstream expired test); (c) card version bumped/removed. Code + id → 409 `unavailableMessage`, calls 0, no message/submission rows. Code-like without id on (b) → 409 `securityCodeOnly`; ordinary invoice question → 200 |
| T5 | other-owner 409 | Seed owner1 pending. Owner2 submits victim id + any code → 409 `unavailableMessage` (identical to unknown id), calls 0, owner2 has no message/submission rows, owner1 payment still `pending`; then owner1 correct code → 200 |
| T6 | ordinary text with id still 409 | Prose text + real pending id → 409 `securityCodeOnly`, message/turn counts unchanged, calls 0. Prose + random id → 409 as today (route_strictness pin preserved, message asserted) |
| T7 | no code in log/response | After T1/T5/failure cases: response and error body strings, tracing buffer (installed once in this test binary via `try_init` with an in-memory writer; suite runs sequentially in one test fn), and a DB union scan (`messages.text`, `turns.prompt`, `vault_payments.fields::text||status`, submission rows, activity task/reason) contain no `7395`. Failure-presentation log entries contain only `{threadId, kind, verification}` — no code, no downstream error text |
| T8 | replay after success | Same `clientMessageId` + same code (and the `code + "."` variant) → 200 deep-equal body, calls == 1, exactly one user message. Same id + different code → 409 already-in-use, calls == 1 |
| T9 | cross-thread / cross-bot binding | `threadId` pin of another thread → 409 reset text. Payment turn `bot_id=B`, submit without `botId` → 409 "chat that asked for it", calls 0; with `botId=B` → 200, calls 1 |
| T10 | ambiguous pending | Two pending payments matching one code → 409 more-than-one text, calls 0, no submission rows |
| T11 | fingerprint key unavailable | Failing key store → 503 constant, error contains neither code nor store error text, zero message/submission rows, no ordinary fall-through. Restore key: same `clientMessageId` succeeds (calls 1); failing store again on replay → 503, calls stay 1 |
| T12 | wrapped vs ordinary preserved | While pending: unrelated numbered prose → 200 ordinary persisted verbatim; wrapped codes (`my code is 1234`, `O código é 739`) → 409 and body excludes submitted text; bare code with nothing pending and nothing recent → 200 ordinary, fill log unchanged |
| T13 | question-answer screen (ordering risk, §8) | Bare code + `questionAnswer{custom:true}` replying to the payment question → 409, no message/turn row. Exact visible `choiceIds` selection → ordinary per the rule the implementer lands; pin it either way, never leave untested |

Must stay green unchanged: `route_strictness_suite` (409 no-match,
400 exclusions), payments unit tests
`verification_classification` / `security_code_extraction`
(payments.rs 1981-2050), and the phase4 payment stop/enter tests.
No existing assertion is weakened by this design; T6 only
strengthens the route_strictness 409 with its exact message.

Verification commands (resource guard from README plus the task
guard: load1m < 40 and free disk ≥ 8 GB, recheck loop; never start
or stop containers):

```bash
export CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod
cargo test -p nod-server --locked --lib -- verification_classification security_code_extraction
cargo test -p nod-server --locked --test chat_verification -- --ignored
cargo test -p nod-server --locked --test route_strictness -- --ignored
cargo fmt --all --check
cargo clippy -p nod-server --all-targets --locked -- -D warnings
```

## 10. Implementing slice: owned files

- New: `crates/nod-server/src/chat_verification.rs` (service,
  constants, fingerprint, reserve/finalize, attempt cap, binding).
- `crates/nod-server/src/lib.rs`: register module; replace the
  409 stub (1682-1694) with the accept call before the approvals
  block; extend `SubmitResponse` (§7).
- `crates/nod-server/src/vault.rs`: shared `pub(crate)`
  `hmac_sha256` (+ hex) extracted from traces.rs; `traces.rs`
  call-site update only.
- `crates/nod-server/src/thread.rs`: port `waitingTurnSql`
  fragment; call `bind_question` at credentials-question publish.
- `crates/nod-server/src/payments.rs`: at most a visibility change
  for `submit_code` callers; no behaviour change.
- `crates/nod-server/src/db.rs`: none required (tables exist);
  optional index on `chat_verification_submissions(request_id)`
  for the cap count.
- New tests: `crates/nod-server/tests/chat_verification.rs` (§9).

## 11. Unresolved at design time

1. Upstream `app.ts` submit ordering for `questionAnswer` vs
   screening (T13) — not opened in this slice.
2. Per-request cancellation signal in Rust (see §8).
3. Production `present` hook for `verification_failure`:
   `Payments` has a presenter for payment requests but no
   verification-failure hook exists in `AppState` today; the
   implementer wires an optional closure over the thread
   presenter or records it as a gap beside the audio gap. The
   accept service must treat a present failure as non-fatal
   (upstream catches and continues) and never pass it text/code.
4. Whether the attempt cap (§4) is accepted by the coordinator as
   a recorded divergence, or dropped to pure upstream parity
   (exactly-once claim only). T2/T3 are written for the capped
   design; under pure parity T2 becomes "first code consumes;
   second distinct code cannot enter" and T3 is deleted — the
   coordinator must pick one before implementation.
5. Base-commit lockfile drift found while baselining this design:
   at `705df8b`, committed `Cargo.lock` records workspace crates at
   1.36.9 while `Cargo.toml` is 1.36.10, so every `cargo test
   --locked` on a clean checkout fails before compiling ("cannot
   update the lock file ... because --locked was passed"). The
   implementing slice must sync the lock (coordinator version
   bump) before its `--locked` gate means anything; baseline runs
   for this design used the synced lock already present in the
   main checkout (unit tests) and `--offline` in a clean worktree
   (ignored suite), never a hand-edited lock. Baseline evidence
   for this design: the two classifier unit tests passed (2
   passed) with the synced lock. The ignored `route_strictness`
   suite could not be brought to a decisive result in this wave:
   one run was broken by the shared target directory being
   cleaned mid-build by a parallel lane, and the isolated-target
   retry died at `cargo_exit=101` with "No space left on device"
   while free disk swung between 0G and 36G under wave load. The
   implementing slice must re-run it green before changing the
   409 pin; no claim is made here that it passed.

