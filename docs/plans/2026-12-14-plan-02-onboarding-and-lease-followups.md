# Plan 02: 1.36.9 Onboarding Review & Job-Lease Test Follow-ups

- **Dev mode:** `mvp`
- **Status:** `ready`
- **Written:** `2026-12-14`
- **Backlog items closed:** `BACKLOG.md` lines 14–19 (6 items: `I1`, `M1`, `M2`, `I5`, `I6`, and `1.36.9 gate` flaky test)
- **Review source:** [../reviews/2026-12-14-1.36.9-review.md](../reviews/2026-12-14-1.36.9-review.md)

## Execution Order

Run **Slice 2A** and **Slice 2B** sequentially (both edit `crates/nod-server/tests/phase1.rs`), or edit non-overlapping line ranges carefully and verify together.

---

## Slice 2A: 1.36.9 Onboarding Follow-ups (`I1`, `M1`, `M2`, `I5`, `I6`)

- **Owned files:**
  - `crates/nod-server/src/account.rs`
  - `crates/nod-server/src/ledger.rs` (only if reading `NEW_OWNER_MONTHLY_USD`, already `pub const` at line 15)
  - `crates/nod-server/tests/phase1.rs` (lines `399-450` and `6201-6358`)

- **Exact changes (all design choices locked):**
  1. **`I5` — Remove duplicate spending-limit constant:**
     - Delete `const NEW_OWNER_MONTHLY_USD: i32 = 200;` at `account.rs:646`.
     - In `complete_onboarding_on_conn` (`account.rs:690-696`), bind `crate::ledger::NEW_OWNER_MONTHLY_USD` (`ledger.rs:15`, `f64 = 200.0`) into `spending_limits(owner_id, monthly_usd)` (column type is `double precision`).
  2. **`M1` — Reject `null` for `theme`, `usageData`, and `traces` in `PATCH /api/account`:**
     - In `check_account_patch` (`account.rs:651-669`), reject `Value::Null` for `"theme"`, `"usageData"`, and `"traces"` with `400 Bad Request` (e.g., `return Err(format!("{key} must not be null."))`) instead of letting `str_field`/`bool_field` (`account.rs:350-364`) silently treat `null` as `None`.
     - **Locked decision:** Keep `usageData: true` and `traces: true` returning `200` while clamped to `false` (`account.rs:734-743`), preserving the no-upstream-sharing invariant and existing test `legacy_sharing_normalized_and_spies_silent` (`phase1.rs:5014`).
  3. **`M2` — Greet by connected Gmail `account_name`:**
     - Fix the inaccurate comment at `account.rs:818`.
     - Add helper `async fn owner_greeting_name(state: &AppState) -> Option<String>` in `account.rs`: if `let Some(integrations) = state.integrations.as_ref()`, call `integrations.list().await` (`crates/nod-server/src/integrations.rs:773`), find the first connected Gmail row (`provider == "gmail"` or slug matching Gmail, `status == "connected"`), and return its non-empty trimmed `account_name`.
     - Pass `owner_greeting_name(&state).await.as_deref()` into `service.complete(...)` in `welcome` (`account.rs:823`).
  4. **`I1` — Trigger greeting on `PATCH /api/account` onboarding completion:**
     - In `patch_account` (`account.rs:759`, immediately after `tx.commit().await?`):
       ```rust
       if completes_now
           && model_usable(&state)
           && let Some(service) = state.onboarding_suggestions.clone()
       {
           let name = owner_greeting_name(&state).await;
           if let Err(error) = service.complete(name.as_deref()).await {
               tracing::warn!(%error, "could not write onboarding greeting on account patch");
           }
       }
       ```
     - Note `OnboardingSuggestions::complete` (`crates/nod-server/src/onboarding_suggestions.rs:953-997`) acquires `thread:<owner>`, claims `greeted_at IS NULL`, and is idempotent, so a subsequent `POST /api/account/welcome` remains safe and will not duplicate the greeting.
  5. **`I6` — Fill all onboarding test gaps in `crates/nod-server/tests/phase1.rs`:**
     - Update `http_account_and_preferences_flow` (`phase1.rs:420-430`) to also assert `400` for `r#"{"theme":null}"#`, `r#"{"usageData":null}"#`, and `r#"{"traces":null}"#`.
     - Extend `finishing_onboarding_opens_a_greeted_chat` (`phase1.rs:6201-6358`) and/or add dedicated tests covering:
       1. Owner removes the spending limit (`PUT /api/trust/limit` with `monthlyUsd: null`, deleting the `spending_limits` row per `ledger.rs:252-261`), then re-PATCHes `{"onboardingCompleted": true}` -> limit stays removed (proves first-completion-only seeding, distinguishing it from `ON CONFLICT DO NOTHING` on repeat runs).
       2. `POST /api/account/welcome` with non-empty JSON body (e.g. `{"extra":1}`) -> `400 Bad Request`.
       3. `POST /api/account/welcome` after setup when no usable model is connected -> `200 {"ok": true}` and no greeting message created.
       4. Onboarding completion when a `spending_limits` row already exists (e.g. pre-seeded `50.0`) -> existing limit is preserved (`50.0`, not overwritten with `200.0`).
       5. Greeting is written on `PATCH /api/account` (`{"onboardingCompleted": true}`) even if `/api/account/welcome` is never called, and uses the connected Gmail `account_name` when present.

- **Verification:**
  ```bash
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server --test phase1 finishing_onboarding_opens_a_greeted_chat -- --ignored
  CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
    cargo test --locked -p nod-server --test phase1 http_account_and_preferences_flow -- --ignored
  ```

---

## Slice 2B: Job-Lease Test Clock-Step Resilience (`1.36.9 gate`)

- **Owned files:**
  - `crates/nod-server/tests/phase1.rs` (lines `5717-5769` ONLY)

- **Background (already audited):**
  - `running_job_renews_beyond_original_expiry` (`phase1.rs:5717-5769`) failed once in the `1.36.9` gate at line `5735` (`assertion failed: now > original_expiry`).
  - `jobs::claim_next` (`crates/nod-server/src/jobs.rs:512-533`) stamps `started_at` with `OffsetDateTime::now_utc()` (wall clock), while the test slept once on Tokio's monotonic timer (`tokio::time::sleep`) and asserted `OffsetDateTime::now_utc() > original_expiry` (wall clock). On WSL2 under load, wall-clock adjustments can step `now_utc()` slightly behind the monotonic sleep.
  - All 6 sibling lease tests (`phase1.rs:5529-5595`, `5659-5688`, `5692-5713`, `5773-5834`, `5838-5870`, and `jobs.rs:761-781`) were audited and do **not** share this single-shot wall-clock assertion flaw — leave them untouched.

- **Exact changes (`phase1.rs:5730-5736`):**
  - Replace the single-shot sleep + `assert!(now > original_expiry);` with a loop polling the wall clock until it passes `original_expiry`:
    ```rust
    let original_expiry =
        job.started_at.unwrap() + time::Duration::seconds(i64::from(JOB_TEST_LEASE_SECS));
    let mut now = OffsetDateTime::now_utc();
    while now <= original_expiry {
        let remaining_ms = (original_expiry - now).whole_milliseconds();
        let wait_ms = (remaining_ms.max(0) as u64).clamp(25, 200) + 10;
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        now = OffsetDateTime::now_utc();
    }
    ```
    (The outer `tokio::time::timeout(Duration::from_secs(10), ...)` at line `5752` bounds the loop if time stalls completely.)

- **Verification:**
  ```bash
  for i in 1 2 3 4 5; do
    CARGO_INCREMENTAL=0 TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod \
      cargo test --locked -p nod-server --test phase1 running_job_renews_beyond_original_expiry -- --ignored || exit 1
  done
  ```
  Then run the full standard gate in [README.md](README.md).

---

## Stop / Escalate If

- `Integrations::list` requires a vault unlock or additional state not initialized in `phase1.rs` test fixtures (check `AppState` test builder in `phase1.rs` first; handle `None` gracefully).
- `running_job_renews_beyond_original_expiry` fails on `reclaim_expired(...) == 0` or `job.state == "active"` rather than the clock check (that would indicate a real renewal bug in `jobs.rs`).
