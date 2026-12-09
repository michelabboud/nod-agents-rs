//! Phase 1a disposable-database flow test.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test phase1 -- --ignored`
//! The database must be disposable — the test creates the core schema
//! and inserts synthetic rows under a random owner id.

use nod_server::thread::{self, IntakeError};
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn intake_claim_settle_and_replay() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("phase1-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");
    // Idempotent: a second run (restart) must also succeed.
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize is idempotent");
    let (table_count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
            .fetch_one(&pool)
            .await
            .expect("count tables");
    assert!(
        table_count >= 54,
        "expected the complete schema (>=54 tables), got {table_count}"
    );
    for spot in [
        "approvals",
        "tasks",
        "schedules",
        "vault_entries",
        "model_usage",
        "app_connections",
        "channel_outbox",
        "proactive_issues",
        "feedback_submissions",
        "first_briefs",
    ] {
        let (exists,): (bool,) = sqlx::query_as(
            "SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename=$1)",
        )
        .bind(spot)
        .fetch_one(&pool)
        .await
        .expect("spot-check table");
        assert!(exists, "missing table {spot}");
    }
    let client_id = Uuid::new_v4();

    let outcome =
        thread::submit_user_message(&pool, &owner, "hello phase1", Some(client_id), None, 0)
            .await
            .expect("submit with zero burst");
    let thread_id = outcome.thread_id;

    // Idempotent replay: same client id + same text returns the same turn.
    let replay =
        thread::submit_user_message(&pool, &owner, "hello phase1", Some(client_id), None, 0)
            .await
            .expect("replay succeeds");
    assert_eq!(replay.turn_id, outcome.turn_id);

    // Same client id with different text is a 409-class conflict.
    let conflict =
        thread::submit_user_message(&pool, &owner, "different", Some(client_id), None, 0)
            .await
            .expect_err("conflicting replay must fail");
    assert!(matches!(conflict, IntakeError::Conflict(_)));

    // Claim: exactly the one queued turn, fence advanced to 1.
    let claimed = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim succeeds");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, outcome.turn_id);
    assert_eq!(claimed[0].fence_token, 1);

    // A second claim finds nothing while the first is running.
    let again = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("second claim succeeds");
    assert!(again.is_empty());

    // Stub execution settles fenced: failed + failure message present.
    assert!(
        thread::execute_claimed_stub(&pool, &owner, &claimed[0])
            .await
            .expect("stub execution settles")
    );
    // Fenced out on a second settle attempt with the stale token.
    assert!(
        !thread::execute_claimed_stub(&pool, &owner, &claimed[0])
            .await
            .expect("second settle is a no-op")
    );

    let (thread_id2, messages) = thread::state_messages(&pool, &owner)
        .await
        .expect("state reads back");
    assert_eq!(thread_id2, thread_id);
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].text, "hello phase1");
    assert_eq!(messages[1].role, "assistant");
    assert!(messages[1].text.contains("Phase 4"));

    // Stop cancels a freshly queued turn.
    let queued = thread::submit_user_message(&pool, &owner, "stop me", None, None, 0)
        .await
        .expect("submit queued");
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(queued.turn_id)
        .fetch_one(&pool)
        .await
        .expect("read status");
    assert_eq!(status, "queued");
    let cancelled = thread::stop_thread(&pool, &owner).await.expect("stop");
    assert_eq!(cancelled, 1);
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(queued.turn_id)
        .fetch_one(&pool)
        .await
        .expect("read status");
    assert_eq!(status, "cancelled");

    // Stranded-at-startup: a running turn left by a previous process is
    // failed with the closed/restarted interruption cause.
    let stranded_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'stranded', 'running', 3, now() + interval '60 seconds')",
    )
    .bind(stranded_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert stranded");
    assert_eq!(
        thread::fail_stranded_at_startup(&pool, &owner)
            .await
            .expect("fail stranded"),
        1
    );
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(stranded_id)
        .fetch_one(&pool)
        .await
        .expect("read stranded status");
    assert_eq!(status, "failed");

    // Lease sweep: expired lease with no live executor fails interrupted.
    let expired_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'expired', 'running', 1, now() - interval '1 second')",
    )
    .bind(expired_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert expired");
    assert_eq!(
        thread::sweep_expired_turns(&pool, &owner, false, &std::collections::HashMap::new(),)
            .await
            .expect("sweep expired"),
        1
    );

    // Live executor renews instead of failing.
    let live_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, prompt, status, fence_token, lease_expires_at) \
         VALUES($1, $2, $3, $3, 'user', 'live', 'running', 5, now() - interval '1 second')",
    )
    .bind(live_id)
    .bind(&owner)
    .bind(thread_id)
    .execute(&pool)
    .await
    .expect("insert live");
    let mut live = std::collections::HashMap::new();
    live.insert(live_id, 5);
    assert_eq!(
        thread::sweep_expired_turns(&pool, &owner, false, &live)
            .await
            .expect("sweep renews live"),
        0
    );
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(live_id)
        .fetch_one(&pool)
        .await
        .expect("read live status");
    assert_eq!(status, "running");
    // Cleanup so later claims are unaffected.
    sqlx::query("UPDATE turns SET status='cancelled', finished_at=now() WHERE id=$1")
        .bind(live_id)
        .execute(&pool)
        .await
        .expect("cancel live fixture");

    // Read-only retry requeue: side-effect-free claimed turn requeues
    // once with a retry event; a second attempt is refused.
    let retry_submit = thread::submit_user_message(&pool, &owner, "retry me", None, None, 0)
        .await
        .expect("submit retry fixture");
    let claimed_retry = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim retry fixture");
    assert_eq!(claimed_retry.len(), 1);
    let retry_at = thread::requeue_read_only_retry(
        &pool,
        &owner,
        thread_id,
        retry_submit.turn_id,
        Some(claimed_retry[0].fence_token),
        "offline (ETIMEDOUT)",
    )
    .await
    .expect("requeue retry");
    assert!(retry_at.is_some());
    let (status, retry_count): (String, i32) =
        sqlx::query_as("SELECT status, retry_count FROM turns WHERE id = $1")
            .bind(retry_submit.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read retry status");
    assert_eq!(status, "queued");
    assert_eq!(retry_count, 1);
    let refused = thread::requeue_read_only_retry(
        &pool,
        &owner,
        thread_id,
        retry_submit.turn_id,
        None,
        "again",
    )
    .await
    .expect("second requeue refused gracefully");
    assert!(refused.is_none());

    // Reconcile finds the due queued retry turn for its thread (make
    // its 2 s retry delay due first).
    sqlx::query("UPDATE turns SET start_after = now() WHERE id = $1")
        .bind(retry_submit.turn_id)
        .execute(&pool)
        .await
        .expect("make retry due");
    let due = thread::reconcile_queued_turns(&pool, &owner)
        .await
        .expect("reconcile");
    assert!(due.contains(&thread_id));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_account_and_preferences_flow() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("account-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");

    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = nod_server::router(state);

    async fn call(
        app: &axum::Router,
        method: Method,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        let request = builder
            .body(Body::from(body.unwrap_or_default().to_string()))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }

    // Session defaults for a missing row: usageData true, revision 1.
    let (status, body) = call(&app, Method::GET, "/api/session", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["usageData"], true);
    assert_eq!(body["usageDataRevision"], 1);
    assert_eq!(body["theme"], "system");
    assert_eq!(body["onboardingCompleted"], false);
    assert_eq!(body["preferences"]["quietStart"], "22:00");
    assert_eq!(body["preferences"]["proactivePaused"], true);

    // Invalid quiet time is a 400 with the field named.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"quietStart":"24:00"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("quietStart"));

    // Valid patch persists and reads back.
    let (status, body) = call(
        &app,
        Method::PATCH,
        "/api/preferences",
        Some(r#"{"quietStart":"23:00","timeZone":"Europe/Paris"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["quietStart"], "23:00");
    assert_eq!(body["timeZone"], "Europe/Paris");
    let (status, body) = call(&app, Method::GET, "/api/session", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["preferences"]["quietStart"], "23:00");

    // Welcome flips onboardingCompleted; survey-seen records the survey.
    let (status, body) = call(&app, Method::POST, "/api/account/welcome", Some("{}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["onboardingCompleted"], true);
    let (status, body) = call(
        &app,
        Method::POST,
        "/api/account/survey-seen",
        Some(r#"{"survey":"onboarding-v1"}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["seenSurveys"], serde_json::json!(["onboarding-v1"]));

    // Sleep notice never shows in this build (desktop state is Phase 5).
    let (status, body) = call(&app, Method::GET, "/api/sleep-notice", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["show"], false);
}
