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
}
