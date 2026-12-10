//! Integration identity checkpoint flow test.
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test integration_identity -- --ignored`

use nod_ports::IntegrationIdentityCheckpoint as _;
use nod_server::integration_identity::IntegrationIdentityCheckpointDb;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn checkpoint_read_commit_and_change_detection() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("identity-test-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize full schema");

    let checkpoint = IntegrationIdentityCheckpointDb::new(pool.clone(), owner.clone());
    assert_eq!(checkpoint.read().await.expect("read empty"), None);

    checkpoint.commit("key-a").await.expect("first commit");
    assert_eq!(
        checkpoint.read().await.expect("read committed"),
        Some("key-a".to_string())
    );

    // Re-committing the same key is idempotent.
    checkpoint.commit("key-a").await.expect("same-key commit");
    assert_eq!(
        checkpoint.read().await.expect("read after recommit"),
        Some("key-a".to_string())
    );

    // A different key is a changed identity: rejected, stored key kept.
    let error = checkpoint
        .commit("key-b")
        .await
        .expect_err("changed key must be rejected");
    assert!(error.contains("changed"), "unexpected error: {error}");
    assert_eq!(
        checkpoint.read().await.expect("read after rejection"),
        Some("key-a".to_string())
    );

    // Owner isolation: another owner sees nothing.
    let other = IntegrationIdentityCheckpointDb::new(pool.clone(), format!("{owner}-other"));
    assert_eq!(other.read().await.expect("other owner read"), None);

    // The checkpoint recreates its table on first use.
    sqlx::query("DROP TABLE integration_identities")
        .execute(&pool)
        .await
        .expect("drop table");
    let recreated = IntegrationIdentityCheckpointDb::new(pool.clone(), owner.clone());
    assert_eq!(recreated.read().await.expect("recreated read"), None);
    recreated
        .commit("key-c")
        .await
        .expect("commit after recreate");
    assert_eq!(
        recreated.read().await.expect("read after recreate"),
        Some("key-c".to_string())
    );
}
