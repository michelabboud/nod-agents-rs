//! Phase 4 Slice 1 runtime flow tests (plan §2.4 Tier 2).
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test phase4_runtime -- --ignored`
//! No live model calls: scripted fake `Agent`s only, injected
//! through the same `execute_claimed` entry the worker calls.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use nod_ports::{
    Agent, AgentError, AgentOutcome, HistoryMessage, ModelFailure, ModelFailureKind, TurnRequest,
};
use nod_runtime::registry::TurnRegistry;
use nod_server::events::EventBus;
use nod_server::thread::{self, ClaimedTurn};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use uuid::Uuid;

struct FixedAgent(String);

#[async_trait::async_trait]
impl Agent for FixedAgent {
    async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        Ok(AgentOutcome::succeeded(self.0.clone(), None))
    }
}

/// Hangs until its cancel token fires, then answers late — the late
/// answer must never be written (fence + status guard).
struct HangingAgent;

#[async_trait::async_trait]
impl Agent for HangingAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        request.cancel.cancelled().await;
        Ok(AgentOutcome::succeeded("late reply", None))
    }
}

/// Always fails with a transient provider failure.
struct AlwaysTransientAgent;

#[async_trait::async_trait]
impl Agent for AlwaysTransientAgent {
    async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        Ok(AgentOutcome::failed(ModelFailure::new(
            ModelFailureKind::RateLimited,
            Some(429),
        )))
    }
}

/// Captures (history, user_text) per call for loader assertions.
type CapturedCall = (Vec<HistoryMessage>, String);

struct CapturingAgent {
    seen: Arc<Mutex<Vec<CapturedCall>>>,
}

#[async_trait::async_trait]
impl Agent for CapturingAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        self.seen
            .lock()
            .expect("capture lock")
            .push((request.history.clone(), request.user_text.clone()));
        Ok(AgentOutcome::succeeded("captured reply", None))
    }
}

async fn setup(owner_prefix: &str) -> (PgPool, String) {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
    let pool = PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect to disposable Postgres");
    let owner = format!("{owner_prefix}-{}", Uuid::new_v4());
    nod_server::db::initialize_database(&pool, &owner)
        .await
        .expect("initialize schema");
    (pool, owner)
}

fn harness() -> (Arc<TurnRegistry>, EventBus, Arc<Notify>, Arc<AtomicBool>) {
    (
        Arc::new(TurnRegistry::new()),
        EventBus::new(),
        Arc::new(Notify::new()),
        Arc::new(AtomicBool::new(false)),
    )
}

async fn status_of(pool: &PgPool, turn_id: Uuid) -> String {
    let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
        .bind(turn_id)
        .fetch_one(pool)
        .await
        .expect("read turn status");
    status
}

async fn assistant_texts(pool: &PgPool, owner: &str, turn_id: Uuid) -> Vec<String> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT text FROM messages WHERE owner_id = $1 AND turn_id = $2 AND role = 'assistant' \
         ORDER BY created_at, id",
    )
    .bind(owner)
    .bind(turn_id)
    .fetch_all(pool)
    .await
    .expect("read assistant rows");
    rows.into_iter().map(|(text,)| text).collect()
}

async fn submit_and_claim(pool: &PgPool, owner: &str, text: &str) -> (Uuid, ClaimedTurn) {
    let outcome = thread::submit_user_message(pool, owner, text, None, None, 0)
        .await
        .expect("submit turn");
    let claimed = thread::claim_turns(pool, owner, outcome.thread_id)
        .await
        .expect("claim turn");
    assert_eq!(claimed.len(), 1);
    (
        outcome.thread_id,
        claimed.into_iter().next().expect("one claim"),
    )
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn success_settles_with_assistant_row_and_fence_bump() {
    let (pool, owner) = setup("phase4-success").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "hello runtime").await;
    let (registry, events, wake, shutdown) = harness();
    let agent: Arc<dyn Agent> = Arc::new(FixedAgent("real reply".to_string()));

    let outcome = thread::execute_claimed(
        &pool,
        &owner,
        &claimed,
        Some(agent.clone()),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("execute claimed");
    assert!(outcome.settled);
    assert!(!outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    let (fence_token, lease_is_null): (i32, bool) =
        sqlx::query_as("SELECT fence_token, lease_expires_at IS NULL FROM turns WHERE id = $1")
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .expect("read fence");
    assert_eq!(fence_token, claimed.fence_token + 1);
    assert!(lease_is_null);
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["real reply".to_string()]
    );
    let mut turn_events: Vec<(String, String)> = sqlx::query_as(
        "SELECT type, summary FROM turn_events WHERE turn_id = $1 ORDER BY created_at, id",
    )
    .bind(claimed.id)
    .fetch_all(&pool)
    .await
    .expect("read turn events");
    turn_events.sort();
    assert_eq!(
        turn_events,
        vec![
            ("final".to_string(), "succeeded".to_string()),
            ("started".to_string(), "started".to_string()),
        ]
    );
    assert!(
        registry.live_fences().is_empty(),
        "unregistered after settle"
    );

    // Second settle with the stale claim is refused without writes.
    let again = thread::execute_claimed(
        &pool,
        &owner,
        &claimed,
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("second execute is a no-op");
    assert!(!again.settled && !again.requeued);
    assert_eq!(assistant_texts(&pool, &owner, claimed.id).await.len(), 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stop_during_hang_cancels_without_assistant_row() {
    let (pool, owner) = setup("phase4-stop").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "hang please").await;
    let (registry, events, wake, shutdown) = harness();
    let agent: Arc<dyn Agent> = Arc::new(HangingAgent);

    let exec_pool = pool.clone();
    let exec_owner = owner.clone();
    let exec_claimed = claimed.clone();
    let exec_registry = registry.clone();
    let exec_events = events.clone();
    let exec_wake = wake.clone();
    let exec_shutdown = shutdown.clone();
    let handle = tokio::spawn(async move {
        thread::execute_claimed(
            &exec_pool,
            &exec_owner,
            &exec_claimed,
            Some(agent),
            &exec_registry,
            &exec_events,
            &exec_wake,
            &exec_shutdown,
        )
        .await
    });

    // Wait until the executor is registered, then stop: DB cancel
    // plus registry abort in the same operation.
    for _ in 0..100 {
        if registry.token(claimed.id).is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(registry.token(claimed.id).is_some(), "turn registered");
    let cancelled = thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
        .await
        .expect("stop thread");
    assert_eq!(cancelled, 1);

    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("executor finishes after stop")
        .expect("executor task panics")
        .expect("execute claimed");
    assert!(!outcome.settled, "stop already settled the turn");
    assert_eq!(status_of(&pool, claimed.id).await, "cancelled");
    assert!(
        assistant_texts(&pool, &owner, claimed.id).await.is_empty(),
        "late model answer wrote no assistant row"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn live_turn_lease_is_renewed_by_sweep_from_registry_snapshot() {
    let (pool, owner) = setup("phase4-live").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "live turn").await;
    // Force the lease expired, then register the turn as live: the
    // sweep must renew instead of failing it.
    sqlx::query("UPDATE turns SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(claimed.id)
        .execute(&pool)
        .await
        .expect("expire lease");
    let registry = TurnRegistry::new();
    registry.register(claimed.id, thread_id, claimed.fence_token);

    let swept = thread::sweep_expired_turns(&pool, &owner, false, &registry.live_fences())
        .await
        .expect("sweep");
    assert_eq!(swept, 0);
    assert_eq!(status_of(&pool, claimed.id).await, "running");
    let (lease_ahead,): (bool,) =
        sqlx::query_as("SELECT lease_expires_at > now() FROM turns WHERE id = $1")
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .expect("read lease");
    assert!(lease_ahead, "sweep renewed the live lease");

    sqlx::query("UPDATE turns SET status = 'cancelled', finished_at = now() WHERE id = $1")
        .bind(claimed.id)
        .execute(&pool)
        .await
        .expect("cleanup fixture");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn transient_failure_requeues_exactly_once_then_fails() {
    let (pool, owner) = setup("phase4-retry").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "retry me once").await;
    let (registry, events, wake, shutdown) = harness();
    let agent: Arc<dyn Agent> = Arc::new(AlwaysTransientAgent);

    let first = thread::execute_claimed(
        &pool,
        &owner,
        &claimed,
        Some(agent.clone()),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("first execute requeues");
    assert!(first.requeued && !first.settled);
    let (status, retry_count): (String, i32) =
        sqlx::query_as("SELECT status, retry_count FROM turns WHERE id = $1")
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .expect("read requeued turn");
    assert_eq!(status, "queued");
    assert_eq!(retry_count, 1);
    let (retry_events,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM turn_events WHERE turn_id = $1 AND type = 'retry'")
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .expect("count retry events");
    assert_eq!(retry_events, 1);

    // The 2 s retry delay would block the claim rule; make it due.
    sqlx::query("UPDATE turns SET start_after = now() WHERE id = $1")
        .bind(claimed.id)
        .execute(&pool)
        .await
        .expect("make retry due");
    let reclaimed = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("reclaim retried turn");
    assert_eq!(reclaimed.len(), 1);

    let second = thread::execute_claimed(
        &pool,
        &owner,
        &reclaimed[0],
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("second execute fails");
    assert!(second.settled && !second.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "failed");
    let (error,): (Option<String>,) = sqlx::query_as("SELECT error FROM turns WHERE id = $1")
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .expect("read failure error");
    assert_eq!(error.as_deref(), Some("rate_limited (429)"));
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec![thread::MODEL_FAILURE_TEXT.to_string()]
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn unconfigured_agent_fails_closed_with_placeholder() {
    let (pool, owner) = setup("phase4-unconfigured").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "no model here").await;
    let (registry, events, wake, shutdown) = harness();

    let outcome = thread::execute_claimed(
        &pool, &owner, &claimed, None, &registry, &events, &wake, &shutdown,
    )
    .await
    .expect("execute claimed without agent");
    assert!(outcome.settled);
    assert_eq!(status_of(&pool, claimed.id).await, "failed");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec![thread::AGENT_UNAVAILABLE_TEXT.to_string()]
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn history_is_chronological_and_excludes_the_source_message() {
    let (pool, owner) = setup("phase4-history").await;
    let (registry, events, wake, shutdown) = harness();

    let (_t, first_claim) = submit_and_claim(&pool, &owner, "first question").await;
    let first_agent: Arc<dyn Agent> = Arc::new(FixedAgent("first answer".to_string()));
    let first = thread::execute_claimed(
        &pool,
        &owner,
        &first_claim,
        Some(first_agent),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("first execute");
    assert!(first.settled);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (_t2, second_claim) = submit_and_claim(&pool, &owner, "second question").await;
    let capturing: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let second = thread::execute_claimed(
        &pool,
        &owner,
        &second_claim,
        Some(capturing),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("second execute");
    assert!(second.settled);

    let seen = seen.lock().expect("capture lock");
    assert_eq!(seen.len(), 1);
    let (history, user_text) = &seen[0];
    assert_eq!(user_text, "second question");
    assert_eq!(
        *history,
        vec![
            HistoryMessage::user("first question"),
            HistoryMessage::assistant("first answer"),
        ]
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn worker_loop_settles_submitted_turn_without_direct_execute() {
    let (pool, owner) = setup("phase4-worker").await;
    let (registry, events, wake, shutdown) = harness();
    let factory: thread::AgentFactory = {
        let text = "worker reply".to_string();
        Arc::new(move || Some(Arc::new(FixedAgent(text.clone())) as Arc<dyn Agent>))
    };
    let worker_pool = pool.clone();
    let worker_owner = owner.clone();
    let worker_events = events.clone();
    let worker_wake = wake.clone();
    let worker_shutdown = shutdown.clone();
    let worker_registry = registry.clone();
    let handle = tokio::spawn(async move {
        thread::run_worker(
            worker_pool,
            worker_owner,
            worker_events,
            worker_wake,
            worker_shutdown,
            worker_registry,
            factory,
        )
        .await
    });

    let submitted = thread::submit_user_message(&pool, &owner, "via worker", None, None, 0)
        .await
        .expect("submit for worker");
    wake.notify_waiters();

    let mut status = String::new();
    for _ in 0..100 {
        status = status_of(&pool, submitted.turn_id).await;
        if status == "succeeded" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
    wake.notify_waiters();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle).await;

    assert_eq!(status, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, submitted.turn_id).await,
        vec!["worker reply".to_string()]
    );
}
