//! Phase 4 Slice 1 runtime flow tests (plan §2.4 Tier 2).
//!
//! Ignored by default: needs a throwaway Postgres. Run with:
//! `TEST_DATABASE_URL=postgresql://nod:nod-local@127.0.0.1:54329/nod cargo test -p nod-server --test phase4_runtime -- --ignored`
//! No live model calls: scripted fake `Agent`s only, injected
//! through the same `execute_claimed` entry the worker calls.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nod_ports::ChannelProvider;
use nod_ports::speech::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechSynthesisOptions,
    SpeechUsageReporter,
};
use nod_server::channel_settings::{ChannelSettings, RebuildingApplyHook};
use nod_server::speech::{CancellationToken, SpeechRouter, SpeechService};
use nod_server::{AppState, router};
use tower::ServiceExt;

use nod_ports::agent::{SessionEntry, SessionMessage, SummarizeRequest, Summarizer};
use nod_ports::{
    Agent, AgentError, AgentOutcome, HistoryMessage, ModelFailure, ModelFailureKind, ToolCall,
    ToolDef, ToolExchange, ToolResult, TurnRequest, WaitingOutcome, WaitingReason,
};
use nod_runtime::registry::TurnRegistry;
use nod_runtime::tools::{ToolBindOptions, ToolRegistry, bind_tool_defs};
use nod_server::events::EventBus;
use nod_server::jobs;
use nod_server::schedules::{SCHEDULE_QUEUE, Schedules};
use nod_server::tasks::{CancelScope, EnqueueOptions, Tasks, ThreadTaskRuntime, TurnRef};
use nod_server::thread::{self, ClaimedTurn, SubmitUserMessageOptions};
use serde_json::json;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use uuid::Uuid;

struct TestDir(PathBuf);

impl TestDir {
    fn new(prefix: &str) -> Self {
        Self(std::env::temp_dir().join(format!("{prefix}-{}", Uuid::new_v4())))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!(
                "could not remove test directory {}: {error}",
                self.0.display()
            );
        }
    }
}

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

// An initializer waiting on an exclusive table lock can queue ahead of the
// probe, making pg_blocking_pids report the initializer instead of our row lock.
async fn begin_lock_barrier(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut tx = pool.begin().await.expect("barrier transaction");
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(nod_server::db::SCHEMA_INITIALIZATION_LOCK)
        .execute(tx.as_mut())
        .await
        .expect("keep schema initialization out of the lock barrier");
    tx
}

async fn wait_for_blocked_query(pool: &PgPool, blocker: i32, query_fragment: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity \
                 WHERE $1 = ANY(pg_blocking_pids(pid)) AND strpos(query, $2) > 0)",
            )
            .bind(blocker)
            .bind(query_fragment)
            .fetch_one(pool)
            .await
            .expect("inspect blocked query");
            if waiting {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("query reaches the deterministic lock barrier");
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

const STOP_NOTICE: &str = "This turn was stopped.";

fn assert_stop_entry(entries: &[SessionEntry], turn_id: Uuid) {
    let expected = SessionEntry::message(
        format!("turn-stopped:{turn_id}"),
        Some(turn_id),
        SessionMessage::assistant(STOP_NOTICE, Some("aborted")),
    );
    let notices: Vec<_> = entries
        .iter()
        .filter(|entry| entry.id == expected.id)
        .collect();
    assert_eq!(notices, [&expected]);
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
async fn stop_during_hang_records_the_notice_only_in_model_history() {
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
        "Stop leaves the chat without an assistant reply"
    );
    let (_, next) = submit_and_claim(&pool, &owner, "continue after Stop").await;
    let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
    assert_stop_entry(&loaded.entries, claimed.id);
    assert_eq!(
        ctx.history,
        [
            HistoryMessage::user("hang please"),
            HistoryMessage::assistant(STOP_NOTICE)
        ]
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
        vec![thread::MODEL_UNCONFIGURED_TEXT.to_string()]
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
        Arc::new(move || {
            Some(thread::TurnAgent {
                agent: Arc::new(FixedAgent(text.clone())),
                context_window: None,
            })
        })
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
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("worker shut down within 5s")
        .expect("worker task finished cleanly");

    assert_eq!(status, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, submitted.turn_id).await,
        vec!["worker reply".to_string()]
    );
}

// ---- Slice 2 intake parity (thread cores) -------------------------------

async fn enqueue_committed(
    pool: &PgPool,
    owner: &str,
    prompt: &str,
    options: &EnqueueOptions,
) -> Uuid {
    let mut tx = pool.begin().await.expect("begin enqueue tx");
    let id = thread::enqueue_turn_on_conn(&mut tx, owner, prompt, options)
        .await
        .expect("enqueue on conn");
    tx.commit().await.expect("commit enqueue tx");
    id
}

async fn turn_row(
    pool: &PgPool,
    turn_id: Uuid,
) -> (String, Uuid, bool, Option<Uuid>, bool, Option<String>) {
    sqlx::query_as(
        "SELECT status, session_id, background, parent_turn_id, proactive, prompt \
         FROM turns WHERE id = $1",
    )
    .bind(turn_id)
    .fetch_one(pool)
    .await
    .expect("read turn row")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn submit_replay_fingerprint_and_source_id() {
    let (pool, owner) = setup("phase4-submit-replay").await;
    let client_id = Uuid::new_v4();
    let options = SubmitUserMessageOptions {
        client_message_id: Some(client_id),
        display_text: Some("shown text".to_string()),
        audio_caption: Some("caption".to_string()),
        card_choice: true,
        ..SubmitUserMessageOptions::default()
    };
    let first =
        thread::submit_user_message_with_options(&pool, &owner, "hello intake", &options, 0)
            .await
            .expect("first submit");
    assert!(first.inserted);

    // Exact fingerprint replay returns the same turn, no insert.
    let replay =
        thread::submit_user_message_with_options(&pool, &owner, "hello intake", &options, 0)
            .await
            .expect("fingerprint replay");
    assert!(!replay.inserted);
    assert_eq!(replay.turn_id, first.turn_id);
    assert_eq!(replay.message_id, first.message_id);

    // Any fingerprint drift is a conflict.
    let mut drifted = SubmitUserMessageOptions {
        client_message_id: Some(client_id),
        display_text: Some("other shown".to_string()),
        audio_caption: Some("caption".to_string()),
        card_choice: true,
        ..SubmitUserMessageOptions::default()
    };
    let conflict =
        thread::submit_user_message_with_options(&pool, &owner, "hello intake", &drifted, 0)
            .await
            .expect_err("drifted fingerprint conflicts");
    assert!(matches!(conflict, thread::IntakeError::Conflict(_)));
    drifted.display_text = Some("shown text".to_string());
    drifted.card_choice = false;
    assert!(matches!(
        thread::submit_user_message_with_options(&pool, &owner, "hello intake", &drifted, 0).await,
        Err(thread::IntakeError::Conflict(_))
    ));

    // source_id replay: same source, different text still returns
    // the prior turn and inserts no second message.
    let sourced =
        thread::submit_user_message(&pool, &owner, "sourced text", None, Some("client-src-1"), 0)
            .await
            .expect("sourced submit");
    let sourced_replay = thread::submit_user_message(
        &pool,
        &owner,
        "completely different text",
        None,
        Some("client-src-1"),
        0,
    )
    .await
    .expect("source replay");
    assert!(!sourced_replay.inserted);
    assert_eq!(sourced_replay.turn_id, sourced.turn_id);
    assert_eq!(sourced_replay.message_id, sourced.message_id);
    let (message_count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND text = 'completely different text'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("count replay messages");
    assert_eq!(message_count, 0);

    // Stored display/caption/card fields round-trip on the row.
    let stored: (Option<String>, Option<String>, bool) = sqlx::query_as(
        "SELECT display_text, audio_caption, card_choice FROM messages WHERE id = $1",
    )
    .bind(first.message_id)
    .fetch_one(&pool)
    .await
    .expect("read stored message fields");
    assert_eq!(stored.0.as_deref(), Some("shown text"));
    assert_eq!(stored.1.as_deref(), Some("caption"));
    assert!(stored.2);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn submit_burst_chat_cleared_and_stop_snapshot() {
    let (pool, owner) = setup("phase4-submit-burst").await;

    // Burst window delays the plain main-session submit.
    let bursted = thread::submit_user_message(&pool, &owner, "burst me", None, None, 900)
        .await
        .expect("bursted submit");
    let (start_after,): (Option<time::OffsetDateTime>,) =
        sqlx::query_as("SELECT start_after FROM turns WHERE id = $1")
            .bind(bursted.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read start_after");
    let start_after = start_after.expect("burst sets start_after");
    assert!(start_after > time::OffsetDateTime::now_utc());

    // Reaction replies are burst-exempt.
    let reaction = thread::submit_user_message(
        &pool,
        &owner,
        "reaction reply",
        None,
        Some("reaction-reply:turn-1"),
        900,
    )
    .await
    .expect("reaction submit");
    let (start_after,): (Option<time::OffsetDateTime>,) =
        sqlx::query_as("SELECT start_after FROM turns WHERE id = $1")
            .bind(reaction.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read reaction start_after");
    assert_eq!(start_after, None);

    // Stopped arrival: cancelled/withdrawn turn, message still stored.
    let token = tokio_util::sync::CancellationToken::new();
    token.cancel();
    let stopped_options = SubmitUserMessageOptions {
        stop: Some(token),
        ..SubmitUserMessageOptions::default()
    };
    let stopped = thread::submit_user_message_with_options(
        &pool,
        &owner,
        "arrived too late",
        &stopped_options,
        900,
    )
    .await
    .expect("stopped submit");
    let (status, withdrawn): (String, bool) =
        sqlx::query_as("SELECT status, withdrawn FROM turns WHERE id = $1")
            .bind(stopped.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read stopped turn");
    assert_eq!(status, "cancelled");
    assert!(withdrawn);
    let (stored_text,): (String,) = sqlx::query_as("SELECT text FROM messages WHERE id = $1")
        .bind(stopped.message_id)
        .fetch_one(&pool)
        .await
        .expect("stopped message stored");
    assert_eq!(stored_text, "arrived too late");

    // chatClearedAt: Some(None) passes pre-clear and conflicts after.
    let guarded = SubmitUserMessageOptions {
        chat_cleared_at: Some(None),
        ..SubmitUserMessageOptions::default()
    };
    assert!(
        thread::submit_user_message_with_options(&pool, &owner, "guarded", &guarded, 0)
            .await
            .is_ok()
    );
    let mut clear_conn = pool.acquire().await.expect("conn for clear");
    thread::clear_chat_context_on_conn(&mut clear_conn, &owner, bursted.thread_id, None)
        .await
        .expect("clear markers");
    let conflict =
        thread::submit_user_message_with_options(&pool, &owner, "guarded again", &guarded, 0)
            .await
            .expect_err("cleared guard conflicts");
    assert!(matches!(conflict, thread::IntakeError::Conflict(_)));
}

struct FailingPersist;

#[async_trait::async_trait]
impl thread::PersistSubmission for FailingPersist {
    async fn persist(
        &self,
        _conn: &mut sqlx::PgConnection,
        _result: &thread::SubmitOutcome,
    ) -> Result<(), thread::IntakeError> {
        Err(thread::IntakeError::BadRequest(
            "persist failed".to_string(),
        ))
    }
}

struct ExtraAttachment;

#[async_trait::async_trait]
impl thread::PrepareAttachments for ExtraAttachment {
    async fn prepare(
        &self,
        _conn: &mut sqlx::PgConnection,
        _thread_id: Uuid,
    ) -> Result<Vec<serde_json::Value>, thread::IntakeError> {
        Ok(vec![serde_json::json!({ "id": "prepared-1" })])
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn submit_hooks_run_inside_caller_transaction() {
    let (pool, owner) = setup("phase4-submit-hooks").await;

    // persistSubmission failure rolls back turn+message with the tx.
    let failing = SubmitUserMessageOptions {
        persist_submission: Some(Arc::new(FailingPersist)),
        ..SubmitUserMessageOptions::default()
    };
    let mut tx = pool.begin().await.expect("begin failing submit");
    assert!(
        thread::submit_user_message_on_conn(&mut tx, &owner, "doomed", &failing, 0)
            .await
            .is_err()
    );
    tx.rollback().await.expect("rollback doomed submit");
    let (count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM messages WHERE owner_id = $1 AND text = 'doomed'")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("count doomed messages");
    assert_eq!(count, 0);

    // prepareAttachments artifacts append in-tx; onInserted fires.
    let inserted_seen = Arc::new(Mutex::new(false));
    let seen = inserted_seen.clone();
    let prepared = SubmitUserMessageOptions {
        attachments: vec![serde_json::json!({ "id": "caller-1" })],
        prepare_attachments: Some(Arc::new(ExtraAttachment)),
        on_inserted: Some(Arc::new(move || {
            *seen.lock().expect("inserted flag lock") = true;
        })),
        ..SubmitUserMessageOptions::default()
    };
    let outcome =
        thread::submit_user_message_with_options(&pool, &owner, "with attachments", &prepared, 0)
            .await
            .expect("prepared submit");
    assert!(*inserted_seen.lock().expect("inserted flag lock"));
    let (attachments,): (serde_json::Value,) =
        sqlx::query_as("SELECT attachments FROM messages WHERE id = $1")
            .bind(outcome.message_id)
            .fetch_one(&pool)
            .await
            .expect("read attachments");
    assert_eq!(
        attachments,
        serde_json::json!([{ "id": "caller-1" }, { "id": "prepared-1" }])
    );
}

/// Fixture: a waiting question turn whose latest assistant message
/// carries the given choices (pending-answer-choices shape).
async fn waiting_question_fixture(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    choice_id: Uuid,
) -> (Uuid, Uuid, Uuid) {
    let question_turn = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let question_message = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,channel,status,waiting_reason) \
         VALUES($1,$2,$3,$4,'user','Pick one','web','waiting','question')",
    )
    .bind(question_turn)
    .bind(owner)
    .bind(thread_id)
    .bind(session_id)
    .execute(pool)
    .await
    .expect("insert waiting question turn");
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,answer_choices) \
         VALUES($1,$2,'assistant','Which one?',$3,$4,$5)",
    )
    .bind(question_message)
    .bind(owner)
    .bind(thread_id)
    .bind(question_turn)
    .bind(serde_json::json!({
        "options": [{ "id": choice_id, "label": "Alpha" }],
        "multiple": false,
    }))
    .execute(pool)
    .await
    .expect("insert question message");
    (question_turn, question_message, session_id)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn question_answer_routes_session_and_validates() {
    let (pool, owner) = setup("phase4-question-answer").await;
    let seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let choice_id = Uuid::new_v4();
    let (question_turn, question_message, session_id) =
        waiting_question_fixture(&pool, &owner, seed.thread_id, choice_id).await;

    // Wrong choice text is rejected against the stored choices.
    let wrong = SubmitUserMessageOptions {
        reply_to_message_id: Some(question_message),
        question_answer: Some(serde_json::json!({ "choiceIds": [choice_id] })),
        ..SubmitUserMessageOptions::default()
    };
    assert!(matches!(
        thread::submit_user_message_with_options(&pool, &owner, "Beta", &wrong, 0).await,
        Err(thread::IntakeError::BadRequest(_))
    ));

    // Correct answer inherits the question session and parent.
    let answer = SubmitUserMessageOptions {
        reply_to_message_id: Some(question_message),
        question_answer: Some(serde_json::json!({ "choiceIds": [choice_id] })),
        ..SubmitUserMessageOptions::default()
    };
    let outcome = thread::submit_user_message_with_options(&pool, &owner, "Alpha", &answer, 900)
        .await
        .expect("question answer submit");
    let (_status, turn_session, _bg, parent, _proactive, _prompt) =
        turn_row(&pool, outcome.turn_id).await;
    assert_eq!(turn_session, session_id);
    assert_eq!(parent, Some(question_turn));
    // Burst never delays a question answer.
    let (start_after,): (Option<time::OffsetDateTime>,) =
        sqlx::query_as("SELECT start_after FROM turns WHERE id = $1")
            .bind(outcome.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read answer start_after");
    assert_eq!(start_after, None);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn plain_reply_inherits_waiting_question_session() {
    let (pool, owner) = setup("phase4-question-plain").await;
    let seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let choice_id = Uuid::new_v4();
    let (question_turn, question_message, session_id) =
        waiting_question_fixture(&pool, &owner, seed.thread_id, choice_id).await;

    let reply = SubmitUserMessageOptions {
        reply_to_message_id: Some(question_message),
        ..SubmitUserMessageOptions::default()
    };
    let outcome = thread::submit_user_message_with_options(&pool, &owner, "my reply", &reply, 900)
        .await
        .expect("plain reply submit");
    let (_status, turn_session, _bg, parent, _proactive, _prompt) =
        turn_row(&pool, outcome.turn_id).await;
    assert_eq!(turn_session, session_id);
    assert_eq!(parent, Some(question_turn));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn enqueue_dedupe_start_after_and_proactive() {
    let (pool, owner) = setup("phase4-enqueue").await;
    let seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let thread_id = seed.thread_id;
    let due = time::OffsetDateTime::now_utc() + time::Duration::minutes(5);
    let options = EnqueueOptions {
        source: "schedule".to_string(),
        source_id: Some("schedule:s1:j1".to_string()),
        background: true,
        start_after: Some(due),
        ..EnqueueOptions::default()
    };
    let first = enqueue_committed(&pool, &owner, "scheduled work", &options).await;
    let replay = enqueue_committed(&pool, &owner, "scheduled work again", &options).await;
    assert_eq!(replay, first, "source_id replay returns the existing turn");
    let (count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM turns WHERE owner_id = $1 AND source_id = 'schedule:s1:j1'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("count deduped turns");
    assert_eq!(count, 1);
    let (stored_due, channel): (Option<time::OffsetDateTime>, String) =
        sqlx::query_as("SELECT start_after, channel FROM turns WHERE id = $1")
            .bind(first)
            .fetch_one(&pool)
            .await
            .expect("read enqueued turn");
    // Postgres `timestamptz` stores microsecond resolution.
    let expected_due = due - time::Duration::nanoseconds(i64::from(due.nanosecond() % 1000));
    assert_eq!(stored_due, Some(expected_due));
    assert_eq!(channel, "web");

    // Claim gate: the future-queued session is skipped entirely.
    let claimed = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim with future turn");
    assert!(claimed.iter().all(|turn| turn.id != first));
    sqlx::query("UPDATE turns SET start_after = now() WHERE id = $1")
        .bind(first)
        .execute(&pool)
        .await
        .expect("make turn due");
    let claimed = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim due turn");
    assert!(claimed.iter().any(|turn| turn.id == first));

    // Proactive enqueue lands on the observer session and a child
    // with proactive=false inherits the parent flag.
    let proactive_turn = enqueue_committed(
        &pool,
        &owner,
        "proactive work",
        &EnqueueOptions {
            source: "event".to_string(),
            proactive: true,
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;
    let (observer,): (Uuid,) =
        sqlx::query_as("SELECT observer_session_id FROM threads WHERE id = $1")
            .bind(thread_id)
            .fetch_one(&pool)
            .await
            .expect("read observer session");
    let (_s, session, _b, _p, proactive_flag, _prompt) = turn_row(&pool, proactive_turn).await;
    assert_eq!(session, observer);
    assert!(proactive_flag);
    let child = enqueue_committed(
        &pool,
        &owner,
        "proactive child",
        &EnqueueOptions {
            source: "task".to_string(),
            parent_turn_id: Some(proactive_turn),
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;
    let (_s, _session, _b, parent, child_proactive, _prompt) = turn_row(&pool, child).await;
    assert_eq!(parent, Some(proactive_turn));
    assert!(child_proactive, "false inherits the proactive parent flag");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn cancel_turns_scopes_withdraw_and_task_close() {
    let (pool, owner) = setup("phase4-cancel").await;
    let main = thread::submit_user_message(&pool, &owner, "main work", None, None, 0)
        .await
        .expect("main submit");
    let thread_id = main.thread_id;
    let bg_session = Uuid::new_v4();
    let bg_turn = enqueue_committed(
        &pool,
        &owner,
        "background work",
        &EnqueueOptions {
            source: "task".to_string(),
            session_id: Some(bg_session),
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;
    let registry = TurnRegistry::new();
    registry.register(bg_turn, thread_id, 0);

    // Background scope cancels only background turns (agent: no withdraw).
    let mut conn = pool.acquire().await.expect("cancel conn");
    let cancelled = thread::cancel_turns_on_conn(
        &mut conn,
        &owner,
        thread_id,
        &CancelScope {
            session_id: None,
            background: true,
            bot_id: None,
            all: false,
        },
        "agent",
        Some(&registry),
    )
    .await
    .expect("background cancel");
    assert_eq!(cancelled.ids, vec![bg_turn]);
    assert_eq!(cancelled.browsers, vec![bg_session]);
    assert!(
        registry
            .token(bg_turn)
            .expect("registered token")
            .is_cancelled(),
        "registry abort fires with the DB cancel"
    );
    assert_eq!(status_of(&pool, bg_turn).await, "cancelled");
    assert_eq!(status_of(&pool, main.turn_id).await, "queued");
    let (_s, _sess, _b, _p, _pro, _prompt) = turn_row(&pool, bg_turn).await;
    let (withdrawn,): (bool,) = sqlx::query_as("SELECT withdrawn FROM turns WHERE id = $1")
        .bind(bg_turn)
        .fetch_one(&pool)
        .await
        .expect("read withdrawn");
    assert!(!withdrawn, "agent cancel never withdraws");

    // Owner cancel of the main session withdraws (owner words present)
    // and a second cancel is an idempotent no-op.
    let scope = CancelScope {
        session_id: Some(thread_id),
        background: false,
        bot_id: None,
        all: false,
    };
    let cancelled = thread::cancel_turns_on_conn(
        &mut conn,
        &owner,
        thread_id,
        &scope,
        "owner",
        Some(&registry),
    )
    .await
    .expect("owner cancel");
    assert_eq!(cancelled.ids, vec![main.turn_id]);
    assert!(cancelled.browsers.is_empty(), "main session is no browser");
    let (withdrawn,): (bool,) = sqlx::query_as("SELECT withdrawn FROM turns WHERE id = $1")
        .bind(main.turn_id)
        .fetch_one(&pool)
        .await
        .expect("read main withdrawn");
    assert!(withdrawn);
    let again = thread::cancel_turns_on_conn(
        &mut conn,
        &owner,
        thread_id,
        &scope,
        "owner",
        Some(&registry),
    )
    .await
    .expect("idempotent re-cancel");
    assert!(again.ids.is_empty());
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn cancel_closes_linked_open_task() {
    let (pool, owner) = setup("phase4-cancel-task").await;
    let seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let bg_session = Uuid::new_v4();
    let bg_turn = enqueue_committed(
        &pool,
        &owner,
        "task work",
        &EnqueueOptions {
            source: "task".to_string(),
            session_id: Some(bg_session),
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;
    let task_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tasks(id,owner_id,turn_id,title,done_when,now_text,session_id) \
         VALUES($1,$2,$3,'Task title','done when','now',$4)",
    )
    .bind(task_id)
    .bind(&owner)
    .bind(bg_turn)
    .bind(bg_session)
    .execute(&pool)
    .await
    .expect("insert task fixture");
    sqlx::query("UPDATE turns SET task_id = $1 WHERE id = $2")
        .bind(task_id)
        .bind(bg_turn)
        .execute(&pool)
        .await
        .expect("link turn to task");

    let mut conn = pool.acquire().await.expect("cancel conn");
    let cancelled = thread::cancel_turns_on_conn(
        &mut conn,
        &owner,
        seed.thread_id,
        &CancelScope {
            session_id: Some(bg_session),
            background: false,
            bot_id: None,
            all: false,
        },
        "owner",
        None,
    )
    .await
    .expect("session cancel");
    assert_eq!(cancelled.tasks.len(), 1);
    assert_eq!(cancelled.tasks[0].title, "Task title");
    assert_eq!(cancelled.tasks[0].session_id, bg_session);
    assert_eq!(cancelled.browsers, vec![bg_session]);
    let (state,): (String,) = sqlx::query_as("SELECT state FROM tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .expect("read task state");
    assert_eq!(state, "cancelled");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn resume_turn_copies_suffixes_and_dedupes() {
    let (pool, owner) = setup("phase4-resume").await;
    let _seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let session = Uuid::new_v4();
    let source_turn = enqueue_committed(
        &pool,
        &owner,
        "the original request",
        &EnqueueOptions {
            source: "task".to_string(),
            session_id: Some(session),
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;

    let mut conn = pool.acquire().await.expect("resume conn");
    let resumed = thread::resume_turn_on_conn(
        &mut conn,
        &owner,
        source_turn,
        "task-check:t1:123",
        "This task's planned check is due.",
        false,
    )
    .await
    .expect("resume turn");
    assert!(resumed);
    // Replay dedupes on (owner_id, source_id).
    let resumed_again = thread::resume_turn_on_conn(
        &mut conn,
        &owner,
        source_turn,
        "task-check:t1:123",
        "This task's planned check is due.",
        false,
    )
    .await
    .expect("resume replay");
    assert!(resumed_again);
    let rows: Vec<(Uuid, String, String)> = sqlx::query_as(
        "SELECT id, source, prompt FROM turns WHERE owner_id = $1 AND source_id = 'task-check:t1:123'",
    )
    .bind(&owner)
    .fetch_all(&pool)
    .await
    .expect("read resume turns");
    assert_eq!(rows.len(), 1, "replay creates no second resume turn");
    let (resume_id, source, prompt) = rows[0].clone();
    assert_eq!(source, "resume");
    assert_eq!(
        prompt,
        "This task's planned check is due.\nThe request was: the original request"
    );
    let (_s, turn_session, background, parent, _p, _prompt) = turn_row(&pool, resume_id).await;
    assert_eq!(turn_session, session);
    assert!(background);
    assert_eq!(parent, Some(source_turn));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn insert_assistant_message_requires_live_fence() {
    let (pool, owner) = setup("phase4-insert-fence").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "fence me").await;
    let registry = TurnRegistry::new();
    registry.register(claimed.id, thread_id, claimed.fence_token);
    let turn_ref = nod_server::tasks::TurnRef {
        thread_id,
        turn_id: claimed.id,
        task_message_id: None,
    };

    let mut conn = pool.acquire().await.expect("insert conn");
    // Unregistered turn (fresh registry) is refused.
    let empty_registry = TurnRegistry::new();
    assert!(matches!(
        thread::insert_assistant_message_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "too early",
            None,
            Some(&empty_registry),
        )
        .await,
        Err(thread::IntakeError::Conflict(_))
    ));
    // Live fence inserts.
    let message_id = thread::insert_assistant_message_on_conn(
        &mut conn,
        &owner,
        &turn_ref,
        "task ack",
        None,
        Some(&registry),
    )
    .await
    .expect("fenced insert");
    let (role, text): (String, String) =
        sqlx::query_as("SELECT role, text FROM messages WHERE id = $1")
            .bind(message_id)
            .fetch_one(&pool)
            .await
            .expect("read inserted message");
    assert_eq!(role, "assistant");
    assert_eq!(text, "task ack");

    // After cancel (status + fence bump), the same insert is refused.
    registry.cancel(claimed.id);
    sqlx::query(
        "UPDATE turns SET status='cancelled',finished_at=now(),fence_token=fence_token+1 \
         WHERE id = $1",
    )
    .bind(claimed.id)
    .execute(&pool)
    .await
    .expect("cancel turn fixture");
    assert!(matches!(
        thread::insert_assistant_message_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "too late",
            None,
            Some(&registry),
        )
        .await,
        Err(thread::IntakeError::Conflict(_))
    ));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn clear_chat_context_full_replay_and_markers() {
    let (pool, owner) = setup("phase4-clear").await;
    execute_text_turn(&pool, &owner, "old question", "old reply").await;
    let submitted = thread::submit_user_message(&pool, &owner, "before clear", None, None, 0)
        .await
        .expect("seed submit");

    let mut tx = pool.begin().await.expect("begin clear");
    let message_id = Uuid::new_v4();
    let cleared = thread::clear_chat_context_with_message_on_conn(
        tx.as_mut(),
        &owner,
        message_id,
        "web",
        true,
        None,
    )
    .await
    .expect("full clear");
    tx.commit().await.expect("commit clear");
    assert!(cleared.inserted);
    let (restarted, cleared_at): (Option<time::OffsetDateTime>, Option<time::OffsetDateTime>) =
        sqlx::query_as("SELECT main_chat_restarted_at, chat_cleared_at FROM threads WHERE id = $1")
            .bind(cleared.thread_id)
            .fetch_one(&pool)
            .await
            .expect("read markers");
    assert!(restarted.is_some(), "restart marker set");
    assert!(cleared_at.is_some(), "cleared marker set");
    // Main-session turn was cancelled by the clear.
    assert_eq!(status_of(&pool, submitted.turn_id).await, "cancelled");
    assert!(
        assistant_texts(&pool, &owner, submitted.turn_id)
            .await
            .is_empty()
    );
    let (old_context, bytes): (Option<time::OffsetDateTime>, Vec<u8>) = sqlx::query_as(
        "SELECT context_restarted_at, entries FROM session_appends WHERE owner_id=$1 AND turn_id=$2",
    )
    .bind(&owner)
    .bind(submitted.turn_id)
    .fetch_one(&pool)
    .await
    .expect("read the append for the cleared context");
    assert_eq!(old_context, None);
    let entries: Vec<SessionEntry> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter()
        .collect::<Result<_, _>>()
        .expect("parse the cleared context's append");
    assert_stop_entry(&entries, submitted.turn_id);
    assert_eq!(
        nod_runtime::session::history_from_entries(&entries),
        [
            HistoryMessage::user("before clear"),
            HistoryMessage::assistant(STOP_NOTICE)
        ]
    );

    let (_, next) = submit_and_claim(&pool, &owner, "after clear").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    assert!(
        context.history.is_empty(),
        "fresh chat starts with empty history"
    );
    assert_eq!(
        loaded.entries.len(),
        1,
        "only the context restart marker remains"
    );
    assert_eq!(pending_appends(&pool, &owner, submitted.thread_id).await, 0);
    // /clear turn + ack message exist.
    let (prompt, status): (String, String) =
        sqlx::query_as("SELECT prompt, status FROM turns WHERE id = $1")
            .bind(cleared.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read clear turn");
    assert_eq!(prompt, "/clear");
    assert_eq!(status, "succeeded");
    let (ack_text,): (String,) =
        sqlx::query_as("SELECT text FROM messages WHERE turn_id = $1 AND role = 'assistant'")
            .bind(cleared.turn_id)
            .fetch_one(&pool)
            .await
            .expect("read ack message");
    assert_eq!(ack_text, thread::CHAT_CLEARED_MESSAGE);

    // Replay with the same message id returns the prior result;
    // a different channel conflicts.
    let mut conn = pool.acquire().await.expect("clear replay conn");
    let replay = thread::clear_chat_context_with_message_on_conn(
        &mut conn, &owner, message_id, "web", true, None,
    )
    .await
    .expect("clear replay");
    assert!(!replay.inserted);
    assert_eq!(replay.turn_id, cleared.turn_id);
    assert!(matches!(
        thread::clear_chat_context_with_message_on_conn(
            &mut conn, &owner, message_id, "telegram", true, None,
        )
        .await,
        Err(thread::IntakeError::Conflict(_))
    ));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn wake_thread_at_arms_replacing_timer() {
    let (pool, owner) = setup("phase4-wake").await;
    let _seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let (_registry, _events, wake, shutdown) = harness();
    let mut conn = pool.acquire().await.expect("wake conn");

    // Beyond the 10 s cap no timer fires (reconcile is the net).
    let mut notified = Box::pin(wake.notified());
    let _ = notified.as_mut().enable();
    thread::wake_thread_at_on_conn(
        &mut conn,
        &owner,
        time::OffsetDateTime::now_utc() + time::Duration::minutes(5),
        &wake,
        &shutdown,
    )
    .await
    .expect("far wake arms nothing");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut notified)
            .await
            .is_err(),
        "far-future wake does not fire a timer"
    );

    // Near wake replaces and fires.
    let mut notified = Box::pin(wake.notified());
    let _ = notified.as_mut().enable();
    thread::wake_thread_at_on_conn(
        &mut conn,
        &owner,
        time::OffsetDateTime::now_utc() + time::Duration::milliseconds(50),
        &wake,
        &shutdown,
    )
    .await
    .expect("near wake arms timer");
    tokio::time::timeout(std::time::Duration::from_secs(5), &mut notified)
        .await
        .expect("near wake fires");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn enqueued_turn_executes_through_worker() {
    let (pool, owner) = setup("phase4-enqueue-worker").await;
    let (registry, events, wake, shutdown) = harness();
    let factory: thread::AgentFactory = {
        let text = "enqueued reply".to_string();
        Arc::new(move || {
            Some(thread::TurnAgent {
                agent: Arc::new(FixedAgent(text.clone())),
                context_window: None,
            })
        })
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

    let turn_id = enqueue_committed(
        &pool,
        &owner,
        "work for worker",
        &EnqueueOptions {
            source: "schedule".to_string(),
            source_id: Some("schedule:s9:j9".to_string()),
            background: true,
            ..EnqueueOptions::default()
        },
    )
    .await;
    wake.notify_waiters();

    let mut status = String::new();
    for _ in 0..100 {
        status = status_of(&pool, turn_id).await;
        if status == "succeeded" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
    wake.notify_waiters();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("worker shut down within 5s")
        .expect("worker task finished cleanly");

    assert_eq!(status, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, turn_id).await,
        vec!["enqueued reply".to_string()]
    );
}

// ---- Slice 2 real-runtime services flow (spec Tests) -------------------
//
// The `phase1.rs` schedules/tasks flow drives a recording fake
// runtime; this flow swaps in the real `ThreadTaskRuntime` (the
// production wiring) behind a fake-`Agent` worker, so schedule
// dispatch, `run_now`, and the task settle/inherit/resume-due paths
// execute end-to-end against production code.

#[allow(clippy::too_many_arguments)]
fn spawn_fake_worker(
    pool: PgPool,
    owner: String,
    events: EventBus,
    wake: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
    registry: Arc<TurnRegistry>,
) -> tokio::task::JoinHandle<()> {
    let factory: thread::AgentFactory = {
        let text = "real runtime reply".to_string();
        Arc::new(move || {
            Some(thread::TurnAgent {
                agent: Arc::new(FixedAgent(text.clone())),
                context_window: None,
            })
        })
    };
    tokio::spawn(thread::run_worker(
        pool, owner, events, wake, shutdown, registry, factory,
    ))
}

async fn stop_fake_worker(
    handle: tokio::task::JoinHandle<()>,
    shutdown: &Arc<AtomicBool>,
    wake: &Arc<Notify>,
) {
    shutdown.store(true, std::sync::atomic::Ordering::SeqCst);
    wake.notify_waiters();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("worker shut down within 5s")
        .expect("worker task finished cleanly");
}

async fn wait_for_status(pool: &PgPool, turn_id: Uuid, want: &str) {
    let mut status = String::new();
    for _ in 0..150 {
        status = status_of(pool, turn_id).await;
        if status == want {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(status, want, "turn {turn_id} never reached {want}");
}

/// Claim the queued turn for `session_id` and register its fence,
/// mirroring what the worker does before executing a turn.
async fn claim_and_register(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    registry: &TurnRegistry,
    session_id: Uuid,
) -> ClaimedTurn {
    let claimed = thread::claim_turns(pool, owner, thread_id)
        .await
        .expect("claim turns");
    let turn = claimed
        .into_iter()
        .find(|turn| turn.session_id == session_id)
        .unwrap_or_else(|| panic!("no claimed turn for session {session_id}"));
    registry.register(turn.id, thread_id, turn.fence_token);
    turn
}

async fn latest_turn_in_session(pool: &PgPool, owner: &str, session_id: Uuid) -> Uuid {
    let (id,): (Uuid,) = sqlx::query_as(
        "SELECT id FROM turns WHERE owner_id = $1 AND session_id = $2 \
         ORDER BY created_at DESC, id DESC LIMIT 1",
    )
    .bind(owner)
    .bind(session_id)
    .fetch_one(pool)
    .await
    .expect("latest turn in session");
    id
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn replacing_a_waiting_schedule_run_records_the_stop_in_its_model_history() {
    let (pool, owner) = setup("schedule-replacement-context").await;
    let thread_id = thread::active_thread(&pool, &owner).await.unwrap();
    let (registry, events, wake, shutdown) = harness();
    let runtime = Arc::new(ThreadTaskRuntime::new(
        owner.clone(),
        registry,
        wake,
        shutdown,
    ));
    let schedules = Schedules::new(pool.clone(), owner.clone(), runtime, events);
    schedules.initialize().await.expect("initialize schedules");
    let schedule = schedules
        .create(
            &json!({"title":"Check in","prompt":"Check the inbox","cron":"0 9 * * *","timeZone":"UTC"}),
            None,
        )
        .await
        .expect("create recurring schedule");
    let schedule_id: Uuid = serde_json::from_value(schedule["id"].clone()).unwrap();
    let original = schedules
        .run_now(
            schedule_id,
            &json!({"requestId":Uuid::new_v4(),"expectedRevision":schedule["revision"]}),
        )
        .await
        .expect("start the original run");
    let original_id: Uuid = serde_json::from_value(original["turnId"].clone()).unwrap();
    let original = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .unwrap()
        .into_iter()
        .find(|turn| turn.id == original_id)
        .expect("claim the original run");
    assert!(
        thread::settle_waiting(
            &pool,
            &owner,
            &original,
            &WaitingOutcome {
                reason: WaitingReason::Question,
                message: None,
                browser_handoff: false,
                pending_call: None,
                blocked_calls: Vec::new(),
            },
            Some("Which inbox?"),
        )
        .await
        .expect("original run waits for the owner")
    );

    let job_id: Uuid =
        sqlx::query_scalar("SELECT job_id FROM schedules WHERE id=$1 AND owner_id=$2")
            .bind(schedule_id)
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("find the recurrence job");
    sqlx::query("UPDATE nod_jobs SET name=$2,start_after=now()-interval '1 second' WHERE id=$1")
        .bind(job_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("make the recurrence due");
    assert!(
        jobs::process_one(&pool, SCHEDULE_QUEUE, Some(&owner), &schedules)
            .await
            .unwrap()
    );
    let replacement: Uuid = sqlx::query_scalar(
        "SELECT turn_id FROM schedule_runs WHERE schedule_id=$1 AND owner_id=$2 AND job_id=$3",
    )
    .bind(schedule_id)
    .bind(&owner)
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("dispatch queued the replacement run");
    assert_ne!(replacement, original.id);
    assert_eq!(status_of(&pool, original.id).await, "cancelled");
    assert_eq!(
        assistant_texts(&pool, &owner, original.id).await,
        ["Which inbox?"]
    );

    let continuation = enqueue_committed(
        &pool,
        &owner,
        "Review the previous run",
        &EnqueueOptions {
            source: "resume".to_string(),
            session_id: Some(original.session_id),
            background: true,
            parent_turn_id: Some(original.id),
            ..EnqueueOptions::default()
        },
    )
    .await;
    let claimed = thread::claim_turns(&pool, &owner, thread_id).await.unwrap();
    let follow_up = claimed.iter().find(|turn| turn.id == continuation).unwrap();
    let (previous, loaded) = load_session_for(&pool, &owner, follow_up).await;
    assert_stop_entry(&loaded.entries, original.id);
    assert_eq!(
        previous.history,
        [
            HistoryMessage::assistant("Which inbox?"),
            HistoryMessage::assistant(STOP_NOTICE),
        ]
    );
    let replacement = claimed.iter().find(|turn| turn.id == replacement).unwrap();
    assert!(
        load_session_for(&pool, &owner, replacement)
            .await
            .0
            .history
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn observer_task_uses_ordinary_background_session() {
    let (pool, owner) = setup("observer-task").await;
    let (registry, events, wake, shutdown) = harness();
    slice6_set_preferences(&pool, &owner, false).await;
    let runtime = Arc::new(ThreadTaskRuntime::new(
        owner.clone(),
        registry.clone(),
        wake,
        shutdown,
    ));
    let tasks = Tasks::new(pool.clone(), owner.clone(), runtime, events);
    let thread_id = thread::active_thread(&pool, &owner).await.unwrap();
    let parent = enqueue_committed(
        &pool,
        &owner,
        "Review inbox",
        &EnqueueOptions {
            source: "event".into(),
            proactive: true,
            background: true,
            ..Default::default()
        },
    )
    .await;
    let observer: Uuid = sqlx::query_scalar("SELECT observer_session_id FROM threads WHERE id=$1")
        .bind(thread_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let claimed = claim_and_register(&pool, &owner, thread_id, &registry, observer).await;
    assert!(claimed.proactive);
    assert_eq!(claimed.id, parent);
    let started = tasks.execute(&TurnRef{thread_id,turn_id:parent,task_message_id:None},
        &json!({"action":"start","key":"report:revision-1","title":"Report","doneWhen":"Prepared","message":"Checking","brief":"Review the requested report"}),
        None,None,false,None).await.unwrap();
    let task = Uuid::parse_str(started["id"].as_str().unwrap()).unwrap();
    let child = claim_and_register(&pool, &owner, thread_id, &registry, task).await;
    assert_eq!(child.task_id, Some(task));
    assert!(child.background && !child.proactive);
    let origin = nod_server::trust::turn_origin(&pool, &owner, child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(origin.source, "event");
    assert!(turn_row(&pool, parent).await.4);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn schedules_tasks_execute_on_real_runtime() {
    let (pool, owner) = setup("phase4-real-runtime").await;
    let (registry, events, wake, shutdown) = harness();
    let runtime = Arc::new(ThreadTaskRuntime::new(
        owner.clone(),
        registry.clone(),
        wake.clone(),
        shutdown.clone(),
    ));
    let schedules = Arc::new(Schedules::new(
        pool.clone(),
        owner.clone(),
        runtime.clone(),
        events.clone(),
    ));
    let tasks = Arc::new(Tasks::new(
        pool.clone(),
        owner.clone(),
        runtime.clone(),
        events.clone(),
    ));
    schedules.initialize().await.expect("initialize schedules");
    // Schedule dispatch on the real runtime completes its job (it
    // never takes the 60 s `runtime_unavailable` defer) and the
    // worker executes the enqueued turn to a fenced settle.
    let handle = spawn_fake_worker(
        pool.clone(),
        owner.clone(),
        events.clone(),
        wake.clone(),
        shutdown.clone(),
        registry.clone(),
    );
    let created = schedules
        .create(
            &json!({"title":"Real check","prompt":"Check the inbox","cron":"0 9 * * *","timeZone":"UTC"}),
            None,
        )
        .await
        .expect("create schedule");
    let schedule_id =
        Uuid::parse_str(created["id"].as_str().expect("schedule id")).expect("schedule id parses");
    let (job_id,): (Uuid,) =
        sqlx::query_as("SELECT job_id FROM schedules WHERE id = $1 AND owner_id = $2")
            .bind(schedule_id)
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("read schedule job");
    sqlx::query("UPDATE nod_jobs SET name=$2,start_after=now()-interval '1 second' WHERE id=$1")
        .bind(job_id)
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("force job due");
    let ran = jobs::process_one(&pool, SCHEDULE_QUEUE, Some(&owner), schedules.as_ref())
        .await
        .expect("dispatch job");
    assert!(ran, "dispatch claimed the due schedule job");
    let (job_state, retries): (String, i32) =
        sqlx::query_as("SELECT state, retry_count FROM nod_jobs WHERE id = $1")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .expect("read dispatched job");
    assert_eq!(job_state, "completed", "dispatch completed, never deferred");
    assert_eq!(retries, 0);
    let (run_count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM schedule_runs WHERE schedule_id = $1 AND owner_id = $2",
    )
    .bind(schedule_id)
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("count schedule runs");
    assert_eq!(run_count, 1);
    let (dispatch_turn, dispatch_prompt): (Uuid, String) = sqlx::query_as(
        "SELECT id, prompt FROM turns WHERE owner_id = $1 AND source = 'schedule' \
         ORDER BY created_at DESC, id DESC LIMIT 1",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("read dispatch turn");
    assert!(
        dispatch_prompt.starts_with("Scheduled task: Real check"),
        "dispatch prompt: {dispatch_prompt}"
    );
    wait_for_status(&pool, dispatch_turn, "succeeded").await;
    assert_eq!(
        assistant_texts(&pool, &owner, dispatch_turn).await,
        vec!["real runtime reply".to_string()]
    );

    // `run_now` returns a turn id that the worker settles.
    let revision = schedules.get(schedule_id).await.expect("get schedule")["revision"]
        .as_i64()
        .expect("revision");
    let run_now = schedules
        .run_now(
            schedule_id,
            &json!({"requestId": Uuid::new_v4().to_string(), "expectedRevision": revision}),
        )
        .await
        .expect("run now");
    let run_now_turn = Uuid::parse_str(run_now["turnId"].as_str().expect("run-now turn id"))
        .expect("run-now turn id parses");
    wait_for_status(&pool, run_now_turn, "succeeded").await;
    assert_eq!(
        assistant_texts(&pool, &owner, run_now_turn).await,
        vec!["real runtime reply".to_string()]
    );
    stop_fake_worker(handle, &shutdown, &wake).await;

    // Task start -> inherit -> settle on the real runtime. The
    // worker is stopped here, so turns are claimed and registered
    // by hand exactly as the worker registers them (fenced inserts
    // in `execute` require the live registration).
    let submit_main = |text: &'static str| {
        let pool = pool.clone();
        let owner = owner.clone();
        async move {
            thread::submit_user_message(&pool, &owner, text, None, None, 0)
                .await
                .expect("submit main turn")
        }
    };
    let first_submit = submit_main("please watch flights").await;
    let thread_id = first_submit.thread_id;
    let main_claimed = claim_and_register(&pool, &owner, thread_id, &registry, thread_id).await;
    let main_turn = TurnRef {
        thread_id,
        turn_id: main_claimed.id,
        task_message_id: None,
    };
    let started = tasks
        .execute(
            &main_turn,
            &json!({"action":"start","title":"Watch flights","doneWhen":"Booked","message":"On it"}),
            Some(first_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start task on real runtime");
    let task_a = Uuid::parse_str(started["id"].as_str().expect("task id")).expect("task id parses");
    let child_a_id = latest_turn_in_session(&pool, &owner, task_a).await;
    let mut child_a_claimed = claim_and_register(&pool, &owner, thread_id, &registry, task_a).await;
    assert_eq!(child_a_claimed.id, child_a_id);
    // Production uses claim_turns, with no manual inheritance call.
    let applied: bool =
        sqlx::query_scalar("SELECT applied_revision=revision FROM tasks WHERE id=$1")
            .bind(task_a)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(applied);
    // Model the stale claim snapshot of a scheduled turn that started
    // its own task after claim. The persisted link must govern settlement.
    child_a_claimed.task_id = None;
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "finish",
            "send_message",
            json!({"text":"Booked aisle seat","intent":"final"}),
        )],
        None,
    )]);
    let outcome =
        execute_tools_turn_with_registry(&pool, &owner, &child_a_claimed, agent, &registry, built)
            .await;
    assert!(outcome.settled);
    let done: (String, String, String) = sqlx::query_as(
        "SELECT t.state,t.result,m.text FROM tasks t JOIN messages m ON m.id=t.finish_message_id
         WHERE t.id=$1 AND m.turn_id=$2 AND m.owner_id=t.owner_id",
    )
    .bind(task_a)
    .bind(child_a_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        done,
        (
            "done".into(),
            "Booked aisle seat".into(),
            "Booked aisle seat".into()
        )
    );
    sqlx::query(
        "UPDATE turns SET status='succeeded',finished_at=now() \
         WHERE id = ANY($1::uuid[])",
    )
    .bind([main_claimed.id, child_a_id])
    .execute(&pool)
    .await
    .expect("settle main and child turns");
    registry.unregister(main_claimed.id, main_claimed.fence_token);
    registry.unregister(child_a_id, child_a_claimed.fence_token);

    // Resume-due: an open task whose check is past gets exactly one
    // resumed turn from `wake_due`, which the worker then executes.
    let second_submit = submit_main("watch prices").await;
    let main_b_claimed = claim_and_register(&pool, &owner, thread_id, &registry, thread_id).await;
    let main_b = TurnRef {
        thread_id,
        turn_id: main_b_claimed.id,
        task_message_id: None,
    };
    let started_b = tasks
        .execute(
            &main_b,
            &json!({"action":"start","title":"Watch prices","doneWhen":"Dropped","message":"On it"}),
            Some(second_submit.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start second task on real runtime");
    let task_b =
        Uuid::parse_str(started_b["id"].as_str().expect("task id")).expect("task id parses");
    let child_b_id = latest_turn_in_session(&pool, &owner, task_b).await;
    let child_b_claimed = claim_and_register(&pool, &owner, thread_id, &registry, task_b).await;
    assert_eq!(child_b_claimed.id, child_b_id);
    let child_b = TurnRef {
        thread_id,
        turn_id: child_b_id,
        task_message_id: None,
    };
    tasks.inherit(&child_b).await.expect("inherit second child");
    sqlx::query("UPDATE turns SET status='succeeded',finished_at=now() WHERE id = $1")
        .bind(child_b_id)
        .execute(&pool)
        .await
        .expect("settle second child");
    registry.unregister(child_b_id, child_b_claimed.fence_token);
    sqlx::query("UPDATE tasks SET next_check = now() - interval '1 minute' WHERE id = $1")
        .bind(task_b)
        .execute(&pool)
        .await
        .expect("force task due");
    let count_turns_b = |pool: PgPool, owner: String| async move {
        let (count,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM turns WHERE owner_id = $1 AND session_id = $2")
                .bind(owner)
                .bind(task_b)
                .fetch_one(&pool)
                .await
                .expect("count task turns");
        count
    };
    // A later answer shares the session but does not own the timer.
    sqlx::query("INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,channel,status,started_at)
                 SELECT $2,owner_id,thread_id,session_id,source,'answer',channel,'succeeded',now()
                 FROM turns WHERE id=$1")
        .bind(child_b_id).bind(Uuid::new_v4()).execute(&pool).await.unwrap();
    sqlx::query("UPDATE turns SET task_revision=3 WHERE id=$1")
        .bind(child_b_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE tasks SET revision=3, applied_revision=3 WHERE id=$1")
        .bind(task_b)
        .execute(&pool)
        .await
        .unwrap();
    let due_at: time::OffsetDateTime =
        sqlx::query_scalar("SELECT next_check FROM tasks WHERE id=$1")
            .bind(task_b)
            .fetch_one(&pool)
            .await
            .unwrap();
    let before_due = count_turns_b(pool.clone(), owner.clone()).await;
    tasks.wake_due().await.expect("wake due tasks");
    assert_eq!(
        count_turns_b(pool.clone(), owner.clone()).await,
        before_due + 1,
        "wake_due resumed the due task exactly once"
    );
    let resumed_id = latest_turn_in_session(&pool, &owner, task_b).await;
    let linked: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM turns u JOIN tasks t ON u.task_id=t.id
         WHERE u.id=$1 AND t.id=$2 AND t.turn_id=u.id AND t.revision=u.task_revision)",
    )
    .bind(resumed_id)
    .bind(task_b)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        linked,
        "the timed check must still own the task and its revision"
    );

    let (resumed_source,): (Option<String>,) =
        sqlx::query_as("SELECT source_id FROM turns WHERE id = $1")
            .bind(resumed_id)
            .fetch_one(&pool)
            .await
            .expect("read resumed turn");
    assert!(
        resumed_source
            .as_deref()
            .is_some_and(|source| source.starts_with("task-check:")),
        "resumed source_id: {resumed_source:?}"
    );
    tasks.wake_due().await.expect("wake due again");
    assert_eq!(
        count_turns_b(pool.clone(), owner.clone()).await,
        before_due + 1,
        "second wake_due does not resume again"
    );

    shutdown.store(false, std::sync::atomic::Ordering::SeqCst);
    let handle = spawn_fake_worker(
        pool.clone(),
        owner.clone(),
        events.clone(),
        wake.clone(),
        shutdown.clone(),
        registry.clone(),
    );
    wait_for_status(&pool, resumed_id, "succeeded").await;
    assert_eq!(
        assistant_texts(&pool, &owner, resumed_id).await,
        vec!["real runtime reply".to_string()]
    );
    stop_fake_worker(handle, &shutdown, &wake).await;

    // Rearm the completed timer alongside a distinct task due at the
    // same instant. Only the other task should get a fresh turn.
    sqlx::query("UPDATE tasks SET state='open',closed_at=NULL,next_check=$3 WHERE id IN ($1,$2)")
        .bind(task_a)
        .bind(task_b)
        .bind(due_at)
        .execute(&pool)
        .await
        .unwrap();
    tasks
        .wake_due()
        .await
        .expect("replayed timer must not block another task");
    assert_eq!(
        count_turns_b(pool.clone(), owner.clone()).await,
        before_due + 1
    );
    let consumed: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tasks WHERE id IN ($1,$2) AND next_check IS NULL")
            .bind(task_a)
            .bind(task_b)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(consumed, 2);
    let other: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM turns WHERE task_id=$1 AND status='queued' AND source='resume')")
        .bind(task_a).fetch_one(&pool).await.unwrap();
    assert!(other);
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 3: approvals -> tool execution chain (plan §1 Slice 3,
// §3.4). The worker routes `source='resume'` turns through
// `execute_confirmed`; the model continues from the outcome prompt.

struct RecordingActionExecutor {
    calls: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    failure: Option<nod_server::approvals::ExecFailure>,
}

#[async_trait::async_trait]
impl nod_server::approvals::ActionExecutor for RecordingActionExecutor {
    async fn execute(
        &self,
        action: &str,
        args: &serde_json::Value,
        _context: &nod_server::approvals::ExecContext,
    ) -> Result<serde_json::Value, nod_server::approvals::ExecFailure> {
        self.calls
            .lock()
            .expect("executor lock")
            .push((action.to_string(), args.clone()));
        match &self.failure {
            Some(failure) => Err(failure.clone()),
            None => Ok(json!({ "done": true })),
        }
    }
}

/// Seed a waiting user turn with a pending approval for `action`.
async fn seed_pending_approval(
    pool: &PgPool,
    owner: &str,
    service: &nod_server::approvals::Approvals,
    action: &str,
    args: serde_json::Value,
) -> (Uuid, Uuid) {
    let thread_id = Uuid::new_v4();
    let user_message_id = Uuid::new_v4();
    let turn_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
        .bind(thread_id)
        .bind(owner)
        .execute(pool)
        .await
        .expect("insert thread");
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id) VALUES($1,$2,'user','Do that please',$3)",
    )
    .bind(user_message_id)
    .bind(owner)
    .bind(thread_id)
    .execute(pool)
    .await
    .expect("insert user message");
    sqlx::query(
        "INSERT INTO turns(id,owner_id,thread_id,session_id,source,source_id,message_id,prompt,channel,status) \
         VALUES($1,$2,$3,$3,'user','user:1',$4,'Do that please','web','running')",
    )
    .bind(turn_id)
    .bind(owner)
    .bind(thread_id)
    .bind(user_message_id)
    .execute(pool)
    .await
    .expect("insert waiting turn");
    let outcome = service
        .request(&nod_server::approvals::ApprovalRequest {
            turn_id,
            thread_id,
            action: action.to_string(),
            args,
            allowed: false,
            details: None,
            expected_revision: None,
            basis: None,
            instruction_change: None,
            source_message_id: None,
            presentation: None,
        })
        .await
        .expect("request approval");
    match outcome {
        nod_server::approvals::RequestOutcome::Pending { approval_id, .. } => {
            // The requesting turn pauses as waiting on the approval.
            sqlx::query("UPDATE turns SET status='waiting' WHERE id=$1")
                .bind(turn_id)
                .execute(pool)
                .await
                .expect("pause turn as waiting");
            (thread_id, approval_id)
        }
        other => panic!("expected pending, got {other:?}"),
    }
}

/// Click-accept (or decline) via `accept_chat` in a caller
/// transaction; returns the resume turn id.
async fn accept_approval(
    pool: &PgPool,
    service: &nod_server::approvals::Approvals,
    thread_id: Uuid,
    approval_id: Uuid,
    approved: bool,
) -> Uuid {
    let confirmation_id: Uuid =
        sqlx::query_scalar("SELECT confirmation_message_id FROM approvals WHERE id=$1")
            .bind(approval_id)
            .fetch_one(pool)
            .await
            .expect("read confirmation id");
    let mut tx = pool.begin().await.expect("begin");
    let accepted = service
        .accept_chat(
            &mut tx,
            &nod_server::approvals::ChatAnswerInput {
                text: if approved { "yes" } else { "no" }.to_string(),
                display_text: None,
                channel: "web".to_string(),
                thread_id,
                reply_to_message_id: Some(confirmation_id),
                seen_message_id: None,
                bot_id: None,
                client_message_id: None,
                source_id: None,
                has_attachments: false,
                answer: Some(nod_server::approvals::AnswerSelection {
                    approval_id,
                    approved: Some(approved),
                }),
                clicked: true,
            },
        )
        .await
        .expect("accept chat");
    tx.commit().await.expect("commit accept");
    match accepted {
        Some(nod_server::approvals::AcceptOutcome::Confirmed { turn_id, .. }) => turn_id,
        other => panic!("expected confirmed resume turn, got {other:?}"),
    }
}

/// Claim the queued resume turn and execute it through the
/// approvals-aware worker entry with a capturing fake agent.
async fn execute_resume_through_worker(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    service: &Arc<nod_server::approvals::Approvals>,
    seen: &Arc<Mutex<Vec<CapturedCall>>>,
) -> Uuid {
    let claimed = thread::claim_turns(pool, owner, thread_id)
        .await
        .expect("claim resume turn");
    assert_eq!(claimed.len(), 1, "exactly one resume turn claimed");
    let claimed = claimed.into_iter().next().expect("claimed");
    let resume_id = claimed.id;
    let (registry, events, wake, shutdown) = harness();
    let agent = Arc::new(CapturingAgent { seen: seen.clone() }) as Arc<dyn Agent>;
    thread::execute_claimed_with_approvals(
        pool,
        owner,
        &claimed,
        Some(agent),
        registry.as_ref(),
        &events,
        &wake,
        &shutdown,
        Some(service.clone()),
    )
    .await
    .expect("worker execute resume");
    resume_id
}

async fn approval_status(pool: &PgPool, approval_id: Uuid) -> String {
    sqlx::query_scalar("SELECT status FROM approvals WHERE id=$1")
        .bind(approval_id)
        .fetch_one(pool)
        .await
        .expect("read approval status")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn approvals_resume_turn_executes_once_through_worker() {
    let (pool, owner) = setup("slice3-resume").await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let args = json!({ "id": "draft-9" });
    let (thread_id, approval_id) =
        seed_pending_approval(&pool, &owner, &service, "GMAIL_DELETE_DRAFT", args.clone()).await;
    let resume_id = accept_approval(&pool, &service, thread_id, approval_id, true).await;
    assert_eq!(approval_status(&pool, approval_id).await, "confirmed");

    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    let executed_id =
        execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;
    assert_eq!(executed_id, resume_id);
    assert_eq!(approval_status(&pool, approval_id).await, "completed");
    assert_eq!(status_of(&pool, resume_id).await, "succeeded");
    let recorded = calls.lock().expect("executor lock").clone();
    assert_eq!(recorded, vec![("GMAIL_DELETE_DRAFT".to_string(), args)]);
    let captured = seen.lock().expect("capture lock").clone();
    assert_eq!(captured.len(), 1);
    assert!(
        captured[0]
            .1
            .contains("executed once by the trusted worker"),
        "agent user_text carries the outcome prompt: {}",
        captured[0].1
    );
    assert_eq!(assistant_texts(&pool, &owner, resume_id).await.len(), 1);

    // Executing again is a no-op: the snapshot ran exactly once.
    assert!(
        service
            .execute_confirmed(resume_id)
            .await
            .expect("second execute_confirmed")
            .is_none()
    );
    assert_eq!(calls.lock().expect("executor lock").len(), 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn approvals_declined_and_not_run_paths_through_worker() {
    // Declined: the executor never runs and the resume turn
    // completes from the original decline prompt.
    let (pool, owner) = setup("slice3-declined").await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "GMAIL_DELETE_DRAFT",
        json!({ "id": "draft-10" }),
    )
    .await;
    accept_approval(&pool, &service, thread_id, approval_id, false).await;
    assert_eq!(approval_status(&pool, approval_id).await, "declined");
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    let resume_id = execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;
    assert!(calls.lock().expect("executor lock").is_empty());
    assert_eq!(approval_status(&pool, approval_id).await, "declined");
    assert_eq!(status_of(&pool, resume_id).await, "succeeded");

    // NotRun: the approval settles `expired` and the model
    // continues from the did-not-run outcome prompt.
    let (pool, owner) = setup("slice3-notrun").await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls,
        failure: Some(nod_server::approvals::ExecFailure::NotRun(
            "This connected account changed.".to_string(),
        )),
    }));
    let service = Arc::new(service);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "GMAIL_DELETE_DRAFT",
        json!({ "id": "draft-11" }),
    )
    .await;
    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;
    assert_eq!(approval_status(&pool, approval_id).await, "expired");
    let captured = seen.lock().expect("capture lock").clone();
    assert_eq!(captured.len(), 1);
    assert!(
        captured[0].1.contains("did not run"),
        "agent user_text carries the expired outcome prompt: {}",
        captured[0].1
    );
}

struct FixedInterpreter(Option<bool>);

#[async_trait::async_trait]
impl nod_server::approvals::AnswerInterpreter for FixedInterpreter {
    async fn interpret(&self, _reply: &str) -> Option<bool> {
        self.0
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn approvals_plain_chat_answer_classifies_with_interpreter() {
    let (pool, owner) = setup("slice3-interpreter").await;
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "GMAIL_DELETE_DRAFT",
        json!({ "id": "d1" }),
    )
    .await;
    let confirmation_id: Uuid =
        sqlx::query_scalar("SELECT confirmation_message_id FROM approvals WHERE id=$1")
            .bind(approval_id)
            .fetch_one(&pool)
            .await
            .expect("read confirmation id");
    let input = |text: &str| nod_server::approvals::ChatAnswerInput {
        text: text.to_string(),
        display_text: None,
        channel: "web".to_string(),
        thread_id,
        reply_to_message_id: Some(confirmation_id),
        seen_message_id: None,
        bot_id: None,
        client_message_id: None,
        source_id: None,
        has_attachments: false,
        answer: None,
        clicked: false,
    };

    // Without an interpreter the plain reply is not classified
    // (the Slice 3 wiring gap this test guards).
    assert!(
        service
            .answer_chat(&input("yes do it"))
            .await
            .expect("answer without interpreter")
            .is_none()
    );

    // With the interpreter wired (production `build_approvals`
    // installs the trust-backed interpreter) the reply classifies.
    service.interpreter = Some(Arc::new(FixedInterpreter(Some(true))));
    let classified = service
        .answer_chat(&input("yes do it"))
        .await
        .expect("answer with interpreter")
        .expect("classified selection");
    assert_eq!(classified.approval_id, approval_id);
    assert_eq!(classified.approved, Some(true));

    service.interpreter = Some(Arc::new(FixedInterpreter(None)));
    let undecided = service
        .answer_chat(&input("maybe"))
        .await
        .expect("answer undecided")
        .expect("selection without decision");
    assert_eq!(undecided.approval_id, approval_id);
    assert_eq!(undecided.approved, None);
}

struct StubIntegrationProvider;

#[async_trait::async_trait]
impl nod_ports::IntegrationProvider for StubIntegrationProvider {
    fn id(&self) -> &str {
        "stub"
    }
    fn configured(&self) -> bool {
        false
    }
}

struct FakeDiscoveredTransport;

#[async_trait::async_trait]
impl nod_ports::DiscoveredTransport for FakeDiscoveredTransport {
    async fn validate_endpoint(&self, endpoint: &str) -> nod_ports::DiscoveredResult<String> {
        Ok(endpoint.to_string())
    }
    async fn http(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, serde_json::Value>,
        _method: &str,
        _body: Option<serde_json::Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredHttpResponse> {
        Ok(nod_ports::DiscoveredHttpResponse::Body {
            status: 200,
            body: json!({ "ok": true }),
        })
    }
    async fn list_tools(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, serde_json::Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredCatalog> {
        Ok(nod_ports::DiscoveredCatalog {
            tools: Vec::new(),
            instructions: None,
        })
    }
    async fn call_tool(
        &self,
        _endpoint: &str,
        _headers: &serde_json::Map<String, serde_json::Value>,
        _name: &str,
        _input: &serde_json::Map<String, serde_json::Value>,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> nod_ports::DiscoveredResult<serde_json::Value> {
        Ok(json!({ "ok": true }))
    }
}

struct FakeDiscoveredOAuth;

#[async_trait::async_trait]
impl nod_ports::DiscoveredOAuth for FakeDiscoveredOAuth {
    async fn begin(
        &self,
        _endpoint: &str,
        _redirect_uri: &str,
        _state: &str,
        _scope: Option<String>,
        _client_id: Option<String>,
        _metadata: Option<serde_json::Value>,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredOAuthBegin> {
        Err(nod_ports::DiscoveredTransportError::new("unused in test"))
    }
    async fn finish(
        &self,
        _endpoint: &str,
        _saved: nod_ports::DiscoveredOAuthState,
        _code: &str,
    ) -> nod_ports::DiscoveredResult<nod_ports::DiscoveredOAuthState> {
        Err(nod_ports::DiscoveredTransportError::new("unused in test"))
    }
    async fn refresh(
        &self,
        _endpoint: &str,
        saved: nod_ports::DiscoveredOAuthState,
        _cancel: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<nod_ports::DiscoveredOAuthState, nod_ports::DiscoveredOAuthError> {
        Ok(saved)
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn discovered_binding_mismatch_is_not_run_409() {
    let (pool, owner) = setup("slice3-binding").await;
    let connection_id = Uuid::new_v4();
    let path_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO discovered_connections(id,owner_id,service,name,account_name,account_id,paths) \
         VALUES($1,$2,'example','Example','acct',$3,$4::jsonb)",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(Uuid::new_v4())
    .bind(json!([{
        "id": path_id.to_string(),
        "kind": "http",
        "endpoint": "https://api.example.com/v1",
        "auth": "bearer",
    }]))
    .execute(&pool)
    .await
    .expect("insert discovered row");

    let integrations = nod_server::integrations::Integrations::new(
        pool.clone(),
        owner.clone(),
        Arc::new(StubIntegrationProvider),
        "http://127.0.0.1:1".to_string(),
        false,
        EventBus::new(),
        None,
        None,
        None,
    )
    .expect("integrations")
    .with_discovered(
        Arc::new(FakeDiscoveredTransport),
        Arc::new(FakeDiscoveredOAuth),
    );
    let args = json!({
        "connectionId": connection_id.to_string(),
        "pathId": path_id.to_string(),
        "method": "GET",
        "path": "users",
    });
    let error = integrations
        .discovered_execute("CONNECTED_HTTP", &args, Some("stale-binding"), None, None)
        .await
        .expect_err("binding mismatch must fail");
    assert_eq!(error.status_code, 409);
    assert!(error.not_run, "binding mismatch is notRun: {error:?}");
    assert!(
        error.message.contains("changed"),
        "unexpected message: {}",
        error.message
    );

    // The row's current binding is accepted by the assert
    // (execution then reaches the credential vault, which this
    // fixture deliberately leaves unwired -> notRun 503, never a
    // silent dispatch).
    let current = integrations
        .discovered_binding(&connection_id.to_string())
        .await
        .expect("current binding")
        .expect("binding present");
    let after = integrations
        .discovered_execute("CONNECTED_HTTP", &args, Some(current.as_str()), None, None)
        .await
        .expect_err("vault unwired must fail closed");
    assert!(after.not_run, "pre-dispatch failure is notRun: {after:?}");
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 4: model-facing tool loop (plan §1 Slice 4 Tier 2).
// Every turn runs through the production `execute_claimed_with_tools`
// wiring: scripted tool-calling fake `Agent` steps plus the landed
// `ServerToolRegistry` (apps/MCP dispatch over `Approvals::request`;
// the fake `RecordingActionExecutor` above stands in for the Slice 3
// integrations executor). Drift from the plan sketch: the landed
// entry takes a concrete `BuiltToolRegistry`, not a `dyn ToolRegistry`
// seam, so the "fake registry" is the production registry backed by
// fake approvals/trust slots.

/// One captured model step: accumulated tool exchanges in, exposed
/// tool names.
type ScriptedStep = (Vec<ToolExchange>, Vec<String>);

struct ScriptedAgent {
    outcomes: Arc<Mutex<VecDeque<AgentOutcome>>>,
    steps: Arc<Mutex<Vec<ScriptedStep>>>,
}

#[async_trait::async_trait]
impl Agent for ScriptedAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        self.steps.lock().expect("steps lock").push((
            request.tool_exchange.clone(),
            request.tools.iter().map(|tool| tool.name.clone()).collect(),
        ));
        Ok(self
            .outcomes
            .lock()
            .expect("outcomes lock")
            .pop_front()
            .unwrap_or_else(|| {
                AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unknown))
            }))
    }
}

fn scripted_agent(outcomes: Vec<AgentOutcome>) -> (Arc<dyn Agent>, Arc<Mutex<Vec<ScriptedStep>>>) {
    let steps = Arc::new(Mutex::new(Vec::new()));
    let agent = ScriptedAgent {
        outcomes: Arc::new(Mutex::new(outcomes.into())),
        steps: steps.clone(),
    };
    (Arc::new(agent), steps)
}

fn tool_call(id: &str, name: &str, arguments: serde_json::Value) -> ToolCall {
    ToolCall {
        id: id.to_string(),
        name: name.to_string(),
        arguments,
    }
}

/// Production registry shape with only the slots each scenario wires.
fn built_registry(
    approvals: Option<Arc<nod_server::approvals::Approvals>>,
) -> thread::BuiltToolRegistry {
    let mut apps = ToolDef::new("apps", "Run a connected-app action");
    apps.parallel = true;
    let mut web_search = ToolDef::new("web_search", "Search the web");
    web_search.read_only = true;
    thread::BuiltToolRegistry {
        registry: Arc::new(thread::ServerToolRegistry {
            approvals,
            trust: None,
            mcp_targets: HashMap::new(),
            memory: None,
            learned_skills: None,
            computer: None,
            payments: None,
            pool: None,
            owner_id: None,
            tasks: None,
            integrations: None,
            discovered_transport: None,
            mcp_guides: HashMap::new(),
            documentation: None,
            feedback: None,
            memory_learning: None,
            history_search: None,
            schedules: None,
            models: None,
            speech: None,
            flights: None,
            observation_reader: None,
            data_root: None,
            workspace_root: None,
            staged_artifacts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            flight_offers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            flight_firsts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            issued_reads: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            failed_reads: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        }),
        defs: vec![apps, web_search],
        memory: None,
        learned_skills: None,
    }
}

async fn execute_tools_turn(
    pool: &PgPool,
    owner: &str,
    claimed: &ClaimedTurn,
    agent: Arc<dyn Agent>,
    approvals: Option<Arc<nod_server::approvals::Approvals>>,
    built: thread::BuiltToolRegistry,
) -> (thread::ExecuteOutcome, Arc<TurnRegistry>) {
    let (registry, events, wake, shutdown) = harness();
    let outcome = thread::execute_claimed_with_tools(
        pool,
        owner,
        claimed,
        Some(agent),
        registry.as_ref(),
        &events,
        &wake,
        &shutdown,
        approvals,
        Some(built),
    )
    .await
    .expect("execute claimed with tools");
    (outcome, registry)
}

/// [`execute_tools_turn`] over a caller-owned turn registry, for
/// scenarios whose services (tasks) check the live fence against
/// the same registry the turn executes on.
async fn execute_tools_turn_with_registry(
    pool: &PgPool,
    owner: &str,
    claimed: &ClaimedTurn,
    agent: Arc<dyn Agent>,
    registry: &TurnRegistry,
    built: thread::BuiltToolRegistry,
) -> thread::ExecuteOutcome {
    let (_unused, events, wake, shutdown) = harness();
    thread::execute_claimed_with_tools(
        pool,
        owner,
        claimed,
        Some(agent),
        registry,
        &events,
        &wake,
        &shutdown,
        None,
        Some(built),
    )
    .await
    .expect("execute claimed with tools")
}

fn step_results(step: &ScriptedStep) -> Vec<ToolResult> {
    step.0
        .iter()
        .flat_map(|exchange| match exchange {
            ToolExchange::Results(results) => results.clone(),
            ToolExchange::AssistantCalls(_) => Vec::new(),
        })
        .collect()
}

/// (status, waiting_reason, fence_token, lease cleared, unfinished).
async fn slice4_turn_row(
    pool: &PgPool,
    turn_id: Uuid,
) -> (String, Option<String>, i32, bool, bool) {
    sqlx::query_as(
        "SELECT status, waiting_reason, fence_token, \
         lease_expires_at IS NULL, finished_at IS NULL FROM turns WHERE id = $1",
    )
    .bind(turn_id)
    .fetch_one(pool)
    .await
    .expect("read turn row")
}

/// (type, summary, detail) rows for one turn, insertion order.
async fn turn_events_of(pool: &PgPool, turn_id: Uuid) -> Vec<(String, String, Option<String>)> {
    sqlx::query_as(
        "SELECT type, summary, detail FROM turn_events WHERE turn_id = $1 \
         ORDER BY created_at, id",
    )
    .bind(turn_id)
    .fetch_all(pool)
    .await
    .expect("read turn events")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn tool_loop_result_feeds_next_model_step() {
    let (pool, owner) = setup("slice4-feeds-next").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "find the send tool").await;
    // `SEARCH_TOOLS` through `apps` is the always-allowed path: the
    // approvals producer executes inline via the fake executor and
    // the value becomes the next step's tool result.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "apps",
                json!({ "action": "SEARCH_TOOLS", "args": { "query": "gmail send" } }),
            )],
            None,
        ),
        AgentOutcome::succeeded("Found it via the search tool.", None),
    ]);

    let (outcome, registry) = execute_tools_turn(
        &pool,
        &owner,
        &claimed,
        agent,
        Some(service.clone()),
        built_registry(Some(service)),
    )
    .await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Found it via the search tool.".to_string()]
    );
    assert_eq!(
        calls.lock().expect("executor lock").clone(),
        vec![("SEARCH_TOOLS".to_string(), json!({ "query": "gmail send" }))]
    );
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 2, "tool result fed a second model step");
    assert!(steps[0].0.is_empty(), "first step carries no exchanges");
    assert!(steps[0].1.contains(&"apps".to_string()));
    let results = step_results(&steps[1]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].tool_call_id, "c1");
    assert_eq!(results[0].name, "apps");
    assert!(!results[0].is_error, "result: {}", results[0].content);
    assert!(
        results[0].content.contains("\"done\":true"),
        "executor value reached the model: {}",
        results[0].content
    );
    let events = turn_events_of(&pool, claimed.id).await;
    assert!(events.contains(&(
        "tool_start".to_string(),
        "apps".to_string(),
        Some("c1".to_string())
    )));
    assert!(events.contains(&(
        "tool_complete".to_string(),
        "apps".to_string(),
        Some("c1".to_string())
    )));
    assert!(
        registry.live_fences().is_empty(),
        "unregistered after settle"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn tool_loop_approval_waiting_settle_holds_pending_call() {
    let (pool, owner) = setup("slice4-approval-waiting").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "send draft d7").await;
    // Agent-level pause (the executor's waiting-outcome source): the
    // segment must settle `waiting`, never auto-continue, and the
    // held call id must land in the persisted waiting event. The
    // landed settle persists no pending-call JSON column, so the
    // fenced `agent_waiting` detail is the held-call evidence.
    let held = tool_call(
        "hold-1",
        "apps",
        json!({ "action": "GMAIL_SEND", "args": { "id": "d7" } }),
    );
    let blocked = tool_call(
        "c2",
        "apps",
        json!({ "action": "GMAIL_SEND", "args": { "id": "d8" } }),
    );
    let (agent, steps) = scripted_agent(vec![AgentOutcome::waiting(
        WaitingOutcome {
            reason: WaitingReason::Approval,
            message: Some("Approve sending draft d7?".to_string()),
            browser_handoff: false,
            pending_call: Some(held),
            blocked_calls: vec![blocked],
        },
        None,
    )]);

    let (outcome, registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built_registry(None)).await;

    assert!(outcome.settled && !outcome.requeued);
    let (status, waiting_reason, fence_token, lease_cleared, unfinished) =
        slice4_turn_row(&pool, claimed.id).await;
    assert_eq!(status, "waiting");
    assert_eq!(waiting_reason.as_deref(), Some("approval"));
    assert_eq!(fence_token, claimed.fence_token + 1);
    assert!(lease_cleared && unfinished, "waiting keeps no lease/finish");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Approve sending draft d7?".to_string()]
    );
    assert_eq!(
        steps.lock().expect("steps lock").len(),
        1,
        "a paused segment never runs another model step"
    );
    let events = turn_events_of(&pool, claimed.id).await;
    assert!(
        events.contains(&(
            "agent_waiting".to_string(),
            "approval".to_string(),
            Some("hold-1".to_string())
        )),
        "held pending call persisted in waiting event: {events:?}"
    );
    assert!(
        registry.live_fences().is_empty(),
        "unregistered after settle"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn tool_loop_app_confirmation_waits_with_pending_approval() {
    let (pool, owner) = setup("slice4-app-confirmation").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "send draft d8").await;
    let turn_id = claimed.id;
    // No trust slot: the `apps` action is not allowed, so the
    // approvals producer persists a pending approval and returns
    // Pending — the `appConfirmation` sentinel path. The executor
    // seeded by the fake must never run, and the second call of the
    // step is blocked behind the owner ask.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let (agent, steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![
            tool_call(
                "c1",
                "apps",
                json!({ "action": "GMAIL_SEND", "args": { "id": "d8" } }),
            ),
            tool_call(
                "c2",
                "apps",
                json!({ "action": "GMAIL_SEND", "args": { "id": "d9" } }),
            ),
        ],
        None,
    )]);

    let (outcome, registry) = execute_tools_turn(
        &pool,
        &owner,
        &claimed,
        agent,
        Some(service.clone()),
        built_registry(Some(service)),
    )
    .await;

    assert!(outcome.settled && !outcome.requeued);
    let (status, waiting_reason, fence_token, lease_cleared, unfinished) =
        slice4_turn_row(&pool, turn_id).await;
    assert_eq!(status, "waiting");
    assert_eq!(waiting_reason.as_deref(), Some("approval"));
    assert_eq!(fence_token, claimed.fence_token + 1);
    assert!(lease_cleared && unfinished, "waiting keeps no lease/finish");
    assert!(
        calls.lock().expect("executor lock").is_empty(),
        "the confirmed action did not execute"
    );
    assert_eq!(
        steps.lock().expect("steps lock").len(),
        1,
        "appConfirmation never auto-continues"
    );
    // Held state server-side: exactly one pending approval carrying
    // the first call's action and args; the blocked second call of
    // the step produced none.
    let pending: Vec<(String, serde_json::Value, String)> = sqlx::query_as(
        "SELECT action, args, status FROM approvals \
         WHERE turn_id = $1 AND status = 'pending'",
    )
    .bind(turn_id)
    .fetch_all(&pool)
    .await
    .expect("read pending approvals");
    assert_eq!(
        pending,
        vec![(
            "GMAIL_SEND".to_string(),
            json!({ "id": "d8" }),
            "pending".to_string()
        )]
    );
    let events = turn_events_of(&pool, turn_id).await;
    assert!(events.contains(&(
        "agent_waiting".to_string(),
        "approval".to_string(),
        Some("c1".to_string())
    )));
    assert!(
        events
            .iter()
            .all(|(_, _, detail)| detail.as_deref() != Some("c2")),
        "blocked call c2 never started: {events:?}"
    );
    // The only assistant row is the confirmation question the
    // approvals chain persisted; the waiting settle adds none.
    assert_eq!(assistant_texts(&pool, &owner, turn_id).await.len(), 1);
    let (waiting_rows,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM messages WHERE owner_id = $1 AND stream_id = $2")
            .bind(&owner)
            .bind(format!("waiting:{turn_id}"))
            .fetch_one(&pool)
            .await
            .expect("count waiting rows");
    assert_eq!(waiting_rows, 0);
    assert!(
        registry.live_fences().is_empty(),
        "unregistered after settle"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn tool_loop_failure_event_and_error_result_feed_next_step() {
    let (pool, owner) = setup("slice4-tool-failure").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "search Oslo flights").await;
    // Production fail-closed dispatch: `web_search` has no provider
    // wired in this build, so the registry answers a model-visible
    // failure instead of executing anything.
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "web_search",
                json!({ "query": "Oslo flights" }),
            )],
            None,
        ),
        AgentOutcome::succeeded(
            "No web search is wired, so here is what I know already.",
            None,
        ),
    ]);

    let (outcome, registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built_registry(None)).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["No web search is wired, so here is what I know already.".to_string()]
    );
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 2, "the failure fed a second model step");
    let results = step_results(&steps[1]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].tool_call_id, "c1");
    assert_eq!(results[0].name, "web_search");
    assert!(results[0].is_error, "error result: {}", results[0].content);
    assert!(
        results[0].content.contains("web_search is unavailable"),
        "model-visible error reached the next step: {}",
        results[0].content
    );
    let events = turn_events_of(&pool, claimed.id).await;
    assert!(events.contains(&(
        "tool_start".to_string(),
        "web_search".to_string(),
        Some("c1".to_string())
    )));
    assert!(
        events.iter().any(|(event_type, summary, detail)| {
            event_type == "tool_failed"
                && detail.as_deref() == Some("c1")
                && summary.contains("web_search is unavailable")
        }),
        "tool_failed event persisted fenced: {events:?}"
    );
    assert!(
        registry.live_fences().is_empty(),
        "unregistered after settle"
    );
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 5: sessions, compaction, checkpoints, steer producer.
// Tier 2 flows drive the production entries (`execute_claimed_with_*`,
// chat submit) against the `private_objects` session log.

/// Summarizer stub: fixed result, records call count.
struct StubSummarizer {
    result: Result<String, ModelFailure>,
    calls: Arc<Mutex<usize>>,
}

#[async_trait::async_trait]
impl Summarizer for StubSummarizer {
    async fn summarize(
        &self,
        _request: SummarizeRequest,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> Result<String, ModelFailure> {
        *self.calls.lock().expect("summarizer lock") += 1;
        self.result.clone()
    }
}

async fn session_blob_text(pool: &PgPool, owner: &str, session_id: Uuid) -> String {
    let key = thread::session_object_key(session_id);
    let blob = nod_server::objects::read_object(pool, owner, &key, 64 * 1024 * 1024)
        .await
        .expect("read session blob")
        .expect("session blob exists");
    String::from_utf8_lossy(&blob.0).into_owned()
}

/// One plain text turn through submit+claim+execute.
async fn execute_text_turn(
    pool: &PgPool,
    owner: &str,
    text: &str,
    reply: &str,
) -> (Uuid, ClaimedTurn) {
    let (thread_id, claimed) = submit_and_claim(pool, owner, text).await;
    let (registry, events, wake, shutdown) = harness();
    let agent: Arc<dyn Agent> = Arc::new(FixedAgent(reply.to_string()));
    let outcome = thread::execute_claimed(
        pool,
        owner,
        &claimed,
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("execute text turn");
    assert!(outcome.settled, "text turn settled");
    (thread_id, claimed)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn steer_during_tool_run_reaches_next_step_without_second_turn() {
    let (pool, owner) = setup("slice5-steer").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "first task").await;

    struct SteerGateAgent {
        entered: Arc<AtomicBool>,
        released: Arc<AtomicBool>,
        steered_seen: Arc<Mutex<Vec<String>>>,
        calls: Arc<Mutex<usize>>,
    }
    #[async_trait::async_trait]
    impl Agent for SteerGateAgent {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            let index = {
                let mut calls = self.calls.lock().expect("calls lock");
                let index = *calls;
                *calls += 1;
                index
            };
            self.steered_seen
                .lock()
                .expect("steered lock")
                .extend(request.steered_messages.iter().map(|m| m.text.clone()));
            if index == 0 {
                self.entered
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                while !self.released.load(std::sync::atomic::Ordering::SeqCst) {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                return Ok(AgentOutcome::tool_calls(
                    vec![tool_call(
                        "c1",
                        "apps",
                        json!({ "action": "SEARCH_TOOLS", "args": { "query": "gmail" } }),
                    )],
                    None,
                ));
            }
            Ok(AgentOutcome::succeeded("done with steer", None))
        }
    }

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    let steered_seen = Arc::new(Mutex::new(Vec::new()));
    let agent: Arc<dyn Agent> = Arc::new(SteerGateAgent {
        entered: entered.clone(),
        released: released.clone(),
        steered_seen: steered_seen.clone(),
        calls: Arc::new(Mutex::new(0)),
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);

    let (registry, events, wake, shutdown) = harness();
    let exec_pool = pool.clone();
    let exec_owner = owner.clone();
    let exec_claimed = claimed.clone();
    let exec_registry = registry.clone();
    let exec_events = events.clone();
    let exec_wake = wake.clone();
    let exec_shutdown = shutdown.clone();
    let handle = tokio::spawn(async move {
        thread::execute_claimed_with_tools(
            &exec_pool,
            &exec_owner,
            &exec_claimed,
            Some(agent),
            &exec_registry,
            &exec_events,
            &exec_wake,
            &exec_shutdown,
            Some(service.clone()),
            Some(built_registry(Some(service))),
        )
        .await
    });
    for _ in 0..200 {
        if entered.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        entered.load(std::sync::atomic::Ordering::SeqCst),
        "step 1 entered"
    );

    // Follow-up chat submit while the tool turn runs: steers it.
    let follow_up =
        thread::submit_user_message(&pool, &owner, "also add the calendar invite", None, None, 0)
            .await
            .expect("steered submit");
    assert!(follow_up.steered, "follow-up steered the running turn");
    assert_eq!(follow_up.turn_id, claimed.id);
    let (turn_count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM turns WHERE owner_id = $1 AND thread_id = $2")
            .bind(&owner)
            .bind(thread_id)
            .fetch_one(&pool)
            .await
            .expect("count turns");
    assert_eq!(turn_count, 1, "steer inserted no second turn");

    released.store(true, std::sync::atomic::Ordering::SeqCst);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(15), handle)
        .await
        .expect("executor finishes")
        .expect("executor task panics")
        .expect("execute claimed with tools");
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        steered_seen.lock().expect("steered lock").clone(),
        vec!["also add the calendar invite".to_string()],
        "steered text reached the second model step"
    );
    let events = turn_events_of(&pool, claimed.id).await;
    assert!(
        events.contains(&(
            "steered".to_string(),
            "also add the calendar invite".to_string(),
            None
        )),
        "steered turn event persisted: {events:?}"
    );
    let (user_rows,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND turn_id = $2 AND role = 'user'",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("count user rows");
    assert_eq!(
        user_rows, 2,
        "source + steered rows bound to the running turn"
    );
}

// ── B2 queued-turn regression (review 1.36.11 §1 B2, §2 M1) ──
//
// Contract under test: a follow-up sent while a turn runs must never
// be recorded as answered unless an answer exists. It either rides
// the next model step between tool rounds (pulled under lock, no
// duplicate turn), or it settles as its own queued turn that runs
// after the first turn settles — terminal text step (tool path and
// single-shot path), waiting pause, failure, and stop included.
// Assertions pin end state (turn rows, message binding, claim and
// answer) rather than intake-time shape, so both queued-at-intake
// and queued-at-settle implementations satisfy them.

/// Agent whose first step waits on a gate, then returns the scripted
/// first outcome; later steps pop further scripted outcomes.
struct GatedAgent {
    entered: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
    outcomes: Arc<Mutex<VecDeque<AgentOutcome>>>,
    steered_seen: Arc<Mutex<Vec<String>>>,
    calls: Arc<Mutex<usize>>,
}

#[async_trait::async_trait]
impl Agent for GatedAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        let index = {
            let mut calls = self.calls.lock().expect("calls lock");
            let index = *calls;
            *calls += 1;
            index
        };
        self.steered_seen
            .lock()
            .expect("steered lock")
            .extend(request.steered_messages.iter().map(|m| m.text.clone()));
        if index == 0 {
            self.entered.store(true, Ordering::SeqCst);
            while !self.released.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        let mut outcomes = self.outcomes.lock().expect("outcomes lock");
        Ok(outcomes
            .pop_front()
            .unwrap_or_else(|| AgentOutcome::succeeded("later step", None)))
    }
}

/// Submit and claim a first turn, run it behind the gate, submit the
/// follow-up while step 1 is in flight, then release the gate.
#[allow(clippy::too_many_arguments)]
async fn gated_first_turn_with_follow_up(
    pool: &PgPool,
    owner: &str,
    first_text: &str,
    follow_up_text: &str,
    first_outcome: AgentOutcome,
    use_tools: bool,
    cancel_before_release: bool,
) -> (
    Uuid,
    ClaimedTurn,
    thread::SubmitOutcome,
    thread::ExecuteOutcome,
    Arc<Mutex<Vec<String>>>,
) {
    let (thread_id, claimed) = submit_and_claim(pool, owner, first_text).await;
    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    let steered_seen = Arc::new(Mutex::new(Vec::new()));
    let agent: Arc<dyn Agent> = Arc::new(GatedAgent {
        entered: entered.clone(),
        released: released.clone(),
        outcomes: Arc::new(Mutex::new(VecDeque::from(vec![first_outcome]))),
        steered_seen: steered_seen.clone(),
        calls: Arc::new(Mutex::new(0)),
    });
    let (registry, events, wake, shutdown) = harness();
    let handle = {
        let pool = pool.clone();
        let owner = owner.to_string();
        let claimed = claimed.clone();
        let registry = registry.clone();
        tokio::spawn(async move {
            if use_tools {
                thread::execute_claimed_with_tools(
                    &pool,
                    &owner,
                    &claimed,
                    Some(agent),
                    &registry,
                    &events,
                    &wake,
                    &shutdown,
                    None,
                    Some(built_registry(None)),
                )
                .await
            } else {
                thread::execute_claimed(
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
            }
        })
    };
    for _ in 0..200 {
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(entered.load(Ordering::SeqCst), "gated step entered");

    let follow_up = thread::submit_user_message(pool, owner, follow_up_text, None, None, 0)
        .await
        .expect("follow-up submit during gated step");
    if cancel_before_release {
        registry.cancel(claimed.id);
    }
    released.store(true, Ordering::SeqCst);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(15), handle)
        .await
        .expect("executor finishes")
        .expect("executor task panics")
        .expect("execute gated turn");
    (thread_id, claimed, follow_up, outcome, steered_seen)
}

/// After the first turn settles, the follow-up must exist as exactly
/// one queued turn row bound to its message row, claimable and
/// answerable as its own turn. Returns the follow-up turn id.
async fn assert_follow_up_answers_as_own_turn(
    pool: &PgPool,
    owner: &str,
    thread_id: Uuid,
    follow_up: &thread::SubmitOutcome,
    follow_up_text: &str,
) -> Uuid {
    let rows: Vec<(Uuid, String)> =
        sqlx::query_as("SELECT id, status FROM turns WHERE owner_id = $1 AND message_id = $2")
            .bind(owner)
            .bind(follow_up.message_id)
            .fetch_all(pool)
            .await
            .expect("read follow-up turn rows");
    assert_eq!(
        rows.len(),
        1,
        "follow-up must settle into exactly one turn row: {rows:?}"
    );
    let (follow_turn_id, follow_status) = rows.into_iter().next().expect("one row checked");
    assert_eq!(
        follow_status, "queued",
        "follow-up turn waits queued after the first settle"
    );
    let (bound_turn_id,): (Uuid,) = sqlx::query_as("SELECT turn_id FROM messages WHERE id = $1")
        .bind(follow_up.message_id)
        .fetch_one(pool)
        .await
        .expect("read follow-up message binding");
    assert_eq!(
        bound_turn_id, follow_turn_id,
        "follow-up message bound to its own queued turn, not the settled turn"
    );

    let claimed = thread::claim_turns(pool, owner, thread_id)
        .await
        .expect("claim follow-up turn");
    let follow_claimed = claimed
        .iter()
        .find(|turn| turn.id == follow_turn_id)
        .expect("follow-up turn is claimable after settle")
        .clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let agent: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let (registry, events, wake, shutdown) = harness();
    let outcome = thread::execute_claimed(
        pool,
        owner,
        &follow_claimed,
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("execute follow-up turn");
    assert!(outcome.settled, "follow-up turn settled");
    let captured = seen.lock().expect("capture lock").clone();
    assert_eq!(
        captured.last().map(|(_, user_text)| user_text.as_str()),
        Some(follow_up_text),
        "follow-up answered as its own turn prompt"
    );
    assert_eq!(status_of(pool, follow_turn_id).await, "succeeded");
    assert_eq!(
        assistant_texts(pool, owner, follow_turn_id).await,
        vec!["captured reply".to_string()],
        "follow-up turn recorded its answer"
    );
    follow_turn_id
}

/// Regression B2 case 1 (tool path): a follow-up sent during the
/// final text step cannot ride a next step (there is none), so it
/// must run as its own answered turn after settle.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_follow_up_during_final_text_step_gets_own_answered_turn() {
    let (pool, owner) = setup("b2-final-step").await;
    let (thread_id, claimed, follow_up, outcome, steered_seen) = gated_first_turn_with_follow_up(
        &pool,
        &owner,
        "first question",
        "also check X",
        AgentOutcome::succeeded("answer one", None),
        true,
        false,
    )
    .await;
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["answer one".to_string()],
        "first turn answered only its own prompt"
    );
    assert!(
        steered_seen.lock().expect("steered lock").is_empty(),
        "terminal step never pulled the follow-up"
    );
    let follow_turn_id =
        assert_follow_up_answers_as_own_turn(&pool, &owner, thread_id, &follow_up, "also check X")
            .await;
    assert_ne!(follow_turn_id, claimed.id);
}

/// Regression B2 case 1 (single-shot path): the no-tools path never
/// drains a steer queue at all; the follow-up must still get its own
/// answered turn instead of being recorded as answered by turn one.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_follow_up_during_single_shot_step_gets_own_answered_turn() {
    let (pool, owner) = setup("b2-single-shot").await;
    let (thread_id, claimed, follow_up, outcome, steered_seen) = gated_first_turn_with_follow_up(
        &pool,
        &owner,
        "first question",
        "also check X",
        AgentOutcome::succeeded("answer one", None),
        false,
        false,
    )
    .await;
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["answer one".to_string()]
    );
    assert!(
        steered_seen.lock().expect("steered lock").is_empty(),
        "single-shot path never pulled the follow-up"
    );
    assert_follow_up_answers_as_own_turn(&pool, &owner, thread_id, &follow_up, "also check X")
        .await;
}

/// Regression B2 case 2: a follow-up sent while the turn runs into a
/// waiting pause is not pulled by the pausing segment; after the
/// waiting settle it runs as its own turn (upstream: queued turns
/// run after resume/settle).
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_follow_up_during_waiting_pause_runs_after_settle() {
    let (pool, owner) = setup("b2-waiting").await;
    let (thread_id, claimed, follow_up, outcome, steered_seen) = gated_first_turn_with_follow_up(
        &pool,
        &owner,
        "send the draft",
        "and also cc Sam",
        AgentOutcome::waiting(
            WaitingOutcome {
                reason: WaitingReason::Approval,
                message: Some("Approve sending?".to_string()),
                browser_handoff: false,
                pending_call: None,
                blocked_calls: Vec::new(),
            },
            None,
        ),
        true,
        false,
    )
    .await;
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Approve sending?".to_string()],
        "waiting settle recorded only the pause ask, not a follow-up answer"
    );
    assert!(
        steered_seen.lock().expect("steered lock").is_empty(),
        "pausing segment never pulled the follow-up"
    );
    assert_follow_up_answers_as_own_turn(&pool, &owner, thread_id, &follow_up, "and also cc Sam")
        .await;
}

/// Regression B2 case 3 (failed): a follow-up sent during a turn
/// whose step then fails must not be recorded as answered by the
/// failed turn; it runs as its own turn after the failure settles.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_follow_up_during_failed_turn_is_not_recorded_answered() {
    let (pool, owner) = setup("b2-failed").await;
    let (thread_id, claimed, follow_up, outcome, steered_seen) = gated_first_turn_with_follow_up(
        &pool,
        &owner,
        "first question",
        "also check X",
        AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::InvalidRequest)),
        true,
        false,
    )
    .await;
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "failed");
    assert!(
        assistant_texts(&pool, &owner, claimed.id)
            .await
            .iter()
            .all(|text| text != "also check X"),
        "failed turn recorded no answer addressing the follow-up"
    );
    assert!(
        steered_seen.lock().expect("steered lock").is_empty(),
        "failed segment never pulled the follow-up"
    );
    assert_follow_up_answers_as_own_turn(&pool, &owner, thread_id, &follow_up, "also check X")
        .await;
}

/// Regression B2 case 3 (stopped): cancelling the running turn while
/// its step is in flight must not sweep the follow-up into the
/// cancelled turn's history as answered; it runs as its own turn.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_follow_up_during_stopped_turn_is_not_recorded_answered() {
    let (pool, owner) = setup("b2-stopped").await;
    let (thread_id, claimed, follow_up, outcome, steered_seen) = gated_first_turn_with_follow_up(
        &pool,
        &owner,
        "first question",
        "also check X",
        AgentOutcome::succeeded("late answer", None),
        true,
        true,
    )
    .await;
    assert!(outcome.settled);
    assert_eq!(status_of(&pool, claimed.id).await, "cancelled");
    assert!(
        assistant_texts(&pool, &owner, claimed.id).await.is_empty(),
        "stopped turn recorded no late answer row"
    );
    assert!(
        steered_seen.lock().expect("steered lock").is_empty(),
        "cancelled segment never pulled the follow-up"
    );
    assert_follow_up_answers_as_own_turn(&pool, &owner, thread_id, &follow_up, "also check X")
        .await;
}

/// Regression B2 case 4: between-steps steering still rides the next
/// step exactly once — no re-delivery on later steps and no second
/// (duplicate) turn answering the same follow-up.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn b2_between_steps_follow_up_rides_next_step_once_without_duplicate_turn() {
    let (pool, owner) = setup("b2-between-steps").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "first task").await;

    struct TwoRoundGateAgent {
        entered: Arc<AtomicBool>,
        released: Arc<AtomicBool>,
        steered_seen: Arc<Mutex<Vec<String>>>,
        calls: Arc<Mutex<usize>>,
    }
    #[async_trait::async_trait]
    impl Agent for TwoRoundGateAgent {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            let index = {
                let mut calls = self.calls.lock().expect("calls lock");
                let index = *calls;
                *calls += 1;
                index
            };
            self.steered_seen
                .lock()
                .expect("steered lock")
                .extend(request.steered_messages.iter().map(|m| m.text.clone()));
            match index {
                0 => {
                    self.entered.store(true, Ordering::SeqCst);
                    while !self.released.load(Ordering::SeqCst) {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    Ok(AgentOutcome::tool_calls(
                        vec![tool_call(
                            "c1",
                            "apps",
                            json!({ "action": "SEARCH_TOOLS", "args": { "query": "gmail" } }),
                        )],
                        None,
                    ))
                }
                1 => Ok(AgentOutcome::tool_calls(
                    vec![tool_call(
                        "c2",
                        "apps",
                        json!({ "action": "SEARCH_TOOLS", "args": { "query": "calendar" } }),
                    )],
                    None,
                )),
                _ => Ok(AgentOutcome::succeeded("done with both", None)),
            }
        }
    }

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    let steered_seen = Arc::new(Mutex::new(Vec::new()));
    let agent: Arc<dyn Agent> = Arc::new(TwoRoundGateAgent {
        entered: entered.clone(),
        released: released.clone(),
        steered_seen: steered_seen.clone(),
        calls: Arc::new(Mutex::new(0)),
    });
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);

    let (registry, events, wake, shutdown) = harness();
    let handle = {
        let pool = pool.clone();
        let owner = owner.clone();
        let claimed = claimed.clone();
        let registry = registry.clone();
        tokio::spawn(async move {
            thread::execute_claimed_with_tools(
                &pool,
                &owner,
                &claimed,
                Some(agent),
                &registry,
                &events,
                &wake,
                &shutdown,
                Some(service.clone()),
                Some(built_registry(Some(service))),
            )
            .await
        })
    };
    for _ in 0..200 {
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(entered.load(Ordering::SeqCst), "step 1 entered");

    let follow_up =
        thread::submit_user_message(&pool, &owner, "also add the calendar invite", None, None, 0)
            .await
            .expect("follow-up submit");
    released.store(true, Ordering::SeqCst);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(15), handle)
        .await
        .expect("executor finishes")
        .expect("executor task panics")
        .expect("execute claimed with tools");
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["done with both".to_string()]
    );
    assert_eq!(
        steered_seen.lock().expect("steered lock").clone(),
        vec!["also add the calendar invite".to_string()],
        "steered text delivered exactly once, on the step after the tool round"
    );
    let (bound_turn_id,): (Uuid,) = sqlx::query_as("SELECT turn_id FROM messages WHERE id = $1")
        .bind(follow_up.message_id)
        .fetch_one(&pool)
        .await
        .expect("read follow-up binding");
    assert_eq!(
        bound_turn_id, claimed.id,
        "pulled follow-up bound to the running turn that answered it"
    );
    let (pending,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM turns WHERE owner_id = $1 AND message_id = $2 \
         AND status IN ('queued', 'running')",
    )
    .bind(&owner)
    .bind(follow_up.message_id)
    .fetch_one(&pool)
    .await
    .expect("count pending follow-up turns");
    assert_eq!(pending, 0, "no duplicate turn left to answer it again");
    let claimed_after = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim after between-steps settle");
    assert!(
        claimed_after.is_empty(),
        "nothing claimable remains for the pulled follow-up: {claimed_after:?}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn compaction_persists_summary_and_later_turns_use_it() {
    let (pool, owner) = setup("slice5-compact").await;
    let long_user = format!("please file this: {}", "x".repeat(600));
    let long_reply = format!(
        "filed under src/reports/q3-final.md decision ship Friday {}",
        "y".repeat(600)
    );
    let (thread_id, _first) = execute_text_turn(&pool, &owner, &long_user, &long_reply).await;
    execute_text_turn(&pool, &owner, "and remind me tomorrow", "reminder set").await;

    let summary = "Summary preserving src/reports/q3-final.md and decision ship Friday.";
    let summarizer = Arc::new(StubSummarizer {
        result: Ok(summary.to_string()),
        calls: Arc::new(Mutex::new(0)),
    });
    let sessions = thread::SessionRuntime {
        summarizer: Some(summarizer.clone() as Arc<dyn Summarizer>),
        context_window: Some(128),
    };

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (_t, third_claim) = submit_and_claim(&pool, &owner, "third question").await;
    let (registry, events, wake, shutdown) = harness();
    let capturing: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let outcome = thread::execute_claimed_with_sessions(
        &pool,
        &owner,
        &third_claim,
        Some(capturing),
        &registry,
        &events,
        &wake,
        &shutdown,
        None,
        None,
        sessions,
    )
    .await
    .expect("execute compacting turn");
    assert!(outcome.settled);
    assert_eq!(*summarizer.calls.lock().expect("summarizer lock"), 1);

    {
        let seen = seen.lock().expect("capture lock");
        assert_eq!(seen.len(), 1);
        let (history, _user) = &seen[0];
        assert_eq!(history[0].role, "system");
        assert!(
            history[0].text.contains("src/reports/q3-final.md"),
            "summary preserved the exact path: {}",
            history[0].text
        );
        assert!(
            history.iter().any(|m| m.text == "and remind me tomorrow"),
            "recent entry kept: {history:?}"
        );
        assert!(
            !history.iter().any(|m| m.text.contains("xxxx")),
            "summarised entry gone from context"
        );
    }

    let blob = session_blob_text(&pool, &owner, thread_id).await;
    assert!(
        blob.contains("\"kind\":\"compaction\""),
        "compaction entry persisted in the session blob"
    );

    // Later turn replays the persisted summary.
    let seen4 = Arc::new(Mutex::new(Vec::new()));
    let (_t4, fourth_claim) = submit_and_claim(&pool, &owner, "fourth question").await;
    let (registry4, events4, wake4, shutdown4) = harness();
    let capturing4: Arc<dyn Agent> = Arc::new(CapturingAgent {
        seen: seen4.clone(),
    });
    let outcome4 = thread::execute_claimed(
        &pool,
        &owner,
        &fourth_claim,
        Some(capturing4),
        &registry4,
        &events4,
        &wake4,
        &shutdown4,
    )
    .await
    .expect("execute later turn");
    assert!(outcome4.settled);
    let seen4 = seen4.lock().expect("capture lock");
    assert_eq!(seen4[0].0[0].role, "system");
    assert!(seen4[0].0[0].text.contains("src/reports/q3-final.md"));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn compaction_fallback_saves_context_and_serves_recovery() {
    let (pool, owner) = setup("slice5-compact-fallback").await;
    execute_text_turn(
        &pool,
        &owner,
        &format!("long context please {}", "z".repeat(600)),
        &format!("long answer {}", "w".repeat(600)),
    )
    .await;

    let summarizer = Arc::new(StubSummarizer {
        result: Err(ModelFailure::simple(ModelFailureKind::OutputLimit)),
        calls: Arc::new(Mutex::new(0)),
    });
    let sessions = thread::SessionRuntime {
        summarizer: Some(summarizer as Arc<dyn Summarizer>),
        context_window: Some(128),
    };
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (_t, claimed) = submit_and_claim(&pool, &owner, "next question").await;
    let (registry, events, wake, shutdown) = harness();
    let capturing: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let outcome = thread::execute_claimed_with_sessions(
        &pool,
        &owner,
        &claimed,
        Some(capturing),
        &registry,
        &events,
        &wake,
        &shutdown,
        None,
        None,
        sessions,
    )
    .await
    .expect("execute fallback turn");
    assert!(
        outcome.settled,
        "turn still executes after fallback compaction"
    );

    {
        let seen = seen.lock().expect("capture lock");
        assert!(
            seen[0].0[0].text.contains("Earlier context remains"),
            "recovery summary served: {}",
            seen[0].0[0].text
        );
        assert!(seen[0].0[0].text.contains("savedContextObject"));
    }

    let saved: Vec<(String,)> = sqlx::query_as(
        "SELECT object_key FROM private_objects \
         WHERE owner_id = $1 AND object_key LIKE 'artifacts/%'",
    )
    .bind(&owner)
    .fetch_all(&pool)
    .await
    .expect("read saved-context objects");
    assert_eq!(
        saved.len(),
        1,
        "serialized context saved to private_objects"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn checkpoint_repair_closes_interrupted_calls_on_next_open() {
    let (pool, owner) = setup("slice5-repair").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "send draft d9").await;
    // The request is held for approval. The next model request
    // needs a synthetic outcome for that call even after the question is published.
    let (agent, _steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "c1",
            "apps",
            json!({ "action": "GMAIL_SEND", "args": { "id": "d9" } }),
        )],
        None,
    )]);
    // Without a trust verdict the action pauses for owner confirmation.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let (outcome, _registry) = execute_tools_turn(
        &pool,
        &owner,
        &claimed,
        agent,
        Some(service.clone()),
        built_registry(Some(service)),
    )
    .await;
    assert!(outcome.settled);
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");

    // The next open exposes the synthetic unknown-outcome result.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (_t, next_claim) = submit_and_claim(&pool, &owner, "continue please").await;
    let (registry, events, wake, shutdown) = harness();
    let capturing: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let next = thread::execute_claimed(
        &pool,
        &owner,
        &next_claim,
        Some(capturing),
        &registry,
        &events,
        &wake,
        &shutdown,
    )
    .await
    .expect("execute after repair");
    assert!(next.settled);
    {
        let seen = seen.lock().expect("capture lock");
        assert!(
            seen[0]
                .0
                .iter()
                .any(|m| { m.role == "toolResult" && m.text.contains("outcome is unknown") }),
            "interrupted call closed with unknown-outcome result: {:?}",
            seen[0].0
        );
    }
    let blob = session_blob_text(&pool, &owner, claimed.thread_id).await;
    assert!(blob.contains("synthetic"), "repair entry persisted: {blob}");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_waiting_approval_records_it_as_not_run_and_keeps_the_update_once() {
    let (pool, owner) = setup("stop-waiting-approval").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "send draft d9").await;
    let published = "I found the requested draft.";
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![
            tool_call("update", "send_message", json!({"text": published})),
            tool_call(
                "held",
                "apps",
                json!({"action": "GMAIL_SEND", "args": {"id": "d9"}}),
            ),
        ],
        None,
    )]);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut approvals = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    approvals.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let approvals = Arc::new(approvals);
    let mut server = server_registry_with(&pool, &owner);
    server.approvals = Some(approvals.clone());
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (outcome, registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, Some(approvals), built).await;
    assert!(outcome.settled);
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    let before = assistant_texts(&pool, &owner, claimed.id).await;
    assert_eq!(before.len(), 2);
    assert!(before.iter().any(|text| text == published));
    assert_eq!(
        thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
            .await
            .unwrap(),
        1
    );
    assert_eq!(assistant_texts(&pool, &owner, claimed.id).await, before);
    assert!(calls.lock().unwrap().is_empty());

    let (_, next) = submit_and_claim(&pool, &owner, "continue after Stop").await;
    let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
    assert_stop_entry(&loaded.entries, claimed.id);
    let projected = nod_runtime::session::project(&loaded.entries);
    let held = projected
        .iter()
        .find(|entry| entry.message.tool_call_id.as_deref() == Some("held"))
        .unwrap();
    assert!(held.message.is_error && held.message.text.contains("did not run"));
    assert!(
        !ctx.history
            .iter()
            .any(|message| message.text.contains("outcome is unknown"))
    );
    assert_eq!(
        ctx.history
            .iter()
            .filter(|message| message.text == published)
            .count(),
        1
    );
    assert_eq!(
        session_blob_text(&pool, &owner, claimed.session_id)
            .await
            .matches(published)
            .count(),
        1,
        "the published update should not also be kept in the send_message arguments",
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_paused_payment_records_waiting_in_model_history_and_blocks_retry() {
    check_stopped_payment(PaymentStop::Waiting).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_legacy_payment_pause_does_not_report_a_completed_write() {
    check_stopped_payment(PaymentStop::LegacyWaiting).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_submitted_payment_with_resume_queued_preserves_the_retry_warning() {
    check_stopped_payment(PaymentStop::ResumeQueued).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_claimed_payment_before_resume_exists_preserves_the_retry_warning() {
    check_stopped_payment(PaymentStop::Entering).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PaymentStop {
    Waiting,
    LegacyWaiting,
    ResumeQueued,
    Entering,
}

async fn check_stopped_payment(stop: PaymentStop) {
    use nod_server::payments::{
        CardFill, DeterministicPaymentPresenter, FillFailure, NoopAnalytics, PaymentBrowser,
        PaymentResumeAdapter, Payments,
    };
    use nod_server::vault::{CheckedKeyStore, EnvKeyStore, save_card};

    struct Checkout {
        stop: PaymentStop,
        entered: Notify,
        finish: Notify,
    }
    #[async_trait::async_trait]
    impl PaymentBrowser for Checkout {
        async fn page_origin(&self, _: &str) -> Result<String, String> {
            Ok("https://shop.example.test".to_string())
        }

        async fn destinations(
            &self,
            _: &str,
            _: &serde_json::Value,
        ) -> Result<(String, serde_json::Value), String> {
            Ok((
                "checkout".to_string(),
                json!({"payButton": "https://shop.example.test"}),
            ))
        }

        async fn capture(&self, _: &str) -> Result<Vec<u8>, String> {
            Ok(vec![1, 2, 3])
        }

        async fn fill(
            &self,
            _: &CardFill,
            _: &(dyn Fn() -> bool + Send + Sync),
        ) -> Result<(), FillFailure> {
            match self.stop {
                PaymentStop::Waiting | PaymentStop::LegacyWaiting => {
                    panic!("opening a payment request must never fill or submit the checkout");
                }
                PaymentStop::Entering => {
                    self.entered.notify_one();
                    self.finish.notified().await;
                }
                PaymentStop::ResumeQueued => {}
            }
            Ok(())
        }
    }

    let (pool, owner) = setup("stop-paused-payment").await;
    let keys = Arc::new(CheckedKeyStore::new(
        Arc::new(EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    save_card(&pool, &keys, &owner, &json!({
        "kind": "card", "label": "Visa", "cardholder": "Fixture Owner", "expiryMonth": 12,
        "expiryYear": time::OffsetDateTime::now_utc().year() + 2, "cardNumber": "4111111111111111",
    })).await.unwrap();
    let checkout = Arc::new(Checkout {
        stop,
        entered: Notify::new(),
        finish: Notify::new(),
    });
    let payments = Arc::new(Payments::new(
        pool.clone(),
        owner.clone(),
        Some(keys),
        checkout.clone(),
        Arc::new(DeterministicPaymentPresenter),
        Arc::new(PaymentResumeAdapter::new(owner.clone())),
        Arc::new(NoopAnalytics),
    ));
    let mut server = server_registry_with(&pool, &owner);
    server.payments = Some(payments.clone());

    let request = "Pay the invoice";
    let (_, claimed) = submit_and_claim(&pool, &owner, request).await;
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "pay-invoice",
            "pay",
            json!({
                "amount": "43.20",
                "currency": "EUR",
                "fields": { "number": "#number", "expiryMonth": "#month", "expiryYear": "#year", "securityCode": "#cvv" }
            }),
        )],
        None,
    )]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (outcome, registry) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled);
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    let before = assistant_texts(&pool, &owner, claimed.id).await;
    let journal: (Uuid, String) = sqlx::query_as(
        "SELECT id, type FROM turn_events
         WHERE turn_id=$1 AND detail='pay-invoice' AND type LIKE 'tool_w%'",
    )
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(journal.1, "tool_waiting_for_owner");
    if stop == PaymentStop::LegacyWaiting {
        sqlx::query("UPDATE turn_events SET type='tool_write_complete' WHERE id=$1")
            .bind(journal.0)
            .execute(&pool)
            .await
            .unwrap();
    }
    assert_eq!(before.len(), 1);
    assert!(before[0].contains("Nod has not submitted the payment."));
    let acted = matches!(stop, PaymentStop::ResumeQueued | PaymentStop::Entering);
    let payment_id: Uuid =
        sqlx::query_scalar("SELECT id FROM vault_payments WHERE owner_id=$1 AND turn_id=$2")
            .bind(&owner)
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let temp = TestDir::new("nod-stop-payment");
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        temp.0.clone(),
    );
    state.data_root.clone_from(&temp.0);
    state.owner_id.clone_from(&owner);
    state.payments = Some(payments);
    let app = nod_server::payments::routes().with_state(state);
    let uri = format!("/api/payment-requests/{payment_id}");
    let submission = post_json(
        &app,
        &uri,
        &[("content-type", "application/json")],
        br#"{"code":"123"}"#.to_vec(),
    );
    tokio::pin!(submission);
    if stop == PaymentStop::Entering {
        let entered = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            checkout.entered.notified(),
        );
        tokio::select! {
            result = entered => result.expect("payment reaches checkout before Stop"),
            response = submission.as_mut() => panic!("submission ended before Stop: {response:?}"),
        }
    } else if stop == PaymentStop::ResumeQueued {
        assert_eq!(
            submission.as_mut().await,
            (StatusCode::OK, json!({"ok": true}))
        );
    }
    let (status, resume): (String, Option<String>) = sqlx::query_as(
        "SELECT p.status, (SELECT r.status FROM turns r WHERE r.owner_id=p.owner_id
           AND r.parent_turn_id=p.turn_id AND r.source='resume')
         FROM vault_payments p WHERE p.id=$1",
    )
    .bind(payment_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, if acted { "consumed" } else { "pending" });
    assert_eq!(
        resume.as_deref(),
        (stop == PaymentStop::ResumeQueued).then_some("queued")
    );
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    assert_eq!(
        thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
            .await
            .unwrap(),
        if stop == PaymentStop::ResumeQueued {
            2
        } else {
            1
        }
    );

    let (_, next) = submit_and_claim(&pool, &owner, "Continue after Stop").await;
    let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
    assert_stop_entry(&loaded.entries, claimed.id);
    if acted {
        assert_waiting_retry_warning(&ctx.history, "pay");
        if stop == PaymentStop::Entering {
            checkout.finish.notify_one();
            assert_eq!(submission.await, (StatusCode::OK, json!({"ok": true})));
        }
        return;
    }
    assert_eq!(
        ctx.history,
        [
            HistoryMessage::user(request),
            HistoryMessage {
                role: "toolResult".to_string(),
                text: "This turn was stopped while waiting for the owner.".to_string(),
            },
            HistoryMessage::assistant(&before[0]),
            HistoryMessage::assistant(STOP_NOTICE),
        ]
    );

    sqlx::query("UPDATE turns SET parent_turn_id=$2 WHERE id=$1")
        .bind(next.id)
        .bind(claimed.id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        thread::requeue_read_only_retry(
            &pool,
            &owner,
            next.thread_id,
            next.id,
            Some(next.fence_token),
            "try again"
        )
        .await
        .unwrap(),
        None
    );
    sqlx::query("UPDATE turn_events SET type='tool_write_no_effect' WHERE id=$1")
        .bind(journal.0)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        thread::requeue_read_only_retry(
            &pool,
            &owner,
            next.thread_id,
            next.id,
            Some(next.fence_token),
            "try again"
        )
        .await
        .unwrap()
        .is_some(),
        "the pending payment journal was the only retry blocker"
    );
}

fn assert_waiting_retry_warning(history: &[HistoryMessage], tool: &str) {
    let warning = format!("{tool}: {}", nod_runtime::session::UNKNOWN_OUTCOME_TEXT);
    let results: Vec<_> = history
        .iter()
        .filter(|message| message.role == "toolResult")
        .map(|message| message.text.as_str())
        .collect();
    assert_eq!(results, [warning.as_str()]);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_an_exposed_browser_handoff_before_done_preserves_the_retry_warning() {
    check_stopped_sign_in(false).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stopping_a_pause_with_only_a_resume_child_preserves_the_retry_warning() {
    check_stopped_sign_in(true).await;
}

async fn check_stopped_sign_in(resume_queued: bool) {
    let (pool, owner) = setup("stop-sign-in").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "Sign in to the site").await;
    let browser_id = claimed.session_id.to_string();
    let mut args = json!({"origin": "https://example.com", "message": "Sign in to continue."});
    if !resume_queued {
        args["browserId"] = json!(browser_id);
    }
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call("sign-in", "sign_in", args)],
        None,
    )]);
    let acts = Arc::new(Mutex::new(Vec::new()));
    let browser = Arc::new(FakeBrowserComputer {
        page: tier2_browser_page(),
        unavailable: false,
        acts: acts.clone(),
    });
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(nod_runtime::executor::BrowserToolRegistry::new(
            Arc::new(server_registry_with(&pool, &owner)),
            Some(browser.clone()),
        )),
        defs: bind_tool_defs(
            &ToolBindOptions {
                include_computer: true,
                ..ToolBindOptions::default()
            },
            &[],
        ),
        memory: None,
        learned_skills: None,
    };
    let (outcome, registry) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled);
    let row: (String, Option<String>) =
        sqlx::query_as("SELECT status, handoff_browser_id FROM turns WHERE id=$1")
            .bind(claimed.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.0, "waiting");
    assert_eq!(
        row.1.as_deref(),
        (!resume_queued).then_some(browser_id.as_str())
    );

    if resume_queued {
        let mut tx = pool.begin().await.unwrap();
        assert!(
            thread::resume_turn_on_conn(
                &mut tx,
                &owner,
                claimed.id,
                &format!("handoff:{}", claimed.id),
                "Check whether sign-in finished.",
                false,
            )
            .await
            .unwrap()
        );
        tx.commit().await.unwrap();
    } else {
        let temp = TestDir::new("nod-stop-handoff");
        let mut state = AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            temp.0.clone(),
        );
        state.data_root.clone_from(&temp.0);
        state.owner_id.clone_from(&owner);
        state.browser = Some(browser);
        let app = nod_server::browser_handoff::routes().with_state(state);
        let (status, body) = post_json(
            &app,
            "/api/browser-handoff/navigate",
            &[("content-type", "application/json")],
            json!({"turnId": claimed.id, "action": "reload"})
                .to_string()
                .into_bytes(),
        )
        .await;
        assert_eq!((status, body), (StatusCode::OK, json!({"ok": true})));
        let acts = acts.lock().unwrap();
        assert_eq!(acts.len(), 1);
        assert_eq!(acts[0].0, browser_id);
        assert_eq!(acts[0].1.action, nod_ports::BrowserActionKind::Reload);
    }
    assert_eq!(
        thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
            .await
            .unwrap(),
        if resume_queued { 2 } else { 1 }
    );
    let (_, next) = submit_and_claim(&pool, &owner, "Continue after Stop").await;
    let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
    assert_stop_entry(&loaded.entries, claimed.id);
    assert_waiting_retry_warning(&ctx.history, "sign_in");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn context_restart_drops_model_context_but_keeps_thread() {
    let (pool, owner) = setup("slice5-restart").await;
    let (thread_id, _first) =
        execute_text_turn(&pool, &owner, "before clear secret phrase", "secret reply").await;

    let mut conn = pool.acquire().await.expect("conn for clear");
    thread::clear_chat_context_on_conn(&mut conn, &owner, thread_id, None)
        .await
        .expect("clear markers");
    drop(conn);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (_t, second_claim) = submit_and_claim(&pool, &owner, "fresh start question").await;
    let (registry, events, wake, shutdown) = harness();
    let capturing: Arc<dyn Agent> = Arc::new(CapturingAgent { seen: seen.clone() });
    let outcome = thread::execute_claimed(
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
    .expect("execute post-restart turn");
    assert!(outcome.settled);
    let seen = seen.lock().expect("capture lock");
    assert_eq!(seen[0].1, "fresh start question");
    assert!(
        !seen[0].0.iter().any(|m| m.text.contains("before clear")),
        "pre-restart context dropped: {:?}",
        seen[0].0
    );
    assert!(
        !seen[0].0.iter().any(|m| m.text.contains("secret reply")),
        "pre-restart reply dropped: {:?}",
        seen[0].0
    );
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 6 Part B: activation wiring tests. These pin the
// loop outcomes (drain -> proactive turn, wake enqueues, poll
// token persistence, watch activation) against the landed Part A
// surface: `thread::ProactivityWakePort` wired via
// `Integrations::with_wake_port`, `thread::proactivity_due`,
// `thread::record_proactive_signal_on_conn`, and
// `thread::TriageHeartbeatHandler` over composition phases.

struct Slice6FakeReader {
    token: Arc<Mutex<String>>,
}

#[async_trait::async_trait]
impl nod_ports::ActivityReader for Slice6FakeReader {
    async fn read(
        &self,
        _account_id: &str,
        _query: &nod_ports::ObservationQuery,
    ) -> Result<nod_ports::ObservationBatch, nod_ports::IntegrationError> {
        Ok(nod_ports::ObservationBatch::default())
    }

    async fn change_token(&self, _account_id: &str) -> Result<String, nod_ports::IntegrationError> {
        Ok(self.token.lock().expect("token lock").clone())
    }
}

struct Slice6FakeProvider {
    subscribes: Arc<Mutex<usize>>,
    reader: Option<Arc<dyn nod_ports::ActivityReader>>,
}

#[async_trait::async_trait]
impl nod_ports::IntegrationProvider for Slice6FakeProvider {
    fn id(&self) -> &str {
        "slice6-fake"
    }

    fn configured(&self) -> bool {
        true
    }

    fn webhooks_configured(&self) -> bool {
        true
    }

    fn supports_subscriptions(&self) -> Vec<String> {
        vec!["gmail".to_string()]
    }

    async fn subscribe(
        &self,
        _owner_id: &str,
        _service: &str,
        _account_id: &str,
    ) -> Result<String, nod_ports::IntegrationError> {
        *self.subscribes.lock().expect("subscribe lock") += 1;
        Ok("trigger-slice6".to_string())
    }

    fn activity(&self, _service: &str) -> Option<std::sync::Arc<dyn nod_ports::ActivityReader>> {
        self.reader.clone()
    }
}

fn slice6_wake_port(
    pool: &PgPool,
    owner: &str,
    wake: &Arc<Notify>,
) -> Arc<nod_server::thread::ProactivityWakePort> {
    Arc::new(nod_server::thread::ProactivityWakePort::new(
        pool.clone(),
        owner.to_string(),
        wake.clone(),
    ))
}

async fn slice6_due(pool: &PgPool, owner: &str, wake: &Arc<Notify>) {
    let _ = nod_server::thread::proactivity_due(pool, owner, &[], wake).await;
}

fn slice6_integrations(
    pool: &PgPool,
    owner: &str,
    provider: Arc<dyn nod_ports::IntegrationProvider>,
    wake_port: Option<Arc<nod_server::thread::ProactivityWakePort>>,
) -> nod_server::integrations::Integrations {
    let value = nod_server::integrations::Integrations::new(
        pool.clone(),
        owner.to_string(),
        provider,
        "http://127.0.0.1:1".to_string(),
        false,
        EventBus::new(),
        None,
        None,
        None,
    )
    .expect("integrations");
    if let Some(wake_port) = wake_port {
        value.with_wake_port(wake_port);
    }
    value
}

async fn slice6_set_preferences(pool: &PgPool, owner: &str, proactive_paused: bool) {
    sqlx::query(
        "INSERT INTO preferences(owner_id, proactive_paused, quiet_hours_enabled) \
         VALUES($1, $2, false) \
         ON CONFLICT(owner_id) DO UPDATE SET proactive_paused = EXCLUDED.proactive_paused, \
           quiet_hours_enabled = false",
    )
    .bind(owner)
    .bind(proactive_paused)
    .execute(pool)
    .await
    .expect("set proactive preferences");
}

async fn slice6_seed_connection(
    pool: &PgPool,
    owner: &str,
    connection_id: Uuid,
    account_id: &str,
    trigger: Option<&str>,
    activity_token: Option<&str>,
) {
    sqlx::query(
        "INSERT INTO app_connections(id, owner_id, slug, account_id, trigger_id, \
           triggers_enabled, provider_id, watch_requested, account_active, \
           activity_token, watch_revision, inbox_failed, activity_failed) \
         VALUES($1, $2, 'gmail', $3, $4, $5, 'slice6-fake', true, true, $6, 1, false, false)",
    )
    .bind(connection_id)
    .bind(owner)
    .bind(account_id)
    .bind(trigger)
    .bind(trigger.is_some())
    .bind(activity_token)
    .execute(pool)
    .await
    .expect("seed app connection");
}

async fn slice6_proactive_turn_count(pool: &PgPool, owner: &str) -> i64 {
    let (count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM turns WHERE owner_id = $1 AND proactive AND source = 'event'",
    )
    .bind(owner)
    .fetch_one(pool)
    .await
    .expect("count proactive event turns");
    count
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn integration_webhook_event_drains_to_queued_proactive_turn() {
    let (pool, owner) = setup("slice6-drain").await;
    let (_registry, _events, wake, _shutdown) = harness();
    let _thread_id = execute_text_turn(&pool, &owner, "seed thread", "seeded")
        .await
        .0;
    slice6_set_preferences(&pool, &owner, false).await;
    let connection_id = Uuid::new_v4();
    slice6_seed_connection(
        &pool,
        &owner,
        connection_id,
        "acct-1",
        Some("trigger-slice6"),
        None,
    )
    .await;
    // Per-run event id: `integration_events.id` is global, so a
    // fixed id collides with rows left by earlier runs.
    let event_id = format!("slice6-fake:{owner}:evt-1");
    sqlx::query(
        "INSERT INTO integration_events(id, owner_id, summary, state, slug, account_id, \
           trigger_id, provider_id) \
         VALUES($2, $1, 'New mail arrived', 'queued', 'gmail', \
           'acct-1', 'trigger-slice6', 'slice6-fake')",
    )
    .bind(&owner)
    .bind(&event_id)
    .execute(&pool)
    .await
    .expect("seed queued event");

    let wake_port = slice6_wake_port(&pool, &owner, &wake);
    let provider: Arc<dyn nod_ports::IntegrationProvider> = Arc::new(Slice6FakeProvider {
        subscribes: Arc::new(Mutex::new(0)),
        reader: None,
    });
    let integrations = slice6_integrations(&pool, &owner, provider, Some(wake_port));

    // One drain tick: claim -> wake (signal) -> delivered -> settle.
    integrations.drain().await;
    let (state,): (String,) = sqlx::query_as("SELECT state FROM integration_events WHERE id = $1")
        .bind(&event_id)
        .fetch_one(&pool)
        .await
        .expect("read drained event");
    assert_eq!(state, "delivered", "drain delivered the matched event");
    let source_id = format!("connections:{connection_id}");
    let (signals,): (i64,) = sqlx::query_as(
        "SELECT signal_version FROM proactive_sources \
         WHERE owner_id = $1 AND source_id = $2",
    )
    .bind(&owner)
    .bind(&source_id)
    .fetch_one(&pool)
    .await
    .expect("read signaled source");
    assert!(signals >= 1, "drain wake recorded a proactive signal");

    slice6_due(&pool, &owner, &wake).await;
    assert_eq!(
        slice6_proactive_turn_count(&pool, &owner).await,
        1,
        "exactly one proactive event turn enqueued"
    );

    // Replay: a delivered event never re-drains, and the busy
    // proactive turn blocks a second enqueue.
    integrations.drain().await;
    slice6_due(&pool, &owner, &wake).await;
    assert_eq!(slice6_proactive_turn_count(&pool, &owner).await, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn proactivity_due_enqueues_event_turn_and_respects_pause() {
    let (pool, owner) = setup("slice6-pause").await;
    let (_registry, _events, wake, _shutdown) = harness();
    let _thread_id = execute_text_turn(&pool, &owner, "seed thread", "seeded")
        .await
        .0;
    let mut conn = pool.acquire().await.expect("conn for signal");
    nod_server::thread::record_proactive_signal_on_conn(
        &mut conn,
        &owner,
        "connections:slice6-pause",
        "Pause test",
        "rev-1",
        Some("checkpoint summary"),
    )
    .await
    .expect("record proactive signal");
    drop(conn);

    // Paused (the preferences default): `due()` enqueues nothing.
    slice6_set_preferences(&pool, &owner, true).await;
    slice6_due(&pool, &owner, &wake).await;
    assert_eq!(
        slice6_proactive_turn_count(&pool, &owner).await,
        0,
        "paused proactivity enqueues no turn"
    );

    // Unpaused: exactly one turn, and a second `due()` is a no-op
    // while that turn is still queued (single-flight busy check).
    slice6_set_preferences(&pool, &owner, false).await;
    slice6_due(&pool, &owner, &wake).await;
    assert_eq!(slice6_proactive_turn_count(&pool, &owner).await, 1);
    slice6_due(&pool, &owner, &wake).await;
    assert_eq!(slice6_proactive_turn_count(&pool, &owner).await, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn integration_activity_change_signals_proactive_source() {
    // Upstream has no discovered-connection poll (status derives
    // from the persisted `reconnect_required` flag, research §2);
    // the poll that persists state is the managed activity-token
    // poll: the new token is written back fenced and survives a
    // second tick unchanged.
    let (pool, owner) = setup("slice6-activity").await;
    let connection_id = Uuid::new_v4();
    slice6_seed_connection(
        &pool,
        &owner,
        connection_id,
        "acct-1",
        Some("trigger-slice6"),
        Some("tok-1"),
    )
    .await;
    let reader: Arc<dyn nod_ports::ActivityReader> = Arc::new(Slice6FakeReader {
        token: Arc::new(Mutex::new("tok-2".to_string())),
    });
    let provider: Arc<dyn nod_ports::IntegrationProvider> = Arc::new(Slice6FakeProvider {
        subscribes: Arc::new(Mutex::new(0)),
        reader: Some(reader),
    });
    let integrations = slice6_integrations(&pool, &owner, provider, None);

    integrations.poll_activity_changes().await;
    let (token, failed): (Option<String>, bool) =
        sqlx::query_as("SELECT activity_token, activity_failed FROM app_connections WHERE id = $1")
            .bind(connection_id)
            .fetch_one(&pool)
            .await
            .expect("read polled connection");
    assert_eq!(token.as_deref(), Some("tok-2"), "new token persisted");
    assert!(!failed, "successful poll clears the failure flag");

    integrations
        .poll_activity_changes_only(&[connection_id])
        .await;
    let (token_after,): (Option<String>,) =
        sqlx::query_as("SELECT activity_token FROM app_connections WHERE id = $1")
            .bind(connection_id)
            .fetch_one(&pool)
            .await
            .expect("re-read polled connection");
    assert_eq!(
        token_after.as_deref(),
        Some("tok-2"),
        "token survives a second tick"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn integrations_sync_watches_activates_due_watch_once() {
    let (pool, owner) = setup("slice6-watch").await;
    let connection_id = Uuid::new_v4();
    slice6_seed_connection(&pool, &owner, connection_id, "acct-9", None, None).await;
    let subscribes = Arc::new(Mutex::new(0usize));
    let provider: Arc<dyn nod_ports::IntegrationProvider> = Arc::new(Slice6FakeProvider {
        subscribes: subscribes.clone(),
        reader: None,
    });
    let integrations = slice6_integrations(&pool, &owner, provider, None);

    integrations.sync_watches().await;
    let (trigger,): (Option<String>,) =
        sqlx::query_as("SELECT trigger_id FROM app_connections WHERE id = $1")
            .bind(connection_id)
            .fetch_one(&pool)
            .await
            .expect("read watched connection");
    assert_eq!(trigger.as_deref(), Some("trigger-slice6"));

    integrations.sync_watches().await;
    assert_eq!(
        *subscribes.lock().expect("subscribe lock"),
        1,
        "second tick subscribes nothing (trigger already saved)"
    );
}

struct ScriptedWakePort {
    outcomes: Arc<Mutex<VecDeque<Result<nod_server::tasks::WakeOutcome, String>>>>,
}

#[async_trait::async_trait]
impl nod_server::tasks::WakeCheckPort for ScriptedWakePort {
    async fn evaluate(
        &self,
        _thread_id: Uuid,
        _task_id: Uuid,
        _check: &nod_server::tasks::WakeCheck,
    ) -> Result<nod_server::tasks::WakeOutcome, String> {
        self.outcomes
            .lock()
            .expect("wake outcomes lock")
            .pop_front()
            .unwrap_or_else(|| Err("no scripted wake outcome".to_string()))
    }
}

/// Start one task on the real runtime, settle its child turn, and
/// leave it open with no live turn in its session (the
/// `wake_due` precondition), mirroring the Slice 2 flow test.
async fn slice6_start_task(
    pool: &PgPool,
    owner: &str,
    registry: &Arc<TurnRegistry>,
    events: &EventBus,
    wake: &Arc<Notify>,
    shutdown: &Arc<AtomicBool>,
    wake_port: Option<Arc<dyn nod_server::tasks::WakeCheckPort>>,
) -> (Arc<Tasks>, Uuid, Uuid) {
    let runtime = Arc::new(ThreadTaskRuntime::new(
        owner.to_string(),
        registry.clone(),
        wake.clone(),
        shutdown.clone(),
    ));
    let ports = nod_server::tasks::TaskPorts {
        evaluate_wake_check: wake_port,
        ..Default::default()
    };
    let tasks = Arc::new(Tasks::with_ports(
        pool.clone(),
        owner.to_string(),
        runtime,
        events.clone(),
        ports,
    ));
    let submitted = thread::submit_user_message(pool, owner, "watch the report", None, None, 0)
        .await
        .expect("submit main turn");
    let thread_id = submitted.thread_id;
    let main_claimed = claim_and_register(pool, owner, thread_id, registry, thread_id).await;
    let main_turn = TurnRef {
        thread_id,
        turn_id: main_claimed.id,
        task_message_id: None,
    };
    let started = tasks
        .execute(
            &main_turn,
            &json!({"action":"start","title":"Watch report","doneWhen":"Reported","message":"On it"}),
            Some(submitted.message_id),
            None,
            false,
            None,
        )
        .await
        .expect("start task");
    let task_id =
        Uuid::parse_str(started["id"].as_str().expect("task id")).expect("task id parses");
    let child_id = latest_turn_in_session(pool, owner, task_id).await;
    let child_claimed = claim_and_register(pool, owner, thread_id, registry, task_id).await;
    let child = TurnRef {
        thread_id,
        turn_id: child_id,
        task_message_id: None,
    };
    tasks.inherit(&child).await.expect("inherit task child");
    sqlx::query(
        "UPDATE turns SET status = 'succeeded', finished_at = now() \
         WHERE id = ANY($1::uuid[])",
    )
    .bind([main_claimed.id, child_id])
    .execute(pool)
    .await
    .expect("settle main and child turns");
    registry.unregister(main_claimed.id, main_claimed.fence_token);
    registry.unregister(child_id, child_claimed.fence_token);
    (tasks, task_id, thread_id)
}

async fn slice6_arm_due_check(pool: &PgPool, owner: &str, task_id: Uuid) {
    sqlx::query(
        "UPDATE tasks SET wake_check = $2::jsonb, next_check = now() - interval '1 minute' \
         WHERE id = $1 AND owner_id = $3",
    )
    .bind(task_id)
    .bind(json!({
        "kind": "file_exists",
        "target": "report.txt",
        "baseline": "absent",
        "intervalMinutes": 15,
    }))
    .bind(owner)
    .execute(pool)
    .await
    .expect("arm due wake check");
}

async fn slice6_session_turn_count(pool: &PgPool, owner: &str, session_id: Uuid) -> i64 {
    let (count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM turns WHERE owner_id = $1 AND session_id = $2")
            .bind(owner)
            .bind(session_id)
            .fetch_one(pool)
            .await
            .expect("count session turns");
    count
}

async fn slice6_force_next_check_due(pool: &PgPool, task_id: Uuid) {
    sqlx::query("UPDATE tasks SET next_check = now() - interval '1 minute' WHERE id = $1")
        .bind(task_id)
        .execute(pool)
        .await
        .expect("force next check due");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn wake_check_unchanged_reschedules_without_new_turn() {
    let (pool, owner) = setup("slice6-wake-unchanged").await;
    let (registry, events, wake, shutdown) = harness();
    let port = Arc::new(ScriptedWakePort {
        outcomes: Arc::new(Mutex::new(VecDeque::from(vec![Ok(
            nod_server::tasks::WakeOutcome {
                changed: false,
                baseline: Some("present".to_string()),
                summary: None,
            },
        )]))),
    });
    let (tasks, task_id, _thread_id) = slice6_start_task(
        &pool,
        &owner,
        &registry,
        &events,
        &wake,
        &shutdown,
        Some(port),
    )
    .await;
    slice6_arm_due_check(&pool, &owner, task_id).await;
    let before = slice6_session_turn_count(&pool, &owner, task_id).await;

    tasks.wake_due().await.expect("wake due tasks");

    assert_eq!(
        slice6_session_turn_count(&pool, &owner, task_id).await,
        before,
        "unchanged check creates no turn"
    );
    let (future, baseline, failures_cleared): (bool, Option<String>, bool) = sqlx::query_as(
        "SELECT next_check > now(), wake_check ->> 'baseline', \
           (wake_check -> 'failures') IS NULL FROM tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("read rescheduled task");
    assert!(future, "next check rescheduled into the future");
    assert_eq!(baseline.as_deref(), Some("present"), "baseline updated");
    assert!(failures_cleared, "failure count cleared");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn wake_check_changed_resumes_task_with_precheck_summary() {
    let (pool, owner) = setup("slice6-wake-changed").await;
    let (registry, events, wake, shutdown) = harness();
    let port = Arc::new(ScriptedWakePort {
        outcomes: Arc::new(Mutex::new(VecDeque::from(vec![Ok(
            nod_server::tasks::WakeOutcome {
                changed: true,
                baseline: Some("present".to_string()),
                summary: Some("report.txt now exists".to_string()),
            },
        )]))),
    });
    let (tasks, task_id, _thread_id) = slice6_start_task(
        &pool,
        &owner,
        &registry,
        &events,
        &wake,
        &shutdown,
        Some(port),
    )
    .await;
    slice6_arm_due_check(&pool, &owner, task_id).await;
    let (due, check): (time::OffsetDateTime, serde_json::Value) =
        sqlx::query_as("SELECT next_check,wake_check FROM tasks WHERE id=$1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let before = slice6_session_turn_count(&pool, &owner, task_id).await;

    tasks.wake_due().await.expect("wake due tasks");

    assert_eq!(
        slice6_session_turn_count(&pool, &owner, task_id).await,
        before + 1,
        "changed check resumes exactly one turn"
    );
    let resumed_id = latest_turn_in_session(&pool, &owner, task_id).await;
    let (prompt, source_id): (String, Option<String>) =
        sqlx::query_as("SELECT prompt, source_id FROM turns WHERE id = $1")
            .bind(resumed_id)
            .fetch_one(&pool)
            .await
            .expect("read resumed turn");
    assert!(
        prompt.contains("Pre-check detected: report.txt now exists"),
        "resumed prompt carries the pre-check summary: {prompt}"
    );
    assert!(
        source_id
            .as_deref()
            .is_some_and(|source| source.starts_with("task-check:")),
        "resumed source_id: {source_id:?}"
    );
    let (cleared, check_cleared): (bool, bool) =
        sqlx::query_as("SELECT next_check IS NULL, wake_check IS NULL FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read claimed task");
    assert!(cleared && check_cleared, "claim clears the check");

    // The evaluator has no more scripted results. Replaying this check
    // should consume it without evaluating or rescheduling it.
    sqlx::query("UPDATE turns SET status='succeeded',finished_at=now() WHERE id=$1")
        .bind(resumed_id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE tasks SET next_check=$2,wake_check=$3 WHERE id=$1")
        .bind(task_id)
        .bind(due)
        .bind(check)
        .execute(&pool)
        .await
        .unwrap();
    tasks.wake_due().await.unwrap();
    let consumed: bool = sqlx::query_scalar(
        "SELECT next_check IS NULL AND wake_check IS NULL FROM tasks WHERE id=$1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(consumed);
    assert_eq!(
        slice6_session_turn_count(&pool, &owner, task_id).await,
        before + 1
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn wake_check_third_failure_wakes_with_failure_summary() {
    let (pool, owner) = setup("slice6-wake-failures").await;
    let (registry, events, wake, shutdown) = harness();
    let port = Arc::new(ScriptedWakePort {
        outcomes: Arc::new(Mutex::new(VecDeque::from(vec![
            Err("boom".to_string()),
            Err("boom".to_string()),
            Err("boom".to_string()),
        ]))),
    });
    let (tasks, task_id, _thread_id) = slice6_start_task(
        &pool,
        &owner,
        &registry,
        &events,
        &wake,
        &shutdown,
        Some(port),
    )
    .await;
    slice6_arm_due_check(&pool, &owner, task_id).await;
    let before = slice6_session_turn_count(&pool, &owner, task_id).await;

    for expected_failures in [1_i32, 2_i32] {
        tasks.wake_due().await.expect("wake due tasks");
        assert_eq!(
            slice6_session_turn_count(&pool, &owner, task_id).await,
            before,
            "failure {expected_failures} creates no turn yet"
        );
        let (failures,): (i32,) =
            sqlx::query_as("SELECT (wake_check ->> 'failures')::int FROM tasks WHERE id = $1")
                .bind(task_id)
                .fetch_one(&pool)
                .await
                .expect("read failure count");
        assert_eq!(failures, expected_failures);
        slice6_force_next_check_due(&pool, task_id).await;
    }

    tasks.wake_due().await.expect("third wake due");
    assert_eq!(
        slice6_session_turn_count(&pool, &owner, task_id).await,
        before + 1,
        "third failure wakes the task"
    );
    let resumed_id = latest_turn_in_session(&pool, &owner, task_id).await;
    let (prompt,): (String,) = sqlx::query_as("SELECT prompt FROM turns WHERE id = $1")
        .bind(resumed_id)
        .fetch_one(&pool)
        .await
        .expect("read failure-resumed turn");
    assert!(
        prompt.contains("Wake check failed 3 times"),
        "resumed prompt carries the failure summary: {prompt}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn heartbeat_job_executes_triage_sweep_instead_of_deferring() {
    let (pool, owner) = setup("slice6-heartbeat").await;
    let (registry, events, wake, shutdown) = harness();
    let (tasks, task_id, _thread_id) =
        slice6_start_task(&pool, &owner, &registry, &events, &wake, &shutdown, None).await;
    slice6_force_next_check_due(&pool, task_id).await;
    let before = slice6_session_turn_count(&pool, &owner, task_id).await;

    // Unique queue per run: `nod_jobs` is not owner-scoped, so
    // the shared "heartbeat" queue would claim rows left over
    // from earlier runs before this test's job.
    let queue = format!("heartbeat-{owner}");
    let mut conn = pool.acquire().await.expect("conn for queue create");
    jobs::create_queue(
        &mut conn,
        &queue,
        jobs::QueueDefaults {
            retry_limit: 0,
            ..Default::default()
        },
    )
    .await
    .expect("create heartbeat queue");
    drop(conn);
    let job_id = jobs::send(&pool, &queue, json!({}), &jobs::SendOptions::default())
        .await
        .expect("send heartbeat job");

    // The production handler in `main.rs` composes the same
    // phases over the same services; the binary crate is not
    // importable here, so this test builds the landed handler
    // with test-local phases (sweep = tasks `wake_due`, due =
    // proactivity settle with an empty catalog).
    let sweep_tasks = tasks.clone();
    let sweep_phase: nod_server::thread::HeartbeatPhase = Arc::new(move || {
        let phase_tasks = sweep_tasks.clone();
        Box::pin(async move {
            let _ = phase_tasks.wake_due().await;
        })
    });
    let due_pool = pool.clone();
    let due_owner = owner.clone();
    let due_wake = wake.clone();
    let due_phase: nod_server::thread::HeartbeatPhase = Arc::new(move || {
        let phase_pool = due_pool.clone();
        let phase_owner = due_owner.clone();
        let phase_wake = due_wake.clone();
        Box::pin(async move {
            let _ =
                nod_server::thread::proactivity_due(&phase_pool, &phase_owner, &[], &phase_wake)
                    .await;
        })
    });
    let handler: Arc<dyn jobs::JobHandler> = Arc::new(
        nod_server::thread::TriageHeartbeatHandler::new(sweep_phase, due_phase),
    );
    let ran = jobs::process_one(&pool, &queue, None, handler.as_ref())
        .await
        .expect("process heartbeat job");
    assert!(ran, "heartbeat worker claimed the job");
    let (job_state,): (String,) = sqlx::query_as("SELECT state FROM nod_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("read heartbeat job");
    assert_eq!(job_state, "completed", "heartbeat completes, never defers");
    assert_eq!(
        slice6_session_turn_count(&pool, &owner, task_id).await,
        before + 1,
        "sweep alone resumed the due task"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn discovered_reconnect_required_persists_and_blocks_binding() {
    // No discovered-status poll exists upstream (research §2):
    // status derives from the persisted `reconnect_required`
    // flag, flipped only by token/catalog auth failures. This
    // pins the derivation and its persistence: a vault failure
    // must not flip the flag, and once set it sticks.
    let (pool, owner) = setup("slice6-discovered-status").await;
    let connection_id = Uuid::new_v4();
    let path_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO discovered_connections(id, owner_id, service, name, account_name, \
           account_id, paths, reconnect_required) \
         VALUES($1, $2, 'example', 'Example', 'acct', $3, $4::jsonb, false)",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(Uuid::new_v4())
    .bind(json!([{
        "id": path_id.to_string(),
        "kind": "http",
        "endpoint": "https://api.example.com/v1",
        "auth": "bearer",
    }]))
    .execute(&pool)
    .await
    .expect("insert discovered row");

    let integrations = slice6_integrations(&pool, &owner, Arc::new(StubIntegrationProvider), None)
        .with_discovered(
            Arc::new(FakeDiscoveredTransport),
            Arc::new(FakeDiscoveredOAuth),
        );
    let current = integrations
        .discovered_binding(&connection_id.to_string())
        .await
        .expect("current binding")
        .expect("binding present while connected");
    let args = json!({
        "connectionId": connection_id.to_string(),
        "pathId": path_id.to_string(),
        "method": "GET",
        "path": "users",
    });
    let error = integrations
        .discovered_execute("CONNECTED_HTTP", &args, Some(current.as_str()), None, None)
        .await
        .expect_err("vault unwired must fail closed");
    assert!(error.not_run, "pre-dispatch failure is notRun: {error:?}");
    let (reconnect_required,): (bool,) =
        sqlx::query_as("SELECT reconnect_required FROM discovered_connections WHERE id = $1")
            .bind(connection_id)
            .fetch_one(&pool)
            .await
            .expect("read reconnect flag after vault failure");
    assert!(
        !reconnect_required,
        "vault failure alone does not flip reconnect_required"
    );

    sqlx::query("UPDATE discovered_connections SET reconnect_required = true WHERE id = $1")
        .bind(connection_id)
        .execute(&pool)
        .await
        .expect("simulate sign-in-gone flip");
    for _ in 0..2 {
        let binding = integrations
            .discovered_binding(&connection_id.to_string())
            .await
            .expect("binding after flip");
        assert!(binding.is_none(), "reconnect_required blocks the binding");
    }
    let (reconnect_required,): (bool,) =
        sqlx::query_as("SELECT reconnect_required FROM discovered_connections WHERE id = $1")
            .bind(connection_id)
            .fetch_one(&pool)
            .await
            .expect("re-read reconnect flag");
    assert!(
        reconnect_required,
        "flag persists with no poll loop running"
    );
}

// ---- Slice 7 Part B: channels + audio (Tier 2) -------------------
//
// Synthetic updates only; no live provider calls. Telegram
// ingress is driven through the real axum router (webhook secret
// gate included); WhatsApp is driven through the shared drain
// with a normalized message (the signed-envelope path is covered
// by the provider signature tests and the GET handshake below);
// audio drives `POST /api/messages/audio` with a fake speech
// provider.

const TELEGRAM_SECRET: &str = "0123456789abcdef0123456789abcdef0123456789ab";
const TELEGRAM_ALLOWED: &str = "424242";

async fn channel_test_state(pool: &PgPool, owner: &str) -> (AppState, TestDir) {
    let mut managed: BTreeMap<ChannelProvider, BTreeMap<String, String>> = BTreeMap::new();
    let mut telegram: BTreeMap<String, String> = BTreeMap::new();
    telegram.insert("TELEGRAM_ENABLED".to_string(), "true".to_string());
    telegram.insert(
        "TELEGRAM_BOT_TOKEN".to_string(),
        "123456:testtokenvalue1234567890".to_string(),
    );
    telegram.insert(
        "TELEGRAM_ALLOWED_USER_ID".to_string(),
        TELEGRAM_ALLOWED.to_string(),
    );
    telegram.insert(
        "TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string(),
        TELEGRAM_SECRET.to_string(),
    );
    telegram.insert("TELEGRAM_MODE".to_string(), "webhook".to_string());
    managed.insert(ChannelProvider::Telegram, telegram);
    let mut whatsapp: BTreeMap<String, String> = BTreeMap::new();
    whatsapp.insert("WHATSAPP_ENABLED".to_string(), "true".to_string());
    whatsapp.insert("WHATSAPP_MODE".to_string(), "cloud".to_string());
    whatsapp.insert("WHATSAPP_POLICY_CONFIRMED".to_string(), "true".to_string());
    whatsapp.insert("WHATSAPP_ACCESS_TOKEN".to_string(), "tok".to_string());
    whatsapp.insert("WHATSAPP_APP_SECRET".to_string(), "secret".to_string());
    whatsapp.insert("WHATSAPP_PHONE_NUMBER_ID".to_string(), "109876".to_string());
    whatsapp.insert(
        "WHATSAPP_ALLOWED_NUMBER".to_string(),
        "4915112345678".to_string(),
    );
    whatsapp.insert(
        "WHATSAPP_VERIFY_TOKEN".to_string(),
        "verify-token".to_string(),
    );
    managed.insert(ChannelProvider::Whatsapp, whatsapp);

    let verifier: Arc<dyn nod_ports::ChannelSetupVerifier> =
        Arc::new(nod_providers::ChatSdkSetupVerifier::new());
    let service = Arc::new(
        ChannelSettings::new(
            pool.clone(),
            owner.to_string(),
            None,
            verifier,
            managed,
            Arc::new(RebuildingApplyHook::new()),
            None,
        )
        .expect("channel settings"),
    );
    service.initialize().await.expect("initialize channels");
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id = owner.to_string();
    state.channel_settings = Some(service);
    let temp = TestDir::new("nod-slice7-test");
    state.data_root.clone_from(&temp.0);
    (state, temp)
}

async fn post_json(
    app: &axum::Router,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, serde_json::Value) {
    let mut builder = Request::builder().method("POST").uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null)
    };
    (status, value)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn telegram_webhook_message_creates_turn_and_links_inbox() {
    let (pool, owner) = setup("slice7-telegram").await;
    // The webhook source_id below is a fixed test constant and
    // inbox dedupe is global, so clear any row a previous run on
    // this disposable database left behind.
    sqlx::query("DELETE FROM channel_inbox WHERE source_id = $1")
        .bind("channel:telegram:123456:424242:77")
        .execute(&pool)
        .await
        .expect("clear stale inbox row");
    let (state, _temp) = channel_test_state(&pool, &owner).await;
    let app = router(state);
    let update = json!({
        "update_id": 9001,
        "message": {
            "message_id": 77,
            "from": { "id": 424242, "is_bot": false, "first_name": "Ada" },
            "chat": { "id": 424242, "type": "private" },
            "date": 1735689600,
            "text": "hello from telegram"
        }
    });
    let body = update.to_string().into_bytes();
    let (status, response) = post_json(
        &app,
        "/api/webhooks/telegram",
        &[("x-telegram-bot-api-secret-token", TELEGRAM_SECRET)],
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {response}");
    assert_eq!(response["ok"], true);

    let row: (String, Option<Uuid>, Option<Uuid>) = sqlx::query_as(
        "SELECT state, turn_id, message_id FROM channel_inbox \
         WHERE source_id = 'channel:telegram:123456:424242:77'",
    )
    .fetch_one(&pool)
    .await
    .expect("inbox row linked");
    assert_eq!(row.0, "submitted");
    let turn_id = row.1.expect("turn linked");
    assert!(row.2.is_some(), "message linked");
    let (channel,): (String,) = sqlx::query_as("SELECT channel FROM turns WHERE id = $1")
        .bind(turn_id)
        .fetch_one(&pool)
        .await
        .expect("turn row");
    assert!(
        channel.starts_with("telegram:"),
        "turn channel is the conversation channel: {channel}"
    );

    // Redelivery dedupes on source_id: still exactly one turn.
    let (status, _) = post_json(
        &app,
        "/api/webhooks/telegram",
        &[("x-telegram-bot-api-secret-token", TELEGRAM_SECRET)],
        body,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (turns,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM turns WHERE owner_id = $1 AND source_id = \
         'channel:telegram:123456:424242:77'",
    )
    .bind(&owner)
    .fetch_one(&pool)
    .await
    .expect("count turns");
    assert_eq!(turns, 1);

    // Wrong secret refuses before any write.
    let stranger = json!({
        "update_id": 9002,
        "message": {
            "message_id": 78,
            "from": { "id": 424242, "is_bot": false, "first_name": "Ada" },
            "chat": { "id": 424242, "type": "private" },
            "date": 1735689600,
            "text": "should not land"
        }
    });
    let (status, _) = post_json(
        &app,
        "/api/webhooks/telegram",
        &[(
            "x-telegram-bot-api-secret-token",
            "wrong-secret-value-0123456789",
        )],
        stranger.to_string().into_bytes(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (inbox_rows,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM channel_inbox WHERE owner_id = $1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("count inbox");
    assert_eq!(inbox_rows, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn whatsapp_synthetic_message_creates_turn_and_links_inbox() {
    let (pool, owner) = setup("slice7-whatsapp").await;
    let (state, _temp) = channel_test_state(&pool, &owner).await;
    // GET handshake through the real router.
    let app = router(state.clone());
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/webhooks/whatsapp?hub.mode=subscribe&hub.verify_token=verify-token&hub.challenge=12345")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&bytes), "12345");

    // Normalized text message through the shared drain.
    let drain = nod_server::channels::ChannelDrain::from_state(&state).expect("drain from state");
    let message = nod_server::channel_transports::InboundMessage {
        provider: ChannelProvider::Whatsapp,
        account_id: "109876".to_string(),
        sender_id: "4915112345678".to_string(),
        thread_id: "whatsapp:4915112345678".to_string(),
        provider_message_id: "wamid.synthetic1".to_string(),
        reply_to_provider_id: None,
        text: "hello from whatsapp".to_string(),
        attachments: Vec::new(),
        sent_at_secs: 1735689600,
    };
    drain
        .accept_updates(vec![
            nod_server::channel_transports::NormalizedUpdate::Message(message),
        ])
        .await
        .expect("accept whatsapp message");
    let row: (String, Option<Uuid>) = sqlx::query_as(
        "SELECT state, turn_id FROM channel_inbox \
         WHERE source_id = 'channel:whatsapp:109876:wamid.synthetic1'",
    )
    .fetch_one(&pool)
    .await
    .expect("inbox row linked");
    assert_eq!(row.0, "submitted");
    assert!(row.1.is_some(), "turn linked");
}

struct FakeSpeech {
    configured: bool,
    transcript: String,
    calls: Arc<AtomicUsize>,
    entered: Arc<AtomicBool>,
    gate: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl SpeechProvider for FakeSpeech {
    fn id(&self) -> &str {
        "fake"
    }
    fn configured(&self) -> bool {
        self.configured
    }
    async fn synthesize(
        &self,
        _text: &str,
        _signal: CancellationToken,
        _report: Option<SpeechUsageReporter>,
        _options: SpeechSynthesisOptions,
    ) -> Result<GeneratedAudio, SpeechProviderError> {
        Err(SpeechProviderError::message("no synth in fake"))
    }
    async fn transcribe(
        &self,
        _audio: SpeechAudioInput,
        signal: CancellationToken,
        _report: Option<SpeechUsageReporter>,
    ) -> Result<String, SpeechProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.store(true, Ordering::SeqCst);
        if let Some(gate) = &self.gate {
            tokio::select! {
                _ = signal.cancelled() => {
                    return Err(SpeechProviderError::Cancelled);
                }
                _ = gate.notified() => {}
            }
        }
        if signal.is_cancelled() {
            return Err(SpeechProviderError::Cancelled);
        }
        Ok(self.transcript.clone())
    }
}

fn fake_speech_service(
    configured: bool,
    gated: bool,
    transcript: &str,
) -> (
    Arc<SpeechService>,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    Arc<Notify>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Notify::new());
    let make = |configured: bool| {
        Arc::new(FakeSpeech {
            configured,
            transcript: transcript.to_string(),
            calls: calls.clone(),
            entered: entered.clone(),
            gate: gated.then(|| gate.clone()),
        }) as Arc<dyn SpeechProvider>
    };
    let router = SpeechRouter::new(make(configured), make(false), make(false), make(false));
    (Arc::new(SpeechService::new(router)), calls, entered, gate)
}

fn audio_multipart(audio: &[u8], message: &serde_json::Value, extra_part: bool) -> Vec<u8> {
    let boundary = "slice7testboundary";
    let mut body: Vec<u8> = Vec::new();
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"note.ogg\"\r\nContent-Type: audio/ogg\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(audio);
    body.extend_from_slice(
        format!(
            "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\n{}\r\n",
            message
        )
        .as_bytes(),
    );
    if extra_part {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\n{{}}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    body
}

async fn seed_thread_id(pool: &PgPool, owner: &str) -> Uuid {
    let outcome = thread::submit_user_message(pool, owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    outcome.thread_id
}

const AUDIO_BOUNDARY_HEADERS: &[(&str, &str)] = &[(
    "content-type",
    "multipart/form-data; boundary=slice7testboundary",
)];

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn audio_message_transcribes_stores_artifact_and_turn_atomically() {
    let (pool, owner) = setup("slice7-audio").await;
    let thread_id = seed_thread_id(&pool, &owner).await;
    let (service, calls, _entered, _gate) = fake_speech_service(true, false, "hello transcript");
    let (mut state, _temp) = channel_test_state(&pool, &owner).await;
    state.speech = Some(service.clone());
    let app = router(state);
    let client_message_id = Uuid::new_v4();
    let message = json!({
        "text": "my caption",
        "clientMessageId": client_message_id,
        "threadId": thread_id,
    });
    let body = audio_multipart(b"synthetic-audio-bytes", &message, false);
    let (status, response) = post_json(
        &app,
        "/api/messages/audio",
        AUDIO_BOUNDARY_HEADERS,
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {response}");
    assert_eq!(response["messageText"], "my caption\n\nhello transcript");
    assert_eq!(response["audioCaption"], "my caption");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "transcribed exactly once");

    let row: (String, Option<String>) =
        sqlx::query_as("SELECT text, audio_caption FROM messages WHERE id = $1")
            .bind(client_message_id)
            .fetch_one(&pool)
            .await
            .expect("audio message row");
    assert!(row.0.contains("hello transcript"), "merged text: {}", row.0);
    assert_eq!(row.1.as_deref(), Some("my caption"));
    let (artifacts,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM artifacts WHERE owner_id = $1 AND thread_id = $2")
            .bind(&owner)
            .bind(thread_id)
            .fetch_one(&pool)
            .await
            .expect("artifact count");
    assert_eq!(artifacts, 1, "artifact stored in the submit transaction");
    let (stored,): (Option<serde_json::Value>,) = sqlx::query_as(
        "SELECT response FROM audio_messages WHERE owner_id = $1 AND message_id = $2",
    )
    .bind(&owner)
    .bind(client_message_id)
    .fetch_one(&pool)
    .await
    .expect("audio claim row");
    assert!(stored.is_some(), "replay receipt stored in the same tx");

    // Verbatim replay: same response, no second transcription.
    let (status, replay) = post_json(
        &app,
        "/api/messages/audio",
        AUDIO_BOUNDARY_HEADERS,
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {replay}");
    assert_eq!(replay, response);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "replay must not re-transcribe"
    );

    // Reused client id with different content: 409.
    let other = audio_multipart(b"different-audio-bytes", &message, false);
    let (status, _) = post_json(&app, "/api/messages/audio", AUDIO_BOUNDARY_HEADERS, other).await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Extra part: 400.
    let extra = audio_multipart(b"synthetic-audio-bytes", &message, true);
    let (status, _) = post_json(&app, "/api/messages/audio", AUDIO_BOUNDARY_HEADERS, extra).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn audio_without_speech_setup_fails_closed() {
    let (pool, owner) = setup("slice7-audio-nospeech").await;
    let thread_id = seed_thread_id(&pool, &owner).await;
    let (service, _calls, _entered, _gate) = fake_speech_service(false, false, "unused");
    let (mut state, _temp) = channel_test_state(&pool, &owner).await;
    state.speech = Some(service);
    let app = router(state);
    let message = json!({
        "text": "",
        "clientMessageId": Uuid::new_v4(),
        "threadId": thread_id,
    });
    let body = audio_multipart(b"synthetic-audio-bytes", &message, false);
    let (status, response) =
        post_json(&app, "/api/messages/audio", AUDIO_BOUNDARY_HEADERS, body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {response}");
    assert_eq!(
        response["error"],
        "Set up audio in Settings > Voice & audio. Choose free voices or connect a voice service."
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn audio_pause_during_transcription_returns_409() {
    let (pool, owner) = setup("slice7-audio-pause").await;
    let thread_id = seed_thread_id(&pool, &owner).await;
    let (service, _calls, entered, _gate) = fake_speech_service(true, true, "late transcript");
    let (mut state, _temp) = channel_test_state(&pool, &owner).await;
    state.speech = Some(service.clone());
    let app = router(state);
    let message = json!({
        "text": "",
        "clientMessageId": Uuid::new_v4(),
        "threadId": thread_id,
    });
    let body = audio_multipart(b"synthetic-audio-bytes", &message, false);
    let request = Request::builder()
        .method("POST")
        .uri("/api/messages/audio")
        .header(
            "content-type",
            "multipart/form-data; boundary=slice7testboundary",
        )
        .body(Body::from(body))
        .unwrap();
    let in_flight = tokio::spawn(async move { app.oneshot(request).await.unwrap() });
    // Wait until transcription is actually in flight, then pause.
    for _ in 0..200 {
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(entered.load(Ordering::SeqCst), "transcription entered");
    service.pause();
    let response = in_flight.await.expect("request task");
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["error"], "This voice message was cancelled.");
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 8 Part B: browser dispatch + approvals replay.
// The fake `Computer` stands in for the Part A container client:
// no Chromium, Docker, or browser binary is involved. A confirmed
// `NOD_browser` snapshot replays through `RoutingExecutor.browser`
// (`BrowserApprovalExecutor`) exactly once; a declined approval
// never reaches the computer; a missing browser binary (computer
// unavailable) and a changed page both fail closed `NotRun` so
// the row settles `expired`.

type RecordedTier2BrowserActs = Arc<Mutex<Vec<(String, nod_ports::BrowserAction)>>>;

struct FakeBrowserComputer {
    page: nod_ports::BrowserPage,
    unavailable: bool,
    acts: RecordedTier2BrowserActs,
}

#[async_trait::async_trait]
impl nod_ports::Computer for FakeBrowserComputer {
    async fn act(
        &self,
        thread_id: &str,
        action: &nod_ports::BrowserAction,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
        self.acts
            .lock()
            .expect("browser computer lock")
            .push((thread_id.to_string(), action.clone()));
        Ok(nod_ports::BrowserObservation {
            text: "clicked #pay".to_string(),
            url: "https://example.com/done".to_string(),
            unmet: false,
        })
    }

    async fn download(
        &self,
        _thread_id: &str,
        _input: &nod_ports::BrowserDownloadInput,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::DownloadedFile> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn upload(
        &self,
        _thread_id: &str,
        _input: &nod_ports::BrowserUploadInput,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn screenshot(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<Option<Vec<u8>>> {
        Ok(None)
    }

    async fn control(
        &self,
        _thread_id: &str,
        _input: &nod_ports::HandoffInput,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<Option<String>> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn view(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<Vec<nod_ports::BrowserViewFrame>> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn screen_status(&self, _thread_id: &str) -> nod_ports::ScreenStatus {
        nod_ports::ScreenStatus::default()
    }

    async fn inject_credentials(
        &self,
        _input: &nod_ports::CredentialInput,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::CredentialSubmission> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn fill_card(
        &self,
        _input: &nod_ports::CardEntry,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn card_destinations(
        &self,
        _thread_id: &str,
        _fields: &nod_ports::CardFields,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::CardDestinations> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn checkout_image(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<Vec<u8>> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn current_page(
        &self,
        _thread_id: &str,
        _step: Option<&nod_ports::BrowserAction>,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<nod_ports::BrowserPage> {
        if self.unavailable {
            return Err(nod_ports::BrowserError::unavailable(
                "Browser unavailable: no browser binary is installed.",
            ));
        }
        Ok(self.page.clone())
    }

    async fn hold(
        &self,
        _thread_id: &str,
        _held: bool,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn close(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn clear(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn discard(
        &self,
        _thread_id: &str,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }

    async fn dispose(
        &self,
        _signal: tokio_util::sync::CancellationToken,
    ) -> nod_ports::BrowserResult<()> {
        Err(nod_ports::BrowserError::unavailable("fake computer"))
    }
}

fn tier2_browser_page() -> nod_ports::BrowserPage {
    nod_ports::BrowserPage {
        origin: "https://example.com".to_string(),
        url: "https://example.com/checkout".to_string(),
        target: Some("t1".to_string()),
        controls: vec![nod_ports::BrowserControl {
            role: "button".to_string(),
            name: "Pay".to_string(),
        }],
        submits: Some(nod_ports::PageSubmits::Known {
            method: "POST".to_string(),
            to: "https://example.com/pay".to_string(),
        }),
        drop_target: None,
        dialog: None,
    }
}

fn tier2_browser_step_args() -> serde_json::Value {
    json!({
        "browserId": "session-1",
        "page": serde_json::to_value(tier2_browser_page()).unwrap(),
        "step": {"action": "click", "selector": "#pay"},
    })
}

fn browser_approvals_service(
    pool: PgPool,
    owner: String,
    computer: Arc<dyn nod_ports::Computer>,
) -> Arc<nod_server::approvals::Approvals> {
    let mut service = nod_server::approvals::Approvals::new(pool, owner);
    service.executor = Some(Arc::new(nod_server::approvals::RoutingExecutor {
        browser: Some(Arc::new(nod_server::approvals::BrowserApprovalExecutor {
            computer,
        })),
        ..Default::default()
    }));
    Arc::new(service)
}

fn fake_browser_computer(
    page: nod_ports::BrowserPage,
    unavailable: bool,
) -> (Arc<FakeBrowserComputer>, RecordedTier2BrowserActs) {
    let computer = Arc::new(FakeBrowserComputer {
        page,
        unavailable,
        acts: Arc::new(Mutex::new(Vec::new())),
    });
    let acts = computer.acts.clone();
    (computer, acts)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn browser_confirmed_step_executes_once_through_approvals() {
    let (pool, owner) = setup("slice8-browser-executes").await;
    let (computer, acts) = fake_browser_computer(tier2_browser_page(), false);
    let service = browser_approvals_service(pool.clone(), owner.clone(), computer);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_browser",
        tier2_browser_step_args(),
    )
    .await;
    assert!(
        acts.lock().expect("browser computer lock").is_empty(),
        "nothing reaches the computer before confirmation"
    );

    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    assert_eq!(approval_status(&pool, approval_id).await, "confirmed");
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    let resume_id = execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert_eq!(approval_status(&pool, approval_id).await, "completed");
    assert_eq!(status_of(&pool, resume_id).await, "succeeded");
    let recorded = acts.lock().expect("browser computer lock").clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "session-1");
    assert_eq!(recorded[0].1.action, nod_ports::BrowserActionKind::Click);
    assert_eq!(recorded[0].1.selector.as_deref(), Some("#pay"));
    // Executing again is a no-op: the step ran exactly once.
    assert!(
        service
            .execute_confirmed(resume_id)
            .await
            .expect("second execute_confirmed")
            .is_none()
    );
    assert_eq!(acts.lock().expect("browser computer lock").len(), 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn browser_declined_approval_never_reaches_computer() {
    let (pool, owner) = setup("slice8-browser-declined").await;
    let (computer, acts) = fake_browser_computer(tier2_browser_page(), false);
    let service = browser_approvals_service(pool.clone(), owner.clone(), computer);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_browser",
        tier2_browser_step_args(),
    )
    .await;

    accept_approval(&pool, &service, thread_id, approval_id, false).await;
    assert_eq!(approval_status(&pool, approval_id).await, "declined");
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert!(acts.lock().expect("browser computer lock").is_empty());
    assert_eq!(approval_status(&pool, approval_id).await, "declined");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn browser_missing_binary_fails_closed_expired() {
    let (pool, owner) = setup("slice8-browser-missing").await;
    let (computer, acts) = fake_browser_computer(tier2_browser_page(), true);
    let service = browser_approvals_service(pool.clone(), owner.clone(), computer);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_browser",
        tier2_browser_step_args(),
    )
    .await;

    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert_eq!(approval_status(&pool, approval_id).await, "expired");
    assert!(acts.lock().expect("browser computer lock").is_empty());
    let captured = seen.lock().expect("capture lock").clone();
    assert_eq!(captured.len(), 1);
    assert!(
        captured[0].1.contains("did not run"),
        "agent user_text carries the did-not-run outcome prompt: {}",
        captured[0].1
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn browser_changed_page_after_approval_fails_closed_expired() {
    let (pool, owner) = setup("slice8-browser-changed").await;
    let mut page = tier2_browser_page();
    page.url = "https://example.com/somewhere-else".to_string();
    let (computer, acts) = fake_browser_computer(page, false);
    let service = browser_approvals_service(pool.clone(), owner.clone(), computer);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_browser",
        tier2_browser_step_args(),
    )
    .await;

    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert_eq!(approval_status(&pool, approval_id).await, "expired");
    assert!(acts.lock().expect("browser computer lock").is_empty());
}

// ---------------------------------------------------------------------------
// Phase 4 Slice 9 Part B: sandbox dispatch + vault/workspace approvals.
// The fake `Workspace` stands in for the Part A docker-exec client:
// no Docker is involved. A confirmed `NOD_workspace_command`
// snapshot replays through `RoutingExecutor.personal`
// (`WorkspaceApprovalExecutor`) exactly once, confined to the
// thread workspace; an escape snapshot settles `expired` without
// reaching `exec`. A confirmed `NOD_vault_allow` completes with
// the approved message and never enters a credential; an
// uncanonicalizable origin settles `expired`.

struct FakeWorkspaceSession {
    path: String,
    stdout: Vec<u8>,
    execs: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl nod_ports::WorkspaceSession for FakeWorkspaceSession {
    fn path(&self) -> &str {
        &self.path
    }

    fn instructions(&self) -> &str {
        "fake workspace"
    }

    async fn exec(
        &self,
        command: &str,
        _options: &nod_ports::WorkspaceExecOptions,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<nod_ports::WorkspaceExecResult> {
        self.execs
            .lock()
            .expect("workspace exec lock")
            .push(command.to_string());
        Ok(nod_ports::WorkspaceExecResult {
            exit_code: 0,
            stdout: self.stdout.clone(),
            stderr: Vec::new(),
        })
    }

    async fn run_connected_cli(
        &self,
        _cli: &nod_ports::ConnectedCli,
        _args: &[String],
        _environment: &BTreeMap<String, String>,
        _timeout_seconds: Option<u64>,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<nod_ports::ConnectedCliResult> {
        Err(nod_ports::WorkspaceError::unavailable("fake session"))
    }

    fn available(&self) -> bool {
        true
    }
}

struct FakeWorkspace {
    session: Arc<FakeWorkspaceSession>,
}

#[async_trait::async_trait]
impl nod_ports::Workspace for FakeWorkspace {
    fn available(&self) -> bool {
        true
    }

    fn connected_cli_available(&self) -> bool {
        false
    }

    async fn open(
        &self,
        _thread_id: &str,
        _workspace_path: &std::path::Path,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<Arc<dyn nod_ports::WorkspaceSession>> {
        Ok(self.session.clone())
    }

    async fn read_artifact(
        &self,
        _thread_id: &str,
        _path: &str,
        _max_bytes: usize,
        _purpose: Option<nod_ports::ArtifactPurpose>,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<Vec<u8>> {
        Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
    }

    async fn write_artifact(
        &self,
        _thread_id: &str,
        _path: &str,
        _bytes: &[u8],
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<()> {
        Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
    }

    async fn dispose(
        &self,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<()> {
        Ok(())
    }
}

fn fake_workspace(stdout: &[u8]) -> (Arc<dyn nod_ports::Workspace>, Arc<Mutex<Vec<String>>>) {
    let execs = Arc::new(Mutex::new(Vec::new()));
    let session = Arc::new(FakeWorkspaceSession {
        path: "/workspace/thread-1".to_string(),
        stdout: stdout.to_vec(),
        execs: execs.clone(),
    });
    (Arc::new(FakeWorkspace { session }), execs)
}

fn workspace_approvals_service(
    pool: PgPool,
    owner: String,
    workspace: Arc<dyn nod_ports::Workspace>,
) -> Arc<nod_server::approvals::Approvals> {
    let mut service = nod_server::approvals::Approvals::new(pool, owner);
    service.executor = Some(Arc::new(nod_server::approvals::RoutingExecutor {
        vault: Some(Arc::new(nod_server::approvals::VaultApprovalExecutor)),
        personal: Some(Arc::new(nod_server::approvals::WorkspaceApprovalExecutor {
            workspace,
            workspace_root: PathBuf::from("/workspaces"),
        })),
        ..Default::default()
    }));
    Arc::new(service)
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn workspace_confirmed_bash_executes_once_confined_through_approvals() {
    let (pool, owner) = setup("slice9-workspace-executes").await;
    let (workspace, execs) = fake_workspace(b"file.txt\n");
    let service = workspace_approvals_service(pool.clone(), owner.clone(), workspace);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_workspace_command",
        json!({"tool": "bash", "command": "ls"}),
    )
    .await;
    assert!(
        execs.lock().expect("workspace exec lock").is_empty(),
        "nothing reaches the workspace before confirmation"
    );

    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    assert_eq!(approval_status(&pool, approval_id).await, "confirmed");
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    let resume_id = execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert_eq!(approval_status(&pool, approval_id).await, "completed");
    assert_eq!(status_of(&pool, resume_id).await, "succeeded");
    let recorded = execs.lock().expect("workspace exec lock").clone();
    assert_eq!(recorded.len(), 1);
    assert!(
        recorded[0].contains("cd -- '/workspace/thread-1'"),
        "shell runs confined to the thread workspace: {}",
        recorded[0]
    );
    let captured = seen.lock().expect("capture lock").clone();
    assert!(
        captured[0].1.contains("file.txt"),
        "resume prompt carries the command output: {}",
        captured[0].1
    );
    // Executing again is a no-op: the command ran exactly once.
    assert!(
        service
            .execute_confirmed(resume_id)
            .await
            .expect("second execute_confirmed")
            .is_none()
    );
    assert_eq!(execs.lock().expect("workspace exec lock").len(), 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn workspace_escape_attempt_settles_expired_without_exec() {
    let (pool, owner) = setup("slice9-workspace-escape").await;
    let (workspace, execs) = fake_workspace(b"root:x:0:0\n");
    let service = workspace_approvals_service(pool.clone(), owner.clone(), workspace);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_workspace_command",
        json!({"tool": "bash", "command": "cat /etc/passwd", "cwd": "/etc"}),
    )
    .await;

    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;

    assert_eq!(approval_status(&pool, approval_id).await, "expired");
    assert!(
        execs.lock().expect("workspace exec lock").is_empty(),
        "escape attempt never reaches exec"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn vault_allow_approval_gates_without_credential_entry() {
    let (pool, owner) = setup("slice9-vault-allow").await;
    let (workspace, _execs) = fake_workspace(b"");
    let service = workspace_approvals_service(pool.clone(), owner.clone(), workspace);

    // Valid origin: completes with the approved message; no
    // credential entry has run (upstream `vaultAccess.allow`).
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_vault_allow",
        json!({"origin": "https://example.com", "kind": "sign_in"}),
    )
    .await;
    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;
    assert_eq!(approval_status(&pool, approval_id).await, "completed");
    let captured = seen.lock().expect("capture lock").clone();
    assert!(
        captured[0].1.contains("No credential entry has run"),
        "resume prompt carries the vault allow message: {}",
        captured[0].1
    );

    // Non-HTTPS origin: canonicalization refuses it closed.
    // A fresh owner seeds the second scenario (one active thread
    // per owner is a DB-level invariant).
    let (pool, owner) = setup("slice9-vault-allow-rejected").await;
    let (workspace, _execs) = fake_workspace(b"");
    let service = workspace_approvals_service(pool.clone(), owner.clone(), workspace);
    let (thread_id, approval_id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "NOD_vault_allow",
        json!({"origin": "http://example.com"}),
    )
    .await;
    accept_approval(&pool, &service, thread_id, approval_id, true).await;
    let seen: Arc<Mutex<Vec<CapturedCall>>> = Arc::new(Mutex::new(Vec::new()));
    execute_resume_through_worker(&pool, &owner, thread_id, &service, &seen).await;
    assert_eq!(approval_status(&pool, approval_id).await, "expired");
}

// ---------------------------------------------------------------------------
// Phase 5 Slice 2: runtime-owned tools through the production
// registry (delegate/task/memory/manage_apps/send_message and the
// personal NOD_* approval gate), fake model turns only.

use nod_ports::{
    CallbackOutcome, InspectOutcome, IntegrationAuthorization, IntegrationError,
    IntegrationProvider, IntegrationServiceInfo, ReconnectAuthorization,
};

/// Minimal fake integrations provider (same shape as the one in
/// `tests/integrations.rs`): a configured catalog with only Gmail,
/// fixed authorize/reconnect links, no live calls.
#[derive(Default)]
struct Slice2FakeProvider {
    delete_calls: Mutex<Vec<String>>,
    inspect: Mutex<Option<InspectOutcome>>,
    parse_account_id: Mutex<Option<String>>,
    authorize_error: Option<nod_ports::IntegrationConnectionError>,
}

impl Slice2FakeProvider {
    fn default_inspect(&self) -> InspectOutcome {
        self.inspect
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| InspectOutcome {
                active: true,
                service: "gmail".to_string(),
                account_name: Some("Ada".to_string()),
                account_email: Some("ada@example.com".to_string()),
                auth_config_id: Some("acfg-1".to_string()),
            })
    }
}

#[async_trait::async_trait]
impl IntegrationProvider for Slice2FakeProvider {
    fn id(&self) -> &str {
        "composio"
    }
    fn configured(&self) -> bool {
        true
    }
    fn configuration_id(&self) -> Option<String> {
        Some("cfg-1".to_string())
    }
    fn owns_connection_url(&self, url: &str) -> bool {
        url.starts_with("https://provider.example.com/")
    }
    fn supported_services(&self) -> Vec<String> {
        vec!["gmail".to_string(), "slack".to_string()]
    }
    async fn list_services(&self) -> Result<Vec<IntegrationServiceInfo>, IntegrationError> {
        Ok(vec![IntegrationServiceInfo {
            slug: "gmail".to_string(),
            name: "Gmail".to_string(),
            description: "Mail".to_string(),
            logo_url: None,
            categories: None,
        }])
    }
    async fn authorize(
        &self,
        _owner_id: &str,
        _service: &str,
        _callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError> {
        if let Some(error) = &self.authorize_error {
            return Err(IntegrationError::Connection(error.clone()));
        }
        Ok(IntegrationAuthorization {
            account_id: "pending-1".to_string(),
            url: "https://provider.example.com/auth".to_string(),
            verification_secret: Some("verifier-1".to_string()),
        })
    }
    async fn parse_callback(
        &self,
        query: &serde_json::Value,
        pending: Option<&nod_ports::PendingCallback>,
    ) -> Result<CallbackOutcome, IntegrationError> {
        let state = query
            .get("state")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_string();
        Ok(CallbackOutcome {
            state,
            account_id: self
                .parse_account_id
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| {
                    query
                        .get("accountId")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("acct-1")
                        .to_string()
                }),
            pending_account_id: pending.and_then(|pending| {
                (!pending.account_id.is_empty()).then(|| pending.account_id.clone())
            }),
            success: match query.get("success") {
                Some(serde_json::Value::Bool(flag)) => *flag,
                Some(serde_json::Value::String(text)) => text == "true",
                _ => false,
            },
        })
    }
    async fn inspect_account(
        &self,
        _id: &str,
        _owner_id: &str,
        _verify_owner: bool,
    ) -> Result<InspectOutcome, IntegrationError> {
        Ok(self.default_inspect())
    }
    fn supports_reconnect(&self, service: &str) -> bool {
        service == "gmail"
    }
    async fn reconnect_account(
        &self,
        _owner_id: &str,
        _service: &str,
        _account_id: &str,
        _callback_url: &str,
    ) -> Result<ReconnectAuthorization, IntegrationError> {
        Ok(ReconnectAuthorization {
            account_id: "pending-2".to_string(),
            url: "https://provider.example.com/reauth".to_string(),
            verification_secret: Some("verifier-2".to_string()),
            auth_config_id: "acfg-2".to_string(),
        })
    }
    async fn delete_account(
        &self,
        id: &str,
        _owner_id: Option<&str>,
    ) -> Result<(), IntegrationError> {
        self.delete_calls.lock().unwrap().push(id.to_string());
        Ok(())
    }
}

/// Stub memory curator: always saves the oat-milk note from the
/// owner's current message (ordinal 1 is the only owner message
/// in the round-trip test).
struct StubCurator;

#[async_trait::async_trait]
impl nod_server::memory::MemoryCurator for StubCurator {
    fn configured(&self) -> bool {
        true
    }
    async fn curate(
        &self,
        _task: &str,
        _instructions: &str,
        _input: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Ok(json!({
            "ops": [{
                "op": "add",
                "area": "about",
                "slug": "coffee",
                "text": "The owner drinks oat milk coffee every morning.",
                "m": [1],
                "sensitive": false,
            }]
        }))
    }
}

fn memory_service(pool: &PgPool, owner: &str) -> Arc<nod_server::memory::MemoryService> {
    Arc::new(nod_server::memory::MemoryService::new(
        pool.clone(),
        owner.to_string(),
        Arc::new(nod_server::memory::NoopMemorySink),
    ))
}

/// Bare production registry with only pool/owner wired; each test
/// sets the service slots it exercises.
fn server_registry_with(pool: &PgPool, owner: &str) -> thread::ServerToolRegistry {
    thread::ServerToolRegistry {
        approvals: None,
        trust: None,
        mcp_targets: HashMap::new(),
        memory: None,
        learned_skills: None,
        computer: None,
        payments: None,
        pool: Some(pool.clone()),
        owner_id: Some(owner.to_string()),
        tasks: None,
        integrations: None,
        discovered_transport: None,
        mcp_guides: HashMap::new(),
        documentation: None,
        feedback: None,
        memory_learning: None,
        history_search: None,
        schedules: None,
        models: None,
        speech: None,
        flights: None,
        observation_reader: None,
        data_root: None,
        workspace_root: None,
        staged_artifacts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        flight_offers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        flight_firsts: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        issued_reads: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        failed_reads: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
    }
}

/// Parent-turn definitions with `delegate` bound (production
/// shape for a plain-chat main turn).
fn bound_defs() -> Vec<ToolDef> {
    bind_tool_defs(
        &ToolBindOptions {
            include_delegate: true,
            coordinator_plain_chat: true,
            ..ToolBindOptions::default()
        },
        &[],
    )
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn delegate_spawns_child_turn_and_returns_answer() {
    let (pool, owner) = setup("slice2-delegate").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "check oat milk tea").await;
    // One scripted queue serves parent and child: parent calls
    // `delegate`, the child answers plain text, the parent
    // finishes. The factory returns the same fake agent, exactly
    // like production returns the configured model per turn.
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "delegate",
                json!({
                    "title": "Look up oat milk tea",
                    "instruction": "Find whether oat milk tea exists and report back."
                }),
            )],
            None,
        ),
        AgentOutcome::succeeded("child findings: oat milk tea exists", None),
        AgentOutcome::succeeded("Parent done.", None),
    ]);
    let child_defs = bind_tool_defs(
        &ToolBindOptions {
            is_delegate_child: true,
            coordinator_plain_chat: true,
            include_files: true,
            include_flights: true,
            include_computer: true,
            ..ToolBindOptions::default()
        },
        &[],
    );
    let inner: Arc<dyn ToolRegistry> = Arc::new(server_registry_with(&pool, &owner));
    let spawner: Arc<dyn nod_runtime::executor::DelegateSpawner> =
        Arc::new(nod_runtime::executor::ExecutorDelegateSpawner::new(
            agent.clone(),
            inner.clone(),
            child_defs,
        ));
    let registry: Arc<dyn ToolRegistry> = Arc::new(
        nod_runtime::executor::DelegateToolRegistry::with_spawner(inner, spawner),
    );
    let built = thread::BuiltToolRegistry {
        registry,
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Parent done.".to_string()]
    );
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 3, "parent step, child step, parent step");
    let child_tools = &steps[1].1;
    for forbidden in ["delegate", "send_message", "task", "manage_apps"] {
        assert!(
            !child_tools.iter().any(|name| name == forbidden),
            "child must not see {forbidden}: {child_tools:?}"
        );
    }
    assert!(
        child_tools.iter().any(|name| name == "memory"),
        "child keeps memory: {child_tools:?}"
    );
    let results = step_results(&steps[2]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].name, "delegate");
    assert!(!results[0].is_error, "result: {}", results[0].content);
    assert!(
        results[0].content.contains("child findings"),
        "child answer reached the parent: {}",
        results[0].content
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn task_tool_lifecycle_start_list_stop() {
    let (pool, owner) = setup("slice2-task").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "watch tea prices for me").await;
    let (task_registry, task_events, task_wake, task_shutdown) = harness();
    let runtime: Arc<dyn nod_server::tasks::TaskRuntime> = Arc::new(ThreadTaskRuntime::new(
        owner.clone(),
        task_registry.clone(),
        task_wake,
        task_shutdown,
    ));
    let tasks = Arc::new(Tasks::new(
        pool.clone(),
        owner.clone(),
        runtime,
        task_events,
    ));
    let mut reg = server_registry_with(&pool, &owner);
    reg.tasks = Some(tasks);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(reg),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "task",
                json!({
                    "action": "start",
                    "args": {
                        "title": "Watch tea prices",
                        "doneWhen": "Tea prices compared",
                        "message": "Watching tea prices for you."
                    }
                }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c2",
                "task",
                json!({ "action": "list", "args": {} }),
            )],
            None,
        ),
        AgentOutcome::succeeded("Task started.", None),
    ]);

    let outcome =
        execute_tools_turn_with_registry(&pool, &owner, &claimed, agent, &task_registry, built)
            .await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 3);
    let start_results = step_results(&steps[1]);
    assert_eq!(start_results.len(), 1);
    assert!(
        !start_results[0].is_error && start_results[0].content.contains("Watch tea prices"),
        "start result: {}",
        start_results[0].content
    );
    let list_results: Vec<_> = step_results(&steps[2])
        .into_iter()
        .filter(|result| result.tool_call_id == "c2")
        .collect();
    assert_eq!(list_results.len(), 1);
    assert!(
        !list_results[0].is_error && list_results[0].content.contains("Watch tea prices"),
        "list result: {}",
        list_results[0].content
    );
    let (task_id, state): (Uuid, String) =
        sqlx::query_as("SELECT id, state FROM tasks WHERE owner_id = $1 AND title = $2")
            .bind(&owner)
            .bind("Watch tea prices")
            .fetch_one(&pool)
            .await
            .expect("task row exists");
    assert_eq!(state, "open");
    let (background_turns,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM turns WHERE owner_id = $1 AND source = 'task' \
         AND session_id = $2 AND status = 'queued'",
    )
    .bind(&owner)
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("background task turn enqueued");
    assert_eq!(
        background_turns, 1,
        "start enqueued the background task turn"
    );

    // Stop from a fresh chat turn. The enqueued background turn is
    // cancelled first so the claim below deterministically takes
    // the new main-session turn (its existence is asserted above).
    sqlx::query(
        "UPDATE turns SET status = 'cancelled', finished_at = now() \
         WHERE owner_id = $1 AND source = 'task' AND status = 'queued'",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("retire background turn");
    let (_thread_2, claimed_2) = submit_and_claim(&pool, &owner, "stop watching tea").await;
    let registry_2 = Arc::new(TurnRegistry::new());
    let tasks_again = Arc::new(Tasks::new(
        pool.clone(),
        owner.clone(),
        Arc::new(ThreadTaskRuntime::new(
            owner.clone(),
            registry_2.clone(),
            Arc::new(Notify::new()),
            Arc::new(AtomicBool::new(false)),
        )) as Arc<dyn nod_server::tasks::TaskRuntime>,
        EventBus::new(),
    ));
    let mut reg_2 = server_registry_with(&pool, &owner);
    reg_2.tasks = Some(tasks_again);
    let built_2 = thread::BuiltToolRegistry {
        registry: Arc::new(reg_2),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent_2, steps_2) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "task",
                json!({ "action": "stop", "args": { "id": task_id.to_string() } }),
            )],
            None,
        ),
        AgentOutcome::succeeded("Stopped.", None),
    ]);

    let outcome_2 =
        execute_tools_turn_with_registry(&pool, &owner, &claimed_2, agent_2, &registry_2, built_2)
            .await;

    assert!(outcome_2.settled && !outcome_2.requeued);
    assert_eq!(status_of(&pool, claimed_2.id).await, "succeeded");
    let steps_2 = steps_2.lock().expect("steps lock").clone();
    let stop_results = step_results(&steps_2[1]);
    assert_eq!(stop_results.len(), 1);
    assert!(
        !stop_results[0].is_error,
        "stop result: {}",
        stop_results[0].content
    );
    let (state_after,): (String,) = sqlx::query_as("SELECT state FROM tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(&pool)
        .await
        .expect("read task state");
    assert_eq!(state_after, "cancelled");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn memory_tool_round_trip_learn_then_find() {
    let (pool, owner) = setup("slice2-memory").await;
    let memory = memory_service(&pool, &owner);
    let learning = Arc::new(nod_server::memory_learning::MemoryLearning::new(
        pool.clone(),
        owner.clone(),
        memory.clone(),
        Arc::new(StubCurator),
    ));
    let (_thread_id, claimed) = submit_and_claim(
        &pool,
        &owner,
        "Please remember that I drink oat milk coffee every morning.",
    )
    .await;
    let mut reg = server_registry_with(&pool, &owner);
    reg.memory = Some(memory.clone());
    reg.memory_learning = Some(learning);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(reg),
        defs: bound_defs(),
        memory: Some(memory.clone()),
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "memory",
                json!({ "action": "memory_learn", "args": {} }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c2",
                "memory",
                json!({ "action": "memory_find", "args": { "query": "oat milk" } }),
            )],
            None,
        ),
        AgentOutcome::succeeded("Saved and found it.", None),
    ]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Saved and found it.".to_string()]
    );
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 3);
    let learn_results = step_results(&steps[1]);
    assert_eq!(learn_results.len(), 1);
    assert!(
        !learn_results[0].is_error && learn_results[0].content.contains("\"saved\""),
        "learn saved a note: {}",
        learn_results[0].content
    );
    let find_results: Vec<_> = step_results(&steps[2])
        .into_iter()
        .filter(|result| result.tool_call_id == "c2")
        .collect();
    assert_eq!(find_results.len(), 1);
    assert!(
        !find_results[0].is_error && find_results[0].content.contains("oat milk"),
        "find returned the learned note: {}",
        find_results[0].content
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn manage_apps_list_and_discover_via_integrations() {
    let (pool, owner) = setup("slice2-apps").await;
    let provider: Arc<dyn IntegrationProvider> = Arc::new(Slice2FakeProvider::default());
    let integrations = Arc::new(
        nod_server::integrations::Integrations::new(
            pool.clone(),
            owner.clone(),
            provider,
            "http://localhost:3000".to_string(),
            false,
            EventBus::new(),
            None,
            None,
            None,
        )
        .expect("integrations service"),
    );
    let (_thread_id, claimed) =
        submit_and_claim(&pool, &owner, "which mail apps are connected").await;
    let mut reg = server_registry_with(&pool, &owner);
    reg.integrations = Some(integrations);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(reg),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "manage_apps",
                json!({ "action": "list", "query": "gmail" }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c2",
                "manage_apps",
                json!({ "action": "discover", "query": "gmail" }),
            )],
            None,
        ),
        AgentOutcome::succeeded("Gmail is listed.", None),
    ]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(steps.len(), 3);
    let list_results = step_results(&steps[1]);
    assert_eq!(list_results.len(), 1);
    assert!(
        !list_results[0].is_error && list_results[0].content.contains("gmail"),
        "list reached the integrations service: {}",
        list_results[0].content
    );
    let discover_results: Vec<_> = step_results(&steps[2])
        .into_iter()
        .filter(|result| result.tool_call_id == "c2")
        .collect();
    assert_eq!(discover_results.len(), 1);
    assert!(
        !discover_results[0].is_error && discover_results[0].content.contains("gmail"),
        "discover reached the catalog: {}",
        discover_results[0].content
    );
}

fn dispatch_ctx_for(claimed: &ClaimedTurn) -> nod_runtime::tools::ToolDispatchContext {
    nod_runtime::tools::ToolDispatchContext {
        scheduled_run: false,
        turn_id: claimed.id,
        thread_id: claimed.thread_id,
        session_id: claimed.session_id,
        fence_token: claimed.fence_token,
        cancel: tokio_util::sync::CancellationToken::new(),
        is_delegate_child: false,
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_update_persists_presentations() {
    let (pool, owner) = setup("closeout2-presentation").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "show places").await;
    let registry = server_registry_with(&pool, &owner);
    let ctx = dispatch_ctx_for(&claimed);

    // Text + presentation update persists the normalized visual.
    let call = tool_call(
        "c1",
        "send_message",
        json!({
            "text": "Here",
            "intent": "update",
            "presentation": {
                "version": 1,
                "type": "items",
                "title": "Places",
                "items": [{ "title": "Cafe", "status": "Pending review" }],
            },
        }),
    );
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Completed(text) => {
            assert!(text.contains("\"delivered\":true"), "{text}");
            assert!(text.contains("\"presentation\":\"original\""), "{text}");
        }
        other => panic!("expected delivered, got {other:?}"),
    }
    let (presentation,): (Option<serde_json::Value>,) = sqlx::query_as(
        "SELECT presentation FROM messages WHERE owner_id = $1 AND turn_id = $2 AND text = 'Here'",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("read presentation row");
    let presentation = presentation.expect("presentation persisted");
    assert_eq!(presentation["type"], "items");
    assert_eq!(presentation["items"][0]["status"]["tone"], "waiting");
    assert_eq!(presentation["sources"], json!([]));

    // Presentation-only update inserts an empty-text row.
    let call = tool_call(
        "c2",
        "send_message",
        json!({
            "text": "",
            "intent": "update",
            "presentation": {
                "version": 1,
                "type": "facts",
                "title": "Order",
                "reference": { "label": "Order", "value": "A1" },
            },
        }),
    );
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Completed(_) => {}
        other => panic!("expected presentation-only delivery, got {other:?}"),
    }
    let (count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND turn_id = $2 \
         AND role = 'assistant' AND presentation->>'type' = 'facts'",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("count facts rows");
    assert_eq!(count, 1);

    // Invalid presentations fail closed and insert nothing.
    let before = assistant_texts(&pool, &owner, claimed.id).await.len();
    let call = tool_call(
        "c3",
        "send_message",
        json!({
            "text": "Nope",
            "intent": "update",
            "presentation": { "version": 1, "type": "quote", "title": "T" },
        }),
    );
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Failed(text) => {
            assert!(text.starts_with("invalid_presentation:"), "{text}");
        }
        other => panic!("expected invalid_presentation failure, got {other:?}"),
    }
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await.len(),
        before
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn manage_apps_propose_stores_validated_proposal() {
    let (pool, owner) = setup("closeout2-propose").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "connect my mail").await;
    let provider: Arc<dyn nod_ports::IntegrationProvider> = Arc::new(Slice2FakeProvider::default());
    let integrations = Arc::new(
        nod_server::integrations::Integrations::new(
            pool.clone(),
            owner.clone(),
            provider,
            "http://localhost:3000".to_string(),
            false,
            EventBus::new(),
            None,
            None,
            None,
        )
        .expect("integrations service"),
    );
    let mut registry = server_registry_with(&pool, &owner);
    registry.integrations = Some(integrations);
    registry.discovered_transport = Some(Arc::new(FakeDiscoveredTransport));
    let ctx = dispatch_ctx_for(&claimed);
    let proposal = json!({
        "service": "acme-mail",
        "name": "Acme Mail",
        "paths": [{
            "kind": "http",
            "endpoint": "https://api.acme.example/v1",
            "testPath": "/health",
        }],
    });

    let call = tool_call(
        "c1",
        "manage_apps",
        json!({ "action": "propose", "proposal": proposal.clone() }),
    );
    let connect_url = match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Waiting {
            reason,
            message,
            browser_handoff,
        } => {
            assert_eq!(reason, WaitingReason::Question);
            assert!(!browser_handoff);
            message.expect("connect link")
        }
        other => panic!("expected waiting question, got {other:?}"),
    };
    assert!(connect_url.starts_with("/apps?connect="), "{connect_url}");
    let proposal_id = connect_url
        .strip_prefix("/apps?connect=")
        .expect("connect id")
        .to_string();
    let (service, paths): (String, serde_json::Value) =
        sqlx::query_as("SELECT service,paths FROM discovered_connection_proposals WHERE id = $1")
            .bind(Uuid::parse_str(&proposal_id).expect("uuid"))
            .fetch_one(&pool)
            .await
            .expect("proposal row");
    assert_eq!(service, "acme-mail");
    assert_eq!(paths[0]["id"], proposal_id.as_str());
    assert_eq!(paths[0]["auth"], "bearer");
    assert_eq!(paths[0]["endpoint"], "https://api.acme.example/v1");

    // Malformed proposals store nothing.
    let call = tool_call(
        "c2",
        "manage_apps",
        json!({
            "action": "propose",
            "proposal": { "service": "acme-mail", "name": "Acme Mail", "paths": [] },
        }),
    );
    assert!(matches!(
        registry.dispatch(&call, &ctx).await,
        nod_runtime::tools::ToolDispatch::Failed(_)
    ));
    let (count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM discovered_connection_proposals WHERE owner_id = $1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("count proposals");
    assert_eq!(count, 1);

    // Without a discovered transport the arm fails closed with
    // upstream's unavailable text and stores nothing.
    let mut unwired = server_registry_with(&pool, &owner);
    unwired.integrations = registry.integrations.clone();
    let call = tool_call(
        "c3",
        "manage_apps",
        json!({ "action": "propose", "proposal": proposal }),
    );
    match unwired.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Failed(text) => {
            assert_eq!(text, "Discovered connections are unavailable.");
        }
        other => panic!("expected unavailable failure, got {other:?}"),
    }
    let (count,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM discovered_connection_proposals WHERE owner_id = $1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .expect("count proposals after unwired");
    assert_eq!(count, 1);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn channels_get_maps_stored_rows() {
    let (pool, owner) = setup("closeout2-channels").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "which chats are linked").await;
    let registry = server_registry_with(&pool, &owner);
    let ctx = dispatch_ctx_for(&claimed);

    // Empty store reads as upstream's empty array block.
    let call = tool_call("c1", "nod", json!({ "action": "channels_get", "args": {} }));
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Completed(text) => {
            assert!(text.contains("channels"), "{text}");
            assert!(text.contains("[]"), "{text}");
        }
        other => panic!("expected empty channels block, got {other:?}"),
    }

    sqlx::query(
        "INSERT INTO channel_settings(owner_id,provider,enabled,summary) \
         VALUES($1,'telegram',true,$2::jsonb),($1,'whatsapp',true,$3::jsonb)",
    )
    .bind(&owner)
    .bind(json!({ "allowedUserId": "424242" }).to_string())
    .bind(json!({ "connectionState": "failed", "error": "boom" }).to_string())
    .execute(&pool)
    .await
    .expect("seed channel settings");
    sqlx::query(
        "INSERT INTO channel_inbox \
         (source_id,provider,account_id,sender_id,thread_id,text,received_at,turn_id,state,owner_id,channel) \
         VALUES($1,'telegram','bot','424242',$2,'hi',now(),$3,'handled',$4,'telegram:424242')",
    )
    .bind(format!("closeout2:{}", Uuid::new_v4()))
    .bind(thread_id.to_string())
    .bind(claimed.id)
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("seed inbox row");

    let call = tool_call("c2", "nod", json!({ "action": "channels_get", "args": {} }));
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Completed(text) => {
            assert!(text.contains("\"channel\":\"telegram\""), "{text}");
            assert!(text.contains("\"connected\":true"), "{text}");
            assert!(
                text.contains("\"lastMessageFromOwner\":\""),
                "telegram last message mapped: {text}"
            );
            assert!(text.contains("\"channel\":\"whatsapp\""), "{text}");
            assert!(text.contains("\"connected\":false"), "{text}");
            assert!(text.contains("\"error\":\"boom\""), "{text}");
        }
        other => panic!("expected channels block, got {other:?}"),
    }
}

struct ConfiguredFeedbackDelivery;

#[async_trait::async_trait]
impl nod_server::feedback::FeedbackDeliveryPort for ConfiguredFeedbackDelivery {
    fn configured(&self) -> bool {
        true
    }

    fn recipient(&self) -> Option<String> {
        Some("team@example.com".to_string())
    }

    async fn submit(&self, _envelope: &serde_json::Value) -> serde_json::Value {
        serde_json::Value::Null
    }

    async fn status(&self, _submission_id: &str, _payload_hash: &str) -> serde_json::Value {
        serde_json::Value::Null
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn bug_report_draft_inserts_draft_and_card() {
    let (pool, owner) = setup("closeout2-bugdraft").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "the button is gone").await;
    let feedback = Arc::new(nod_server::feedback::FeedbackService::new(
        pool.clone(),
        owner.clone(),
        Arc::new(ConfiguredFeedbackDelivery),
        nod_server::feedback::TechnicalContext::new(),
    ));
    let mut registry = server_registry_with(&pool, &owner);
    registry.feedback = Some(feedback);
    let ctx = dispatch_ctx_for(&claimed);
    let draft_count = |pool: PgPool, owner: String| async move {
        let (count,): (i64,) = sqlx::query_as(
            "SELECT count(*) FROM feedback_drafts WHERE owner_id = $1 AND thread_id = $2",
        )
        .bind(owner)
        .bind(thread_id)
        .fetch_one(&pool)
        .await
        .expect("count drafts");
        count
    };

    // Empty and oversized summaries fail before any insert.
    for summary in [String::new(), "x".repeat(4001)] {
        let call = tool_call(
            "c1",
            "nod",
            json!({ "action": "bug_report_draft", "args": { "summary": summary } }),
        );
        match registry.dispatch(&call, &ctx).await {
            nod_runtime::tools::ToolDispatch::Failed(text) => {
                assert!(text.contains("1 to 4000 characters"), "{text}");
            }
            other => panic!("expected summary failure, got {other:?}"),
        }
    }
    assert_eq!(draft_count(pool.clone(), owner.clone()).await, 0);

    let call = tool_call(
        "c2",
        "nod",
        json!({
            "action": "bug_report_draft",
            "args": { "summary": "  The button is gone  " },
        }),
    );
    match registry.dispatch(&call, &ctx).await {
        nod_runtime::tools::ToolDispatch::Completed(text) => {
            assert_eq!(
                text,
                "The owner now sees this bug report with a Send report \
                 button, or can reply \"send\" in a chat app. \
                 Do not repeat the summary."
            );
        }
        other => panic!("expected draft confirmation, got {other:?}"),
    }
    let (draft_id, summary): (Uuid, String) = sqlx::query_as(
        "SELECT id,summary FROM feedback_drafts WHERE owner_id = $1 AND thread_id = $2",
    )
    .bind(&owner)
    .bind(thread_id)
    .fetch_one(&pool)
    .await
    .expect("draft row");
    assert_eq!(summary, "The button is gone");
    let (presentation,): (Option<serde_json::Value>,) = sqlx::query_as(
        "SELECT presentation FROM messages WHERE owner_id = $1 AND turn_id = $2 \
         AND presentation->>'type' = 'bug-report'",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("bug report card row");
    let presentation = presentation.expect("card presentation");
    assert_eq!(presentation["draftId"], draft_id.to_string());
    assert_eq!(presentation["summary"], "The button is gone");
    assert_eq!(presentation["title"], "Bug report for the Nod team");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_update_inserts_and_final_settles_once() {
    let (pool, owner) = setup("slice2-send").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "do the thing and report").await;
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "send_message",
                json!({ "text": "Working on it", "intent": "update" }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c2",
                "send_message",
                json!({ "text": "All done", "intent": "final" }),
            )],
            None,
        ),
        // Scripted but never consumed: the `final` dispatch is
        // terminal, so the model is not polled a third time to
        // repeat the text as a plain message.
        AgentOutcome::succeeded("All done", None),
    ]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    // The update landed mid-turn; the final settled exactly once
    // through the settle row (no double-post from the final arm).
    let texts = assistant_texts(&pool, &owner, claimed.id).await;
    assert_eq!(
        texts,
        vec!["Working on it".to_string(), "All done".to_string()]
    );
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.as_str() == "All done")
            .count(),
        1,
        "exactly one final assistant row"
    );
    let steps = steps.lock().expect("steps lock").clone();
    assert_eq!(
        steps.len(),
        2,
        "the final dispatch ends the turn; no third model step ran"
    );
    let update_results = step_results(&steps[1]);
    assert_eq!(update_results.len(), 1);
    assert!(
        !update_results[0].is_error && update_results[0].content.contains("\"delivered\":true"),
        "update acknowledged delivery: {}",
        update_results[0].content
    );
}

/// Text + presentation final (plan B1 + B2 half 2): the settle
/// plan carries the normalized presentation onto the single
/// terminal row instead of dropping it.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_final_persists_presentation_on_settle_row() {
    let (pool, owner) = setup("closeout2-final-presentation").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "show places and finish").await;
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "c1",
            "send_message",
            json!({
                "text": "Here is the plan",
                "intent": "final",
                "presentation": {
                    "version": 1,
                    "type": "items",
                    "title": "Places",
                    "items": [{ "title": "Cafe", "status": "Pending review" }],
                },
            }),
        )],
        None,
    )]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        steps.lock().expect("steps lock").len(),
        1,
        "the final dispatch settled the turn; no second model step ran"
    );
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Here is the plan".to_string()],
        "exactly one assistant row, from the Final settle"
    );
    let (presentation,): (Option<serde_json::Value>,) = sqlx::query_as(
        "SELECT presentation FROM messages WHERE owner_id = $1 AND turn_id = $2 \
         AND stream_id = $3",
    )
    .bind(&owner)
    .bind(claimed.id)
    .bind(format!("assistant:{}", claimed.id))
    .fetch_one(&pool)
    .await
    .expect("read settle-row presentation");
    let presentation = presentation.expect("final presentation persisted on settle row");
    assert_eq!(presentation["type"], "items");
    assert_eq!(presentation["items"][0]["status"]["tone"], "waiting");
}

/// Presentation-only final (plan B2 half 2 gate lifted): empty
/// text settles an empty-text row carrying the visual.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_presentation_only_final_settles_with_visual() {
    let (pool, owner) = setup("closeout2-final-visual-only").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "visual only please").await;
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, _steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "c1",
            "send_message",
            json!({
                "text": "",
                "intent": "final",
                "presentation": {
                    "version": 1,
                    "type": "facts",
                    "title": "Order",
                    "reference": { "label": "Order", "value": "A1" },
                },
            }),
        )],
        None,
    )]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec![String::new()],
        "one empty-text settle row carrying the visual"
    );
    let (count,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND turn_id = $2 \
         AND role = 'assistant' AND presentation->>'type' = 'facts' AND stream_id = $3",
    )
    .bind(&owner)
    .bind(claimed.id)
    .bind(format!("assistant:{}", claimed.id))
    .fetch_one(&pool)
    .await
    .expect("count settle-row facts presentation");
    assert_eq!(count, 1);

    // F5: presentation-only message must serialize through /api/state and /api/messages.
    let (_tid, state_msgs, _) = thread::state_messages(&pool, &owner)
        .await
        .expect("state_messages");
    let state_json = serde_json::to_value(&state_msgs).expect("serialize state messages");
    assert!(
        state_json
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["presentation"]["type"] == "facts"),
        "state_messages must expose presentation: {state_json}"
    );
    let (_tid, list_msgs, _) = thread::list_messages(&pool, &owner, None)
        .await
        .expect("list_messages");
    let list_json = serde_json::to_value(&list_msgs).expect("serialize list messages");
    assert!(
        list_json
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["presentation"]["type"] == "facts"),
        "list_messages must expose presentation: {list_json}"
    );
}

/// Final-only turn on a channel thread: one fake-model step emits
/// `send_message` with `intent: "final"`, the `Final` dispatch
/// settles the turn with that text (no second model step, exactly
/// one assistant row), and the settle row is the one the slice-7
/// outbox tick discovers and enqueues for channel delivery. The
/// tick itself is private and posts through real env-configured
/// transports, so this pins its discovery predicate + enqueue
/// insert rather than a fake transport post.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_final_only_settles_and_enqueues_channel_delivery() {
    let (pool, owner) = setup("slice2-send-final-channel").await;
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "report back on telegram").await;
    // Shape the claimed turn like a slice-7 channel turn: a
    // non-web `turns.channel` plus a submitted inbox row linked
    // to this turn (the join the outbox tick discovers on).
    let source_id = format!("channel:telegram:123456:{}", Uuid::new_v4());
    sqlx::query("UPDATE turns SET channel = 'telegram:424242' WHERE id = $1")
        .bind(claimed.id)
        .execute(&pool)
        .await
        .expect("mark turn as channel turn");
    sqlx::query(
        "INSERT INTO channel_inbox(source_id, provider, account_id, sender_id, thread_id, \
         text, received_at, state, turn_id, owner_id, channel) \
         VALUES($1, 'telegram', '123456', '424242', '424242', \
         'report back on telegram', now(), 'submitted', $2, $3, 'telegram:424242')",
    )
    .bind(&source_id)
    .bind(claimed.id)
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("link submitted inbox row");

    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "c1",
            "send_message",
            json!({ "text": "Final answer via channel", "intent": "final" }),
        )],
        None,
    )]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;

    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    assert_eq!(
        steps.lock().expect("steps lock").len(),
        1,
        "the final dispatch settled the turn; no second model step ran"
    );
    assert_eq!(
        assistant_texts(&pool, &owner, claimed.id).await,
        vec!["Final answer via channel".to_string()],
        "exactly one assistant row, from the Final settle"
    );

    // Slice-7 outbox discovery predicate (channels.rs tick): the
    // settle row joins a submitted channel inbox row, so the
    // next tick enqueues it for the provider transport.
    let discovered: Vec<(String,)> = sqlx::query_as(
        "SELECT m.text FROM messages m \
         JOIN turns t ON t.id = m.turn_id AND t.owner_id = m.owner_id \
         JOIN channel_inbox i ON i.turn_id = t.id AND i.owner_id = m.owner_id \
           AND i.state = 'submitted' \
         WHERE m.owner_id = $1 AND m.role = 'assistant' \
           AND t.channel IS NOT NULL AND t.channel <> 'web' AND m.turn_id = $2 \
         ORDER BY m.created_at, m.id",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_all(&pool)
    .await
    .expect("run channel outbox discovery");
    assert_eq!(
        discovered
            .into_iter()
            .map(|(text,)| text)
            .collect::<Vec<_>>(),
        vec!["Final answer via channel".to_string()]
    );

    // The tick's enqueue insert records the pending channel send.
    sqlx::query(
        "INSERT INTO channel_outbox(message_id, source_id) \
         SELECT m.id, i.source_id FROM messages m \
         JOIN turns t ON t.id = m.turn_id AND t.owner_id = m.owner_id \
         JOIN channel_inbox i ON i.turn_id = t.id AND i.owner_id = m.owner_id \
           AND i.state = 'submitted' \
         WHERE m.owner_id = $1 AND m.role = 'assistant' \
           AND t.channel IS NOT NULL AND t.channel <> 'web' \
         ON CONFLICT (message_id) DO NOTHING",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("enqueue channel outbox row");
    let (state, enqueued_source): (String, String) = sqlx::query_as(
        "SELECT o.state, o.source_id FROM channel_outbox o \
         JOIN messages m ON m.id = o.message_id \
         WHERE m.turn_id = $1 AND m.stream_id = $2",
    )
    .bind(claimed.id)
    .bind(format!("assistant:{}", claimed.id))
    .fetch_one(&pool)
    .await
    .expect("outbox row for the final settle row");
    assert_eq!(state, "pending");
    assert_eq!(enqueued_source, source_id);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn personal_manage_write_is_approval_gated() {
    let (pool, owner) = setup("slice2-gated").await;
    let memory = memory_service(&pool, &owner);
    let path = memory
        .add(&json!({ "area": "about", "text": "The owner likes jasmine tea." }))
        .await
        .expect("seed note");
    let (_thread_id, claimed) = submit_and_claim(&pool, &owner, "forget my tea note").await;
    let turn_id = claimed.id;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let service = Arc::new(service);
    let mut reg = server_registry_with(&pool, &owner);
    reg.approvals = Some(service.clone());
    reg.memory = Some(memory.clone());
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(reg),
        defs: bound_defs(),
        memory: Some(memory.clone()),
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "c1",
            "memory",
            json!({ "action": "memory_forget", "args": { "path": path } }),
        )],
        None,
    )]);

    let (outcome, _registry) =
        execute_tools_turn(&pool, &owner, &claimed, agent, Some(service), built).await;

    assert!(outcome.settled && !outcome.requeued);
    let (status, waiting_reason, _fence, _lease, _unfinished) =
        slice4_turn_row(&pool, turn_id).await;
    assert_eq!(status, "waiting");
    assert_eq!(waiting_reason.as_deref(), Some("approval"));
    assert_eq!(
        steps.lock().expect("steps lock").len(),
        1,
        "the gated write paused the segment; no further model step ran"
    );
    assert!(
        calls.lock().expect("executor lock").is_empty(),
        "the confirmed action did not execute before approval"
    );
    let pending: Vec<(String, serde_json::Value, String)> = sqlx::query_as(
        "SELECT action, args, status FROM approvals \
         WHERE turn_id = $1 AND status = 'pending'",
    )
    .bind(turn_id)
    .fetch_all(&pool)
    .await
    .expect("read pending approvals");
    assert_eq!(
        pending,
        vec![(
            "NOD_memory_forget".to_string(),
            json!({ "path": path }),
            "pending".to_string()
        )]
    );
    // The note survives until the owner confirms.
    let found = memory
        .find(&json!({ "query": "jasmine" }))
        .await
        .expect("find seeded note");
    assert!(
        found.to_string().contains("jasmine tea"),
        "note still present while approval is pending: {found}"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn gap_share_file_versions_and_prepared_round_trip() {
    let (pool, owner) = setup("gap-tools").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "publish this").await;
    let temp = TestDir::new("nod-gap-test");
    let data_root = temp.0.clone();
    let workspace_root = data_root.join("workspaces");
    let ws_dir = workspace_root.join(thread_id.to_string());
    std::fs::create_dir_all(&ws_dir).expect("workspace dir");
    std::fs::write(ws_dir.join("report.pdf"), b"%PDF-one").expect("seed pdf");

    let mut reg = server_registry_with(&pool, &owner);
    reg.data_root = Some(data_root.clone());
    reg.workspace_root = Some(workspace_root);
    let ctx = nod_runtime::tools::ToolDispatchContext {
        scheduled_run: false,
        turn_id: claimed.id,
        thread_id,
        session_id: claimed.session_id,
        fence_token: claimed.fence_token,
        cancel: CancellationToken::new(),
        is_delegate_child: false,
    };
    let first = reg
        .dispatch(
            &tool_call("s1", "share_file", json!({ "path": "report.pdf" })),
            &ctx,
        )
        .await;
    let nod_runtime::tools::ToolDispatch::Completed(first_text) = first else {
        panic!("first publish must complete, got {first:?}");
    };
    let first_view: serde_json::Value =
        serde_json::from_str(&first_text).expect("artifact view json");
    assert_eq!(first_view["version"]["version"], json!(1), "{first_text}");
    let group = first_view["version"]["id"].clone();

    // Same bytes again: existing artifact, still version 1.
    let second = reg
        .dispatch(
            &tool_call("s2", "share_file", json!({ "path": "report.pdf" })),
            &ctx,
        )
        .await;
    let nod_runtime::tools::ToolDispatch::Completed(second_text) = second else {
        panic!("republish must complete, got {second:?}");
    };
    let second_view: serde_json::Value =
        serde_json::from_str(&second_text).expect("artifact view json");
    assert_eq!(second_view["id"], first_view["id"], "{second_text}");

    // Changed bytes: version 2 of the same group.
    std::fs::write(ws_dir.join("report.pdf"), b"%PDF-two-changed").expect("rewrite pdf");
    let third = reg
        .dispatch(
            &tool_call("s3", "share_file", json!({ "path": "report.pdf" })),
            &ctx,
        )
        .await;
    let nod_runtime::tools::ToolDispatch::Completed(third_text) = third else {
        panic!("changed publish must complete, got {third:?}");
    };
    let third_view: serde_json::Value =
        serde_json::from_str(&third_text).expect("artifact view json");
    assert_eq!(third_view["version"]["version"], json!(2), "{third_text}");
    assert_eq!(third_view["version"]["id"], group, "{third_text}");

    // send_message drains the staged artifacts onto its row.
    let sent = reg
        .dispatch(
            &tool_call(
                "s4",
                "send_message",
                json!({ "text": "here is the report", "intent": "update" }),
            ),
            &ctx,
        )
        .await;
    assert!(
        matches!(sent, nod_runtime::tools::ToolDispatch::Completed(_)),
        "send_message must complete, got {sent:?}"
    );
    let (attachments,): (serde_json::Value,) = sqlx::query_as(
        "SELECT attachments FROM messages WHERE turn_id=$1 AND role='assistant' \
         ORDER BY created_at DESC LIMIT 1",
    )
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("assistant row exists");
    let attached = attachments.as_array().expect("attachments array");
    assert_eq!(
        attached.len(),
        3,
        "three staged publishes attach once: {attachments}"
    );
    assert!(
        attached
            .iter()
            .any(|view| view["version"]["version"] == json!(2)),
        "version 2 attached: {attachments}"
    );

    // Prepared work: seed a source + issue, list, then snooze
    // through the owner-started control (Gap §12).
    sqlx::query(
        "INSERT INTO proactive_sources(owner_id,source_id,label,status,revision) \
         VALUES($1,'test-src','Test source','ready','r1') \
         ON CONFLICT(owner_id,source_id) DO NOTHING",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("seed source");
    let issue_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO proactive_issues(id,owner_id,identity,proposal,sources,state,policy) \
         VALUES($1,$2,'gap-test-identity',$3::jsonb,$4::jsonb,'open','gap-test')",
    )
    .bind(issue_id)
    .bind(&owner)
    .bind(
        json!({
            "action": "save",
            "matterKey": "gap-matter",
            "primary": {"sourceId": "test-src", "id": "rec1"},
            "category": "test",
            "title": "Gap title",
            "summary": "Gap summary",
            "benefit": "benefit",
            "delayCost": "delay",
            "draft": "draft",
            "unknowns": [],
            "sources": [{"sourceId": "test-src", "id": "rec1", "version": "v1"}],
            "impact": "medium",
            "delivery": "private",
            "evidence": "strong",
            "deadline": null,
            "nextCheck": null,
            "materialChange": "none",
        })
        .to_string(),
    )
    .bind(
        json!([{
            "sourceId": "test-src",
            "id": "rec1",
            "version": "v1",
            "label": "Test source",
            "revision": "r1",
            "checkedAt": "2026-01-01T00:00:00.000Z",
        }])
        .to_string(),
    )
    .execute(&pool)
    .await
    .expect("seed issue");

    let listed = reg
        .dispatch(
            &tool_call(
                "p1",
                "nod",
                json!({ "action": "prepared_list", "args": {} }),
            ),
            &ctx,
        )
        .await;
    let nod_runtime::tools::ToolDispatch::Completed(list_text) = listed else {
        panic!("prepared_list must complete, got {listed:?}");
    };
    assert!(list_text.contains("Gap title"), "{list_text}");
    assert!(list_text.contains("prepared work"), "{list_text}");

    let updated = reg
        .dispatch(
            &tool_call(
                "p2",
                "nod",
                json!({
                    "action": "prepared_update",
                    "args": {"id": issue_id, "action": "snooze", "minutes": 60},
                }),
            ),
            &ctx,
        )
        .await;
    let nod_runtime::tools::ToolDispatch::Completed(update_text) = updated else {
        panic!("prepared_update must complete, got {updated:?}");
    };
    let update_view: serde_json::Value = serde_json::from_str(&update_text).expect("control json");
    assert!(
        !update_view["snoozedUntil"].is_null(),
        "snooze sets snoozedUntil: {update_text}"
    );
    let (snoozed,): (Option<time::OffsetDateTime>,) =
        sqlx::query_as("SELECT snoozed_until FROM proactive_issues WHERE id=$1")
            .bind(issue_id)
            .fetch_one(&pool)
            .await
            .expect("issue row");
    assert!(snoozed.is_some(), "snoozed_until persisted");
}

/// Host-backed fake `Workspace` for the EXPORT composition test:
/// `read_artifact` resolves `<root>/<threadId>/<relative>` with
/// the landed lexical confinement (`workspace_relative`) and
/// per-component symlink rejection, surfacing the container
/// artifact program's `missing`/`symlink` tokens verbatim. The
/// production confinement itself is covered in `nod-providers`;
/// this fake only stands in for the engine handle composition
/// binds.
struct TempRootWorkspace {
    root: PathBuf,
}

#[async_trait::async_trait]
impl nod_ports::Workspace for TempRootWorkspace {
    fn connected_cli_available(&self) -> bool {
        false
    }

    fn available(&self) -> bool {
        true
    }

    async fn open(
        &self,
        _thread_id: &str,
        _workspace_path: &std::path::Path,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<Arc<dyn nod_ports::WorkspaceSession>> {
        Err(nod_ports::WorkspaceError::unavailable(
            "fake workspace: open unused",
        ))
    }

    async fn read_artifact(
        &self,
        thread_id: &str,
        path: &str,
        max_bytes: usize,
        _purpose: Option<nod_ports::ArtifactPurpose>,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<Vec<u8>> {
        let relative = nod_providers::workspace::workspace_relative(thread_id, path)?;
        let mut target = self.root.join(thread_id);
        for part in relative.split('/') {
            target.push(part);
            let meta = std::fs::symlink_metadata(&target)
                .map_err(|_| nod_providers::workspace::artifacts::artifact_failure("missing"))?;
            if meta.file_type().is_symlink() {
                return Err(nod_providers::workspace::artifacts::artifact_failure(
                    "symlink",
                ));
            }
        }
        let bytes = std::fs::read(&target)
            .map_err(|_| nod_providers::workspace::artifacts::artifact_failure("missing"))?;
        if bytes.len() > max_bytes {
            return Err(nod_providers::workspace::artifacts::artifact_failure(
                "too_large",
            ));
        }
        Ok(bytes)
    }

    async fn write_artifact(
        &self,
        _thread_id: &str,
        _path: &str,
        _bytes: &[u8],
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<()> {
        Err(nod_ports::WorkspaceError::unavailable(
            "fake workspace: write unused",
        ))
    }

    async fn dispose(
        &self,
        _cancel: tokio_util::sync::CancellationToken,
    ) -> nod_ports::WorkspaceResult<()> {
        Ok(())
    }
}

/// Production-composition EXPORT: the real `LocalFilesService`
/// bound with the production `WorkspaceArtifactRead` (the same
/// binding `build_local_files` performs in `main.rs`) reads a
/// real file from a temp workspace root and writes it to the
/// owner's folder; a missing workspace file fails closed with
/// the upstream artifact detail at 404 and writes nothing, and
/// a `../` escape in the reference is rejected before any read.
#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn export_reads_through_production_workspace_reader() {
    let (pool, owner) = setup("export-workspace-reader").await;
    sqlx::query(
        "INSERT INTO preferences(owner_id,local_files_enabled) VALUES($1,true) \
         ON CONFLICT(owner_id) DO UPDATE SET local_files_enabled=true",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("enable local files");

    let temp = TestDir::new("nod-export-reader");
    let raw_root = temp.0.clone();
    let home = raw_root.join("home");
    let data = raw_root.join("data");
    let workspace_root = raw_root.join("workspaces");
    let thread_id = "thread-export-1";
    let source_dir = workspace_root.join(thread_id).join("out");
    std::fs::create_dir_all(&source_dir).expect("mkdir workspace");
    std::fs::create_dir_all(home.join("docs")).expect("mkdir home");
    std::fs::create_dir_all(&data).expect("mkdir data");
    let payload = b"exported via production reader".to_vec();
    std::fs::write(source_dir.join("report.txt"), &payload).expect("write workspace file");

    let engine: Arc<dyn nod_ports::Workspace> = Arc::new(TempRootWorkspace {
        root: workspace_root,
    });
    let service = nod_server::local_files::LocalFilesService::new(
        pool.clone(),
        owner.clone(),
        Arc::new(nod_providers::XdgTrash::with_root(raw_root.join("xdg"))),
    )
    .with_home(home.clone())
    .with_data_root(data)
    .with_workspace_read(Arc::new(
        nod_server::local_files::WorkspaceArtifactRead::new(engine),
    ));

    let destination = home.join("docs").join("report.txt");
    let exported = service
        .execute(
            "LOCAL_FILES_EXPORT",
            &json!({
                "file": {
                    "workspaceFile": format!("{thread_id}/out/report.txt"),
                    "mimeType": "text/plain",
                    "size": payload.len(),
                },
                "path": destination.to_string_lossy(),
            }),
            None,
        )
        .await
        .expect("export through production reader");
    assert!(
        exported["written"]
            .as_str()
            .expect("written path")
            .ends_with("report.txt"),
        "{exported}"
    );
    assert_eq!(
        std::fs::read(&destination).expect("exported bytes"),
        payload
    );

    let missing_destination = home.join("docs").join("missing.txt");
    let missing = service
        .execute(
            "LOCAL_FILES_EXPORT",
            &json!({
                "file": {
                    "workspaceFile": format!("{thread_id}/out/nope.txt"),
                    "mimeType": "text/plain",
                },
                "path": missing_destination.to_string_lossy(),
            }),
            None,
        )
        .await
        .expect_err("missing workspace file fails closed");
    assert_eq!(missing.status_code, 404, "{missing:?}");
    assert_eq!(
        missing.message, "No file exists at that workspace path.",
        "{missing:?}"
    );
    assert!(!missing_destination.exists(), "nothing written on failure");

    let escape_destination = home.join("docs").join("escape.txt");
    let escape = service
        .execute(
            "LOCAL_FILES_EXPORT",
            &json!({
                "file": {
                    "workspaceFile": format!("{thread_id}/../../secret.txt"),
                    "mimeType": "text/plain",
                },
                "path": escape_destination.to_string_lossy(),
            }),
            None,
        )
        .await
        .expect_err("workspace escape fails closed");
    assert_eq!(escape.status_code, 400, "{escape:?}");
    assert!(
        escape.message.contains("stay within the task workspace"),
        "{escape:?}"
    );
    assert!(!escape_destination.exists(), "nothing written on escape");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn http_submit_preserves_structured_input_and_claims_artifacts() {
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use tower::ServiceExt;

    let (pool, owner) = setup("f2-http-structured-submit").await;
    let temp = TestDir::new("nod-f2-test");
    let data_root = temp.0.clone();
    let mut state = nod_server::AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        std::path::PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.data_root.clone_from(&data_root);
    let app = nod_server::router(state);

    let uploaded = nod_server::artifacts::store_upload(
        &pool,
        &data_root,
        &owner,
        b"hello attachment",
        "note.txt",
        Some("text/plain"),
    )
    .await
    .expect("store upload");

    let seed = thread::submit_user_message(&pool, &owner, "seed", None, None, 0)
        .await
        .expect("seed submit");
    let choice_id = Uuid::new_v4();
    let (_q_turn, question_msg_id, _q_session) =
        waiting_question_fixture(&pool, &owner, seed.thread_id, choice_id).await;

    let payload = json!({
        "text": "Alpha",
        "displayText": "Alpha (display)",
        "replyToMessageId": question_msg_id,
        "questionAnswer": { "choiceIds": [choice_id] },
        "attachments": [{ "id": uploaded.id }],
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/messages")
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let submitted: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let msg_id = Uuid::parse_str(submitted["messageId"].as_str().unwrap()).unwrap();

    // Artifact retained on thread with expires_at cleared.
    let (att_thread, att_expires): (Option<Uuid>, Option<time::OffsetDateTime>) =
        sqlx::query_as("SELECT thread_id, expires_at FROM artifacts WHERE id = $1")
            .bind(uploaded.id)
            .fetch_one(&pool)
            .await
            .expect("artifact retained");
    assert_eq!(att_thread, Some(seed.thread_id));
    assert!(att_expires.is_none());

    // Stored message and /api/state preserve displayText, replyToMessageId, attachments.
    let state_resp = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(state_resp.status(), StatusCode::OK);
    let state_bytes = axum::body::to_bytes(state_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let state_json: serde_json::Value = serde_json::from_slice(&state_bytes).unwrap();
    let found = state_json["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == msg_id.to_string())
        .expect("submitted message in /api/state");
    assert_eq!(found["displayText"], "Alpha (display)");
    assert_eq!(found["replyToMessageId"], question_msg_id.to_string());
    assert_eq!(found["attachments"][0]["id"], uploaded.id.to_string());
    assert_eq!(found["attachments"][0]["name"], "note.txt");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn artifact_sweep_rechecks_an_upload_claimed_while_it_waits() {
    let (pool, owner) = setup("sweep-claim-race").await;
    let temp = TestDir::new("nod-sweep-claim");
    let artifact = nod_server::artifacts::store_upload(
        &pool,
        &temp.0,
        &owner,
        b"retained bytes",
        "note.txt",
        Some("text/plain"),
    )
    .await
    .expect("upload");
    let thread_id = thread::active_thread(&pool, &owner).await.expect("thread");
    sqlx::query("UPDATE artifacts SET expires_at = now() - interval '1 minute' WHERE id = $1")
        .bind(artifact.id)
        .execute(&pool)
        .await
        .expect("expire the upload");

    let mut claim = begin_lock_barrier(&pool).await;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(claim.as_mut())
        .await
        .expect("claim backend");
    sqlx::query("UPDATE artifacts SET thread_id = $2, expires_at = NULL WHERE id = $1")
        .bind(artifact.id)
        .bind(thread_id)
        .execute(claim.as_mut())
        .await
        .expect("retain the upload");
    sqlx::query("INSERT INTO messages(id, owner_id, thread_id, role, text, attachments) VALUES($1,$2,$3,'user','with file',$4)")
        .bind(Uuid::new_v4()).bind(&owner).bind(thread_id)
        .bind(json!([{ "id": artifact.id }]))
        .execute(claim.as_mut()).await.expect("attach it in the claim transaction");

    let initializer = tokio::spawn({
        let pool = pool.clone();
        let owner = format!("{owner}-concurrent-initializer");
        async move { nod_server::db::initialize_database(&pool, &owner).await }
    });
    wait_for_blocked_query(&pool, pid, "pg_advisory_lock").await;
    let sweep = tokio::spawn({
        let pool = pool.clone();
        let owner = owner.clone();
        async move { nod_server::artifacts::sweep_eligible(&pool, &owner).await }
    });
    wait_for_blocked_query(&pool, pid, "UPDATE artifacts").await;
    claim
        .commit()
        .await
        .expect("commit claim before sweep continues");
    assert_eq!(sweep.await.expect("join sweep").expect("run sweep"), 0);
    initializer
        .await
        .expect("join initializer")
        .expect("initialize after releasing the lock barrier");
    let (_, bytes) =
        nod_server::artifacts::read_artifact_bytes(&pool, &temp.0, &owner, artifact.id)
            .await
            .expect("claimed attachment is readable")
            .expect("claimed row survives");
    assert_eq!(bytes, b"retained bytes");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn artifact_sweep_reports_unlink_failure_and_removes_later_files() {
    let (pool, owner) = setup("sweep-unlink-failure").await;
    let temp = TestDir::new("nod-sweep-unlink");
    std::fs::create_dir(&temp.0).expect("create fixture directory");
    let bad_path = temp.0.join("directory-instead-of-file");
    let good_path = temp.0.join("good.txt");
    std::fs::create_dir(&bad_path).expect("create directory in place of file");
    std::fs::write(&good_path, b"a").expect("create later artifact file");
    let bad_id = Uuid::new_v4();
    let good_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO artifacts(id,owner_id,name,mime_type,size,storage_path,expires_at,created_at)
         VALUES($1,$2,'bad.txt','text/plain',1,$3,now(),now()-interval '1 day'),
               ($4,$2,'good.txt','text/plain',1,$5,now(),now())",
    )
    .bind(bad_id)
    .bind(&owner)
    .bind(bad_path.to_str().expect("test path"))
    .bind(good_id)
    .bind(good_path.to_str().expect("test path"))
    .execute(&pool)
    .await
    .expect("insert expired fixtures");
    let error = nod_server::artifacts::sweep_eligible(&pool, &owner)
        .await
        .expect_err("unlink must fail");
    assert!(matches!(error, nod_server::artifacts::ArtifactError::Io(_)));
    let remaining: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM artifacts WHERE owner_id=$1")
        .bind(&owner)
        .fetch_all(&pool)
        .await
        .expect("inspect retry row");
    assert_eq!(remaining, [bad_id]);
    assert!(bad_path.is_dir());
    assert!(!good_path.exists());
    std::fs::remove_dir(&bad_path).expect("repair the bad fixture");
    std::fs::write(&bad_path, b"a").expect("replace the directory with a removable file");
    assert_eq!(
        nod_server::artifacts::sweep_eligible(&pool, &owner)
            .await
            .unwrap(),
        1
    );
    assert!(!bad_path.exists());
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn share_file_with_final_send_message_persists_attachments_in_history() {
    let (pool, owner) = setup("f3-final-share-file").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "deliver file").await;
    let temp = TestDir::new("nod-f3-test");
    let data_root = temp.0.clone();
    let workspace_root = data_root.join("workspaces");
    let ws_dir = workspace_root.join(thread_id.to_string());
    std::fs::create_dir_all(&ws_dir).expect("mkdir ws");
    std::fs::write(ws_dir.join("summary.pdf"), b"%PDF-final").expect("write pdf");

    let mut reg = server_registry_with(&pool, &owner);
    reg.data_root = Some(data_root.clone());
    reg.workspace_root = Some(workspace_root);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(reg),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, _steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "share_file",
                json!({ "path": "summary.pdf" }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c2",
                "send_message",
                json!({ "text": "Attached below.", "intent": "final" }),
            )],
            None,
        ),
    ]);

    let (outcome, _) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");

    let (_tid, msgs, _) = thread::state_messages(&pool, &owner)
        .await
        .expect("state_messages");
    let assistant_msg = msgs
        .iter()
        .find(|m| m.turn_id == Some(claimed.id) && m.role == "assistant")
        .expect("assistant settle message in history");
    assert_eq!(assistant_msg.text, "Attached below.");
    assert_eq!(
        assistant_msg.attachments.len(),
        1,
        "final send_message must persist staged share_file attachment: {assistant_msg:?}"
    );
    assert_eq!(assistant_msg.attachments[0]["name"], "summary.pdf");
}

struct DamageBeforeFinal {
    inner: thread::ServerToolRegistry,
    pool: PgPool,
    owner: String,
    unreadable_path: Option<PathBuf>,
}

#[async_trait::async_trait]
impl ToolRegistry for DamageBeforeFinal {
    async fn dispatch(
        &self,
        call: &ToolCall,
        ctx: &nod_runtime::tools::ToolDispatchContext,
    ) -> nod_runtime::tools::ToolDispatch {
        let result = self.inner.dispatch(call, ctx).await;
        if let nod_runtime::tools::ToolDispatch::Final { attachments, .. } = &result {
            let id = Uuid::parse_str(attachments[0]["id"].as_str().expect("staged id"))
                .expect("valid id");
            if let Some(path) = &self.unreadable_path {
                sqlx::query("UPDATE artifacts SET storage_path=$2 WHERE id=$1 AND owner_id=$3")
                    .bind(id)
                    .bind(path.to_str().expect("fixture path"))
                    .bind(&self.owner)
                    .execute(&self.pool)
                    .await
                    .expect("point the staged row at a path with a metadata error");
            } else {
                assert!(
                    nod_server::artifacts::delete_artifact(&self.pool, &self.owner, id)
                        .await
                        .expect("delete the staged artifact after dispatch")
                );
            }
        }
        result
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn deleting_staged_file_before_final_commit_reports_the_missing_attachment() {
    unavailable_staged_file_settles(false).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn staged_file_metadata_error_still_settles_the_answer_and_reports_the_missing_file() {
    unavailable_staged_file_settles(true).await;
}

async fn unavailable_staged_file_settles(metadata_error: bool) {
    let (pool, owner) = setup("f3-unavailable-before-final").await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "deliver file").await;
    let temp = TestDir::new("nod-f3-deleted");
    let workspace_root = temp.0.join("workspaces");
    let ws_dir = workspace_root.join(thread_id.to_string());
    std::fs::create_dir_all(&ws_dir).expect("mkdir ws");
    std::fs::write(ws_dir.join("report.pdf"), b"%PDF-final").expect("write pdf");
    let mut inner = server_registry_with(&pool, &owner);
    inner.data_root = Some(temp.0.clone());
    inner.workspace_root = Some(workspace_root);
    let unreadable_path = metadata_error.then(|| {
        let path = ws_dir.join("report.pdf").join("not-a-directory");
        let error = path
            .metadata()
            .expect_err("a file parent must fail the metadata read");
        assert_eq!(error.kind(), std::io::ErrorKind::NotADirectory);
        path
    });
    let reply = if metadata_error {
        "The report is ready."
    } else {
        ""
    };
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(DamageBeforeFinal {
            inner,
            pool: pool.clone(),
            owner: owner.clone(),
            unreadable_path,
        }),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "stage",
                "share_file",
                json!({ "path": "report.pdf" }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "final",
                "send_message",
                json!({ "text": reply, "intent": "final" }),
            )],
            None,
        ),
    ]);
    let (outcome, _) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled);
    assert_eq!(steps.lock().expect("steps").len(), 2);
    assert_eq!(
        status_of(&pool, claimed.id).await,
        if metadata_error {
            "succeeded"
        } else {
            "failed"
        }
    );
    let (text, attachments): (String, serde_json::Value) = sqlx::query_as(
        "SELECT text, attachments FROM messages WHERE owner_id = $1 AND turn_id = $2 AND role = 'assistant'",
    )
    .bind(&owner).bind(claimed.id).fetch_one(&pool).await.expect("owner-visible failure");
    let expected = if metadata_error {
        format!("{reply}\n\nAn attachment is unavailable.")
    } else {
        "An attachment is unavailable.".to_string()
    };
    assert_eq!(text, expected);
    assert_eq!(attachments, json!([]));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn deleting_last_attachment_hides_only_contentless_messages() {
    let (pool, owner) = setup("f3-delete-visibility").await;
    let temp = TestDir::new("nod-f3-delete-visibility");
    let artifact = nod_server::artifacts::store_upload(
        &pool,
        &temp.0,
        &owner,
        b"attached",
        "note.txt",
        Some("text/plain"),
    )
    .await
    .expect("upload");
    let thread_id = thread::active_thread(&pool, &owner).await.expect("thread");
    let mut expected = Vec::new();
    for (text, display, presentation, question, hidden) in [
        ("", None, None, None, true),
        ("Letter", None, None, None, false),
        ("", Some("Display text"), None, None, false),
        (
            "",
            None,
            Some(json!({"type":"facts","title":"Order"})),
            None,
            false,
        ),
        (
            "",
            None,
            None,
            Some(json!({"choiceIds":[],"text":"yes"})),
            false,
        ),
    ] {
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,thread_id,role,text,display_text,presentation,question_answer,attachments) \
             VALUES($1,$2,$3,'assistant',$4,$5,$6,$7,$8)",
        )
        .bind(id).bind(&owner).bind(thread_id).bind(text).bind(display)
        .bind(&presentation).bind(&question).bind(json!([{ "id": artifact.id }]))
        .execute(&pool).await.expect("message fixture");
        expected.push((id, hidden));
    }
    assert!(
        nod_server::artifacts::delete_artifact(&pool, &owner, artifact.id)
            .await
            .expect("delete")
    );
    for (id, hidden) in expected {
        let (actual_hidden, attachments): (bool, serde_json::Value) = sqlx::query_as(
            "SELECT hidden_at IS NOT NULL, attachments FROM messages WHERE owner_id = $1 AND id = $2",
        )
        .bind(&owner).bind(id).fetch_one(&pool).await.expect("read a scrubbed message");
        assert_eq!(actual_hidden, hidden);
        assert_eq!(attachments, json!([]));
    }
}

struct ShareWithLostAcknowledgement(thread::ServerToolRegistry);

#[async_trait::async_trait]
impl ToolRegistry for ShareWithLostAcknowledgement {
    async fn dispatch(
        &self,
        call: &ToolCall,
        ctx: &nod_runtime::tools::ToolDispatchContext,
    ) -> nod_runtime::tools::ToolDispatch {
        use nod_runtime::tools::ToolDispatch;
        if call.name == "read_fixture" {
            return ToolDispatch::completed("read succeeded");
        }
        match self.0.dispatch(call, ctx).await {
            ToolDispatch::Completed(_) => ToolDispatch::OutcomeUnknown(
                "Publishing the file may have completed. Check its result before repeating it."
                    .to_string(),
            ),
            other => other,
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn overflow_restarts_only_after_a_read_and_never_repeats_confirmed_or_uncertain_writes() {
    for (read_only, uncertain, model_failure) in [
        (true, false, ModelFailureKind::ContextTooLarge),
        (false, false, ModelFailureKind::ContextTooLarge),
        (false, true, ModelFailureKind::ContextTooLarge),
        (false, true, ModelFailureKind::Unavailable),
    ] {
        let (pool, owner) = setup("f4-overflow").await;
        execute_text_turn(&pool, &owner, "earlier question", "earlier answer").await;
        let (thread_id, claimed) = submit_and_claim(&pool, &owner, "write once").await;
        let temp = TestDir::new("nod-f4-test");
        let workspace_root = temp.0.join("workspaces");
        let ws_dir = workspace_root.join(thread_id.to_string());
        std::fs::create_dir_all(&ws_dir).expect("mkdir ws");
        std::fs::write(ws_dir.join("out.txt"), b"durable payload").expect("write ws file");
        let mut reg = server_registry_with(&pool, &owner);
        reg.data_root = Some(temp.0.clone());
        reg.workspace_root = Some(workspace_root);
        let mut defs = bound_defs();
        let mut read_def = ToolDef::new("read_fixture", "read-only control");
        read_def.read_only = true;
        defs.push(read_def);
        let registry: Arc<dyn ToolRegistry> = if read_only || uncertain {
            Arc::new(ShareWithLostAcknowledgement(reg))
        } else {
            Arc::new(reg)
        };
        let built = thread::BuiltToolRegistry {
            registry,
            defs,
            memory: None,
            learned_skills: None,
        };
        let (name, args) = if read_only {
            ("read_fixture", json!({}))
        } else {
            ("share_file", json!({ "path": "out.txt" }))
        };
        let (agent, steps) = scripted_agent(vec![
            AgentOutcome::tool_calls(vec![tool_call("first", name, args.clone())], None),
            AgentOutcome::failed(ModelFailure::simple(model_failure)),
            AgentOutcome::tool_calls(vec![tool_call("repeated", name, args)], None),
            AgentOutcome::succeeded("completed after restart", None),
        ]);
        let summaries = Arc::new(Mutex::new(0));
        let (registry, events, wake, shutdown) = harness();
        let outcome = thread::execute_claimed_with_sessions(
            &pool,
            &owner,
            &claimed,
            Some(agent),
            &registry,
            &events,
            &wake,
            &shutdown,
            None,
            Some(built),
            thread::SessionRuntime {
                summarizer: Some(Arc::new(StubSummarizer {
                    result: Ok("Earlier context captured".to_string()),
                    calls: summaries.clone(),
                })),
                context_window: Some(32_000),
            },
        )
        .await
        .expect("run scripted overflow or transient error");
        assert!(outcome.settled && !outcome.requeued);
        let step_count = steps.lock().expect("steps lock").len();
        let summary_calls = *summaries.lock().expect("summarizer count");
        assert_eq!(step_count, if read_only { 4 } else { 2 });
        assert_eq!(summary_calls, usize::from(read_only));
        assert_eq!(
            status_of(&pool, claimed.id).await,
            if read_only { "succeeded" } else { "failed" }
        );
        if !read_only {
            let writes: i64 =
                sqlx::query_scalar("SELECT count(*) FROM artifacts WHERE owner_id = $1")
                    .bind(&owner)
                    .fetch_one(&pool)
                    .await
                    .expect("count durable writes");
            assert_eq!(writes, 1);
            let journal: Vec<(String, String)> = sqlx::query_as(
                "SELECT type, detail FROM turn_events WHERE turn_id = $1 AND type IN ('tool_write_complete','tool_outcome_unknown')",
            )
            .bind(claimed.id).fetch_all(&pool).await.expect("write journal");
            let expected = if uncertain {
                "tool_outcome_unknown"
            } else {
                "tool_write_complete"
            };
            assert_eq!(journal, [(expected.to_string(), "first".to_string())]);
            let replies = assistant_texts(&pool, &owner, claimed.id).await;
            assert_eq!(
                replies,
                [if uncertain {
                    nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT
                } else {
                    thread::MODEL_FAILURE_TEXT
                }],
            );
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn owner_cancel_fences_the_turn_but_keeps_the_uncertain_write_event_and_notice() {
    struct UnacknowledgedUpdate {
        pool: PgPool,
        owner: String,
        committed: Notify,
    }
    #[async_trait::async_trait]
    impl ToolRegistry for UnacknowledgedUpdate {
        async fn dispatch(
            &self,
            _: &ToolCall,
            ctx: &nod_runtime::tools::ToolDispatchContext,
        ) -> nod_runtime::tools::ToolDispatch {
            sqlx::query(
                "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text) \
                         VALUES($1,$2,$3,$4,'assistant','committed update')",
            )
            .bind(Uuid::new_v4())
            .bind(&self.owner)
            .bind(ctx.thread_id)
            .bind(ctx.turn_id)
            .execute(&self.pool)
            .await
            .expect("commit side effect");
            self.committed.notify_one();
            std::future::pending().await
        }
    }
    for (fence_elsewhere, clear_before_settlement) in [(false, false), (true, false), (true, true)]
    {
        let (pool, owner) = setup("f13-fence").await;
        let (_, claimed) = submit_and_claim(&pool, &owner, "send it").await;
        let (registry, events, wake, shutdown) = harness();
        let dispatch = Arc::new(UnacknowledgedUpdate {
            pool: pool.clone(),
            owner: owner.clone(),
            committed: Notify::new(),
        });
        let built = thread::BuiltToolRegistry {
            registry: dispatch.clone(),
            defs: bound_defs(),
            memory: None,
            learned_skills: None,
        };
        let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
            vec![tool_call(
                "write-before-cancel",
                "send_message",
                json!({ "text": "update" }),
            )],
            None,
        )]);
        let running = tokio::spawn({
            let pool = pool.clone();
            let owner = owner.clone();
            let claimed = claimed.clone();
            let registry = registry.clone();
            async move {
                thread::execute_claimed_with_tools(
                    &pool,
                    &owner,
                    &claimed,
                    Some(agent),
                    &registry,
                    &events,
                    &wake,
                    &shutdown,
                    None,
                    Some(built),
                )
                .await
            }
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            dispatch.committed.notified(),
        )
        .await
        .expect("the write must commit before cancellation");
        if fence_elsewhere {
            // Exercise the fallback for callers that cancel outside the thread worker.
            sqlx::query(
                "UPDATE turns SET status='cancelled', fence_token=fence_token+1 WHERE id=$1",
            )
            .bind(claimed.id)
            .execute(&pool)
            .await
            .expect("move the fence externally");
            if clear_before_settlement {
                let mut tx = pool.begin().await.unwrap();
                thread::clear_chat_context_on_conn(tx.as_mut(), &owner, claimed.thread_id, None)
                    .await
                    .expect("clear while the executor is still in dispatch");
                tx.commit().await.unwrap();
            }
            registry.cancel(claimed.id);
        } else {
            assert_eq!(
                thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
                    .await
                    .expect("stop turn"),
                1
            );
        }
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), running)
            .await
            .expect("dispatch cancelled")
            .expect("join executor")
            .expect("execute");
        assert!(!outcome.settled && !outcome.requeued);
        assert_eq!(status_of(&pool, claimed.id).await, "cancelled");
        let event: (String, i32) = sqlx::query_as(
            "SELECT detail, (command->>'fenceToken')::integer FROM turn_events \
             WHERE turn_id = $1 AND type = 'tool_outcome_unknown'",
        )
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .expect("durable outcome survives fence change");
        assert_eq!(
            event,
            ("write-before-cancel".to_string(), claimed.fence_token)
        );
        let texts = assistant_texts(&pool, &owner, claimed.id).await;
        if clear_before_settlement {
            // The chat was cleared after dispatch committed but
            // before settlement, so the late uncertain-action
            // warning must not be inserted into the cleared chat.
            assert_eq!(texts, ["committed update"]);
            assert!(
                !texts
                    .iter()
                    .any(|text| text == nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT)
            );
        } else {
            assert_eq!(texts.len(), 2);
            assert!(texts.iter().any(|text| text == "committed update"));
            assert!(
                texts
                    .iter()
                    .any(|text| text == nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT)
            );
        }
        let (_, next) = submit_and_claim(&pool, &owner, "next request").await;
        let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
        if clear_before_settlement {
            assert!(
                ctx.history.is_empty(),
                "late warning leaked into fresh chat"
            );
        } else {
            assert_eq!(
                ctx.history
                    .iter()
                    .filter(|entry| entry.text == nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT)
                    .count(),
                1
            );
            if !fence_elsewhere {
                assert_stop_entry(&loaded.entries, claimed.id);
            }
        }
    }
}

async fn settle_without_applying(pool: &PgPool, owner: &str, claimed: &ClaimedTurn, reply: &str) {
    assert!(
        thread::settle_turn(
            pool,
            owner,
            claimed,
            "succeeded",
            None,
            Some(reply),
            None,
            None,
            &[]
        )
        .await
        .expect("commit settlement without applying session")
    );
}

async fn pending_appends(pool: &PgPool, owner: &str, session: Uuid) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM session_appends WHERE owner_id = $1 AND session_id = $2",
    )
    .bind(owner)
    .bind(session)
    .fetch_one(pool)
    .await
    .expect("count pending appends")
}

async fn load_session_for(
    pool: &PgPool,
    owner: &str,
    claimed: &ClaimedTurn,
) -> (nod_runtime::executor::TurnContext, thread::SessionLoad) {
    thread::load_turn_context_detailed(pool, owner, claimed, None)
        .await
        .expect("load session")
        .expect("running claim")
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn crash_after_settlement_replays_the_reply_even_when_the_next_turn_was_already_queued() {
    let (pool, owner) = setup("f6-crash-queued").await;
    let (session, _) = execute_text_turn(&pool, &owner, "old question", "old reply").await;
    let (_, first) = submit_and_claim(&pool, &owner, "first queued question").await;
    let second =
        thread::submit_user_message(&pool, &owner, "already queued question", None, None, 0)
            .await
            .expect("queue the second turn before the first replies");
    assert!(!second.steered);
    let prior = session_blob_text(&pool, &owner, session).await;

    settle_without_applying(&pool, &owner, &first, "first reply after the second queued").await;
    assert_eq!(status_of(&pool, first.id).await, "succeeded");
    assert_eq!(pending_appends(&pool, &owner, session).await, 1);
    assert_eq!(session_blob_text(&pool, &owner, session).await, prior);

    let claimed = thread::claim_turns(&pool, &owner, session)
        .await
        .expect("claim next")
        .remove(0);
    assert_eq!(claimed.id, second.turn_id);
    let (context, load) = load_session_for(&pool, &owner, &claimed).await;
    assert_eq!(
        context.history,
        [
            HistoryMessage::user("old question"),
            HistoryMessage::assistant("old reply"),
            HistoryMessage::user("first queued question"),
            HistoryMessage::assistant("first reply after the second queued"),
        ]
    );
    assert_eq!(pending_appends(&pool, &owner, session).await, 0);
    let (again, reopened) = load_session_for(&pool, &owner, &claimed).await;
    assert_eq!(again.history, context.history);
    assert_eq!(
        reopened.version, load.version,
        "reapplying an empty queue is a no-op"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn a_late_apply_cannot_resurrect_an_append_compacted_by_the_next_turn() {
    let (pool, owner) = setup("f6-late-append").await;
    let (session, _) = execute_text_turn(&pool, &owner, "old context", "old detail").await;
    let (_, first) = submit_and_claim(&pool, &owner, "unapplied question").await;
    settle_without_applying(&pool, &owner, &first, "unapplied reply").await;
    assert_eq!(pending_appends(&pool, &owner, session).await, 1);

    let (_, second) = submit_and_claim(&pool, &owner, "compact this context").await;
    struct OverflowOnce(Arc<Mutex<Vec<Vec<HistoryMessage>>>>);
    #[async_trait::async_trait]
    impl Agent for OverflowOnce {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            let mut steps = self.0.lock().expect("steps");
            steps.push(request.history);
            if steps.len() == 1 {
                return Ok(AgentOutcome::failed(ModelFailure::simple(
                    ModelFailureKind::ContextTooLarge,
                )));
            }
            Ok(AgentOutcome::succeeded("reply after compaction", None))
        }
    }
    let steps = Arc::new(Mutex::new(Vec::new()));
    let agent = Arc::new(OverflowOnce(steps.clone()));
    let (registry, events, wake, shutdown) = harness();
    let summary = "Summary includes the earlier replies.";
    let outcome = thread::execute_claimed_with_sessions(
        &pool,
        &owner,
        &second,
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
        None,
        None,
        thread::SessionRuntime {
            summarizer: Some(Arc::new(StubSummarizer {
                result: Ok(summary.to_string()),
                calls: Arc::new(Mutex::new(0)),
            })),
            context_window: Some(32_000),
        },
    )
    .await
    .expect("execute compaction turn");
    assert!(outcome.settled);
    {
        let captured = steps.lock().expect("steps");
        assert_eq!(captured.len(), 2);
        assert!(captured[0].iter().any(|m| m.text == "unapplied reply"));
        assert_eq!(captured[1].len(), 2);
        assert_eq!(captured[1][0].role, "system");
        let record = &captured[1][1];
        assert_eq!(record.role, "assistant");
        assert!(record.text.contains("<action-ledger>"));
        assert_eq!(record.text.matches("unapplied question").count(), 1);
        assert!(!record.text.contains("unapplied reply"));
        assert_eq!(captured[1][0].text, summary);
    }
    let compacted = session_blob_text(&pool, &owner, session).await;
    thread::apply_pending_session_appends(&pool, &owner, first.thread_id, first.session_id)
        .await
        .expect("first caller applies late");
    assert_eq!(pending_appends(&pool, &owner, session).await, 0);
    assert_eq!(session_blob_text(&pool, &owner, session).await, compacted);
    let (_, third) = submit_and_claim(&pool, &owner, "open after compaction").await;
    let (context, load) = load_session_for(&pool, &owner, &third).await;
    assert!(context.history.iter().any(|m| m.text == summary));
    let record = steps.lock().unwrap()[1][1].clone();
    assert_eq!(context.history.iter().filter(|m| **m == record).count(), 1);
    assert!(
        context
            .history
            .iter()
            .all(|m| m.text != "unapplied reply" && m.text != "unapplied question")
    );
    let (again, reopened) = load_session_for(&pool, &owner, &third).await;
    assert_eq!(again.history, context.history);
    assert_eq!(reopened.version, load.version);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn first_load_seeds_legacy_messages_and_applies_pending_turns_without_duplicates() {
    let (pool, owner) = setup("f6-seed-with-pending").await;
    let session = thread::active_thread(&pool, &owner).await.expect("thread");
    sqlx::query("INSERT INTO messages(id,owner_id,thread_id,role,text) VALUES($1,$2,$3,'assistant','legacy reply')")
        .bind(Uuid::new_v4()).bind(&owner).bind(session)
        .execute(&pool).await.expect("seed historical message");
    let (_, first) = submit_and_claim(&pool, &owner, "pending question").await;
    settle_without_applying(&pool, &owner, &first, "pending reply").await;
    let missing =
        nod_server::objects::read_object(&pool, &owner, &thread::session_object_key(session), 1024)
            .await
            .expect("look up missing object");
    assert!(missing.is_none());

    let (_, next) = submit_and_claim(&pool, &owner, "new question").await;
    let (context, _) = load_session_for(&pool, &owner, &next).await;
    assert_eq!(
        context.history,
        [
            HistoryMessage::assistant("legacy reply"),
            HistoryMessage::user("pending question"),
            HistoryMessage::assistant("pending reply"),
        ]
    );
    assert_eq!(pending_appends(&pool, &owner, session).await, 0);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn context_restart_discards_pre_restart_pending_rows_and_keeps_new_ones() {
    let (pool, owner) = setup("f6-restart-pending").await;
    let (session, _) = execute_text_turn(&pool, &owner, "old context", "old detail").await;
    let (_, first) = submit_and_claim(&pool, &owner, "pre-restart pending question").await;
    settle_without_applying(&pool, &owner, &first, "pre-restart pending reply").await;
    sqlx::query("UPDATE threads SET chat_restarted_at = clock_timestamp() WHERE id = $1")
        .bind(session)
        .execute(&pool)
        .await
        .expect("stamp context restart");
    let (_, after_restart) = submit_and_claim(&pool, &owner, "fresh question").await;
    settle_without_applying(&pool, &owner, &after_restart, "fresh reply").await;
    assert_eq!(pending_appends(&pool, &owner, session).await, 2);

    let (_, next) = submit_and_claim(&pool, &owner, "latest question").await;
    let (context, load) = load_session_for(&pool, &owner, &next).await;
    assert!(!load.resumed);
    assert_eq!(
        context.history,
        [
            HistoryMessage::user("fresh question"),
            HistoryMessage::assistant("fresh reply"),
        ]
    );
    assert_eq!(pending_appends(&pool, &owner, session).await, 0);
    let (_, reopened) = load_session_for(&pool, &owner, &next).await;
    assert_eq!(reopened.version, load.version);
}

fn session_lines(entries: &[nod_ports::agent::SessionEntry]) -> Vec<u8> {
    let mut lines = Vec::new();
    for entry in entries {
        serde_json::to_writer(&mut lines, entry).expect("serialize session entry");
        lines.push(b'\n');
    }
    lines
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn oversized_session_repair_archives_the_original_and_preserves_summary_and_tool_results() {
    use nod_ports::agent::{SessionEntry, SessionMessage};
    let (pool, owner) = setup("f7-repair").await;
    let (session, _) = execute_text_turn(&pool, &owner, "old context", "old reply").await;
    let key = thread::session_object_key(session);
    let mut calls = SessionMessage::assistant("", Some("toolUse"));
    calls.tool_calls = vec![tool_call("lookup", "read", json!({}))];
    let bytes = session_lines(&[
        SessionEntry::compaction("summary", "The preserved summary", None, 100),
        SessionEntry::message("calls", None, calls),
        SessionEntry::message(
            "tool",
            None,
            SessionMessage::tool_result("lookup", "read", "preserved tool result", false),
        ),
        SessionEntry::message(
            "reply",
            None,
            SessionMessage::assistant("preserved reply", Some("stop")),
        ),
    ]);
    let oversized_version = Uuid::new_v4().to_string();
    let padding = nod_runtime::MAX_SESSION_BYTES as i32;
    sqlx::query(
        "UPDATE private_objects SET bytes = convert_to(repeat('x', $5) || chr(10), 'UTF8') || $3, \
         version = $4 WHERE owner_id = $1 AND object_key = $2",
    )
    .bind(&owner)
    .bind(&key)
    .bind(&bytes)
    .bind(&oversized_version)
    .bind(padding)
    .execute(&pool)
    .await
    .expect("plant oversized log with a recoverable tail");
    let (_, next) = submit_and_claim(&pool, &owner, "repair session").await;
    let (context, load) = load_session_for(&pool, &owner, &next).await;
    assert!(
        context
            .history
            .iter()
            .any(|m| m.text == "The preserved summary")
    );
    assert!(load.entries.iter().any(|entry| matches!(
        &entry.kind, nod_ports::agent::SessionEntryKind::Message { message }
            if message.role == "toolResult" && message.text == "preserved tool result"
    )));
    let (saved_version, saved_length): (String, i32) = sqlx::query_as(
        "SELECT version, octet_length(bytes) FROM private_objects WHERE owner_id = $1 AND object_key LIKE $2",
    )
    .bind(&owner).bind(format!("sessions/{session}/%"))
    .fetch_one(&pool).await.expect("archive retains original object");
    assert_eq!(saved_version, oversized_version);
    assert_eq!(saved_length, padding + 1 + bytes.len() as i32);
    assert_ne!(load.version.as_deref(), Some(oversized_version.as_str()));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn recovery_cannot_overwrite_a_newer_healthy_session_version() {
    use nod_ports::agent::{SessionEntry, SessionMessage};
    let (pool, owner) = setup("f7-cas").await;
    let (session, _) = execute_text_turn(&pool, &owner, "old context", "old reply").await;
    let key = thread::session_object_key(session);
    let rejected_version = Uuid::new_v4().to_string();
    sqlx::query(
        "UPDATE private_objects SET bytes = convert_to(repeat('x', $3), 'UTF8'), version = $4 \
         WHERE owner_id = $1 AND object_key = $2",
    )
    .bind(&owner)
    .bind(&key)
    .bind(nod_server::objects::FILE_BYTES as i32 + 1)
    .bind(&rejected_version)
    .execute(&pool)
    .await
    .expect("plant oversized object");

    let (_, next) = submit_and_claim(&pool, &owner, "concurrent repair").await;
    let mut writer = begin_lock_barrier(&pool).await;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(writer.as_mut())
        .await
        .expect("writer backend");
    sqlx::query("SELECT key FROM nod_locks WHERE key = $1 FOR UPDATE")
        .bind(format!("nod:private-objects:{owner}"))
        .fetch_one(writer.as_mut())
        .await
        .expect("hold the object writer lock");
    let reader = tokio::spawn({
        let pool = pool.clone();
        let owner = owner.clone();
        async move { load_session_for(&pool, &owner, &next).await }
    });
    wait_for_blocked_query(&pool, pid, "nod_locks").await;
    let healthy_version = Uuid::new_v4().to_string();
    let healthy = session_lines(&[SessionEntry::message(
        "healthy-write",
        None,
        SessionMessage::assistant("newer healthy reply", Some("stop")),
    )]);
    sqlx::query("UPDATE private_objects SET bytes = $3, version = $4 WHERE owner_id = $1 AND object_key = $2")
        .bind(&owner).bind(&key).bind(&healthy).bind(&healthy_version)
        .execute(writer.as_mut()).await.expect("install the concurrent healthy version");
    writer
        .commit()
        .await
        .expect("commit healthy version ahead of recovery");
    let (context, load) = reader.await.expect("join load");
    assert_eq!(
        context.history,
        [HistoryMessage::assistant("newer healthy reply")]
    );
    assert_eq!(load.version.as_deref(), Some(healthy_version.as_str()));
    let stored = nod_server::objects::read_object(&pool, &owner, &key, 1024)
        .await
        .expect("read healthy object")
        .expect("healthy object remains");
    assert_eq!(stored, (healthy, healthy_version));
    let archives: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM private_objects WHERE owner_id = $1 AND object_key LIKE $2",
    )
    .bind(&owner)
    .bind(format!("sessions/{session}/%"))
    .fetch_one(&pool)
    .await
    .expect("count archives");
    assert_eq!(
        archives, 0,
        "an obsolete recovery must not archive the newer version"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn selected_agent_keeps_its_window_and_model_but_uses_current_credentials_on_later_steps() {
    let (pool, owner) = setup("f24-live-window").await;
    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let requests = Arc::new(Mutex::new(Vec::new()));
    let capture = requests.clone();
    let fixture = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<serde_json::Value>| {
            let capture = capture.clone();
            async move {
                let key = headers.get("authorization").and_then(|value| value.to_str().ok())
                    .expect("authorization header").to_string();
                capture.lock().expect("capture request").push((body["model"].as_str().unwrap().to_string(), key));
                axum::Json(json!({
                    "choices": [{"message": {"role":"assistant","content":"fixture response"},"finish_reason":"stop"}],
                    "usage": {"prompt_tokens":9,"completion_tokens":2}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind fake provider");
    let base_url = format!(
        "http://{}/v1",
        listener.local_addr().expect("fake provider port")
    );
    let shutdown = CancellationToken::new();
    let guard = shutdown.clone().drop_guard();
    let server = tokio::spawn(async move {
        axum::serve(listener, fixture)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
    });

    let conn_id = Uuid::new_v4();
    let model_a = json!({
        "choice": { "id": "model-a" },
        "spec": { "api": "openai-completions", "baseUrl": &base_url, "contextWindow": 32000 }
    });
    let model_b = json!({
        "choice": { "id": "model-b" },
        "spec": { "api": "openai-completions", "baseUrl": &base_url, "contextWindow": 128000 }
    });
    sqlx::query(
        "INSERT INTO model_connections(id, owner_id, provider, method, label, models, status, managed) \
         VALUES($1, $2, 'openai', 'api_key', 'OpenAI', $3, 'connected', false)",
    )
    .bind(conn_id)
    .bind(&owner)
    .bind(json!([model_a, model_b]))
    .execute(&pool)
    .await
    .expect("insert connection");
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &conn_id.to_string(),
        &json!({ "type": "api_key", "key": "first-fixture-token" }).to_string(),
    )
    .await
    .expect("seal credential");
    sqlx::query(
        "INSERT INTO model_settings(owner_id, selection, selection_set) VALUES($1, $2, true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection, selection_set=true",
    )
    .bind(&owner)
    .bind(json!({ "connectionId": conn_id, "modelId": "model-a", "effort": "medium" }))
    .execute(&pool)
    .await
    .expect("select model-a");
    models.reload().await.expect("reload model-a");

    let factory = thread::production_agent_factory(Some(models.clone()), None);
    let first = factory().expect("resolve model A");
    assert_eq!(first.context_window, Some(32_000));

    let request = TurnRequest {
        turn_id: Uuid::new_v4(),
        thread_id: Uuid::new_v4(),
        session_id: Uuid::new_v4(),
        fence_token: 1,
        system_prompt: "fixture".to_string(),
        history: Vec::new(),
        user_text: "hello".to_string(),
        cancel: CancellationToken::new(),
        tools: Vec::new(),
        tool_exchange: Vec::new(),
        steered_messages: Vec::new(),
        steer_queue: nod_ports::SteerQueue::new(),
        restricted: false,
    };
    let initial = first
        .agent
        .run_turn(request.clone())
        .await
        .expect("first model step");
    assert_eq!(initial.assistant_text.as_deref(), Some("fixture response"));

    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &conn_id.to_string(),
        &json!({ "type": "api_key", "key": "rotated-fixture-token" }).to_string(),
    )
    .await
    .expect("rotate cached connection credential");

    // Reload the rotated credential as the owner switches the selected model.
    sqlx::query("UPDATE model_settings SET selection=$2 WHERE owner_id=$1")
        .bind(&owner)
        .bind(json!({ "connectionId": conn_id, "modelId": "model-b", "effort": "medium" }))
        .execute(&pool)
        .await
        .expect("select model-b");
    models.reload().await.expect("reload model-b");
    let second = factory().expect("resolve model B");
    assert_eq!(second.context_window, Some(128_000));
    assert_eq!(first.context_window, Some(32_000));

    let later = first
        .agent
        .run_turn(request)
        .await
        .expect("later step of the first turn");
    assert_eq!(later.assistant_text.as_deref(), Some("fixture response"));
    let summarizer = thread::ModelSessionSummarizer { models };
    let summary = summarizer
        .summarize(
            SummarizeRequest {
                messages: vec![HistoryMessage::user("hello")],
                previous_summary: None,
                instructions: "summarize".to_string(),
            },
            CancellationToken::new(),
        )
        .await
        .expect("summarizer loads current credentials");
    assert_eq!(summary, "fixture response");

    let actual = requests.lock().expect("requests").clone();
    assert_eq!(
        actual,
        [
            (
                "model-a".to_string(),
                "Bearer first-fixture-token".to_string()
            ),
            (
                "model-a".to_string(),
                "Bearer rotated-fixture-token".to_string()
            ),
            (
                "model-b".to_string(),
                "Bearer rotated-fixture-token".to_string()
            ),
        ]
    );
    drop(guard);
    server
        .await
        .expect("join fake provider")
        .expect("close fake provider");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn worker_uses_the_resolved_agents_window_when_it_compacts() {
    let (pool, owner) = setup("f24-worker-window").await;
    let (thread_id, _) =
        execute_text_turn(&pool, &owner, &"old question ".repeat(80), "old reply").await;
    let submitted = thread::submit_user_message(&pool, &owner, "worker turn", None, None, 0)
        .await
        .expect("submit worker turn");
    assert_eq!(submitted.thread_id, thread_id);
    let (registry, events, wake, shutdown) = harness();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let agent = Arc::new(CapturingAgent { seen: seen.clone() });
    let factory: thread::AgentFactory = Arc::new(move || {
        Some(thread::TurnAgent {
            agent: agent.clone(),
            context_window: Some(128),
        })
    });
    let calls = Arc::new(Mutex::new(0));
    let worker = tokio::spawn(thread::run_worker_with_sessions(
        pool.clone(),
        owner.clone(),
        events,
        wake.clone(),
        shutdown.clone(),
        registry,
        factory,
        None,
        None,
        thread::SessionRuntime {
            summarizer: Some(Arc::new(StubSummarizer {
                result: Ok("budgeted summary".to_string()),
                calls: calls.clone(),
            })),
            context_window: Some(128_000),
        },
    ));
    let finished = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if status_of(&pool, submitted.turn_id).await == "succeeded" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    stop_fake_worker(worker, &shutdown, &wake).await;
    finished.expect("worker turn settles");
    assert_eq!(*calls.lock().expect("summarizer calls"), 1);
    let blob = session_blob_text(&pool, &owner, thread_id).await;
    assert!(
        blob.lines().any(|line| {
            use nod_ports::agent::{ContextEdit, SessionEntry, SessionEntryKind};
            matches!(
                serde_json::from_str::<SessionEntry>(line).expect("parse session entry").kind,
                SessionEntryKind::ContextEdit { edit: ContextEdit::Replace { content }, .. }
                    if content.chars().count() == 256
            )
        }),
        "the worker also persisted a per-message bound for the 128-token window"
    );
    let seen = seen.lock().expect("capture");
    assert_eq!(seen.len(), 1);
    assert!(seen[0].0.iter().any(|m| m.text == "budgeted summary"));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn state_has_more_and_composite_cursor_paginates_tied_timestamps() {
    let (pool, owner) = setup("f18-pagination").await;
    let outcome = thread::submit_user_message(&pool, &owner, "anchor", None, None, 0)
        .await
        .expect("create active thread");
    sqlx::query("DELETE FROM messages WHERE owner_id = $1")
        .bind(&owner)
        .execute(&pool)
        .await
        .expect("clear anchor message");

    let base_ts = time::OffsetDateTime::from_unix_timestamp(1_765_000_000).expect("valid ts");
    let tied_ts = base_ts + time::Duration::seconds(3);
    let mut expected_ids = Vec::with_capacity(155);
    for i in 0..155usize {
        let id = Uuid::new_v4();
        expected_ids.push(id);
        // Make messages 0..10 share identical timestamp `tied_ts`, so page boundaries
        // cut right through tied timestamps and require the composite `<ts>|<id>` keyset.
        let ts = if i < 10 {
            tied_ts
        } else {
            tied_ts + time::Duration::seconds(i as i64)
        };
        sqlx::query(
            "INSERT INTO messages(id, owner_id, thread_id, role, text, created_at) \
             VALUES($1, $2, $3, 'user', $4, $5)",
        )
        .bind(id)
        .bind(&owner)
        .bind(outcome.thread_id)
        .bind(format!("msg-{i:03}"))
        .bind(ts)
        .execute(&pool)
        .await
        .expect("insert paged message");
    }

    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    let app = router(state);

    let state_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(state_resp.status(), StatusCode::OK);
    let state_bytes = axum::body::to_bytes(state_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let state_json: serde_json::Value = serde_json::from_slice(&state_bytes).unwrap();
    assert_eq!(state_json["hasMore"], true);
    let initial = state_json["messages"].as_array().unwrap();
    assert_eq!(initial.len(), 151);

    let mut collected_ids = std::collections::HashSet::new();
    for msg in initial {
        let id = Uuid::parse_str(msg["id"].as_str().unwrap()).unwrap();
        assert!(collected_ids.insert(id), "duplicate in state: {id}");
    }

    let mut cursor = format!(
        "{}%7C{}",
        initial[0]["createdAt"].as_str().unwrap(),
        initial[0]["id"].as_str().unwrap()
    );
    loop {
        let page_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/messages?before={cursor}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(page_resp.status(), StatusCode::OK);
        let page_bytes = axum::body::to_bytes(page_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let page_json: serde_json::Value = serde_json::from_slice(&page_bytes).unwrap();
        let page_msgs = page_json["messages"].as_array().unwrap();
        for msg in page_msgs {
            let id = Uuid::parse_str(msg["id"].as_str().unwrap()).unwrap();
            assert!(collected_ids.insert(id), "duplicate in page: {id}");
        }
        if !page_json["hasMore"].as_bool().unwrap() {
            break;
        }
        cursor = format!(
            "{}%7C{}",
            page_msgs[0]["createdAt"].as_str().unwrap(),
            page_msgs[0]["id"].as_str().unwrap()
        );
    }

    assert_eq!(
        collected_ids.len(),
        155,
        "all 155 messages recovered across tied timestamps"
    );
    for id in expected_ids {
        assert!(collected_ids.contains(&id), "missing message {id}");
    }
}

async fn stage_visible_update(pool: &PgPool, owner: &str, claimed: &ClaimedTurn) {
    sqlx::query(
        "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text)
         VALUES($1,$2,$3,$4,'assistant','already published update')",
    )
    .bind(Uuid::new_v4())
    .bind(owner)
    .bind(claimed.thread_id)
    .bind(claimed.id)
    .execute(pool)
    .await
    .expect("publish an update before interruption");
}

async fn assert_interrupted_history(
    pool: &PgPool,
    owner: &str,
    stopped: &ClaimedTurn,
    visible_notice: Option<&str>,
    tool_notice: Option<&str>,
    cancelled: bool,
) {
    assert_eq!(pending_appends(pool, owner, stopped.session_id).await, 1);
    let mut visible = vec!["already published update"];
    let mut history = vec![
        HistoryMessage::user("earlier request"),
        HistoryMessage::assistant("earlier reply"),
        HistoryMessage::user("interrupted request"),
        HistoryMessage::assistant("already published update"),
    ];
    if let Some(notice) = visible_notice {
        visible.push(notice);
        history.push(HistoryMessage::assistant(notice));
    }
    let rows = assistant_texts(pool, owner, stopped.id).await;
    assert!(!rows.iter().any(|text| text == STOP_NOTICE));
    for expected in visible {
        assert_eq!(rows.iter().filter(|text| *text == expected).count(), 1);
    }
    let (_, next) = submit_and_claim(pool, owner, "next request").await;
    let (context, loaded) = load_session_for(pool, owner, &next).await;
    if let Some(notice) = tool_notice {
        history.push(HistoryMessage::assistant(notice));
        assert!(!rows.iter().any(|text| text == notice));
    }
    if cancelled {
        history.push(HistoryMessage::assistant(STOP_NOTICE));
        assert_stop_entry(&loaded.entries, stopped.id);
    }
    assert_eq!(context.history, history);
    assert_eq!(pending_appends(pool, owner, stopped.session_id).await, 0);
    let (reopened, reloaded) = load_session_for(pool, owner, &next).await;
    assert_eq!(reopened.history, context.history);
    assert_eq!(reloaded.version, loaded.version);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stop_appends_the_request_published_update_and_notice_to_existing_context() {
    let (pool, owner) = setup("stop-context").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &claimed).await;
    assert_eq!(thread::stop_thread(&pool, &owner).await.unwrap(), 1);
    assert_interrupted_history(&pool, &owner, &claimed, None, None, true).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn startup_recovery_appends_visible_context_and_the_uncertain_write_notice() {
    let (pool, owner) = setup("startup-context").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &claimed).await;
    sqlx::query(
        "INSERT INTO turn_events(id,turn_id,type,summary)
         VALUES($1,$2,'tool_write_pending','send_message')",
    )
    .bind(Uuid::new_v4())
    .bind(claimed.id)
    .execute(&pool)
    .await
    .expect("leave the write in flight at startup");
    assert_eq!(
        thread::fail_stranded_at_startup(&pool, &owner)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        thread::fail_stranded_at_startup(&pool, &owner)
            .await
            .unwrap(),
        0
    );
    assert_interrupted_history(
        &pool,
        &owner,
        &claimed,
        Some(nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT),
        Some("Outcome unknown: send_message."),
        false,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn lease_sweep_appends_visible_context_and_the_interruption_notice() {
    let (pool, owner) = setup("lease-context").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &claimed).await;
    sqlx::query("UPDATE turns SET lease_expires_at=now()-interval '1 second' WHERE id=$1")
        .bind(claimed.id)
        .execute(&pool)
        .await
        .expect("expire the lease");
    assert_eq!(
        thread::sweep_expired_turns(&pool, &owner, false, &HashMap::new())
            .await
            .unwrap(),
        1
    );
    assert_interrupted_history(
        &pool,
        &owner,
        &claimed,
        Some(thread::interruption_text(false, false)),
        None,
        false,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stop_and_inflight_settlement_record_the_turn_exactly_once() {
    let (pool, owner) = setup("session-stop-race").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &claimed).await;
    let mut barrier = begin_lock_barrier(&pool).await;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(barrier.as_mut())
        .await
        .unwrap();
    sqlx::query("SELECT id FROM turns WHERE id=$1 FOR NO KEY UPDATE")
        .bind(claimed.id)
        .fetch_one(barrier.as_mut())
        .await
        .unwrap();

    let stop = tokio::spawn({
        let pool = pool.clone();
        let owner = owner.clone();
        async move { thread::stop_thread(&pool, &owner).await.unwrap() }
    });
    wait_for_blocked_query(&pool, pid, "UPDATE turns SET status = 'cancelled'").await;
    let stop_pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))
           AND strpos(query, 'UPDATE turns SET status = ''cancelled''')>0",
    )
    .bind(pid)
    .fetch_one(&pool)
    .await
    .expect("identify the Stop transaction");
    let settle = tokio::spawn({
        let pool = pool.clone();
        let owner = owner.clone();
        let claimed = claimed.clone();
        async move {
            thread::settle_turn(
                &pool,
                &owner,
                &claimed,
                "succeeded",
                None,
                Some("uncommitted final"),
                None,
                None,
                &[],
            )
            .await
            .unwrap()
        }
    });
    wait_for_blocked_query(&pool, stop_pid, "nod_locks").await;
    barrier.commit().await.unwrap();
    assert_eq!(stop.await.unwrap(), 1);
    assert!(!settle.await.unwrap());
    assert_interrupted_history(&pool, &owner, &claimed, None, None, true).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn executor_cancellation_before_stop_records_the_warning_and_stop_notice_once() {
    let (pool, owner) = setup("session-settle-before-stop").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &claimed).await;
    let warning = nod_runtime::tools::WRITE_OUTCOME_UNKNOWN_TEXT;
    assert!(
        thread::settle_turn(
            &pool,
            &owner,
            &claimed,
            "cancelled",
            None,
            Some(warning),
            None,
            None,
            &[]
        )
        .await
        .expect("executor cancellation settles first")
    );
    assert_eq!(thread::stop_thread(&pool, &owner).await.unwrap(), 0);
    assert_interrupted_history(&pool, &owner, &claimed, Some(warning), None, true).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn a_withdrawn_queued_message_stays_out_when_the_session_is_seeded() {
    let (pool, owner) = setup("withdrawn-session-seed").await;
    let seed =
        thread::submit_user_message(&pool, &owner, "withdraw this queued request", None, None, 0)
            .await
            .expect("queue request without loading any session");
    let mut tx = pool.begin().await.unwrap();
    let result = thread::cancel_turns_on_conn(
        tx.as_mut(),
        &owner,
        seed.thread_id,
        &CancelScope::default(),
        "owner",
        None,
    )
    .await
    .expect("withdraw queued request");
    assert_eq!(result.ids, [seed.turn_id]);
    tx.commit().await.unwrap();
    let (_, claimed) = submit_and_claim(&pool, &owner, "continue after withdrawal").await;
    let (context, _) = load_session_for(&pool, &owner, &claimed).await;
    assert!(
        context.history.is_empty(),
        "withdrawn request leaked: {:?}",
        context.history
    );
}

struct CountingSpeech(Arc<AtomicUsize>);
#[async_trait::async_trait]
impl SpeechProvider for CountingSpeech {
    fn id(&self) -> &str {
        "speech-fixture"
    }
    fn configured(&self) -> bool {
        true
    }
    async fn synthesize(
        &self,
        _: &str,
        _: CancellationToken,
        _: Option<SpeechUsageReporter>,
        _: SpeechSynthesisOptions,
    ) -> Result<GeneratedAudio, SpeechProviderError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(GeneratedAudio {
            bytes: b"paid speech".to_vec(),
            mime_type: "audio/mpeg".to_string(),
            file_name: "speech.mp3".to_string(),
        })
    }
    async fn transcribe(
        &self,
        _: SpeechAudioInput,
        _: CancellationToken,
        _: Option<SpeechUsageReporter>,
    ) -> Result<String, SpeechProviderError> {
        panic!("the audio tool must only synthesize");
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn stop_and_recovery_tell_the_model_about_completed_audio_without_chat_text() {
    struct PauseAfterAudio(Notify);
    #[async_trait::async_trait]
    impl Agent for PauseAfterAudio {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            if request.tool_exchange.is_empty() {
                return Ok(AgentOutcome::tool_calls(
                    vec![tool_call(
                        "publish",
                        "create_audio",
                        json!({ "text": "Spoken update" }),
                    )],
                    None,
                ));
            }
            assert!(
                matches!(&request.tool_exchange[1], ToolExchange::Results(results)
                if results.len() == 1 && results[0].name == "create_audio" && !results[0].is_error)
            );
            self.0.notify_one();
            std::future::pending().await
        }
    }

    let temp = Arc::new(TestDir::new("nod-interrupted-audio"));
    for mode in ["stop", "startup", "lease"] {
        let (pool, owner) = setup("interrupted-completed-audio").await;
        let (_, claimed) = submit_and_claim(&pool, &owner, "publish the audio update").await;
        let (registry, events, wake, shutdown) = harness();
        let agent = Arc::new(PauseAfterAudio(Notify::new()));
        let syntheses = Arc::new(AtomicUsize::new(0));
        let speech = Arc::new(CountingSpeech(syntheses.clone()));
        let mut server = server_registry_with(&pool, &owner);
        server.speech = Some(Arc::new(SpeechService::new(SpeechRouter::new(
            speech.clone(),
            speech.clone(),
            speech.clone(),
            speech,
        ))));
        let running = tokio::spawn({
            let pool = pool.clone();
            let owner = owner.clone();
            let claimed = claimed.clone();
            let registry = registry.clone();
            let agent = agent.clone();
            let temp = temp.clone();
            async move {
                server.data_root = Some(temp.0.clone());
                let built = thread::BuiltToolRegistry {
                    registry: Arc::new(server),
                    defs: bound_defs(),
                    memory: None,
                    learned_skills: None,
                };
                thread::execute_claimed_with_tools(
                    &pool,
                    &owner,
                    &claimed,
                    Some(agent),
                    &registry,
                    &events,
                    &wake,
                    &shutdown,
                    None,
                    Some(built),
                )
                .await
                .unwrap()
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), agent.0.notified())
            .await
            .expect("model received the completed audio result");
        let journal: (String, String) = sqlx::query_as(
            "SELECT type, summary FROM turn_events WHERE turn_id=$1 AND detail='publish'
             AND type LIKE 'tool_write_%'",
        )
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            journal,
            (
                "tool_write_complete".to_string(),
                "create_audio".to_string()
            )
        );
        let audio_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM messages WHERE turn_id=$1 AND role='assistant' AND text=''
             AND jsonb_array_length(attachments)=1",
        )
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(audio_rows, 1);
        sqlx::query(
            "INSERT INTO turn_events(id,turn_id,type,summary) VALUES($1,$2,'tool_write_pending','ask_user')",
        ).bind(Uuid::new_v4()).bind(claimed.id).execute(&pool).await
            .expect("simulate an old journaled owner question");

        let count = match mode {
            "stop" => thread::stop_thread_with_registry(&pool, &owner, Some(&registry))
                .await
                .unwrap(),
            "startup" => thread::fail_stranded_at_startup(&pool, &owner)
                .await
                .unwrap(),
            "lease" => {
                sqlx::query(
                    "UPDATE turns SET lease_expires_at=now()-interval '1 second' WHERE id=$1",
                )
                .bind(claimed.id)
                .execute(&pool)
                .await
                .unwrap();
                thread::sweep_expired_turns(&pool, &owner, false, &HashMap::new())
                    .await
                    .unwrap()
            }
            _ => unreachable!(),
        };
        assert_eq!(count, 1, "{mode}");
        registry.cancel_thread(claimed.thread_id);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), running)
            .await
            .expect("cancel remaining model request")
            .unwrap();
        assert!(!outcome.settled && !outcome.requeued);
        assert_eq!(syntheses.load(Ordering::SeqCst), 1);

        let notice = "Already completed: create_audio.";
        let visible = assistant_texts(&pool, &owner, claimed.id).await;
        if mode == "stop" {
            assert_eq!(visible, [""]);
        } else {
            assert_eq!(visible, ["", thread::interruption_text(false, false)]);
        }
        let (_, next) = submit_and_claim(&pool, &owner, "next request").await;
        for _ in 0..2 {
            let (ctx, loaded) = load_session_for(&pool, &owner, &next).await;
            let mut expected = vec![HistoryMessage::user("publish the audio update")];
            if mode != "stop" {
                expected.push(HistoryMessage::assistant(thread::interruption_text(
                    false, false,
                )));
            }
            expected.push(HistoryMessage::assistant(notice));
            if mode == "stop" {
                assert_stop_entry(&loaded.entries, claimed.id);
                expected.push(HistoryMessage::assistant(STOP_NOTICE));
            }
            assert_eq!(ctx.history, expected, "{mode}");
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn owner_answer_allows_transient_retry_after_a_question_and_read() {
    let (pool, owner) = setup("ask-retry-context").await;
    let (session, parent) = submit_and_claim(&pool, &owner, "Look something up").await;
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "question",
            "ask_user",
            json!({"question": "Which city?"}),
        )],
        None,
    )]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let (waiting, _) = execute_tools_turn(&pool, &owner, &parent, agent, None, built).await;
    assert!(waiting.settled);
    assert_eq!(status_of(&pool, parent.id).await, "waiting");
    let writes: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM turn_events WHERE turn_id=$1 AND type LIKE 'tool_write_%'",
    )
    .bind(parent.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(writes, 0, "asking is separate from executing a write");
    // A stored question from a previous version can already have a write event.
    sqlx::query(
        "INSERT INTO turn_events(id, turn_id, type, summary)
         VALUES($1,$2,'tool_write_complete','ask_user')",
    )
    .bind(Uuid::new_v4())
    .bind(parent.id)
    .execute(&pool)
    .await
    .unwrap();
    let answered = thread::submit_user_message(&pool, &owner, "Oslo", None, None, 0)
        .await
        .expect("answer the waiting question");
    let child = thread::claim_turns(&pool, &owner, session)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(child.id, answered.turn_id);
    let parent_id: Option<Uuid> =
        sqlx::query_scalar("SELECT parent_turn_id FROM turns WHERE id=$1")
            .bind(child.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(parent_id, Some(parent.id));

    let mut read = ToolDef::new("read", "Inspect current state");
    read.read_only = true;
    let (agent, _) = scripted_agent(vec![
        AgentOutcome::tool_calls(vec![tool_call("lookup", "read", json!({}))], None),
        AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unavailable)),
    ]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(CompletedRead),
        defs: vec![read],
        memory: None,
        learned_skills: None,
    };
    let (outcome, _) = execute_tools_turn(&pool, &owner, &child, agent, None, built).await;
    assert!(outcome.requeued && !outcome.settled);
    assert_eq!(status_of(&pool, child.id).await, "queued");
}

struct CompletedRead;

#[async_trait::async_trait]
impl ToolRegistry for CompletedRead {
    async fn dispatch(
        &self,
        call: &ToolCall,
        _: &nod_runtime::tools::ToolDispatchContext,
    ) -> nod_runtime::tools::ToolDispatch {
        assert_eq!(call.name, "read");
        nod_runtime::tools::ToolDispatch::completed("read result")
    }
}

/// Scheduled-run accounting fake: Gmail reads fail transiently,
/// sends fail refused-unsent, `read_source` completes, and
/// `send_message` finals mirror the server's dispatch.
struct ScheduledAccountingRegistry;

#[async_trait::async_trait]
impl ToolRegistry for ScheduledAccountingRegistry {
    async fn dispatch(
        &self,
        call: &ToolCall,
        _: &nod_runtime::tools::ToolDispatchContext,
    ) -> nod_runtime::tools::ToolDispatch {
        use nod_runtime::tools::{FailureTags, ToolDispatch};
        match call.name.as_str() {
            "apps" => {
                let action = call
                    .arguments
                    .get("action")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                match action {
                    "GMAIL_FETCH_EMAILS" => ToolDispatch::FailedClassified(
                        "gmail is down".to_string(),
                        FailureTags {
                            refused: false,
                            outage: true,
                            email_unsent: None,
                        },
                    ),
                    "GMAIL_SEND_EMAIL" => ToolDispatch::FailedClassified(
                        "gmail refused the send".to_string(),
                        FailureTags {
                            refused: true,
                            outage: false,
                            email_unsent: Some(true),
                        },
                    ),
                    _ => ToolDispatch::unavailable(action),
                }
            }
            "read_source" => ToolDispatch::completed("page text"),
            "send_message" => ToolDispatch::Final {
                text: call
                    .arguments
                    .get("text")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                presentation: None,
                reply_to: None,
                schedule_completed: call
                    .arguments
                    .get("scheduleCompleted")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false),
                attachments: Vec::new(),
            },
            other => ToolDispatch::unavailable(other),
        }
    }

    async fn classify_read_only(&self, call: &ToolCall) -> Option<bool> {
        if call.name != "apps" {
            return None;
        }
        match call.arguments.get("action").and_then(|v| v.as_str()) {
            Some("GMAIL_FETCH_EMAILS") => Some(true),
            Some("GMAIL_SEND_EMAIL") => Some(false),
            _ => None,
        }
    }
}

async fn claimed_schedule_run(pool: &PgPool, owner: &str) -> (Uuid, ClaimedTurn) {
    let thread_id = thread::active_thread(pool, owner).await.unwrap();
    let (registry, events, wake, shutdown) = harness();
    let runtime = Arc::new(ThreadTaskRuntime::new(
        owner.to_string(),
        registry,
        wake,
        shutdown,
    ));
    let schedules = Schedules::new(pool.clone(), owner.to_string(), runtime, events);
    schedules.initialize().await.expect("initialize schedules");
    let schedule = schedules
        .create(
            &json!({"title":"Inbox check","prompt":"Check the inbox","cron":"0 9 * * *","timeZone":"UTC"}),
            None,
        )
        .await
        .expect("create schedule");
    let schedule_id: Uuid = serde_json::from_value(schedule["id"].clone()).unwrap();
    let run = schedules
        .run_now(
            schedule_id,
            &json!({"requestId":Uuid::new_v4(),"expectedRevision":schedule["revision"]}),
        )
        .await
        .expect("start scheduled run");
    let turn_id: Uuid = serde_json::from_value(run["turnId"].clone()).unwrap();
    let claimed = thread::claim_turns(pool, owner, thread_id)
        .await
        .unwrap()
        .into_iter()
        .find(|turn| turn.id == turn_id)
        .expect("claim the scheduled run");
    (thread_id, claimed)
}

fn scheduled_accounting_defs() -> Vec<ToolDef> {
    let mut read_source = ToolDef::new("read_source", "Read a source");
    read_source.read_only = true;
    vec![
        ToolDef::new("apps", "Apps"),
        read_source,
        ToolDef::new("send_message", "Message"),
    ]
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn scheduled_run_claimed_after_fallback_succeeds_with_note() {
    let (pool, owner) = setup("scheduled-accounting-fallback").await;
    let (_thread_id, claimed) = claimed_schedule_run(&pool, &owner).await;
    let (agent, _) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "apps",
                json!({"action": "GMAIL_FETCH_EMAILS"}),
            )],
            None,
        ),
        AgentOutcome::tool_calls(vec![tool_call("c2", "read_source", json!({}))], None),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c3",
                "send_message",
                json!({"text": "from the web page", "intent": "final", "scheduleCompleted": true}),
            )],
            None,
        ),
    ]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(ScheduledAccountingRegistry),
        defs: scheduled_accounting_defs(),
        memory: None,
        learned_skills: None,
    };
    let (outcome, _) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled, "scheduled run should settle");
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");
    let error: Option<String> = sqlx::query_scalar("SELECT error FROM turns WHERE id = $1")
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let error = error.expect("succeeded-with-note error");
    assert!(
        error.starts_with("Nod says it finished another way after this failed:"),
        "{error}"
    );
    assert!(error.contains("gmail is down"), "{error}");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn scheduled_run_failed_email_blocks_the_claim() {
    let (pool, owner) = setup("scheduled-accounting-email").await;
    let (_thread_id, claimed) = claimed_schedule_run(&pool, &owner).await;
    let (agent, _) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c1",
                "apps",
                json!({"action": "GMAIL_SEND_EMAIL", "to": "a@example.com"}),
            )],
            None,
        ),
        AgentOutcome::tool_calls(vec![tool_call("c2", "read_source", json!({}))], None),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "c3",
                "send_message",
                json!({"text": "read instead", "intent": "final", "scheduleCompleted": true}),
            )],
            None,
        ),
        AgentOutcome::succeeded("told the owner", None),
    ]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(ScheduledAccountingRegistry),
        defs: scheduled_accounting_defs(),
        memory: None,
        learned_skills: None,
    };
    let (outcome, _) = execute_tools_turn(&pool, &owner, &claimed, agent, None, built).await;
    assert!(outcome.settled, "scheduled run should settle");
    assert_eq!(status_of(&pool, claimed.id).await, "failed");
    let error: Option<String> = sqlx::query_scalar("SELECT error FROM turns WHERE id = $1")
        .bind(claimed.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    let error = error.expect("blocked run error");
    assert!(error.contains("gmail refused the send"), "{error}");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn damaged_session_recovers_available_history_without_resurrecting_a_cleared_chat() {
    for clear_first in [false, true] {
        let (pool, owner) = setup("empty-session-salvage").await;
        if clear_first {
            let (thread_id, _) =
                execute_text_turn(&pool, &owner, "cleared request", "cleared reply").await;
            let mut conn = pool.acquire().await.unwrap();
            thread::clear_chat_context_on_conn(&mut conn, &owner, thread_id, None)
                .await
                .unwrap();
        }
        let (session, previous) =
            execute_text_turn(&pool, &owner, "recover my request", "recover my reply").await;
        let mut damage = Vec::new();
        if clear_first {
            use nod_ports::agent::SessionEntryKind;
            let log = session_blob_text(&pool, &owner, session).await;
            let marker = log
                .lines()
                .map(|line| serde_json::from_str::<SessionEntry>(line).unwrap())
                .find(|entry| matches!(entry.kind, SessionEntryKind::ContextRestart { .. }))
                .expect("the cleared session has a restart marker");
            let reply_id: Uuid =
                sqlx::query_scalar("SELECT id FROM messages WHERE turn_id=$1 AND role='assistant'")
                    .bind(previous.id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            damage.extend(session_lines(&[
                marker,
                SessionEntry::message(
                    format!("msg:{reply_id}"),
                    Some(previous.id),
                    SessionMessage::new("bogus", "unusable"),
                ),
            ]));
        }
        damage.extend(b"invalid JSON\n");
        let damaged_version = Uuid::new_v4().to_string();
        sqlx::query(
            "UPDATE private_objects SET bytes=$3, version=$4 WHERE owner_id=$1 AND object_key=$2",
        )
        .bind(&owner)
        .bind(thread::session_object_key(session))
        .bind(&damage)
        .bind(&damaged_version)
        .execute(&pool)
        .await
        .unwrap();

        // An eager apply with no source cutoff must leave recovery to the claimed reader.
        thread::apply_pending_session_appends(&pool, &owner, session, session)
            .await
            .unwrap();
        let (_, next) = submit_and_claim(&pool, &owner, "read the repaired session").await;
        let (ctx, session_load) = load_session_for(&pool, &owner, &next).await;
        assert_eq!(
            ctx.history,
            [
                HistoryMessage::user("recover my request"),
                HistoryMessage::assistant("recover my reply"),
            ],
            "clear_first={clear_first}"
        );
        assert_ne!(
            session_load.version.as_deref(),
            Some(damaged_version.as_str())
        );
        let (reopened, load) = load_session_for(&pool, &owner, &next).await;
        assert_eq!(reopened.history, ctx.history);
        assert_eq!(load.version, session_load.version);
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn confirmed_local_replace_failure_after_trash_is_uncertain() {
    use nod_server::approvals::{ActionExecutor, ExecContext, ExecFailure};
    use nod_server::integrations::{Integrations, IntegrationsActionExecutor};
    use std::path::Path;

    struct TrashThenOccupyDestination(PathBuf);
    #[async_trait::async_trait]
    impl nod_ports::Trash for TrashThenOccupyDestination {
        async fn ready(&self) -> bool {
            true
        }

        async fn put(&self, path: &Path) -> Result<(), String> {
            tokio::fs::rename(path, &self.0)
                .await
                .map_err(|error| error.to_string())?;
            tokio::fs::write(path, "another writer took the destination")
                .await
                .map_err(|error| error.to_string())
        }
    }

    let (pool, owner) = setup("local-replace-after-trash").await;
    sqlx::query(
        "INSERT INTO preferences(owner_id,local_files_enabled) VALUES($1,true)
         ON CONFLICT(owner_id) DO UPDATE SET local_files_enabled=true",
    )
    .bind(&owner)
    .execute(&pool)
    .await
    .unwrap();
    let temp = TestDir::new("nod-replace-after-trash");
    let home = temp.0.join("home");
    let path = home.join("report.txt");
    let trash = temp.0.join("trashed.txt");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(&path, "original report").unwrap();
    let files = nod_server::local_files::LocalFilesService::new(
        pool.clone(),
        owner.clone(),
        Arc::new(TrashThenOccupyDestination(trash.clone())),
    )
    .with_home(home)
    .with_data_root(temp.0.join("data"));
    let integrations = Integrations::new(
        pool,
        owner,
        Arc::new(StubIntegrationProvider),
        "http://localhost".to_string(),
        true, // Local file replacement is available only in desktop mode.
        EventBus::new(),
        None,
        None,
        None,
    )
    .unwrap()
    .with_local_files(Some(Arc::new(files)));
    let executor = IntegrationsActionExecutor::new(Arc::new(integrations));
    let ctx = ExecContext {
        thread_id: Uuid::new_v4(),
        turn_id: Uuid::new_v4(),
        source_message_id: None,
        details: None,
        expected_revision: None,
        basis: None,
        instruction_change: None,
        proactive: false,
    };
    let mut args = json!({"path": path, "text": "new report"});
    assert!(matches!(
        executor.execute("LOCAL_FILES_WRITE", &args, &ctx).await.unwrap_err(),
        ExecFailure::NotRun(message) if message.contains("already exists")
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "original report");

    args["overwrite"] = json!(true);
    assert!(matches!(
        executor.execute("LOCAL_FILES_WRITE", &args, &ctx).await.unwrap_err(),
        ExecFailure::Failed(message) if message.contains("previous version is in the Trash")
    ));
    assert_eq!(std::fs::read_to_string(trash).unwrap(), "original report");
    assert_eq!(
        std::fs::read_to_string(path).unwrap(),
        "another writer took the destination"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn app_read_provider_errors_keep_their_reasons_and_do_not_block_a_later_write() {
    use nod_runtime::tools::{ToolDispatch, ToolDispatchContext};
    use nod_server::approvals::{Approvals, ExecFailure};

    struct ClassifiedApps(thread::ServerToolRegistry);
    #[async_trait::async_trait]
    impl ToolRegistry for ClassifiedApps {
        async fn classify_read_only(&self, call: &ToolCall) -> Option<bool> {
            (call.name == "apps").then_some(true)
        }
        async fn dispatch(&self, call: &ToolCall, ctx: &ToolDispatchContext) -> ToolDispatch {
            self.0.dispatch(call, ctx).await
        }
        async fn dispatch_classified(
            &self,
            call: &ToolCall,
            ctx: &ToolDispatchContext,
            verdict: Option<bool>,
        ) -> ToolDispatch {
            self.0.dispatch_classified(call, ctx, verdict).await
        }
    }

    for (status, reason) in [
        (403, "permission denied"),
        (429, "rate limited"),
        (503, "provider unavailable"),
    ] {
        let (pool, owner) = setup("app-read-failure").await;
        let (_, claimed) = submit_and_claim(&pool, &owner, "Read my inbox, then report").await;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let provider_error = format!("Gmail returned HTTP {status}: {reason}");
        let mut approvals = Approvals::new(pool.clone(), owner.clone());
        approvals.executor = Some(Arc::new(RecordingActionExecutor {
            calls: calls.clone(),
            failure: Some(ExecFailure::Failed(provider_error.clone())),
        }));
        let mut server = server_registry_with(&pool, &owner);
        server.approvals = Some(Arc::new(approvals));
        let built = thread::BuiltToolRegistry {
            registry: Arc::new(ClassifiedApps(server)),
            defs: bound_defs(),
            memory: None,
            learned_skills: None,
        };
        let (agent, steps) = scripted_agent(vec![
            AgentOutcome::tool_calls(
                vec![
                    tool_call(
                        "gmail-read",
                        "apps",
                        json!({"action": "GMAIL_LIST_EMAILS", "args": {}}),
                    ),
                    tool_call("report", "send_message", json!({"text": "Checked Gmail."})),
                ],
                None,
            ),
            AgentOutcome::succeeded("Finished checking.", None),
        ]);
        assert!(
            execute_tools_turn(&pool, &owner, &claimed, agent, None, built)
                .await
                .0
                .settled
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert!(matches!(&steps.lock().unwrap()[1].0[1],
            ToolExchange::Results(results) if results[0].is_error
                && results[0].content.contains(&provider_error) && !results[1].is_error));
        let writes: Vec<(String, String)> = sqlx::query_as(
            "SELECT detail, type FROM turn_events WHERE turn_id=$1
             AND (type LIKE 'tool_write_%' OR type='tool_outcome_unknown')",
        )
        .bind(claimed.id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            writes,
            [("report".to_string(), "tool_write_complete".to_string())]
        );
        assert_eq!(
            assistant_texts(&pool, &owner, claimed.id).await,
            ["Checked Gmail.", "Finished checking."]
        );
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn connected_http_confirmation_pins_the_resolved_request_and_fails_closed_on_change() {
    use nod_runtime::tools::{ToolDispatch, ToolDispatchContext};
    use nod_server::approvals::{
        ActionExecutor, ApprovalDescription, Approvals, ConfirmationPresenter, ExecContext,
        ExecFailure, Presentation,
    };
    use nod_server::integrations::{Integrations, IntegrationsActionExecutor};

    struct RequestPresenter;
    #[async_trait::async_trait]
    impl ConfirmationPresenter for RequestPresenter {
        async fn present(&self, description: &ApprovalDescription) -> Result<Presentation, String> {
            assert_eq!(description.channel.as_deref(), Some("web"));
            let details = description
                .details
                .as_ref()
                .ok_or("missing verified HTTP request")?;
            if details["request"]["body"]["refuse"] == json!(true) {
                return Err("The request cannot be shown on this channel.".to_string());
            }
            let method = details["request"]["method"]
                .as_str()
                .ok_or("missing method")?;
            let url = details["request"]["url"].as_str().ok_or("missing URL")?;
            Ok(Presentation {
                question: format!("Send {method} to {url}?"),
                card_question: None,
                action_label: None,
                decline: None,
            })
        }
    }

    let (pool, owner) = setup("connected-http-confirmation").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "Create the item").await;
    let connection_id = Uuid::new_v4();
    let account_id = Uuid::new_v4();
    let path_id = Uuid::new_v4();
    let paths = |endpoint| json!([{"id": path_id, "kind": "http", "endpoint": endpoint}]);
    sqlx::query(
        "INSERT INTO discovered_connections(id,owner_id,service,name,account_name,account_id,paths)
         VALUES($1,$2,'example','Example','acct',$3,$4)",
    )
    .bind(connection_id)
    .bind(&owner)
    .bind(account_id)
    .bind(paths("https://api.example.com/v1"))
    .execute(&pool)
    .await
    .unwrap();
    let integrations = Arc::new(
        Integrations::new(
            pool.clone(),
            owner.clone(),
            Arc::new(StubIntegrationProvider),
            "https://nod.example.com".to_string(),
            false,
            EventBus::new(),
            None,
            None,
            None,
        )
        .unwrap()
        .with_discovered(
            Arc::new(FakeDiscoveredTransport),
            Arc::new(FakeDiscoveredOAuth),
        ),
    );
    let executor = Arc::new(IntegrationsActionExecutor::new(integrations.clone()));
    let mut approvals = Approvals::new(pool.clone(), owner.clone());
    approvals.presenter = Arc::new(RequestPresenter);
    approvals.executor = Some(executor.clone());
    let mut server = server_registry_with(&pool, &owner);
    server.integrations = Some(integrations);
    server.approvals = Some(Arc::new(approvals));
    let args = json!({
        "connectionId": connection_id, "pathId": path_id, "method": "POST",
        "path": "approvals/expense-9/approve?state=closed",
        "body": {"name": "New item [10:30]", "values": (0..101).collect::<Vec<_>>()},
    });
    let ctx = ToolDispatchContext {
        scheduled_run: false,
        turn_id: claimed.id,
        thread_id: claimed.thread_id,
        session_id: claimed.session_id,
        fence_token: claimed.fence_token,
        cancel: CancellationToken::new(),
        is_delegate_child: false,
    };
    let call = |args| {
        tool_call(
            "create-item",
            "apps",
            json!({"action": "CONNECTED_HTTP", "args": args}),
        )
    };
    let mut invalid = args.clone();
    invalid["method"] = json!("TRACE");
    let invalid = server.dispatch(&call(invalid), &ctx).await;
    assert!(
        matches!(invalid, ToolDispatch::Failed(message) if message.contains("supported HTTP method"))
    );

    let mut refused = args.clone();
    refused["body"]["refuse"] = json!(true);
    assert_eq!(
        server.dispatch(&call(refused), &ctx).await,
        ToolDispatch::failed("The request cannot be shown on this channel.")
    );
    assert!(assistant_texts(&pool, &owner, claimed.id).await.is_empty());

    assert_eq!(
        server.dispatch(&call(args.clone()), &ctx).await,
        ToolDispatch::AppConfirmation
    );
    let (details, question): (serde_json::Value, String) = sqlx::query_as(
        "SELECT a.details, m.text FROM approvals a JOIN messages m ON m.id=a.confirmation_message_id
         WHERE a.turn_id=$1 AND a.status='pending'",
    ).bind(claimed.id).fetch_one(&pool).await.unwrap();
    assert_eq!(
        question,
        "Send POST to https://api.example.com/v1/approvals/expense-9/approve?state=closed?"
    );
    assert_eq!(details["request"]["body"], args["body"]);
    assert_eq!(details["request"]["account"], "acct (example)");
    assert_eq!(details["requestComplete"], true);
    sqlx::query("UPDATE discovered_connections SET paths=$2 WHERE id=$1")
        .bind(connection_id)
        .bind(paths("https://api.example.com/v2"))
        .execute(&pool)
        .await
        .unwrap();
    let result = executor
        .execute(
            "CONNECTED_HTTP",
            &args,
            &ExecContext {
                thread_id: claimed.thread_id,
                turn_id: claimed.id,
                source_message_id: None,
                details: Some(details),
                expected_revision: None,
                basis: None,
                instruction_change: None,
                proactive: false,
            },
        )
        .await;
    assert!(
        matches!(result, Err(ExecFailure::NotRun(message)) if message.contains("account changed"))
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn legacy_http_confirmation_cannot_execute_without_a_complete_preview() {
    let (pool, owner) = setup("old-http-confirmation").await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let (thread_id, id) = seed_pending_approval(
        &pool,
        &owner,
        &service,
        "CONNECTED_HTTP",
        json!({"method": "POST", "body": {"text": "x".repeat(700)}}),
    )
    .await;
    // Recreate the old persisted snapshot with its binding but no complete-preview flag.
    sqlx::query("UPDATE approvals SET details=$2 WHERE id=$1")
        .bind(id)
        .bind(json!({
            "verifiedBinding": "old account binding",
            "request": {"method": "POST", "url": "https://example.test"},
        }))
        .execute(&pool)
        .await
        .unwrap();
    let resume_id = accept_approval(&pool, &service, thread_id, id, true).await;

    let prompt = service.execute_confirmed(resume_id).await.unwrap().unwrap();
    assert!(prompt.contains("saved without a complete request preview"));
    assert!(prompt.contains("did not run"));
    assert_eq!(approval_status(&pool, id).await, "expired");
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn approval_presenter_failure_keeps_its_reason_and_does_not_run_the_action() {
    use nod_server::approvals::{
        ApprovalDescription, Approvals, ConfirmationPresenter, Presentation,
    };

    struct RefusingPresenter;
    #[async_trait::async_trait]
    impl ConfirmationPresenter for RefusingPresenter {
        async fn present(&self, _: &ApprovalDescription) -> Result<Presentation, String> {
            Err("The destination could not be verified.".to_string())
        }
    }

    let (pool, owner) = setup("approval-presentation-fails").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "Send the message").await;
    let mut service = Approvals::new(pool.clone(), owner.clone());
    let calls = Arc::new(Mutex::new(Vec::new()));
    service.presenter = Arc::new(RefusingPresenter);
    service.executor = Some(Arc::new(RecordingActionExecutor {
        calls: calls.clone(),
        failure: None,
    }));
    let mut server = server_registry_with(&pool, &owner);
    server.approvals = Some(Arc::new(service));
    let result = server
        .dispatch(
            &tool_call(
                "send",
                "apps",
                json!({"action": "GMAIL_SEND_EMAIL", "args": {}}),
            ),
            &nod_runtime::tools::ToolDispatchContext {
                scheduled_run: false,
                turn_id: claimed.id,
                thread_id: claimed.thread_id,
                session_id: claimed.session_id,
                fence_token: claimed.fence_token,
                cancel: CancellationToken::new(),
                is_delegate_child: false,
            },
        )
        .await;
    assert_eq!(
        result,
        nod_runtime::tools::ToolDispatch::failed("The destination could not be verified.")
    );
    assert!(calls.lock().unwrap().is_empty());
    assert!(assistant_texts(&pool, &owner, claimed.id).await.is_empty());
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn audio_storage_failure_blocks_overflow_retry_after_one_synthesis() {
    let (pool, owner) = setup("audio-storage-overflow").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "Make audio").await;
    let temp = TestDir::new("nod-unsaved-audio");
    std::fs::create_dir(&temp.0).unwrap();
    let blocked_root = temp.0.join("blocked");
    std::fs::write(
        &blocked_root,
        b"cannot create an artifact directory under a file",
    )
    .unwrap();
    let syntheses = Arc::new(AtomicUsize::new(0));
    let speech = Arc::new(CountingSpeech(syntheses.clone()));
    let mut server = server_registry_with(&pool, &owner);
    server.speech = Some(Arc::new(SpeechService::new(SpeechRouter::new(
        speech.clone(),
        speech.clone(),
        speech.clone(),
        speech,
    ))));
    server.data_root = Some(blocked_root);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    let speak = tool_call(
        "first-synthesis",
        "create_audio",
        json!({"text": "Say this"}),
    );
    let (agent, steps) = scripted_agent(vec![
        AgentOutcome::tool_calls(vec![speak.clone()], None),
        AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::ContextTooLarge)),
        AgentOutcome::tool_calls(vec![speak], None),
        AgentOutcome::succeeded("finished", None),
    ]);
    let summaries = Arc::new(Mutex::new(0));
    let (registry, events, wake, shutdown) = harness();
    let outcome = thread::execute_claimed_with_sessions(
        &pool,
        &owner,
        &claimed,
        Some(agent),
        &registry,
        &events,
        &wake,
        &shutdown,
        None,
        Some(built),
        thread::SessionRuntime {
            summarizer: Some(Arc::new(StubSummarizer {
                result: Ok("compacted context".to_string()),
                calls: summaries.clone(),
            })),
            context_window: Some(32_000),
        },
    )
    .await
    .expect("settle without replay");
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "failed");
    assert_eq!(syntheses.load(Ordering::SeqCst), 1);
    assert_eq!(*summaries.lock().unwrap(), 0);
    let event: String = sqlx::query_scalar(
        "SELECT type FROM turn_events WHERE turn_id=$1 AND detail='first-synthesis'
         AND type LIKE 'tool_write_%'",
    )
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(event, "tool_write_failed_after_effect");
    let steps = steps.lock().unwrap();
    assert_eq!(steps.len(), 2);
    assert!(matches!(&steps[1].0[1], ToolExchange::Results(results)
        if results[0].is_error && results[0].content.contains("The audio was generated but was not saved.")));
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn manage_apps_reports_refused_sign_in_and_preserves_an_unconfirmed_outcome() {
    use nod_ports::{ConnectionPhase, ConnectionReason, IntegrationConnectionError};
    use nod_runtime::tools::{ToolDispatch, ToolDispatchContext};

    let (pool, owner) = setup("manage-apps-sign-in-errors").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "Connect Gmail").await;
    let ctx = ToolDispatchContext {
        scheduled_run: false,
        turn_id: claimed.id,
        thread_id: claimed.thread_id,
        session_id: claimed.session_id,
        fence_token: claimed.fence_token,
        cancel: CancellationToken::new(),
        is_delegate_child: false,
    };
    for (reason, status) in [
        (ConnectionReason::Permission, 403),
        (ConnectionReason::Timeout, 504),
    ] {
        let mut registry = server_registry_with(&pool, &owner);
        let provider = Slice2FakeProvider {
            authorize_error: Some(IntegrationConnectionError::new(
                reason,
                ConnectionPhase::Link,
                Some(status),
                None,
            )),
            ..Default::default()
        };
        registry.integrations = Some(Arc::new(
            nod_server::integrations::Integrations::new(
                pool.clone(),
                owner.clone(),
                Arc::new(provider),
                "https://nod.example.com".to_string(),
                false,
                EventBus::new(),
                None,
                None,
                None,
            )
            .unwrap(),
        ));
        let dispatch = registry
            .dispatch(
                &tool_call(
                    "connect",
                    "manage_apps",
                    json!({"action": "connect", "service": "gmail"}),
                ),
                &ctx,
            )
            .await;
        match (status, dispatch) {
            (403, ToolDispatch::Failed(message)) => assert!(message.contains("HTTP 403")),
            (504, ToolDispatch::OutcomeUnknown(message)) => assert!(message.contains("HTTP 504")),
            (_, dispatch) => panic!("wrong classification for {status}: {dispatch:?}"),
        }
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn telegram_choice_tap_submits_the_canonical_text_and_resumes_the_question() {
    use nod_server::channel_transports::{InboundInteraction, NormalizedUpdate};
    let (pool, owner) = setup("telegram-choice-tap").await;
    let thread_id = thread::active_thread(&pool, &owner).await.unwrap();
    let selected = Uuid::new_v4();
    let (question_turn, question_message, session) =
        waiting_question_fixture(&pool, &owner, thread_id, selected).await;
    let first = Uuid::new_v4();
    sqlx::query("UPDATE messages SET answer_choices=$2 WHERE id=$1")
        .bind(question_message)
        .bind(json!({
            "options": [
                {"id": selected, "label": "Alpha", "description": "the original plan"},
                {"id": first, "label": "Beta"},
            ],
            "multiple": false,
        }))
        .execute(&pool)
        .await
        .unwrap();
    let interaction = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO card_interactions(id,owner_id,thread_id,message_id,turn_id,session_id,options)
         VALUES($1,$2,$3,$4,$5,$6,$7)",
    )
    .bind(interaction)
    .bind(&owner)
    .bind(thread_id)
    .bind(question_message)
    .bind(question_turn)
    .bind(session)
    .bind(json!([{"id": first}, {"id": selected, "label": "Telegram button label"}]))
    .execute(&pool)
    .await
    .unwrap();

    // The tap is already normalized. An empty transport config avoids an external ACK.
    let service = Arc::new(
        ChannelSettings::new(
            pool.clone(),
            owner.clone(),
            None,
            Arc::new(nod_providers::ChatSdkSetupVerifier::new()),
            BTreeMap::new(),
            Arc::new(RebuildingApplyHook::new()),
            None,
        )
        .unwrap(),
    );
    service.initialize().await.unwrap();
    let mut state = AppState::new(
        Some(pool.clone()),
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    );
    state.owner_id.clone_from(&owner);
    state.channel_settings = Some(service);
    let drain = nod_server::channels::ChannelDrain::from_state(&state).unwrap();
    drain
        .accept_updates(vec![NormalizedUpdate::Interaction(InboundInteraction {
            account_id: "123".to_string(),
            sender_id: "456".to_string(),
            thread_id: "456".to_string(),
            chat_id: 456,
            bot_message_id: 789,
            callback_id: "callback".to_string(),
            interaction_id: interaction.to_string(),
            option_index: 1,
        })])
        .await
        .unwrap();
    let row: (String, Uuid, Uuid, serde_json::Value) = sqlx::query_as(
        "SELECT m.text,u.parent_turn_id,u.session_id,m.question_answer
         FROM messages m JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id
         WHERE m.owner_id=$1 AND m.reply_to_message_id=$2 AND m.role='user'",
    )
    .bind(&owner)
    .bind(question_message)
    .fetch_one(&pool)
    .await
    .expect("persist the tap answer");
    assert_eq!(
        row,
        (
            "Alpha: the original plan".to_string(),
            question_turn,
            session,
            json!({"choiceIds": [selected]})
        )
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn task_runtime_cancellation_appends_visible_turn_context() {
    use nod_server::tasks::TaskRuntime;

    let (pool, owner) = setup("task-cancel-context").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (thread_id, running) = submit_and_claim(&pool, &owner, "interrupted request").await;
    stage_visible_update(&pool, &owner, &running).await;
    let (registry, _, wake, shutdown) = harness();
    let runtime = ThreadTaskRuntime::new(owner.clone(), registry, wake, shutdown);
    let mut tx = pool.begin().await.unwrap();
    let cancelled = runtime
        .cancel_turns(tx.as_mut(), thread_id, &CancelScope::default(), "agent")
        .await
        .expect("cancel the running task turn");
    assert_eq!(cancelled.ids, [running.id]);
    tx.commit().await.unwrap();
    assert_interrupted_history(&pool, &owner, &running, None, None, true).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn retiring_a_schedule_confirmation_appends_the_interrupted_turn_without_the_hidden_question()
{
    for already_waiting in [false, true] {
        let (pool, owner) = setup("retire-confirmation-context").await;
        execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
        let (_, running) = submit_and_claim(&pool, &owner, "interrupted request").await;
        stage_visible_update(&pool, &owner, &running).await;
        let task_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO tasks(id,owner_id,turn_id,title,done_when,now_text,session_id)
             VALUES($1,$2,$3,'Scheduled task','Paused','Waiting for approval',$4)",
        )
        .bind(task_id)
        .bind(&owner)
        .bind(running.id)
        .bind(running.session_id)
        .execute(&pool)
        .await
        .expect("create the task associated with this approval");
        sqlx::query("UPDATE turns SET task_id=$1 WHERE id=$2 AND owner_id=$3")
            .bind(task_id)
            .bind(running.id)
            .bind(&owner)
            .execute(&pool)
            .await
            .expect("link the interrupted turn to the task");
        let question = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,thread_id,turn_id,role,text)
         VALUES($1,$2,$3,$4,'assistant','Pause this schedule?')",
        )
        .bind(question)
        .bind(&owner)
        .bind(running.thread_id)
        .bind(running.id)
        .execute(&pool)
        .await
        .unwrap();
        let schedule_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO approvals(id,owner_id,thread_id,turn_id,action,args,status,confirmation_message_id) \
             VALUES($1,$2,$3,$4,'NOD_schedule_pause',$5,'pending',$6)",
        )
        .bind(Uuid::new_v4())
        .bind(&owner)
        .bind(running.thread_id)
        .bind(running.id)
        .bind(json!({"id": schedule_id}))
        .bind(question)
        .execute(&pool)
        .await
        .unwrap();
        if already_waiting {
            assert!(
                thread::settle_waiting(
                    &pool,
                    &owner,
                    &running,
                    &WaitingOutcome {
                        reason: WaitingReason::Approval,
                        message: None,
                        browser_handoff: false,
                        pending_call: None,
                        blocked_calls: Vec::new(),
                    },
                    None,
                )
                .await
                .unwrap()
            );
            thread::apply_pending_session_appends(
                &pool,
                &owner,
                running.thread_id,
                running.session_id,
            )
            .await
            .expect("load the confirmation into session history before retiring it");
            assert!(
                session_blob_text(&pool, &owner, running.session_id)
                    .await
                    .contains("Pause this schedule?")
            );
        }
        let approvals = nod_server::approvals::Approvals::new(pool.clone(), owner.clone());
        approvals
            .retire_schedule_confirmations(&schedule_id.to_string(), false)
            .await
            .unwrap();
        assert_eq!(status_of(&pool, running.id).await, "cancelled");
        let notice = "The schedule has changed. This task is still open. Reply here if you want to continue it.";
        assert_interrupted_history(&pool, &owner, &running, Some(notice), None, true).await;
    }
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn waiting_withdrawal_removes_the_request_and_keeps_the_published_question_once() {
    let (pool, owner) = setup("withdrawn-waiting-context").await;
    execute_text_turn(&pool, &owner, "earlier request", "earlier reply").await;
    let (thread_id, waiting) =
        submit_and_claim(&pool, &owner, "withdraw this waiting request").await;
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "question",
            "ask_user",
            json!({"question": "Which city?"}),
        )],
        None,
    )]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    assert!(
        execute_tools_turn(&pool, &owner, &waiting, agent, None, built)
            .await
            .0
            .settled
    );
    assert_eq!(status_of(&pool, waiting.id).await, "waiting");
    assert!(
        session_blob_text(&pool, &owner, thread_id)
            .await
            .contains("withdraw this waiting request")
    );
    let mut tx = pool.begin().await.unwrap();
    let cancelled = thread::cancel_turns_on_conn(
        tx.as_mut(),
        &owner,
        thread_id,
        &CancelScope::default(),
        "owner",
        None,
    )
    .await
    .unwrap();
    assert_eq!(cancelled.ids, [waiting.id]);
    tx.commit().await.unwrap();

    let (_, next) = submit_and_claim(&pool, &owner, "continue after Stop").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    assert_stop_entry(&loaded.entries, waiting.id);
    assert_eq!(
        assistant_texts(&pool, &owner, waiting.id).await,
        ["Which city?"]
    );
    assert_eq!(
        context.history,
        [
            HistoryMessage::user("earlier request"),
            HistoryMessage::assistant("earlier reply"),
            HistoryMessage::assistant("Which city?"),
            HistoryMessage::assistant(STOP_NOTICE),
        ]
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn dismissed_question_reaches_the_next_turns_history() {
    let (pool, owner) = setup("dismissed-question").await;
    let (thread_id, waiting) = submit_and_claim(&pool, &owner, "ask me about the trip").await;
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "question",
            "ask_user",
            json!({"question": "Which city?"}),
        )],
        None,
    )]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    assert!(
        execute_tools_turn(&pool, &owner, &waiting, agent, None, built)
            .await
            .0
            .settled
    );
    assert_eq!(status_of(&pool, waiting.id).await, "waiting");
    let fence_before = slice4_turn_row(&pool, waiting.id).await.2;

    // The dismiss transaction: fence-bump the waiting turn and
    // queue the notice the next turn reads.
    let mut tx = pool.begin().await.unwrap();
    let dismissed: Vec<(Uuid, Option<String>)> = sqlx::query_as(
        "UPDATE turns SET status='cancelled',finished_at=now(),fence_token=fence_token+1 \
         WHERE owner_id=$1 AND session_id=$2 AND status='waiting' \
         RETURNING id, waiting_reason",
    )
    .bind(&owner)
    .bind(waiting.session_id)
    .fetch_all(tx.as_mut())
    .await
    .unwrap();
    assert_eq!(dismissed, [(waiting.id, Some("question".to_string()))]);
    thread::record_dismissed_turns(tx.as_mut(), &owner, waiting.session_id, &dismissed)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(status_of(&pool, waiting.id).await, "cancelled");
    assert_eq!(slice4_turn_row(&pool, waiting.id).await.2, fence_before + 1);

    let (_, next) = submit_and_claim(&pool, &owner, "never mind, carry on").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    let notices: Vec<_> = loaded
        .entries
        .iter()
        .filter(|entry| entry.id == format!("turn-dismissed:{}", waiting.id))
        .collect();
    assert_eq!(notices.len(), 1, "one dismissal notice in the log");
    assert_eq!(
        context.history,
        [
            HistoryMessage::user("ask me about the trip"),
            HistoryMessage::assistant("Which city?"),
            HistoryMessage::assistant(thread::DISMISSED_QUESTION_TEXT),
        ]
    );
    assert_eq!(thread_id, next.thread_id);
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn waiting_handoff_and_sign_in_text_stays_out_of_the_logged_call() {
    // Browser handoff: the published waiting row carries the text,
    // so the logged browser call must not repeat it.
    let (pool, owner) = setup("handoff-dedupe").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "finish the checkout").await;
    let published = "Please finish the checkout yourself.";
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "handoff",
            "browser",
            json!({
                "action": "handoff",
                "text": published,
                "browserId": claimed.session_id.to_string(),
            }),
        )],
        None,
    )]);
    let acts = Arc::new(Mutex::new(Vec::new()));
    let browser = Arc::new(FakeBrowserComputer {
        page: tier2_browser_page(),
        unavailable: false,
        acts,
    });
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(nod_runtime::executor::BrowserToolRegistry::new(
            Arc::new(server_registry_with(&pool, &owner)),
            Some(browser),
        )),
        defs: bind_tool_defs(
            &ToolBindOptions {
                include_computer: true,
                ..ToolBindOptions::default()
            },
            &[],
        ),
        memory: None,
        learned_skills: None,
    };
    assert!(
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built)
            .await
            .0
            .settled
    );
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    let (_, next) = submit_and_claim(&pool, &owner, "done, continue").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    let projected = nod_runtime::session::project(&loaded.entries);
    let handoff = projected
        .iter()
        .flat_map(|entry| entry.message.tool_calls.iter())
        .find(|call| call.name == "browser")
        .expect("logged browser call");
    assert_eq!(
        handoff.arguments.get("text"),
        None,
        "handoff text stripped from the logged call: {}",
        handoff.arguments
    );
    assert_eq!(
        context
            .history
            .iter()
            .filter(|message| message.text == published)
            .count(),
        1,
        "handoff text published once"
    );

    // Sign-in: same dedupe for the `message` argument.
    let (pool, owner) = setup("sign-in-dedupe").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "sign in to the site").await;
    let published = "Sign in to continue.";
    let (agent, _) = scripted_agent(vec![AgentOutcome::tool_calls(
        vec![tool_call(
            "sign-in",
            "sign_in",
            json!({"origin": "https://example.com", "message": published}),
        )],
        None,
    )]);
    let acts = Arc::new(Mutex::new(Vec::new()));
    let browser = Arc::new(FakeBrowserComputer {
        page: tier2_browser_page(),
        unavailable: false,
        acts,
    });
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(nod_runtime::executor::BrowserToolRegistry::new(
            Arc::new(server_registry_with(&pool, &owner)),
            Some(browser),
        )),
        defs: bind_tool_defs(
            &ToolBindOptions {
                include_computer: true,
                ..ToolBindOptions::default()
            },
            &[],
        ),
        memory: None,
        learned_skills: None,
    };
    assert!(
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built)
            .await
            .0
            .settled
    );
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    let (_, next) = submit_and_claim(&pool, &owner, "signed in").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    let projected = nod_runtime::session::project(&loaded.entries);
    let sign_in = projected
        .iter()
        .flat_map(|entry| entry.message.tool_calls.iter())
        .find(|call| call.name == "sign_in")
        .expect("logged sign_in call");
    assert_eq!(
        sign_in.arguments.get("message"),
        None,
        "sign-in message stripped from the logged call: {}",
        sign_in.arguments
    );
    assert_eq!(
        context
            .history
            .iter()
            .filter(|message| message.text == published)
            .count(),
        1,
        "sign-in message published once"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn send_message_update_presentation_is_not_stored_twice_after_waiting() {
    let (pool, owner) = setup("send-message-presentation-dedupe").await;
    let (_, claimed) = submit_and_claim(&pool, &owner, "show places then ask").await;
    let published = "Working on it.";
    let (agent, _) = scripted_agent(vec![
        AgentOutcome::tool_calls(
            vec![tool_call(
                "update",
                "send_message",
                json!({
                    "text": published,
                    "intent": "update",
                    "presentation": {
                        "version": 1,
                        "type": "items",
                        "title": "Places",
                        "items": [{ "title": "Cafe", "status": "Pending review" }],
                    },
                }),
            )],
            None,
        ),
        AgentOutcome::tool_calls(
            vec![tool_call(
                "question",
                "ask_user",
                json!({"question": "Which city?"}),
            )],
            None,
        ),
    ]);
    let built = thread::BuiltToolRegistry {
        registry: Arc::new(server_registry_with(&pool, &owner)),
        defs: bound_defs(),
        memory: None,
        learned_skills: None,
    };
    assert!(
        execute_tools_turn(&pool, &owner, &claimed, agent, None, built)
            .await
            .0
            .settled
    );
    assert_eq!(status_of(&pool, claimed.id).await, "waiting");
    let (_, next) = submit_and_claim(&pool, &owner, "continue after the question").await;
    let (context, loaded) = load_session_for(&pool, &owner, &next).await;
    let projected = nod_runtime::session::project(&loaded.entries);
    let update = projected
        .iter()
        .flat_map(|entry| entry.message.tool_calls.iter())
        .find(|call| call.name == "send_message")
        .expect("logged send_message call");
    assert_eq!(
        update.arguments.get("text"),
        None,
        "published text stripped from the logged call: {}",
        update.arguments
    );
    assert_eq!(
        update.arguments.get("presentation"),
        Some(&json!({ "omitted": true })),
        "presentation replaced with the omitted marker: {}",
        update.arguments
    );
    assert_eq!(
        context
            .history
            .iter()
            .filter(|message| message.text == published)
            .count(),
        1,
        "update text published once"
    );
    assert_eq!(
        context
            .history
            .iter()
            .filter(|message| message.text == "Which city?")
            .count(),
        1,
        "question published once"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn selected_effort_reaches_the_wire_body_for_turns_and_summaries() {
    let (pool, owner) = setup("f24-effort-wire").await;
    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let requests = Arc::new(Mutex::new(Vec::new()));
    let capture = requests.clone();
    let fixture = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let capture = capture.clone();
            async move {
                capture.lock().expect("capture request").push(body);
                axum::Json(json!({
                    "choices": [{"message": {"role":"assistant","content":"fixture response"},"finish_reason":"stop"}],
                    "usage": {"prompt_tokens":9,"completion_tokens":2}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind fake provider");
    let base_url = format!(
        "http://{}/v1",
        listener.local_addr().expect("fake provider port")
    );
    let shutdown = CancellationToken::new();
    let guard = shutdown.clone().drop_guard();
    let server = tokio::spawn(async move {
        axum::serve(listener, fixture)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
    });

    let conn_id = Uuid::new_v4();
    let model = json!({
        "choice": { "id": "model-a" },
        "spec": {
            "api": "openai-completions",
            "baseUrl": &base_url,
            "reasoning": true,
            "contextWindow": 32000
        }
    });
    sqlx::query(
        "INSERT INTO model_connections(id, owner_id, provider, method, label, models, status, managed) \
         VALUES($1, $2, 'openai', 'api_key', 'OpenAI', $3, 'connected', false)",
    )
    .bind(conn_id)
    .bind(&owner)
    .bind(json!([model]))
    .execute(&pool)
    .await
    .expect("insert connection");
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &conn_id.to_string(),
        &json!({ "type": "api_key", "key": "fixture-token" }).to_string(),
    )
    .await
    .expect("seal credential");
    sqlx::query(
        "INSERT INTO model_settings(owner_id, selection, selection_set) VALUES($1, $2, true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection, selection_set=true",
    )
    .bind(&owner)
    .bind(json!({ "connectionId": conn_id, "modelId": "model-a", "effort": "high" }))
    .execute(&pool)
    .await
    .expect("select model-a at high effort");
    models.reload().await.expect("reload selection");

    let factory = thread::production_agent_factory(Some(models.clone()), None);
    let resolved = factory().expect("resolve selected model");
    let request = TurnRequest {
        turn_id: Uuid::new_v4(),
        thread_id: Uuid::new_v4(),
        session_id: Uuid::new_v4(),
        fence_token: 1,
        system_prompt: "fixture".to_string(),
        history: Vec::new(),
        user_text: "hello".to_string(),
        cancel: CancellationToken::new(),
        tools: Vec::new(),
        tool_exchange: Vec::new(),
        steered_messages: Vec::new(),
        steer_queue: nod_ports::SteerQueue::new(),
        restricted: false,
    };
    let outcome = resolved
        .agent
        .run_turn(request)
        .await
        .expect("turn step reaches fake provider");
    assert_eq!(outcome.assistant_text.as_deref(), Some("fixture response"));

    let summarizer = thread::ModelSessionSummarizer { models };
    let summary = summarizer
        .summarize(
            SummarizeRequest {
                messages: vec![HistoryMessage::user("hello")],
                previous_summary: None,
                instructions: "summarize".to_string(),
            },
            CancellationToken::new(),
        )
        .await
        .expect("summarizer reaches fake provider");
    assert_eq!(summary, "fixture response");

    let actual = requests.lock().expect("requests").clone();
    assert_eq!(actual.len(), 2, "one turn body and one summary body");
    for body in &actual {
        assert_eq!(
            body.get("reasoning_effort")
                .and_then(serde_json::Value::as_str),
            Some("high"),
            "selected effort must arrive in the wire JSON: {body}"
        );
    }
    drop(guard);
    server
        .await
        .expect("join fake provider")
        .expect("close fake provider");
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn curator_sends_its_configured_effort() {
    use nod_server::memory::MemoryCurator as _;

    let (pool, owner) = setup("f24-curator-effort").await;
    let keys = Arc::new(nod_server::vault::CheckedKeyStore::new(
        Arc::new(nod_server::vault::EnvKeyStore {
            value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
        }),
        pool.clone(),
        owner.clone(),
    ));
    let models = Arc::new(nod_server::models::Models::new(
        pool.clone(),
        owner.clone(),
        Some(keys.clone()),
        EventBus::new(),
        false,
        "http://127.0.0.1:8080".to_string(),
    ));
    models.initialize().await.expect("initialize models");

    let requests = Arc::new(Mutex::new(Vec::new()));
    let capture = requests.clone();
    let fixture = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let capture = capture.clone();
            async move {
                capture.lock().expect("capture request").push(body);
                axum::Json(json!({
                    "choices": [{"message": {"role":"assistant","content":"{\"answer\":42}"},"finish_reason":"stop"}],
                    "usage": {"prompt_tokens":9,"completion_tokens":2}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind fake provider");
    let base_url = format!(
        "http://{}/v1",
        listener.local_addr().expect("fake provider port")
    );
    let shutdown = CancellationToken::new();
    let guard = shutdown.clone().drop_guard();
    let server = tokio::spawn(async move {
        axum::serve(listener, fixture)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
    });

    let conn_id = Uuid::new_v4();
    let model = json!({
        "choice": { "id": "model-a" },
        "spec": {
            "api": "openai-completions",
            "baseUrl": &base_url,
            "reasoning": true,
            "contextWindow": 32000
        }
    });
    sqlx::query(
        "INSERT INTO model_connections(id, owner_id, provider, method, label, models, status, managed) \
         VALUES($1, $2, 'openai', 'api_key', 'OpenAI', $3, 'connected', false)",
    )
    .bind(conn_id)
    .bind(&owner)
    .bind(json!([model]))
    .execute(&pool)
    .await
    .expect("insert connection");
    nod_server::vault::grant_put(
        &pool,
        &keys,
        &owner,
        &conn_id.to_string(),
        &json!({ "type": "api_key", "key": "fixture-token" }).to_string(),
    )
    .await
    .expect("seal credential");
    sqlx::query(
        "INSERT INTO model_settings(owner_id, selection, selection_set) VALUES($1, $2, true) \
         ON CONFLICT(owner_id) DO UPDATE SET selection=excluded.selection, selection_set=true",
    )
    .bind(&owner)
    .bind(json!({ "connectionId": conn_id, "modelId": "model-a", "effort": "medium" }))
    .execute(&pool)
    .await
    .expect("select model-a at medium effort");
    models.reload().await.expect("reload selection");

    let curator =
        nod_server::curator::ModelCurator::new(models.clone(), pool.clone(), owner.clone(), None);
    let curated = curator
        .curate("effort-probe", "Answer with JSON.", &json!({ "q": 1 }))
        .await
        .expect("curator completes against fake provider");
    assert_eq!(curated, json!({ "answer": 42 }));

    let actual = requests.lock().expect("requests").clone();
    assert_eq!(actual.len(), 1, "one curator body");
    assert_eq!(
        actual[0]
            .get("reasoning_effort")
            .and_then(serde_json::Value::as_str),
        Some("medium"),
        "curator effort must arrive in the wire JSON: {}",
        actual[0]
    );
    drop(guard);
    server
        .await
        .expect("join fake provider")
        .expect("close fake provider");
}
/// Gated agent whose only step blocks, then answers with terminal
/// text (no tool calls), so the executor never reaches a drain
/// point after the follow-up arrives.
struct GatedTextAgent {
    entered: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Agent for GatedTextAgent {
    async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        self.entered.store(true, Ordering::SeqCst);
        while !self.released.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(AgentOutcome::succeeded("first answer", None))
    }
}

/// Agent that records the `user_text` of every step it runs.
struct RecordingTextAgent {
    reply: String,
    seen_user_texts: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl Agent for RecordingTextAgent {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
        self.seen_user_texts
            .lock()
            .expect("seen lock")
            .push(request.user_text.clone());
        Ok(AgentOutcome::succeeded(self.reply.clone(), None))
    }
}

/// B2 scenario: a follow-up steered into a running turn whose step
/// then ends in terminal text. The steer is never drained, so at
/// settle it must become its own queued turn (not land in the first
/// turn's log as if answered), and the next execution answers it.
async fn undrained_steer_scenario(single_shot: bool) {
    let (pool, owner) = setup(if single_shot {
        "b2-undrained-single"
    } else {
        "b2-undrained-tools"
    })
    .await;
    let (thread_id, claimed) = submit_and_claim(&pool, &owner, "first question").await;

    let entered = Arc::new(AtomicBool::new(false));
    let released = Arc::new(AtomicBool::new(false));
    let agent: Arc<dyn Agent> = Arc::new(GatedTextAgent {
        entered: entered.clone(),
        released: released.clone(),
    });
    let (registry, events, wake, shutdown) = harness();
    let exec_pool = pool.clone();
    let exec_owner = owner.clone();
    let exec_claimed = claimed.clone();
    let exec_registry = registry.clone();
    let exec_events = events.clone();
    let exec_wake = wake.clone();
    let exec_shutdown = shutdown.clone();
    let handle = tokio::spawn(async move {
        if single_shot {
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
        } else {
            thread::execute_claimed_with_tools(
                &exec_pool,
                &exec_owner,
                &exec_claimed,
                Some(agent),
                &exec_registry,
                &exec_events,
                &exec_wake,
                &exec_shutdown,
                None,
                Some(built_registry(None)),
            )
            .await
        }
    });
    for _ in 0..200 {
        if entered.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(entered.load(Ordering::SeqCst), "step entered");

    let follow_up = thread::submit_user_message(&pool, &owner, "also check X", None, None, 0)
        .await
        .expect("steered submit");
    assert!(follow_up.steered, "follow-up steered the running turn");
    assert_eq!(follow_up.turn_id, claimed.id);

    released.store(true, Ordering::SeqCst);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(15), handle)
        .await
        .expect("executor finishes")
        .expect("executor task panics")
        .expect("execute claimed");
    assert!(outcome.settled && !outcome.requeued);
    assert_eq!(status_of(&pool, claimed.id).await, "succeeded");

    // The undrained steer is now its own queued turn, and its
    // message row is rebound to that turn.
    let queued: Vec<(Uuid, Option<Uuid>, String)> = sqlx::query_as(
        "SELECT id, message_id, prompt FROM turns WHERE owner_id = $1 AND thread_id = $2 \
         AND status = 'queued'",
    )
    .bind(&owner)
    .bind(thread_id)
    .fetch_all(&pool)
    .await
    .expect("read queued turns");
    assert_eq!(queued.len(), 1, "undrained steer became one queued turn");
    assert_eq!(queued[0].1, Some(follow_up.message_id));
    assert_eq!(queued[0].2, "also check X");
    let (bound_turn,): (Uuid,) =
        sqlx::query_as("SELECT turn_id FROM messages WHERE owner_id = $1 AND id = $2")
            .bind(&owner)
            .bind(follow_up.message_id)
            .fetch_one(&pool)
            .await
            .expect("read follow-up binding");
    assert_eq!(
        bound_turn, queued[0].0,
        "message rebound to its queued turn"
    );

    // The first turn keeps only its own user row, and its session
    // log does not record the follow-up ahead of the answer.
    let (user_rows,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND turn_id = $2 AND role = 'user'",
    )
    .bind(&owner)
    .bind(claimed.id)
    .fetch_one(&pool)
    .await
    .expect("count first-turn user rows");
    assert_eq!(user_rows, 1, "only the source row stays bound");
    let blob = session_blob_text(&pool, &owner, claimed.session_id).await;
    assert!(
        blob.contains("first answer"),
        "log has first answer: {blob}"
    );
    assert!(
        !blob.contains("also check X"),
        "log must not record the undrained follow-up as answered: {blob}"
    );

    // The queued turn runs next and answers the follow-up.
    let claimed2 = thread::claim_turns(&pool, &owner, thread_id)
        .await
        .expect("claim queued follow-up")
        .into_iter()
        .find(|turn| turn.id == queued[0].0)
        .expect("follow-up turn claimed");
    let seen_user_texts = Arc::new(Mutex::new(Vec::new()));
    let second_agent: Arc<dyn Agent> = Arc::new(RecordingTextAgent {
        reply: "second answer".to_string(),
        seen_user_texts: seen_user_texts.clone(),
    });
    let (registry2, events2, wake2, shutdown2) = harness();
    let outcome2 = thread::execute_claimed(
        &pool,
        &owner,
        &claimed2,
        Some(second_agent),
        &registry2,
        &events2,
        &wake2,
        &shutdown2,
    )
    .await
    .expect("execute follow-up turn");
    assert!(outcome2.settled, "follow-up turn settled");
    assert_eq!(status_of(&pool, claimed2.id).await, "succeeded");
    assert_eq!(
        seen_user_texts.lock().expect("seen lock").clone(),
        vec!["also check X".to_string()],
        "follow-up answered as its own turn's user text"
    );
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn undrained_steer_after_terminal_text_becomes_queued_turn() {
    undrained_steer_scenario(false).await;
}

#[tokio::test]
#[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
async fn undrained_steer_single_shot_path_becomes_queued_turn() {
    undrained_steer_scenario(true).await;
}
