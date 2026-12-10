//! Thread/turn core (port of `src/server/thread.ts` Phase 1a slice):
//! transactional intake, the bounded claim rule, fenced settlement,
//! stop, and the worker loop.
//!
//! Semantics replicated from upstream (verified against `thread.ts`):
//! one active thread per owner; intake under the `thread:{owner}` lock
//! with idempotent replay; burst coalescing via `start_after`; claim of
//! at most one queued turn per session where any future-queued turn
//! blocks its whole session; lease 60 s with `fence_token` incremented
//! on claim and again on settle.
//!
//! Phase 4 Slice 1 replaces the settlement stub with the real runtime:
//! a claimed turn is registered in the in-process turn registry,
//! executed by the `nod-runtime` executor against the `Agent` port,
//! heartbeated against its lease, and settled succeeded/failed/
//! cancelled/requeued under the turn fence (plan §2.2 item 5, §2.3).
//! With no model configured (`agent=None`) the turn still fails closed
//! with `AGENT_UNAVAILABLE_TEXT` — visible to the owner, never a
//! silent fake success.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use nod_ports::{Agent, HistoryMessage, ModelFailureKind};
use nod_runtime::executor::{
    HISTORY_LIMIT, SettleStatus, TurnContext, TurnExecutor, terminal_turn_event,
};
use nod_runtime::registry::TurnRegistry;
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::events::EventBus;

pub use nod_runtime::TurnFence;

pub const AGENT_UNAVAILABLE_TEXT: &str = "The agent runtime is not available in this build yet (Rust migration, Phase 4). Your message was saved and no actions were taken.";

/// User-visible text for a classified model failure (plan §2.3 rule
/// 5). Slice 1 keeps one honest line for every failure kind; the
/// upstream `present()` advice variants land with later slices.
pub const MODEL_FAILURE_TEXT: &str = "The model could not complete that request. Try again.";

/// Lease heartbeat interval (upstream `turnHeartbeatMs`, research-turn
/// §1.3.2): a live executor renews its 60 s lease four times over.
pub const LEASE_HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(20);

/// Outcome of one `execute_claimed` run. `settled` means this call
/// performed the terminal fenced settle; `requeued` means the
/// transient-failure retry path re-queued the turn instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExecuteOutcome {
    pub settled: bool,
    pub requeued: bool,
}

/// Per-turn agent resolution: `Some` builds the production agent for
/// the currently selected model, `None` is the unconfigured fail-closed
/// path. Resolved per turn so selection/credential changes apply
/// without a restart (plan §2.2 items 2 and 6).
pub type AgentFactory = Arc<dyn Fn() -> Option<Arc<dyn Agent>> + Send + Sync>;

/// Production agent factory over the `Models` service: single current
/// selection (the curator's accessor pattern, plan §2.2 item 2 pin 8),
/// credentials read from the cached connection row and never crossing
/// into `nod-runtime` types. Returns `None` until a connected model
/// with a usable credential and wire spec exists.
pub fn production_agent_factory(models: Option<Arc<crate::models::Models>>) -> AgentFactory {
    Arc::new(move || {
        let models = models.as_ref()?;
        let cache = models.snapshot();
        let selection = cache
            .selection
            .clone()
            .or_else(|| models.light_selection_now())?;
        let row = cache
            .rows
            .iter()
            .find(|row| row.record.id == selection.connection_id)?;
        if row.record.status != "connected" {
            return None;
        }
        let definition = row
            .record
            .models
            .iter()
            .find(|model| model.id() == selection.model_id)?;
        let credential = row.record.credential.as_ref()?;
        let api_key = credential
            .get("key")
            .and_then(serde_json::Value::as_str)
            .filter(|key| !key.is_empty())
            .or_else(|| credential.get("access").and_then(serde_json::Value::as_str))
            .unwrap_or("")
            .to_string();
        if api_key.is_empty() {
            return None;
        }
        let spec = &definition.spec;
        let api = spec
            .get("api")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("openai-completions");
        let base_url = spec
            .get("baseUrl")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        if base_url.is_empty() {
            return None;
        }
        let workspace_id = credential
            .get("workspaceId")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        Some(Arc::new(nod_providers::ChatClientAgent::new(
            api,
            base_url,
            &api_key,
            workspace_id,
            definition.id().to_string(),
        )) as Arc<dyn Agent>)
    })
}

#[derive(Debug, Error)]
pub enum IntakeError {
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    BadRequest(String),
    #[error("database operation failed: {0}")]
    Db(#[from] sqlx::Error),
}

/// Row shape for `load_turn_context`'s turn re-read:
/// `(thread_id, session_id, message_id, prompt, retry_count, status, fence_token)`.
type TurnContextRow = (Uuid, Uuid, Option<Uuid>, String, i32, String, i32);

#[derive(Debug, Clone)]
pub struct ClaimedTurn {
    pub id: Uuid,
    pub thread_id: Uuid,
    pub session_id: Uuid,
    pub fence_token: i32,
}

#[derive(Debug, Clone)]
pub struct SubmitOutcome {
    pub message_id: Uuid,
    pub turn_id: Uuid,
    pub thread_id: Uuid,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval: Option<serde_json::Value>,
    pub id: Uuid,
    pub role: String,
    pub text: String,
    pub turn_id: Option<Uuid>,
    pub created_at: String,
}

pub(crate) async fn lock_thread(
    tx: &mut Transaction<'_, Postgres>,
    owner_id: &str,
) -> Result<(), sqlx::Error> {
    let key = format!("thread:{owner_id}");
    sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
        .bind(&key)
        .execute(tx.as_mut())
        .await?;
    sqlx::query("SELECT key FROM nod_locks WHERE key = $1 FOR UPDATE")
        .bind(&key)
        .execute(tx.as_mut())
        .await?;
    Ok(())
}

pub(crate) async fn active_thread_tx(
    tx: &mut Transaction<'_, Postgres>,
    owner_id: &str,
) -> Result<Uuid, sqlx::Error> {
    let existing: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM threads WHERE owner_id = $1 AND archived_at IS NULL")
            .bind(owner_id)
            .fetch_optional(tx.as_mut())
            .await?;
    if let Some((id,)) = existing {
        return Ok(id);
    }
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO threads(id, owner_id) VALUES($1, $2) \
         ON CONFLICT (owner_id) WHERE archived_at IS NULL DO NOTHING",
    )
    .bind(id)
    .bind(owner_id)
    .execute(tx.as_mut())
    .await?;
    let row: (Uuid,) =
        sqlx::query_as("SELECT id FROM threads WHERE owner_id = $1 AND archived_at IS NULL")
            .bind(owner_id)
            .fetch_one(tx.as_mut())
            .await?;
    Ok(row.0)
}

pub async fn active_thread(pool: &PgPool, owner_id: &str) -> Result<Uuid, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let id = active_thread_tx(&mut tx, owner_id).await?;
    tx.commit().await?;
    Ok(id)
}

/// Transactional user intake (upstream `submitUserMessage`, chat path).
pub async fn submit_user_message(
    pool: &PgPool,
    owner_id: &str,
    text: &str,
    client_message_id: Option<Uuid>,
    source_id: Option<&str>,
    burst_coalesce_ms: u64,
) -> Result<SubmitOutcome, IntakeError> {
    if text.trim().is_empty() {
        return Err(IntakeError::BadRequest(
            "Message text is required.".to_string(),
        ));
    }
    if text.contains('\0') {
        return Err(IntakeError::BadRequest(
            "Message text must not contain a null character.".to_string(),
        ));
    }
    if let Some(source) = source_id
        && (source.trim().is_empty() || source.chars().count() > 500)
    {
        return Err(IntakeError::BadRequest(
            "Invalid source identifier.".to_string(),
        ));
    }

    let mut tx = pool.begin().await?;
    lock_thread(&mut tx, owner_id).await?;
    let thread_id = active_thread_tx(&mut tx, owner_id).await?;
    let message_id = client_message_id.unwrap_or_else(Uuid::new_v4);

    let existing: Option<(String,)> =
        sqlx::query_as("SELECT text FROM messages WHERE id = $1 AND owner_id = $2")
            .bind(message_id)
            .bind(owner_id)
            .fetch_optional(tx.as_mut())
            .await?;
    if let Some((existing_text,)) = existing {
        if existing_text != text {
            return Err(IntakeError::Conflict(
                "This message ID is already in use.".to_string(),
            ));
        }
        let turn: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM turns WHERE message_id = $1 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(message_id)
        .fetch_optional(tx.as_mut())
        .await?;
        return match turn {
            Some((turn_id,)) => Ok(SubmitOutcome {
                message_id,
                turn_id,
                thread_id,
            }),
            None => Err(IntakeError::Conflict(
                "This message ID is already in use.".to_string(),
            )),
        };
    }

    sqlx::query(
        "INSERT INTO messages(id, owner_id, role, text, thread_id) VALUES($1, $2, 'user', $3, $4)",
    )
    .bind(message_id)
    .bind(owner_id)
    .bind(text)
    .bind(thread_id)
    .execute(tx.as_mut())
    .await?;

    let start_after: Option<OffsetDateTime> = (burst_coalesce_ms > 0).then(|| {
        OffsetDateTime::now_utc() + time::Duration::milliseconds(burst_coalesce_ms as i64)
    });
    let turn_id = Uuid::new_v4();
    let inserted: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO turns(id, owner_id, thread_id, session_id, source, source_id, message_id, prompt, channel, start_after) \
         VALUES($1, $2, $3, $3, 'user', $4, $5, $6, 'web', $7) \
         ON CONFLICT (owner_id, source_id) WHERE source_id IS NOT NULL DO NOTHING \
         RETURNING id",
    )
    .bind(turn_id)
    .bind(owner_id)
    .bind(thread_id)
    .bind(source_id)
    .bind(message_id)
    .bind(text)
    .bind(start_after)
    .fetch_optional(tx.as_mut())
    .await?;
    let turn_id = match inserted {
        Some((id,)) => id,
        None => {
            let row: (Uuid,) =
                sqlx::query_as("SELECT id FROM turns WHERE owner_id = $1 AND source_id = $2")
                    .bind(owner_id)
                    .bind(source_id)
                    .fetch_one(tx.as_mut())
                    .await?;
            row.0
        }
    };
    sqlx::query("UPDATE messages SET turn_id = $1 WHERE id = $2 AND owner_id = $3")
        .bind(turn_id)
        .bind(message_id)
        .bind(owner_id)
        .execute(tx.as_mut())
        .await?;
    tx.commit().await?;
    Ok(SubmitOutcome {
        message_id,
        turn_id,
        thread_id,
    })
}

async fn message_rows(
    pool: &PgPool,
    owner_id: &str,
    thread_id: Uuid,
    before: Option<OffsetDateTime>,
    limit: i64,
) -> Result<Vec<MessageView>, sqlx::Error> {
    let rows: Vec<(Uuid, String, String, Option<Uuid>, OffsetDateTime)> = sqlx::query_as(
        "SELECT id, role, text, turn_id, created_at FROM messages \
         WHERE owner_id = $1 AND thread_id = $2 AND hidden_at IS NULL \
           AND ($3::timestamptz IS NULL OR created_at < $3) \
         ORDER BY created_at DESC, id DESC LIMIT $4",
    )
    .bind(owner_id)
    .bind(thread_id)
    .bind(before)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    let mut views = Vec::new();
    for (id, role, text, turn_id, created_at) in rows.into_iter().rev() {
        let approval = if role == "assistant" {
            crate::approvals::approval_view(pool, owner_id, id)
                .await
                .unwrap_or(None)
        } else {
            None
        };
        views.push(MessageView {
            approval,
            id,
            role,
            text,
            turn_id,
            created_at: created_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
        });
    }
    Ok(views)
}

/// Latest saved chat state slice (upstream caps `/api/state` at 151
/// messages; Phase 1a returns the same fields the web chat needs).
pub async fn state_messages(
    pool: &PgPool,
    owner_id: &str,
) -> Result<(Uuid, Vec<MessageView>), sqlx::Error> {
    let thread_id = active_thread(pool, owner_id).await?;
    let messages = message_rows(pool, owner_id, thread_id, None, 151).await?;
    Ok((thread_id, messages))
}

/// Paged history (upstream page size 60).
pub async fn list_messages(
    pool: &PgPool,
    owner_id: &str,
    before: Option<OffsetDateTime>,
) -> Result<(Uuid, Vec<MessageView>, bool), sqlx::Error> {
    let thread_id = active_thread(pool, owner_id).await?;
    let page = message_rows(pool, owner_id, thread_id, before, 61).await?;
    let has_more = page.len() > 60;
    let page = page.into_iter().skip(usize::from(has_more)).collect();
    Ok((thread_id, page, has_more))
}

/// Claim at most one queued turn per eligible session, in one
/// transaction under the thread lock — the upstream `claimTurns` rule.
/// A session with any future-queued turn (`start_after > now`) is
/// skipped entirely, and sessions with a running turn are busy.
pub async fn claim_turns(
    pool: &PgPool,
    owner_id: &str,
    thread_id: Uuid,
) -> Result<Vec<ClaimedTurn>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_thread(&mut tx, owner_id).await?;

    let busy: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT DISTINCT session_id FROM turns WHERE owner_id = $1 AND thread_id = $2 AND status = 'running'",
    )
    .bind(owner_id)
    .bind(thread_id)
    .fetch_all(tx.as_mut())
    .await?;
    let future: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT DISTINCT session_id FROM turns WHERE owner_id = $1 AND thread_id = $2 AND status = 'queued' AND start_after > now()",
    )
    .bind(owner_id)
    .bind(thread_id)
    .fetch_all(tx.as_mut())
    .await?;
    let blocked: std::collections::HashSet<Uuid> =
        busy.into_iter().chain(future).map(|(id,)| id).collect();

    let candidates: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "SELECT id, session_id FROM turns WHERE owner_id = $1 AND thread_id = $2 AND status = 'queued' \
         ORDER BY created_at, id FOR UPDATE",
    )
    .bind(owner_id)
    .bind(thread_id)
    .fetch_all(tx.as_mut())
    .await?;

    let mut claimed = Vec::new();
    let mut taken: std::collections::HashSet<Uuid> = std::collections::HashSet::new();
    for (turn_id, session_id) in candidates {
        if blocked.contains(&session_id) || !taken.insert(session_id) {
            continue;
        }
        let row: (i32,) = sqlx::query_as(
            "UPDATE turns SET status = 'running', started_at = now(), \
             fence_token = fence_token + 1, lease_expires_at = now() + interval '60 seconds' \
             WHERE id = $1 AND owner_id = $2 RETURNING fence_token",
        )
        .bind(turn_id)
        .bind(owner_id)
        .fetch_one(tx.as_mut())
        .await?;
        claimed.push(ClaimedTurn {
            id: turn_id,
            thread_id,
            session_id,
            fence_token: row.0,
        });
    }
    tx.commit().await?;
    Ok(claimed)
}

/// Load the executor context for a claimed turn (plan §2.2 item 5):
/// re-reads the turn row and refuses (returns `None`) unless it is
/// still `running` under the claimed fence. History is the last 30
/// visible user/assistant messages of the thread, chronological,
/// excluding the turn's source message and any row already produced
/// by this turn; `user_text` is the source message text (falling back
/// to the turn prompt for message-less turns).
pub async fn load_turn_context(
    pool: &PgPool,
    owner_id: &str,
    claimed: &ClaimedTurn,
) -> Result<Option<TurnContext>, sqlx::Error> {
    let row: Option<TurnContextRow> = sqlx::query_as(
        "SELECT thread_id, session_id, message_id, prompt, retry_count, status, fence_token \
         FROM turns WHERE id = $1 AND owner_id = $2",
    )
    .bind(claimed.id)
    .bind(owner_id)
    .fetch_optional(pool)
    .await?;
    let Some((thread_id, session_id, message_id, prompt, retry_count, status, fence_token)) = row
    else {
        return Ok(None);
    };
    if status != "running"
        || fence_token != claimed.fence_token
        || !TurnFence::new(i64::from(fence_token)).allows_write(i64::from(fence_token))
    {
        return Ok(None);
    }

    let source: Option<(String, OffsetDateTime)> = match message_id {
        Some(id) => {
            sqlx::query_as("SELECT text, created_at FROM messages WHERE id = $1 AND owner_id = $2")
                .bind(id)
                .bind(owner_id)
                .fetch_optional(pool)
                .await?
        }
        None => None,
    };
    let (user_text, source_created_at) = match &source {
        Some((text, created_at)) => (text.clone(), Some(*created_at)),
        None => (prompt.clone(), None),
    };

    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT role, text FROM messages \
         WHERE owner_id = $1 AND thread_id = $2 AND hidden_at IS NULL \
           AND role IN ('user', 'assistant') \
           AND (turn_id IS NULL OR turn_id <> $3) \
           AND ($4::uuid IS NULL OR id <> $4) \
           AND ($5::timestamptz IS NULL OR created_at < $5 \
                OR (created_at = $5 AND id < $4)) \
         ORDER BY created_at DESC, id DESC LIMIT $6",
    )
    .bind(owner_id)
    .bind(thread_id)
    .bind(claimed.id)
    .bind(message_id)
    .bind(source_created_at)
    .bind(HISTORY_LIMIT as i64)
    .fetch_all(pool)
    .await?;
    let mut history: Vec<HistoryMessage> = rows
        .into_iter()
        .map(|(role, text)| HistoryMessage { role, text })
        .collect();
    history.reverse();

    let owner_message_count: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM messages WHERE owner_id = $1 AND turn_id = $2 AND role = 'user'",
    )
    .bind(owner_id)
    .bind(claimed.id)
    .fetch_one(pool)
    .await?;

    Ok(Some(TurnContext {
        turn_id: claimed.id,
        thread_id,
        session_id,
        fence_token,
        history,
        user_text,
        owner_message_count: usize::try_from(owner_message_count.0).unwrap_or(0),
        retry_count,
    }))
}

/// One-transaction fenced terminal settle (plan §2.2 item 5): only
/// while still `running` with the claimed fence; bumps the fence
/// again, clears the lease, inserts the terminal `turn_events` row
/// (`final`/`cancelled`), and inserts at most one assistant row under
/// a deterministic stream id (`assistant:{turn_id}` on success,
/// `failure:{turn_id}` on failure — the only prior local convention;
/// plan pin 9). Returns `false` with no writes when fenced out.
pub async fn settle_turn(
    pool: &PgPool,
    owner_id: &str,
    claimed: &ClaimedTurn,
    status: &str,
    error_text: Option<&str>,
    assistant_text: Option<&str>,
) -> Result<bool, sqlx::Error> {
    let settle_status = match status {
        "succeeded" => SettleStatus::Succeeded,
        "failed" => SettleStatus::Failed,
        "cancelled" => SettleStatus::Cancelled,
        _ => return Ok(false),
    };
    let (event_type, summary) =
        terminal_turn_event(settle_status).expect("terminal statuses have turn events");

    let mut tx = pool.begin().await?;
    let updated: Option<(Uuid,)> = sqlx::query_as(
        "UPDATE turns SET status = $1, error = $2, finished_at = now(), \
         lease_expires_at = NULL, fence_token = fence_token + 1 \
         WHERE id = $3 AND owner_id = $4 AND status = 'running' AND fence_token = $5 \
         RETURNING id",
    )
    .bind(status)
    .bind(error_text)
    .bind(claimed.id)
    .bind(owner_id)
    .bind(claimed.fence_token)
    .fetch_optional(tx.as_mut())
    .await?;
    if updated.is_none() {
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query("INSERT INTO turn_events(id, turn_id, type, summary) VALUES($1, $2, $3, $4)")
        .bind(Uuid::new_v4())
        .bind(claimed.id)
        .bind(event_type)
        .bind(summary)
        .execute(tx.as_mut())
        .await?;

    if let Some(text) = assistant_text {
        let stream_id = match status {
            "failed" => format!("failure:{}", claimed.id),
            "succeeded" => format!("assistant:{}", claimed.id),
            _ => String::new(),
        };
        if !stream_id.is_empty() {
            let exists: (bool,) = sqlx::query_as(
                "SELECT EXISTS(SELECT 1 FROM messages WHERE owner_id = $1 AND stream_id = $2)",
            )
            .bind(owner_id)
            .bind(&stream_id)
            .fetch_one(tx.as_mut())
            .await?;
            if !exists.0 {
                sqlx::query(
                    "INSERT INTO messages(id, owner_id, role, text, thread_id, turn_id, stream_id) \
                     VALUES($1, $2, 'assistant', $3, $4, $5, $6)",
                )
                .bind(Uuid::new_v4())
                .bind(owner_id)
                .bind(text)
                .bind(claimed.thread_id)
                .bind(claimed.id)
                .bind(&stream_id)
                .execute(tx.as_mut())
                .await?;
            }
        }
    }
    tx.commit().await?;
    Ok(true)
}

/// Machine-readable `turns.error` for a classified model failure:
/// the upstream kind spelling plus the HTTP status when present.
fn failure_error_text(failure: Option<nod_ports::ModelFailure>) -> String {
    match failure {
        Some(failure) => match failure.status {
            Some(status) => format!("{} ({status})", failure.kind.as_str()),
            None => failure.kind.as_str().to_string(),
        },
        None => ModelFailureKind::Unknown.as_str().to_string(),
    }
}

/// Lease heartbeat for one executing turn: renews `lease_expires_at`
/// every 20 s only while the fence still matches; on fence loss it
/// cancels `lease_lost` so the executor settles interrupted instead
/// of racing a newer owner of the turn.
async fn lease_heartbeat(
    pool: PgPool,
    owner_id: String,
    turn_id: Uuid,
    fence_token: i32,
    lease_lost: CancellationToken,
    done: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = done.cancelled() => return,
            _ = tokio::time::sleep(LEASE_HEARTBEAT_INTERVAL) => {}
        }
        let renewed = sqlx::query(
            "UPDATE turns SET lease_expires_at = now() + interval '60 seconds' \
             WHERE id = $1 AND owner_id = $2 AND status = 'running' AND fence_token = $3",
        )
        .bind(turn_id)
        .bind(&owner_id)
        .bind(fence_token)
        .execute(&pool)
        .await;
        match renewed {
            Ok(result) if result.rows_affected() > 0 => {}
            _ => {
                lease_lost.cancel();
                return;
            }
        }
    }
}

/// Execute one claimed turn through the real runtime (plan §2.2
/// item 5): registers the turn, inserts the fenced `started` event,
/// heartbeats the lease, runs the executor against `agent`, and
/// settles per the plan's outcome rules (§2.3) — including the one
/// read-only retry requeue with its delayed wake. `agent=None` takes
/// the fail-closed placeholder path. Publishes `refresh()` after a
/// settle or requeue (Slice 1 is refresh-only delivery, plan §3.2).
#[allow(clippy::too_many_arguments)]
pub async fn execute_claimed(
    pool: &PgPool,
    owner_id: &str,
    claimed: &ClaimedTurn,
    agent: Option<Arc<dyn Agent>>,
    registry: &TurnRegistry,
    events: &EventBus,
    wake: &Arc<Notify>,
    shutdown: &Arc<AtomicBool>,
) -> Result<ExecuteOutcome, sqlx::Error> {
    let cancel = registry.register(claimed.id, claimed.thread_id, claimed.fence_token);
    let outcome = execute_claimed_registered(
        pool, owner_id, claimed, agent, cancel, events, wake, shutdown,
    )
    .await;
    registry.unregister(claimed.id, claimed.fence_token);
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn execute_claimed_registered(
    pool: &PgPool,
    owner_id: &str,
    claimed: &ClaimedTurn,
    agent: Option<Arc<dyn Agent>>,
    cancel: CancellationToken,
    events: &EventBus,
    wake: &Arc<Notify>,
    shutdown: &Arc<AtomicBool>,
) -> Result<ExecuteOutcome, sqlx::Error> {
    let Some(ctx) = load_turn_context(pool, owner_id, claimed).await? else {
        return Ok(ExecuteOutcome::default());
    };

    // Fenced `started` row: written only while this claim still owns
    // the running turn.
    let started = sqlx::query(
        "INSERT INTO turn_events(id, turn_id, type, summary) \
         SELECT $1, $2, $3, $3 WHERE EXISTS( \
           SELECT 1 FROM turns WHERE id = $2 AND owner_id = $4 \
             AND status = 'running' AND fence_token = $5)",
    )
    .bind(Uuid::new_v4())
    .bind(claimed.id)
    .bind(nod_runtime::executor::TURN_EVENT_STARTED)
    .bind(owner_id)
    .bind(claimed.fence_token)
    .execute(pool)
    .await?;
    if started.rows_affected() == 0 {
        return Ok(ExecuteOutcome::default());
    }

    let Some(agent) = agent else {
        let settled = settle_turn(
            pool,
            owner_id,
            claimed,
            "failed",
            Some(AGENT_UNAVAILABLE_TEXT),
            Some(AGENT_UNAVAILABLE_TEXT),
        )
        .await?;
        if settled {
            events.refresh();
        }
        return Ok(ExecuteOutcome {
            settled,
            requeued: false,
        });
    };

    let lease_lost = CancellationToken::new();
    let heartbeat_done = CancellationToken::new();
    let heartbeat = tokio::spawn(lease_heartbeat(
        pool.clone(),
        owner_id.to_string(),
        claimed.id,
        claimed.fence_token,
        lease_lost.clone(),
        heartbeat_done.clone(),
    ));
    let plan = TurnExecutor::default()
        .execute(agent.as_ref(), &ctx, cancel, Some(lease_lost))
        .await;
    heartbeat_done.cancel();
    heartbeat.abort();
    let _ = heartbeat.await;

    let failure = plan.failure;
    let mut outcome = ExecuteOutcome::default();
    match plan.status {
        SettleStatus::Succeeded => {
            let text = plan.assistant_text.unwrap_or_default();
            outcome.settled = settle_turn(
                pool,
                owner_id,
                claimed,
                "succeeded",
                None,
                Some(text.as_str()),
            )
            .await?;
        }
        SettleStatus::Cancelled => {
            outcome.settled = settle_turn(pool, owner_id, claimed, "cancelled", None, None).await?;
        }
        SettleStatus::Interrupted => {
            outcome.settled = settle_turn(
                pool,
                owner_id,
                claimed,
                "failed",
                Some(INTERRUPTED_TEXT),
                Some(interruption_text(false, false)),
            )
            .await?;
        }
        SettleStatus::Failed => {
            let error_text = failure_error_text(failure);
            outcome.settled = settle_turn(
                pool,
                owner_id,
                claimed,
                "failed",
                Some(error_text.as_str()),
                Some(MODEL_FAILURE_TEXT),
            )
            .await?;
        }
        SettleStatus::Retry => {
            let kind = failure.map_or(ModelFailureKind::Unknown, |f| f.kind);
            let retry_allowed = read_only_retry_allowed(
                FailureClass::Model,
                Some(kind.as_str()),
                false,
                false,
                ctx.owner_message_count,
                ctx.retry_count,
                kind == ModelFailureKind::ContextTooLarge,
                kind == ModelFailureKind::OutputLimit,
                false,
            );
            let mut requeued_at = None;
            if retry_allowed {
                requeued_at = requeue_read_only_retry(
                    pool,
                    owner_id,
                    ctx.thread_id,
                    ctx.turn_id,
                    Some(claimed.fence_token),
                    &failure_error_text(failure),
                )
                .await?;
            }
            match requeued_at {
                Some(at) => {
                    schedule_delayed_wake(at, wake.clone(), shutdown.clone());
                    outcome.requeued = true;
                }
                None => {
                    let error_text = failure_error_text(failure);
                    outcome.settled = settle_turn(
                        pool,
                        owner_id,
                        claimed,
                        "failed",
                        Some(error_text.as_str()),
                        Some(MODEL_FAILURE_TEXT),
                    )
                    .await?;
                }
            }
        }
    }
    if outcome.settled || outcome.requeued {
        events.refresh();
    }
    Ok(outcome)
}

/// Cancel queued/running/waiting turns for the active thread
/// (upstream `stopThread` DB half).
pub async fn stop_thread(pool: &PgPool, owner_id: &str) -> Result<u64, sqlx::Error> {
    stop_thread_with_registry(pool, owner_id, None).await
}

/// `stop_thread` plus the registry half (plan §2.2 item 4): after the
/// DB cancel commits, every registered executor token for the thread
/// is cancelled so an in-process model call aborts instead of
/// finishing into a fenced-out settle. DB-first ordering matters:
/// the fence bump guarantees the executor can never write even if
/// its provider call returns late.
pub async fn stop_thread_with_registry(
    pool: &PgPool,
    owner_id: &str,
    registry: Option<&TurnRegistry>,
) -> Result<u64, sqlx::Error> {
    let thread_id = active_thread(pool, owner_id).await?;
    let mut tx = pool.begin().await?;
    lock_thread(&mut tx, owner_id).await?;
    let result = sqlx::query(
        "UPDATE turns SET status = 'cancelled', finished_at = now(), lease_expires_at = NULL, \
         fence_token = fence_token + 1 \
         WHERE owner_id = $1 AND thread_id = $2 AND status IN ('queued', 'running', 'waiting')",
    )
    .bind(owner_id)
    .bind(thread_id)
    .execute(tx.as_mut())
    .await?;
    tx.commit().await?;
    if let Some(registry) = registry {
        registry.cancel_thread(thread_id);
    }
    Ok(result.rows_affected())
}

pub const INTERRUPTED_TEXT: &str = "Interrupted.";

/// Upstream `interruption(paused, desktop)` reason texts (thread.ts:1633).
pub fn interruption_text(paused_in_process: bool, desktop: bool) -> &'static str {
    if !paused_in_process {
        "It stopped partway because Nod was closed or restarted while it was running"
    } else if desktop {
        "It stopped partway because Nod was paused for more than a minute, usually because this computer went to sleep"
    } else {
        "It stopped partway because Nod was paused for more than a minute"
    }
}

/// Fail a running turn exactly once (upstream `failTurn` DB half):
/// thread-locked, status-guarded, fence-bumping settlement plus at most
/// one user-visible failure message (deterministic `failure:{turnId}`
/// stream id). `only_expired` adds the lease-expiry predicate used by
/// the sweep. Returns false when the turn was already settled.
pub async fn fail_turn(
    pool: &PgPool,
    owner_id: &str,
    turn_id: Uuid,
    error_text: &str,
    message_text: &str,
    only_expired: bool,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_thread(&mut tx, owner_id).await?;
    let row: Option<(Uuid,)> = sqlx::query_as(
        "SELECT u.id FROM turns u \
         WHERE u.id = $1 AND u.owner_id = $2 AND u.status = 'running' \
           AND (NOT $3 OR (u.lease_expires_at IS NOT NULL AND u.lease_expires_at <= now())) \
         FOR UPDATE",
    )
    .bind(turn_id)
    .bind(owner_id)
    .bind(only_expired)
    .fetch_optional(tx.as_mut())
    .await?;
    let Some((settled_id,)) = row else {
        tx.commit().await?;
        return Ok(false);
    };
    let thread_id: (Uuid,) = sqlx::query_as("SELECT thread_id FROM turns WHERE id = $1")
        .bind(settled_id)
        .fetch_one(tx.as_mut())
        .await?;
    sqlx::query(
        "UPDATE turns SET status = 'failed', error = $1, finished_at = now(), \
         lease_expires_at = NULL, fence_token = fence_token + 1 \
         WHERE id = $2 AND owner_id = $3",
    )
    .bind(error_text)
    .bind(settled_id)
    .bind(owner_id)
    .execute(tx.as_mut())
    .await?;
    sqlx::query(
        "INSERT INTO turn_events(id, turn_id, type, summary) VALUES($1, $2, 'final', 'failed')",
    )
    .bind(Uuid::new_v4())
    .bind(settled_id)
    .execute(tx.as_mut())
    .await?;
    let stream_id = format!("failure:{settled_id}");
    let exists: (bool,) = sqlx::query_as(
        "SELECT EXISTS(SELECT 1 FROM messages WHERE owner_id = $1 AND stream_id = $2)",
    )
    .bind(owner_id)
    .bind(&stream_id)
    .fetch_one(tx.as_mut())
    .await?;
    if !exists.0 {
        sqlx::query(
            "INSERT INTO messages(id, owner_id, role, text, thread_id, turn_id, stream_id) \
             VALUES($1, $2, 'assistant', $3, $4, $5, $6)",
        )
        .bind(Uuid::new_v4())
        .bind(owner_id)
        .bind(message_text)
        .bind(thread_id.0)
        .bind(settled_id)
        .bind(&stream_id)
        .execute(tx.as_mut())
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Startup: every still-`running` turn is stranded by definition
/// (upstream `startThreadWorkers`, thread.ts:1932-1940). Fails each
/// with the closed/restarted interruption cause, sequentially.
pub async fn fail_stranded_at_startup(pool: &PgPool, owner_id: &str) -> Result<u64, sqlx::Error> {
    let stranded: Vec<(Uuid,)> =
        sqlx::query_as("SELECT id FROM turns WHERE owner_id = $1 AND status = 'running'")
            .bind(owner_id)
            .fetch_all(pool)
            .await?;
    let mut failed = 0;
    for (turn_id,) in stranded {
        if fail_turn(
            pool,
            owner_id,
            turn_id,
            INTERRUPTED_TEXT,
            interruption_text(false, false),
            false,
        )
        .await?
        {
            failed += 1;
        }
    }
    Ok(failed)
}

/// Lease sweep (upstream `sweepExpiredTurns`, thread.ts:1994-2024).
/// Live in-process executors (with a matching fence, snapshot from
/// the turn registry by `run_sweep_loop`) renew their lease; everyone
/// else expired is failed as interrupted with the paused or
/// closed/restarted cause depending on local presence.
pub async fn sweep_expired_turns(
    pool: &PgPool,
    owner_id: &str,
    desktop: bool,
    live_fences: &std::collections::HashMap<Uuid, i32>,
) -> Result<u64, sqlx::Error> {
    let expired: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM turns WHERE owner_id = $1 AND status = 'running' \
           AND lease_expires_at IS NOT NULL AND lease_expires_at <= now()",
    )
    .bind(owner_id)
    .fetch_all(pool)
    .await?;
    let mut swept = 0;
    for (turn_id,) in expired {
        if let Some(fence_token) = live_fences.get(&turn_id) {
            let renewed = sqlx::query(
                "UPDATE turns SET lease_expires_at = now() + interval '60 seconds' \
                 WHERE id = $1 AND owner_id = $2 AND status = 'running' AND fence_token = $3",
            )
            .bind(turn_id)
            .bind(owner_id)
            .bind(fence_token)
            .execute(pool)
            .await?;
            if renewed.rows_affected() > 0 {
                continue;
            }
        }
        let paused = live_fences.contains_key(&turn_id);
        if fail_turn(
            pool,
            owner_id,
            turn_id,
            INTERRUPTED_TEXT,
            interruption_text(paused, desktop),
            true,
        )
        .await?
        {
            swept += 1;
        }
    }
    Ok(swept)
}

/// Reconcile due queued turns whose drain wake was lost (upstream
/// `reconcileQueuedTurns`, thread.ts:2026-2043). Returns thread ids
/// needing a wake.
pub async fn reconcile_queued_turns(
    pool: &PgPool,
    owner_id: &str,
) -> Result<Vec<Uuid>, sqlx::Error> {
    let rows: Vec<(Uuid,)> = sqlx::query_as(
        "SELECT DISTINCT u.thread_id FROM turns u JOIN threads th ON th.id = u.thread_id \
         WHERE u.owner_id = $1 AND th.archived_at IS NULL AND u.status = 'queued' \
           AND (u.start_after IS NULL OR u.start_after <= now()) \
           AND NOT EXISTS (SELECT 1 FROM turns r WHERE r.owner_id = u.owner_id AND r.thread_id = u.thread_id \
             AND r.session_id = u.session_id AND r.status = 'running') \
           AND NOT EXISTS (SELECT 1 FROM turns f WHERE f.owner_id = u.owner_id \
             AND f.session_id = u.session_id AND f.status = 'queued' AND f.start_after > now())",
    )
    .bind(owner_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

/// Failure class for the read-only retry gate (thread.ts:3519-3542).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    Offline,
    Model,
    Unknown,
}

/// The exact read-only retry predicate (thread.ts:3554-3564): one
/// automatic re-run after 2 s, only for provably side-effect-free
/// failures. `owner_message_count` is the RAW consumed-message count
/// including duplicates, matching upstream.
#[allow(clippy::too_many_arguments)]
pub fn read_only_retry_allowed(
    failure: FailureClass,
    model_failure_kind: Option<&str>,
    reply_committed: bool,
    task_started: bool,
    owner_message_count: usize,
    retry_count: i32,
    is_context_limit: bool,
    is_output_limit: bool,
    model_output: bool,
) -> bool {
    let transient = failure == FailureClass::Offline
        || (failure == FailureClass::Model
            && matches!(
                model_failure_kind,
                Some("rate_limited" | "timeout" | "unavailable")
            ));
    transient
        && !reply_committed
        && !task_started
        && owner_message_count <= 1
        && !is_context_limit
        && !is_output_limit
        && !model_output
        && retry_count < 1
}

/// Requeue transaction for the one read-only retry (thread.ts:3574-3600).
/// Verifies the whole turn chain is side-effect-free inside the same
/// transaction, then re-queues with `start_after = now + 2s` and a
/// `retry` turn event. Returns the retry time when requeued (caller
/// schedules the delayed wake after commit), `None` when refused.
pub async fn requeue_read_only_retry(
    pool: &PgPool,
    owner_id: &str,
    thread_id: Uuid,
    turn_id: Uuid,
    fence_token: Option<i32>,
    text: &str,
) -> Result<Option<OffsetDateTime>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    lock_thread(&mut tx, owner_id).await?;
    let active: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM threads WHERE owner_id = $1 AND archived_at IS NULL")
            .bind(owner_id)
            .fetch_optional(tx.as_mut())
            .await?;
    if active.map(|(id,)| id) != Some(thread_id) {
        tx.commit().await?;
        return Ok(None);
    }
    let safe: Option<(Uuid,)> = sqlx::query_as(
        "WITH RECURSIVE chain(id, next, thread_id) AS ( \
           SELECT u.id, u.parent_turn_id, u.thread_id FROM turns u \
           WHERE u.id = $1 AND u.owner_id = $2 AND u.thread_id = $3 \
           UNION SELECT u.id, u.parent_turn_id, u.thread_id FROM turns u \
             JOIN chain c ON u.id = c.next AND u.owner_id = $2 AND u.thread_id = c.thread_id) \
         SELECT u.id FROM turns u \
         WHERE u.id = $1 AND u.owner_id = $2 AND u.status = 'running' \
           AND ($4::integer IS NULL OR u.fence_token = $4) \
           AND u.outside_action_at IS NULL \
           AND NOT EXISTS (SELECT 1 FROM turns x JOIN chain c ON c.id = x.id WHERE x.outside_action_at IS NOT NULL) \
           AND NOT EXISTS (SELECT 1 FROM approvals a JOIN chain c ON c.id IN (a.turn_id, a.execution_turn_id) \
             WHERE a.owner_id = u.owner_id AND a.status IN ('confirmed','executing','uncertain','completed')) \
           AND NOT EXISTS (SELECT 1 FROM tasks t WHERE t.owner_id = u.owner_id AND t.turn_id = u.id) \
         FOR UPDATE",
    )
    .bind(turn_id)
    .bind(owner_id)
    .bind(thread_id)
    .bind(fence_token)
    .fetch_optional(tx.as_mut())
    .await?;
    if safe.is_none() {
        tx.commit().await?;
        return Ok(None);
    }
    let retry_at = OffsetDateTime::now_utc() + time::Duration::milliseconds(2_000);
    sqlx::query(
        "UPDATE turns SET status = 'queued', retry_count = retry_count + 1, started_at = NULL, \
         lease_expires_at = NULL, fence_token = fence_token + 1, start_after = $3 \
         WHERE id = $1 AND owner_id = $2",
    )
    .bind(turn_id)
    .bind(owner_id)
    .bind(retry_at)
    .execute(tx.as_mut())
    .await?;
    sqlx::query("INSERT INTO turn_events(id, turn_id, type, summary) VALUES($1, $2, 'retry', $3)")
        .bind(Uuid::new_v4())
        .bind(turn_id)
        .bind(format!("Retrying after transient failure: {text}"))
        .execute(tx.as_mut())
        .await?;
    tx.commit().await?;
    Ok(Some(retry_at))
}

/// Delayed wake (upstream `scheduleDelayedWake`): wakes beyond 10 s get
/// no timer (the 5-minute reconcile is their safety net). The
/// per-thread timer-replacement map is deferred work (Slice 2);
/// wakes here are idempotent claim nudges.
pub fn schedule_delayed_wake(at: OffsetDateTime, wake: Arc<Notify>, shutdown: Arc<AtomicBool>) {
    let delay = at - OffsetDateTime::now_utc();
    if delay > time::Duration::seconds(10) {
        return; // beyond the cap: reconcile will pick it up
    }
    let delay = if delay < time::Duration::ZERO {
        time::Duration::ZERO
    } else {
        delay
    } + time::Duration::milliseconds(15);
    tokio::spawn(async move {
        let millis = u64::try_from(delay.whole_milliseconds()).unwrap_or(0);
        tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
        if !shutdown.load(Ordering::SeqCst) {
            wake.notify_waiters();
        }
    });
}

/// Sweep driver (upstream pg-boss `heartbeat` cron): every 5 minutes,
/// skipping the immediate first tick to match first-fire latency.
/// Each tick: sweep expired leases, then reconcile queued turns;
/// errors are isolated per phase exactly like `sweepTurns`.
pub async fn run_sweep_loop(
    pool: PgPool,
    owner_id: String,
    desktop: bool,
    events: EventBus,
    wake: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
    registry: Arc<TurnRegistry>,
) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(300));
    interval.tick().await; // skip immediate tick (upstream first fire <=5 min)
    loop {
        interval.tick().await;
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        let live_fences = registry.live_fences();
        match sweep_expired_turns(&pool, &owner_id, desktop, &live_fences).await {
            Ok(swept) if swept > 0 => events.refresh(),
            Ok(_) => {}
            Err(error) => tracing::error!(
                event = "turn_lease_sweep",
                error = %error,
                "turn lease sweep failed"
            ),
        }
        match reconcile_queued_turns(&pool, &owner_id).await {
            Ok(thread_ids) if !thread_ids.is_empty() => wake.notify_waiters(),
            Ok(_) => {}
            Err(error) => tracing::error!(
                event = "thread_drain_failed",
                error = %error,
                "queued-turn reconcile failed"
            ),
        }
    }
}

/// Drain worker loop: claim per the bounded rule, execute through
/// the real runtime (`execute_claimed` publishes `refresh()` after
/// settle/requeue). Polls every 500 ms (upstream pg-boss polling
/// interval) and wakes immediately on intake notification. The agent
/// is resolved per claimed turn through `agent_factory`; `None` is
/// the unconfigured fail-closed path. Each claimed turn executes in
/// its own task; the claim rule bounds concurrency to one running
/// turn per session.
pub async fn run_worker(
    pool: PgPool,
    owner_id: String,
    events: EventBus,
    wake: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
    registry: Arc<TurnRegistry>,
    agent_factory: AgentFactory,
) {
    // Startup (upstream startThreadWorkers): fail stranded running
    // turns first, then claim. Errors are logged with cause, never
    // swallowed silently; the loop keeps serving other turns.
    match fail_stranded_at_startup(&pool, &owner_id).await {
        Ok(failed) if failed > 0 => {
            tracing::warn!(failed, "failed stranded running turns at startup");
            events.refresh();
        }
        Ok(_) => {}
        Err(error) => tracing::error!(
            event = "stranded_turn_startup_failed",
            error = %error,
            "startup stranded-turn failure failed"
        ),
    }
    loop {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        match active_thread(&pool, &owner_id).await {
            Ok(thread_id) => match claim_turns(&pool, &owner_id, thread_id).await {
                Ok(claimed) if !claimed.is_empty() => {
                    // One task per claimed turn: a slow model call in
                    // one session must not block other sessions'
                    // turns. The claim rule still bounds concurrency
                    // to one running turn per session.
                    for turn in claimed {
                        let agent = agent_factory();
                        let task_pool = pool.clone();
                        let task_owner = owner_id.clone();
                        let task_events = events.clone();
                        let task_wake = wake.clone();
                        let task_shutdown = shutdown.clone();
                        let task_registry = registry.clone();
                        tokio::spawn(async move {
                            if let Err(error) = execute_claimed(
                                &task_pool,
                                &task_owner,
                                &turn,
                                agent,
                                task_registry.as_ref(),
                                &task_events,
                                &task_wake,
                                &task_shutdown,
                            )
                            .await
                            {
                                tracing::error!(
                                    event = "turn_execution_failed",
                                    turn_id = %turn.id,
                                    error = %error,
                                    "turn execution failed"
                                );
                            }
                        });
                    }
                    continue;
                }
                Ok(_) => {}
                Err(error) => tracing::error!(
                    event = "turn_claim_failed",
                    error = %error,
                    "turn claim failed"
                ),
            },
            Err(error) => tracing::error!(
                event = "thread_lookup_failed",
                error = %error,
                "thread lookup failed"
            ),
        }
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interruption_texts_match_upstream() {
        assert_eq!(
            interruption_text(false, false),
            "It stopped partway because Nod was closed or restarted while it was running"
        );
        assert_eq!(
            interruption_text(true, true),
            "It stopped partway because Nod was paused for more than a minute, usually because this computer went to sleep"
        );
        assert_eq!(
            interruption_text(true, false),
            "It stopped partway because Nod was paused for more than a minute"
        );
    }

    #[test]
    fn retry_gate_allows_only_provably_read_only_transients() {
        let base = |failure, kind| {
            read_only_retry_allowed(failure, kind, false, false, 1, 0, false, false, false)
        };
        assert!(base(FailureClass::Offline, None));
        assert!(base(FailureClass::Model, Some("rate_limited")));
        assert!(base(FailureClass::Model, Some("timeout")));
        assert!(base(FailureClass::Model, Some("unavailable")));
        assert!(!base(FailureClass::Model, Some("context_too_large")));
        assert!(!base(FailureClass::Unknown, None));
        // Side effects committed: never retry.
        assert!(!read_only_retry_allowed(
            FailureClass::Offline,
            None,
            true,
            false,
            1,
            0,
            false,
            false,
            false
        ));
        assert!(!read_only_retry_allowed(
            FailureClass::Offline,
            None,
            false,
            true,
            1,
            0,
            false,
            false,
            false
        ));
        // Second owner message consumed: never retry.
        assert!(!read_only_retry_allowed(
            FailureClass::Offline,
            None,
            false,
            false,
            2,
            0,
            false,
            false,
            false
        ));
        // Already retried once: never again.
        assert!(!read_only_retry_allowed(
            FailureClass::Offline,
            None,
            false,
            false,
            1,
            1,
            false,
            false,
            false
        ));
        // Context/output limits and model-output failures: never retry.
        assert!(!read_only_retry_allowed(
            FailureClass::Model,
            Some("timeout"),
            false,
            false,
            1,
            0,
            true,
            false,
            false
        ));
        assert!(!read_only_retry_allowed(
            FailureClass::Model,
            Some("timeout"),
            false,
            false,
            1,
            0,
            false,
            true,
            false
        ));
        assert!(!read_only_retry_allowed(
            FailureClass::Model,
            Some("timeout"),
            false,
            false,
            1,
            0,
            false,
            false,
            true
        ));
    }
}
