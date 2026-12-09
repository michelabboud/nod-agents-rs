//! Thread/turn core (port of `src/server/thread.ts` Phase 1a slice):
//! transactional intake, the bounded claim rule, the fenced settlement
//! stub, stop, and the worker loop.
//!
//! Semantics replicated from upstream (verified against `thread.ts`):
//! one active thread per owner; intake under the `thread:{owner}` lock
//! with idempotent replay; burst coalescing via `start_after`; claim of
//! at most one queued turn per session where any future-queued turn
//! blocks its whole session; lease 60 s with `fence_token` incremented
//! on claim and again on settle. Execution itself is still the Phase 4
//! agent runtime: claimed turns currently settle as failed with an
//! explicit "runtime not yet ported" message — visible to the owner,
//! never a silent fake success.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::events::EventBus;

pub const AGENT_UNAVAILABLE_TEXT: &str = "The agent runtime is not available in this build yet (Rust migration, Phase 4). Your message was saved and no actions were taken.";

#[derive(Debug, Error)]
pub enum IntakeError {
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    BadRequest(String),
    #[error("database operation failed: {0}")]
    Db(#[from] sqlx::Error),
}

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
    pub id: Uuid,
    pub role: String,
    pub text: String,
    pub turn_id: Option<Uuid>,
    pub created_at: String,
}

async fn lock_thread(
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

async fn active_thread_tx(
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
    Ok(rows
        .into_iter()
        .rev()
        .map(|(id, role, text, turn_id, created_at)| MessageView {
            id,
            role,
            text,
            turn_id,
            created_at: created_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
        })
        .collect())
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

/// Settle a claimed turn as failed with the Phase-4 placeholder message.
/// Fenced exactly like upstream settlement: only while still `running`
/// with the claimed fence token; bumps the fence again so the finished
/// executor can never write afterwards. Returns false when fenced out.
pub async fn execute_claimed_stub(
    pool: &PgPool,
    owner_id: &str,
    claimed: &ClaimedTurn,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let updated: Option<(Uuid,)> = sqlx::query_as(
        "UPDATE turns SET status = 'failed', error = $1, finished_at = now(), \
         lease_expires_at = NULL, fence_token = fence_token + 1 \
         WHERE id = $2 AND owner_id = $3 AND status = 'running' AND fence_token = $4 \
         RETURNING id",
    )
    .bind(AGENT_UNAVAILABLE_TEXT)
    .bind(claimed.id)
    .bind(owner_id)
    .bind(claimed.fence_token)
    .fetch_optional(tx.as_mut())
    .await?;
    if updated.is_none() {
        tx.commit().await?;
        return Ok(false);
    }
    sqlx::query(
        "INSERT INTO turn_events(id, turn_id, type, summary) VALUES($1, $2, 'final', 'failed')",
    )
    .bind(Uuid::new_v4())
    .bind(claimed.id)
    .execute(tx.as_mut())
    .await?;

    let stream_id = format!("failure:{}", claimed.id);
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
        .bind(AGENT_UNAVAILABLE_TEXT)
        .bind(claimed.thread_id)
        .bind(claimed.id)
        .bind(&stream_id)
        .execute(tx.as_mut())
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Cancel queued/running/waiting turns for the active thread
/// (upstream `stopThread` DB half; in-process abort lands with the
/// Phase 4 executor registry).
pub async fn stop_thread(pool: &PgPool, owner_id: &str) -> Result<u64, sqlx::Error> {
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
    Ok(result.rows_affected())
}

/// Drain worker loop: claim per the bounded rule, settle through the
/// stub executor, refresh clients. Polls every 500 ms (upstream pg-boss
/// polling interval) and wakes immediately on intake notification.
pub async fn run_worker(
    pool: PgPool,
    owner_id: String,
    events: EventBus,
    wake: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
) {
    loop {
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        match active_thread(&pool, &owner_id).await {
            Ok(thread_id) => match claim_turns(&pool, &owner_id, thread_id).await {
                Ok(claimed) if !claimed.is_empty() => {
                    for turn in &claimed {
                        match execute_claimed_stub(&pool, &owner_id, turn).await {
                            Ok(_) => events.refresh(),
                            Err(error) => tracing::error!(
                                event = "turn_execution_failed",
                                turn_id = %turn.id,
                                error = %error,
                                "turn execution failed"
                            ),
                        }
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
