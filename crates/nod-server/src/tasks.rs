//! Tasks lifecycle service (port of upstream `src/server/tasks.ts`):
//! task records and their status projection, the agent task actions
//! (list/reply/stop/start/update/finish), reply delivery into task
//! sessions, due-check resumption with wake checks, settle/inherit
//! bookkeeping, chat commands, and the task HTTP routes.
//!
//! Everything that touches the live turn runtime — enqueueing turns,
//! cancelling them, inserting assistant messages, resuming turns,
//! thread wakes, chat clearing — is the injected [`TaskRuntime`]
//! port. Production wires [`ThreadTaskRuntime`] (Phase 4 Slice 2):
//! transactional enqueue with `(owner_id, source_id)` dedupe on the
//! caller's connection, registry-backed cancellation, fenced
//! assistant inserts. [`UnavailableTaskRuntime`] remains only so
//! fail-closed tests can assert the unavailable contract.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use async_trait::async_trait;
use nod_runtime::registry::TurnRegistry;
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, PgPool, Row};
use time::{Duration, OffsetDateTime};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::cron;
use crate::events::EventBus;
use crate::memory_tree;
use crate::schedules::{
    ScheduleAnalytics, ServiceError, ServiceResult, cancellation_lock, parse_model_selection,
};

pub use crate::schedules::ServiceError as TaskError;

#[derive(Debug, Clone)]
pub struct TurnRef {
    pub thread_id: Uuid,
    pub turn_id: Uuid,
    pub task_message_id: Option<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct EnqueueOptions {
    pub source: String,
    pub source_id: Option<String>,
    pub channel: Option<String>,
    pub channel_source_id: Option<String>,
    pub background: bool,
    pub session_id: Option<Uuid>,
    pub parent_turn_id: Option<Uuid>,
    pub proactive: bool,
    pub start_after: Option<OffsetDateTime>,
    /// Bot chat owning the turn (upstream `botId`): persisted to
    /// `turns.bot_id`; the session stays the caller's choice.
    pub bot_id: Option<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct CancelScope {
    pub session_id: Option<Uuid>,
    pub background: bool,
    /// Bot chat scope (upstream `botId`): only that bot's turns.
    pub bot_id: Option<Uuid>,
    /// Every chat in the thread (upstream `all: true`).
    pub all: bool,
}

#[derive(Debug, Clone)]
pub struct CancelledTask {
    pub title: String,
    pub session_id: Uuid,
}

#[derive(Debug, Clone, Default)]
pub struct CancelledTurns {
    pub tasks: Vec<CancelledTask>,
    pub ids: Vec<Uuid>,
    pub browsers: Vec<Uuid>,
}

#[async_trait]
pub trait TaskRuntime: Send + Sync {
    async fn enqueue_turn(
        &self,
        conn: &mut PgConnection,
        prompt: &str,
        options: &EnqueueOptions,
    ) -> ServiceResult<Uuid>;
    async fn cancel_turns(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
        scope: &CancelScope,
        actor: &str,
    ) -> ServiceResult<CancelledTurns>;
    async fn insert_assistant_message(
        &self,
        conn: &mut PgConnection,
        turn: &TurnRef,
        text: &str,
        reply_to: Option<Uuid>,
    ) -> ServiceResult<Uuid>;
    async fn resume_turn(
        &self,
        conn: &mut PgConnection,
        turn_id: Uuid,
        source_id: &str,
        prompt: &str,
        proactive: bool,
    ) -> ServiceResult<()>;
    async fn wake_thread_at(
        &self,
        conn: &mut PgConnection,
        at: OffsetDateTime,
    ) -> ServiceResult<()>;
    async fn clear_chat_context(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
    ) -> ServiceResult<()>;
    fn abort_turns(&self, _ids: &[Uuid]) {}
    async fn clear_browser(&self, _session_id: Uuid) -> ServiceResult<()> {
        Ok(())
    }
}

/// Test-only fail-closed runtime: every runtime action fails closed.
pub struct UnavailableTaskRuntime;

#[async_trait]
impl TaskRuntime for UnavailableTaskRuntime {
    async fn enqueue_turn(
        &self,
        _conn: &mut PgConnection,
        _prompt: &str,
        _options: &EnqueueOptions,
    ) -> ServiceResult<Uuid> {
        Err(ServiceError::unavailable_runtime())
    }
    async fn cancel_turns(
        &self,
        _conn: &mut PgConnection,
        _thread_id: Uuid,
        _scope: &CancelScope,
        _actor: &str,
    ) -> ServiceResult<CancelledTurns> {
        Err(ServiceError::unavailable_runtime())
    }
    async fn insert_assistant_message(
        &self,
        _conn: &mut PgConnection,
        _turn: &TurnRef,
        _text: &str,
        _reply_to: Option<Uuid>,
    ) -> ServiceResult<Uuid> {
        Err(ServiceError::unavailable_runtime())
    }
    async fn resume_turn(
        &self,
        _conn: &mut PgConnection,
        _turn_id: Uuid,
        _source_id: &str,
        _prompt: &str,
        _proactive: bool,
    ) -> ServiceResult<()> {
        Err(ServiceError::unavailable_runtime())
    }
    async fn wake_thread_at(
        &self,
        _conn: &mut PgConnection,
        _at: OffsetDateTime,
    ) -> ServiceResult<()> {
        Err(ServiceError::unavailable_runtime())
    }
    async fn clear_chat_context(
        &self,
        _conn: &mut PgConnection,
        _thread_id: Uuid,
    ) -> ServiceResult<()> {
        Err(ServiceError::unavailable_runtime())
    }
}

/// Channel validation (upstream `validateSource`, thread.ts:735):
/// `^[a-z][a-z0-9:_-]{0,79}$`.
fn channel_is_valid(channel: &str) -> bool {
    let mut chars = channel.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_lowercase()
        && channel.len() <= 80
        && chars
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, ':' | '_' | '-'))
}

/// `source_id` validation (upstream `validateSource`, thread.ts:733):
/// when present, non-blank and at most 500 characters.
fn validate_source_id(source_id: Option<&str>) -> ServiceResult<()> {
    if let Some(source_id) = source_id
        && (source_id.trim().is_empty() || source_id.chars().count() > 500)
    {
        return Err(ServiceError::bad_request("Invalid turn source identity."));
    }
    Ok(())
}

/// Channel with the upstream default (thread.ts:763): absent ⇒ `web`.
fn validated_channel(channel: Option<&str>) -> ServiceResult<String> {
    match channel {
        None => Ok("web".to_string()),
        Some(channel) if channel_is_valid(channel) => Ok(channel.to_string()),
        Some(_) => Err(ServiceError::bad_request("Invalid conversation channel.")),
    }
}

/// Session resolution (upstream thread.ts:743-750): a proactive turn
/// always lands on the thread's single observer session, overriding
/// any explicit session; otherwise the explicit session stands and
/// `None` lets the `turns_session()` trigger derive it.
fn resolve_session_id(
    proactive: bool,
    explicit: Option<Uuid>,
    observer: Option<Uuid>,
) -> Option<Uuid> {
    if proactive { observer } else { explicit }
}

/// Browser sessions to clear after a cancel (upstream thread.ts:
/// 1245-1252): distinct cancelled-turn and closed-task sessions,
/// minus the main chat session (`thread_id` itself).
fn browsers_of(thread_id: Uuid, cancelled: &[Uuid], task_sessions: &[Uuid]) -> Vec<Uuid> {
    let mut seen = HashSet::new();
    let mut browsers = Vec::new();
    for session in cancelled.iter().chain(task_sessions) {
        if *session != thread_id && seen.insert(*session) {
            browsers.push(*session);
        }
    }
    browsers
}

/// Whether the DB fence still matches the live in-process executor
/// registration for this turn (the fence source available to the
/// insert path: `TurnRef` carries no fence token).
fn live_fence_matches(registry: &TurnRegistry, turn_id: Uuid, db_fence: i32) -> bool {
    registry.live_fences().get(&turn_id) == Some(&db_fence)
}

/// Arm a delayed worker wake (upstream `scheduleDelayedWake` via
/// `thread::schedule_delayed_wake`): timers beyond 10 s get no timer
/// and rely on the 5-minute reconcile sweep plus the worker's 500 ms
/// poll, which claim due turns directly.
fn arm_delayed_wake(at: OffsetDateTime, wake: &Arc<Notify>, shutdown: &Arc<AtomicBool>) {
    crate::thread::schedule_delayed_wake(at, wake.clone(), shutdown.clone());
}

/// Thread lock + active-thread resolution on a caller-owned
/// connection (upstream `lockThread`, thread.ts:425-428; mirrors
/// `Tasks::lock_thread`). Re-locking inside a transaction that
/// already holds the thread lock is a no-op row lock.
async fn lock_active_thread(conn: &mut PgConnection, owner_id: &str) -> ServiceResult<Uuid> {
    let key = format!("thread:{owner_id}");
    loop {
        let found: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM nod_locks WHERE key=$1 FOR UPDATE")
                .bind(&key)
                .fetch_optional(&mut *conn)
                .await?;
        if found.is_some() {
            break;
        }
        sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(&key)
            .execute(&mut *conn)
            .await?;
    }
    let row: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL")
            .bind(owner_id)
            .fetch_optional(&mut *conn)
            .await?;
    if let Some((id,)) = row {
        return Ok(id);
    }
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO threads(id,owner_id) VALUES($1,$2) \
         ON CONFLICT (owner_id) WHERE archived_at IS NULL DO NOTHING",
    )
    .bind(id)
    .bind(owner_id)
    .execute(&mut *conn)
    .await?;
    let row: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL")
            .bind(owner_id)
            .fetch_optional(&mut *conn)
            .await?;
    row.map(|(id,)| id)
        .ok_or_else(|| ServiceError::internal("active thread unavailable"))
}

/// Production [`TaskRuntime`] (Phase 4 Slice 2): the thread-layer
/// halves of upstream `enqueueTurn` / `cancelTurns` / `resumeTurn` /
/// `wakeThreadAt` / `clearChatContext`, run on the caller's
/// connection so turn row + caller writes commit atomically.
///
/// Drain decision (pinned here, per plan §5.11): no `nod_jobs`
/// `thread-drain` row — there is no drain-job consumer; `run_worker`
/// polls `turns` every 500 ms and wakes on `Notify`. A successful
/// (non-replay) enqueue notifies immediately (pre-commit is safe:
/// the worker's claim blocks on the thread lock until the caller
/// commits, and the 500 ms poll covers a missed notify); a
/// `start_after` enqueue arms `schedule_delayed_wake` instead.
pub struct ThreadTaskRuntime {
    owner_id: String,
    registry: Arc<TurnRegistry>,
    wake: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
}

impl ThreadTaskRuntime {
    pub fn new(
        owner_id: impl Into<String>,
        registry: Arc<TurnRegistry>,
        wake: Arc<Notify>,
        shutdown: Arc<AtomicBool>,
    ) -> Self {
        Self {
            owner_id: owner_id.into(),
            registry,
            wake,
            shutdown,
        }
    }
}

#[async_trait]
impl TaskRuntime for ThreadTaskRuntime {
    async fn enqueue_turn(
        &self,
        conn: &mut PgConnection,
        prompt: &str,
        options: &EnqueueOptions,
    ) -> ServiceResult<Uuid> {
        if options.source.trim().is_empty() {
            return Err(ServiceError::bad_request("Invalid turn source."));
        }
        validate_source_id(options.source_id.as_deref())?;
        let channel = validated_channel(options.channel.as_deref())?;
        let thread_id = lock_active_thread(conn, &self.owner_id).await?;
        let observer = if options.proactive {
            let row: Option<(Uuid,)> = sqlx::query_as(
                "SELECT observer_session_id FROM threads WHERE id=$1 AND owner_id=$2",
            )
            .bind(thread_id)
            .bind(&self.owner_id)
            .fetch_optional(&mut *conn)
            .await?;
            Some(
                row.map(|(id,)| id)
                    .ok_or_else(|| ServiceError::internal("active thread unavailable"))?,
            )
        } else {
            None
        };
        let session_id = resolve_session_id(options.proactive, options.session_id, observer);
        // `background` is taken verbatim: the Rust field is already
        // resolved by callers (schedules/tasks set it explicitly;
        // resume copies the source turn), where upstream's
        // `Option<bool>` default (`source !== 'resume'`) has no
        // unset state to detect here. `proactive: false` maps to
        // SQL NULL so the COALESCE below inherits the parent turn's
        // flag, matching upstream's undefined case.
        let proactive: Option<bool> = options.proactive.then_some(true);
        let id = Uuid::new_v4();
        let inserted: Option<(Uuid,)> = sqlx::query_as(
            "INSERT INTO turns(id,owner_id,thread_id,source,source_id,prompt,channel,background,channel_source_id,session_id,parent_turn_id,proactive,start_after,bot_id) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,COALESCE($12,(SELECT proactive FROM turns WHERE id=$11 AND owner_id=$2),false),$13,$14) \
             ON CONFLICT (owner_id,source_id) WHERE source_id IS NOT NULL DO NOTHING RETURNING id",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(thread_id)
        .bind(&options.source)
        .bind(options.source_id.as_deref())
        .bind(prompt)
        .bind(&channel)
        .bind(options.background)
        .bind(options.channel_source_id.as_deref())
        .bind(session_id)
        .bind(options.parent_turn_id)
        .bind(proactive)
        .bind(options.start_after)
        .bind(options.bot_id)
        .fetch_optional(&mut *conn)
        .await?;
        match inserted {
            Some((id,)) => {
                match options.start_after {
                    Some(at) => arm_delayed_wake(at, &self.wake, &self.shutdown),
                    None => self.wake.notify_waiters(),
                }
                Ok(id)
            }
            // Replay on `(owner_id, source_id)`: return the existing
            // turn with no new drain wake (upstream thread.ts:772-778).
            None => {
                let row: Option<(Uuid,)> =
                    sqlx::query_as("SELECT id FROM turns WHERE owner_id=$1 AND source_id=$2")
                        .bind(&self.owner_id)
                        .bind(options.source_id.as_deref())
                        .fetch_optional(&mut *conn)
                        .await?;
                row.map(|(id,)| id)
                    .ok_or_else(|| ServiceError::internal("turn source conflict without row"))
            }
        }
    }

    async fn cancel_turns(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
        scope: &CancelScope,
        actor: &str,
    ) -> ServiceResult<CancelledTurns> {
        // `live` mirrors upstream thread.ts:1201: a waiting turn is
        // only live when no later same-session turn supersedes it
        // (same NOT EXISTS shape as `waiting_turn_sql`).
        let candidates: Vec<(Uuid, bool)> = sqlx::query_as(
            "SELECT u.id,(u.status<>'waiting' OR NOT EXISTS(SELECT 1 FROM turns newer \
               WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id \
                 AND newer.id<>u.id AND (newer.started_at>=u.started_at))) AS live \
             FROM turns u \
             WHERE u.thread_id=$1 AND u.owner_id=$2 AND ($3::uuid IS NULL OR u.session_id=$3) \
               AND (NOT $4 OR u.session_id<>$1) AND u.status IN ('queued','running','waiting')",
        )
        .bind(thread_id)
        .bind(&self.owner_id)
        .bind(scope.session_id)
        .bind(scope.background)
        .fetch_all(&mut *conn)
        .await?;
        // Registry abort now (pre-commit) and again post-commit via
        // `abort_turns` by callers — both idempotent; the DB fence
        // bump below protects writes either way.
        for (id, _) in &candidates {
            self.registry.cancel(*id);
        }
        let cancelled_rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
            "UPDATE turns SET status='cancelled',finished_at=now(),lease_expires_at=NULL, \
                    fence_token=fence_token+1 \
             WHERE thread_id=$1 AND owner_id=$2 AND ($3::uuid IS NULL OR session_id=$3) \
               AND (NOT $4 OR session_id<>$1) AND status IN ('queued','running','waiting') \
             RETURNING id,session_id",
        )
        .bind(thread_id)
        .bind(&self.owner_id)
        .bind(scope.session_id)
        .bind(scope.background)
        .fetch_all(&mut *conn)
        .await?;
        let ids: Vec<Uuid> = cancelled_rows.iter().map(|(id, _)| *id).collect();
        let cancelled_sessions: Vec<Uuid> =
            cancelled_rows.iter().map(|(_, session)| *session).collect();
        // Owner-initiated cancels withdraw the whole request by
        // default (upstream thread.ts:1212-1220 with the default
        // scope): live cancelled turns plus their same-session
        // parent chains, only where the chain's start turn carries
        // owner words. The Rust `CancelScope` has no withdraw flags,
        // so this is the one upstream-default behavior.
        if actor == "owner" {
            let stopped: HashSet<Uuid> = ids.iter().copied().collect();
            let live_ids: Vec<Uuid> = candidates
                .iter()
                .filter(|(id, live)| *live && stopped.contains(id))
                .map(|(id, _)| *id)
                .collect();
            if !live_ids.is_empty() {
                sqlx::query(
                    "WITH RECURSIVE line(id,parent,session_id,start) AS ( \
                       SELECT id,parent_turn_id,session_id,id FROM turns WHERE owner_id=$2 AND id=ANY($1::uuid[]) \
                       UNION \
                       SELECT p.id,p.parent_turn_id,p.session_id,l.start FROM line l \
                         JOIN turns p ON p.id=l.parent AND p.owner_id=$2 AND p.session_id=l.session_id) \
                     UPDATE turns t SET withdrawn=true FROM line l \
                     WHERE t.id=l.id AND EXISTS(SELECT 1 FROM line said JOIN turns c ON c.id=said.id \
                       WHERE said.start=l.start \
                         AND (c.message_id IS NOT NULL OR EXISTS(SELECT 1 FROM messages m \
                           WHERE m.owner_id=c.owner_id AND m.turn_id=c.id AND m.role='user')))",
                )
                .bind(&live_ids)
                .bind(&self.owner_id)
                .execute(&mut *conn)
                .await?;
            }
        }
        crate::thread::record_cancelled_turns(conn, &self.owner_id, &ids).await?;
        let task_id_rows: Vec<(Option<Uuid>,)> = sqlx::query_as(
            "SELECT DISTINCT task_id FROM turns \
             WHERE thread_id=$1 AND owner_id=$2 AND ($3::uuid IS NULL OR session_id=$3) \
               AND (NOT $4 OR session_id<>$1) AND task_id IS NOT NULL",
        )
        .bind(thread_id)
        .bind(&self.owner_id)
        .bind(scope.session_id)
        .bind(scope.background)
        .fetch_all(&mut *conn)
        .await?;
        let task_ids: Vec<Uuid> = task_id_rows.into_iter().filter_map(|(id,)| id).collect();
        let task_rows: Vec<(String, Uuid)> = if task_ids.is_empty() {
            Vec::new()
        } else {
            sqlx::query_as(
                "UPDATE tasks SET state='cancelled',closed_at=now(),updated_at=now() \
                 WHERE id=ANY($1::uuid[]) AND owner_id=$2 AND state='open' \
                 RETURNING title,session_id",
            )
            .bind(&task_ids)
            .bind(&self.owner_id)
            .fetch_all(&mut *conn)
            .await?
        };
        let task_sessions: Vec<Uuid> = task_rows.iter().map(|(_, session)| *session).collect();
        Ok(CancelledTurns {
            tasks: task_rows
                .into_iter()
                .map(|(title, session_id)| CancelledTask { title, session_id })
                .collect(),
            ids,
            browsers: browsers_of(thread_id, &cancelled_sessions, &task_sessions),
        })
    }

    async fn insert_assistant_message(
        &self,
        conn: &mut PgConnection,
        turn: &TurnRef,
        text: &str,
        reply_to: Option<Uuid>,
    ) -> ServiceResult<Uuid> {
        if text.trim().is_empty() {
            return Err(ServiceError::bad_request(
                "A message needs text, an attachment or a presentation.",
            ));
        }
        // Fence gate (upstream `withTurnLock`, thread.ts:438-471):
        // the turn row is locked, must be `running`, and its DB
        // fence must equal the live registry fence. An expired
        // lease under a matching registry fence is this process's
        // own executor — renew it like upstream does; anything else
        // is `turnStopped`.
        let row: Option<(String, i32, bool)> = sqlx::query_as(
            "SELECT u.status,u.fence_token,(u.lease_expires_at IS NOT NULL AND u.lease_expires_at<=now()) AS expired \
             FROM turns u JOIN threads th ON th.id=u.thread_id \
             WHERE u.id=$1 AND u.owner_id=$2 AND th.archived_at IS NULL FOR NO KEY UPDATE OF u",
        )
        .bind(turn.turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((status, fence_token, expired)) = row else {
            return Err(ServiceError::conflict("This turn is no longer active."));
        };
        if status != "running" || !live_fence_matches(&self.registry, turn.turn_id, fence_token) {
            return Err(ServiceError::conflict("This turn is no longer active."));
        }
        if expired {
            let renewed = sqlx::query(
                "UPDATE turns SET lease_expires_at=now()+interval '60 seconds' \
                 WHERE id=$1 AND owner_id=$2 AND status='running' AND fence_token=$3",
            )
            .bind(turn.turn_id)
            .bind(&self.owner_id)
            .bind(fence_token)
            .execute(&mut *conn)
            .await?;
            if renewed.rows_affected() == 0 {
                return Err(ServiceError::conflict("This turn is no longer active."));
            }
        }
        if let Some(reply_to) = reply_to {
            let target: Option<(i32,)> = sqlx::query_as(
                "SELECT 1 FROM messages WHERE id=$1 AND owner_id=$2 AND thread_id=$3 AND hidden_at IS NULL",
            )
            .bind(reply_to)
            .bind(&self.owner_id)
            .bind(turn.thread_id)
            .fetch_optional(&mut *conn)
            .await?;
            if target.is_none() {
                return Err(ServiceError::not_found(
                    "The reply is unavailable in this conversation.",
                ));
            }
        }
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,reply_to_message_id) \
             VALUES($1,$2,'assistant',$3,$4,$5,$6)",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(text)
        .bind(turn.thread_id)
        .bind(turn.turn_id)
        .bind(reply_to)
        .execute(&mut *conn)
        .await?;
        Ok(id)
    }

    async fn resume_turn(
        &self,
        conn: &mut PgConnection,
        turn_id: Uuid,
        source_id: &str,
        prompt: &str,
        proactive: bool,
    ) -> ServiceResult<()> {
        lock_active_thread(conn, &self.owner_id).await?;
        // Source-turn copy (upstream resumeTurn, thread.ts:1493-1506):
        // channel/background/session come from the original turn; a
        // background turn gets the original request appended unless
        // its resume chain was withdrawn. `proactive` here is the
        // trait's explicit flag: `false` inherits via enqueue's
        // COALESCE. Missing source turns fall back to upstream's
        // defaults (web/foreground/derived session).
        let row: Option<(String, bool, String, Option<Uuid>, bool)> = sqlx::query_as(
            "WITH RECURSIVE copied AS ( \
               SELECT id,parent_turn_id,session_id,source,withdrawn FROM turns WHERE id=$1 AND owner_id=$2 \
               UNION \
               SELECT p.id,p.parent_turn_id,p.session_id,p.source,p.withdrawn FROM turns p \
                 JOIN copied c ON c.source='resume' AND p.id=c.parent_turn_id AND p.session_id=c.session_id \
                 WHERE p.owner_id=$2) \
             SELECT u.channel,u.background,u.prompt,u.session_id, \
                    EXISTS(SELECT 1 FROM copied WHERE withdrawn) AS withdrawn \
             FROM turns u WHERE u.id=$1 AND u.owner_id=$2",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let (channel, background, session_id, final_prompt) = match row {
            Some((channel, background, original_prompt, session_id, withdrawn)) => {
                let final_prompt = if background && !withdrawn {
                    format!("{prompt}\nThe request was: {original_prompt}")
                } else {
                    prompt.to_string()
                };
                (channel, background, session_id, final_prompt)
            }
            None => ("web".to_string(), false, None, prompt.to_string()),
        };
        let resumed = self
            .enqueue_turn(
                conn,
                &final_prompt,
                &EnqueueOptions {
                    source: "resume".to_string(),
                    source_id: Some(source_id.to_string()),
                    channel: Some(channel),
                    background,
                    session_id,
                    parent_turn_id: Some(turn_id),
                    proactive,
                    ..EnqueueOptions::default()
                },
            )
            .await?;
        // A due check belongs to the task that scheduled it. Do not
        // displace a later owner edit or rebind an unrelated replay.
        if let Some(check) = source_id.strip_prefix("task-check:") {
            let task_id = check
                .split_once(':')
                .and_then(|(id, _)| Uuid::parse_str(id).ok())
                .ok_or_else(|| ServiceError::bad_request("Invalid timed task identity."))?;
            let linked = sqlx::query(
                "WITH linked AS (
                    UPDATE turns child SET task_id=parent.task_id, task_revision=parent.task_revision,
                        bot_id=parent.bot_id
                    FROM turns parent JOIN tasks t ON t.owner_id=parent.owner_id AND t.id=parent.task_id
                    WHERE parent.id=$1 AND parent.owner_id=$2 AND child.id=$3 AND child.owner_id=$2
                      AND child.parent_turn_id=parent.id AND child.session_id=parent.session_id
                      AND child.status='queued' AND t.turn_id=parent.id AND t.state='open'
                      AND t.id=$4 AND t.session_id=parent.session_id
                    RETURNING child.task_id
                 ) UPDATE tasks SET turn_id=$3 WHERE id IN (SELECT task_id FROM linked)
                   AND owner_id=$2 AND turn_id=$1",
            ).bind(turn_id).bind(&self.owner_id).bind(resumed).bind(task_id).execute(conn).await?;
            if linked.rows_affected() != 1 {
                // Roll back the enqueue and the consumption of next_check together.
                return Err(ServiceError::internal("Timed task changed during resume."));
            }
        }
        Ok(())
    }

    async fn wake_thread_at(
        &self,
        conn: &mut PgConnection,
        at: OffsetDateTime,
    ) -> ServiceResult<()> {
        lock_active_thread(conn, &self.owner_id).await?;
        arm_delayed_wake(at, &self.wake, &self.shutdown);
        Ok(())
    }

    async fn clear_chat_context(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
    ) -> ServiceResult<()> {
        crate::thread::stamp_main_chat_clear(conn, &self.owner_id, thread_id)
            .await
            .map_err(|error| match error {
                sqlx::Error::RowNotFound => ServiceError::not_found("Thread not found."),
                error => ServiceError::db(error),
            })
    }

    fn abort_turns(&self, ids: &[Uuid]) {
        for id in ids {
            self.registry.cancel(*id);
        }
    }
}

/// Upstream `withTurnLock` core check (thread.ts:438-471): the turn
/// must still be `running` under an unexpired lease, else the
/// `turnStopped` conflict. Fence-equality is only partially covered
/// here: `TurnRef` carries no fence token, so this helper cannot
/// compare against the caller's claimed fence — the assistant-insert
/// write path additionally verifies DB fence == registry fence in
/// `ThreadTaskRuntime::insert_assistant_message`. Lease expiry here
/// refuses outright (upstream renews only for its own registered
/// executor, which is exactly the registry-matched case the insert
/// path handles).
pub async fn with_turn_lock<F, T>(
    conn: &mut PgConnection,
    owner_id: &str,
    turn_id: Uuid,
    operation: F,
) -> ServiceResult<T>
where
    F: std::ops::AsyncFnOnce(&mut PgConnection) -> ServiceResult<T>,
{
    let row: Option<(String, bool)> = sqlx::query_as(
        "SELECT u.status,(u.lease_expires_at IS NOT NULL AND u.lease_expires_at<=now()) AS expired \
         FROM turns u JOIN threads th ON th.id=u.thread_id \
         WHERE u.id=$1 AND u.owner_id=$2 AND th.archived_at IS NULL FOR NO KEY UPDATE OF u",
    )
    .bind(turn_id)
    .bind(owner_id)
    .fetch_optional(&mut *conn)
    .await?;
    if row != Some(("running".to_string(), false)) {
        return Err(ServiceError::conflict("This turn is no longer active."));
    }
    operation(conn).await
}

// ---- shared SQL fragments (turn-chain.ts) -----------------------------

pub fn waiting_turn_sql(alias: &str, reason: Option<&str>) -> String {
    let reason_sql = reason
        .map(|reason| format!(" AND {alias}.waiting_reason='{reason}'"))
        .unwrap_or_default();
    format!(
        "{alias}.status='waiting'{reason_sql} \
         AND EXISTS(SELECT 1 FROM threads wt WHERE wt.id={alias}.thread_id AND wt.owner_id={alias}.owner_id AND wt.archived_at IS NULL) \
         AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id={alias}.owner_id AND newer.session_id={alias}.session_id \
           AND newer.id<>{alias}.id AND (newer.started_at>={alias}.started_at))"
    )
}

pub fn withdrawn_sql(alias: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM turns w WHERE w.owner_id={alias}.owner_id AND w.withdrawn \
         AND (w.id={alias}.turn_id OR w.message_id={alias}.id))"
    )
}

pub fn reaction_reply_sql(alias: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM turns reaction_turn \
          WHERE reaction_turn.owner_id={alias}.owner_id AND reaction_turn.message_id={alias}.id \
            AND starts_with(reaction_turn.source_id,'reaction-reply:'))"
    )
}

pub const LATER_SUPERSEDING_TURN_SQL: &str = "EXISTS(SELECT 1 FROM turns n WHERE n.owner_id=u.owner_id AND n.session_id=u.session_id \
  AND (n.created_at,n.id)>(u.created_at,u.id) \
  AND NOT (n.status='succeeded' AND n.started_at IS NULL AND n.message_id IS NOT NULL \
    AND n.source IN ('user','task')))";

pub fn active_handoff_sql() -> String {
    format!(
        "u.status='waiting' AND u.waiting_reason='question' AND u.handoff_browser_id IS NOT NULL \
         AND NOT {LATER_SUPERSEDING_TURN_SQL}"
    )
}

pub const TASK_MESSAGE_SQL: &str = "(t.message_id=m.id OR mt.task_id=t.id OR m.reply_to_message_id=t.message_id OR pt.task_id=t.id)";

pub fn work_origin_sql(row: &str) -> String {
    format!(
        "LEFT JOIN LATERAL ( \
        WITH RECURSIVE chain(id,next,thread_id,depth) AS ( \
          (SELECT f.id,f.parent_turn_id,f.thread_id,0 FROM turns f \
            WHERE f.owner_id={row}.owner_id AND f.session_id={row}.session_id ORDER BY f.created_at,f.id LIMIT 1) \
          UNION ALL \
          SELECT u.id,u.parent_turn_id,u.thread_id,c.depth+1 FROM chain c \
          JOIN turns u ON u.id=c.next AND u.owner_id={row}.owner_id AND u.thread_id=c.thread_id WHERE c.depth<200 \
        ) \
        SELECT r.source,r.source_id FROM chain c JOIN turns r ON r.id=c.id ORDER BY c.depth DESC LIMIT 1 \
      ) work_origin ON true \
      LEFT JOIN tasks work_task ON work_task.owner_id={row}.owner_id AND work_task.id={row}.session_id \
      LEFT JOIN schedules work_schedule ON work_origin.source='schedule' AND work_schedule.owner_id={row}.owner_id \
        AND work_schedule.id::text=split_part(work_origin.source_id,':',2)"
    )
}

pub fn work_kind_sql(row: &str, thread: &str) -> String {
    format!(
        "CASE WHEN {row}.session_id={thread} THEN 'chat' \
         WHEN work_task.activity_key IS NOT NULL THEN 'background' \
         WHEN work_origin.source='schedule' THEN 'schedule' \
         WHEN work_origin.source='event' THEN 'background' ELSE 'chat' END"
    )
}

// ---- pure text helpers --------------------------------------------------

pub fn is_message_reaction(value: &str) -> bool {
    // Approximation of upstream emoji.ts (single grapheme,
    // Extended_Pictographic): one pictographic char, optionally with
    // variation selector / ZWJ sequence / skin-tone modifier.
    let text = value;
    if text.is_empty() || text.chars().count() > 64 {
        return false;
    }
    let stripped = text.strip_suffix('\u{FE0F}').unwrap_or(text);
    let pictographic = |c: char| -> bool {
        let cp = c as u32;
        (0x1F000..=0x1FAFF).contains(&cp)
            || (0x2600..=0x27BF).contains(&cp)
            || (0x2300..=0x23FF).contains(&cp)
            || (0x2B00..=0x2BFF).contains(&cp)
            || (0x2194..=0x21AA).contains(&cp)
            || (0x231A..=0x231B).contains(&cp)
            || cp == 0x3030
            || cp == 0x303D
            || cp == 0x3297
            || cp == 0x3299
    };
    let mut seen_pictographic = false;
    for c in stripped.chars() {
        if c == '\u{200D}' {
            continue;
        }
        if (0x1F3FB..=0x1F3FF).contains(&(c as u32)) {
            continue; // skin-tone modifier
        }
        if !pictographic(c) {
            return false;
        }
        seen_pictographic = true;
    }
    seen_pictographic
}

pub fn bare_confirmation_answer(text: &str) -> bool {
    let trimmed = text.trim();
    if is_message_reaction(trimmed) {
        return true;
    }
    let lowered = trimmed.to_ascii_lowercase();
    let core = lowered.trim_end_matches(['.', '!', '?']);
    core == "yes" || core == "no"
}

fn ack_words(value: &str) -> HashSet<String> {
    let mut words = HashSet::new();
    let mut current = String::new();
    for c in value.chars() {
        if c.is_alphanumeric() {
            current.extend(c.to_lowercase());
        } else {
            if current.chars().count() >= 3 {
                words.insert(current.clone());
            }
            current.clear();
        }
    }
    if current.chars().count() >= 3 {
        words.insert(current);
    }
    words
}

fn ack_overlap(text: &str, start: &str, shorter: f64, longer: f64, minimum: usize) -> bool {
    let normalize = |value: &str| {
        value
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    };
    let answer = normalize(text);
    let acknowledgement = normalize(start);
    if answer.is_empty() || acknowledgement.is_empty() {
        return false;
    }
    if answer == acknowledgement {
        return true;
    }
    let first = ack_words(&answer);
    let second = ack_words(&acknowledgement);
    let shortest = first.len().min(second.len());
    let shared = first.iter().filter(|word| second.contains(*word)).count();
    shortest >= 3
        && shared >= minimum.min(shortest)
        && shared as f64 / shortest as f64 >= shorter
        && shared as f64 / first.len().max(second.len()) as f64 >= longer
}

fn ack_normalize(value: &str) -> String {
    let replaced: String = value
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect();
    replaced
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn ack_near_duplicate(text: &str, start: &str) -> bool {
    let count = |value: &str| -> HashMap<String, usize> {
        let mut pairs: HashMap<String, usize> = HashMap::new();
        let chars: Vec<char> = value.chars().collect();
        for index in 0..chars.len().saturating_sub(1) {
            let pair: String = chars[index..index + 2].iter().collect();
            *pairs.entry(pair).or_default() += 1;
        }
        pairs
    };
    let first = count(&ack_normalize(text));
    let second = count(&ack_normalize(start));
    let total: usize = first.values().sum::<usize>() + second.values().sum::<usize>();
    if total == 0 {
        return false;
    }
    let shared: usize = first
        .iter()
        .map(|(pair, value)| (*value).min(second.get(pair).copied().unwrap_or(0)))
        .sum();
    (2 * shared) as f64 / total as f64 >= 0.84 && ack_overlap(text, start, 0.6, 0.55, 4)
}

fn ack_polarity(text: &str) -> String {
    const NEGATIONS: &[&str] = &[
        "no", "not", "never", "nothing", "without", "cannot", "cant", "wont", "dont", "doesnt",
        "didnt", "isnt", "arent", "wasnt", "werent", "shouldnt", "wouldnt", "couldnt", "mustnt",
        "não", "nunca", "sem", "jamais", "non", "pas", "sans", "sin", "nicht", "kein", "ohne",
        "senza", "mai", "niet", "geen", "zonder",
    ];
    let cleaned: String = text
        .to_lowercase()
        .chars()
        .filter(|c| *c != '\'' && *c != '’')
        .collect();
    let mut terms: Vec<String> = Vec::new();
    let mut current = String::new();
    for c in cleaned.chars() {
        if c.is_alphabetic() {
            current.push(c);
        } else {
            if NEGATIONS.contains(&current.as_str()) {
                terms.push(current.clone());
            }
            current.clear();
        }
    }
    if NEGATIONS.contains(&current.as_str()) {
        terms.push(current);
    }
    terms.sort();
    terms.join("|")
}

fn ack_conflicting_polarity(text: &str, start: &str) -> bool {
    let clauses = |value: &str| -> Vec<String> {
        value
            .split(['.', '!', '?', '\n'])
            .filter(|clause| !clause.trim().is_empty())
            .map(str::to_string)
            .collect()
    };
    let candidates: Vec<(String, HashSet<String>)> = clauses(start)
        .iter()
        .map(|c| (c.clone(), ack_words(c)))
        .collect();
    clauses(text).iter().any(|answer| {
        let terms = ack_words(answer);
        let mut best: Option<(&str, f64)> = None;
        for (clause, candidate_terms) in &candidates {
            let shared = terms
                .iter()
                .filter(|word| candidate_terms.contains(*word))
                .count();
            let score = shared as f64 / terms.len().max(candidate_terms.len()).max(1) as f64;
            if (shared >= 2 || (shared == 1 && terms.len() == 1 && candidate_terms.len() == 1))
                && score >= 0.5
                && best.is_none_or(|(_, best_score)| score > best_score)
            {
                best = Some((clause.as_str(), score));
            }
        }
        best.is_some_and(|(clause, _)| ack_polarity(answer) != ack_polarity(clause))
    })
}

fn ack_starts_with_status(trimmed: &str) -> bool {
    let lower = trimmed.to_lowercase();
    let prefixes = [
        "on it",
        "i'll",
        "i will",
        "i’m",
        "i am",
        "i've",
        "i have",
        "let me",
        "looking",
        "checking",
        "starting",
        "working",
        "pulling",
        "gathering",
        "searching",
    ];
    let lead_stripped = {
        let mut rest = lower.as_str();
        for lead in ["sure", "okay", "ok", "got it", "alright", "right"] {
            if let Some(stripped) = rest.strip_prefix(lead) {
                let after = stripped.trim_start_matches(['.', ',', '!', ' ', '\t']);
                if after != stripped {
                    rest = after;
                    break;
                }
            }
        }
        rest
    };
    let going_verbs = [
        "going",
        "working",
        "starting",
        "looking",
        "checking",
        "on",
        "pulling",
        "gathering",
        "digging",
        "searching",
        "drafting",
        "setting",
    ];
    for verb in going_verbs {
        if lead_stripped.starts_with(&format!("i'm {verb}"))
            || lead_stripped.starts_with(&format!("i am {verb}"))
            || lead_stripped.starts_with(&format!("i’m {verb}"))
        {
            return true;
        }
    }
    if lead_stripped.starts_with("i'll") || lead_stripped.starts_with("i will") {
        return true;
    }
    if lead_stripped.starts_with("i've started") || lead_stripped.starts_with("i have started") {
        return true;
    }
    if let Some(rest) = lead_stripped.strip_prefix("let me ") {
        return !(rest.starts_with("know") || rest.starts_with("hear"));
    }
    prefixes[9..]
        .iter()
        .any(|prefix| lead_stripped.starts_with(prefix))
}

pub fn resembles_task_acknowledgement(text: &str, start: &str, handoff: bool) -> bool {
    let trimmed = text.trim();
    let status = ack_starts_with_status(trimmed);
    let short_line = trimmed.chars().count() <= 160
        && !trimmed.contains(['?', '\n'])
        && !trimmed.to_lowercase().contains("http://")
        && !trimmed.to_lowercase().contains("https://");
    let has_money = trimmed.contains(['€', '$', '£']);
    let asks = {
        let lower = trimmed.to_lowercase();
        [
            "let me know",
            "tell me",
            "send me",
            "share",
            "please",
            "could you",
            "can you",
            "need you",
        ]
        .iter()
        .any(|phrase| lower.contains(phrase))
    };
    let start_numbers: HashSet<String> = {
        let mut numbers = HashSet::new();
        let mut current = String::new();
        for c in start.chars() {
            if c.is_numeric() {
                current.push(c);
            } else {
                if !current.is_empty() {
                    numbers.insert(current.clone());
                }
                current.clear();
            }
        }
        if !current.is_empty() {
            numbers.insert(current);
        }
        numbers
    };
    let new_numbers = {
        let mut found = false;
        let mut current = String::new();
        for c in trimmed.chars() {
            if c.is_numeric() {
                current.push(c);
            } else {
                if !current.is_empty() && !start_numbers.contains(&current) {
                    found = true;
                }
                current.clear();
            }
        }
        found || (!current.is_empty() && !start_numbers.contains(&current))
    };
    !has_money
        && !asks
        && !new_numbers
        && !trimmed.contains('\n')
        && !trimmed.to_lowercase().contains("http://")
        && !trimmed.to_lowercase().contains("https://")
        && !ack_conflicting_polarity(trimmed, start)
        && (if status {
            ack_overlap(trimmed, start, 0.45, 0.4, 3)
                || (short_line && ack_overlap(trimmed, start, 0.3, 0.2, 2))
        } else if handoff {
            ack_near_duplicate(trimmed, start)
                || (short_line && ack_overlap(trimmed, start, 0.4, 0.3, 2))
        } else {
            false
        })
}

/// shared/verification-code.ts `classifyVerificationReply` (kind only).
pub fn classify_verification_kind(text: &str) -> &'static str {
    let trimmed = text.trim();
    let value: &str = trimmed
        .strip_suffix(|c| c == '.' || c == '!')
        .unwrap_or(trimmed)
        .trim_end();
    // Scan candidate number matches: optional '+', digits, then
    // groups of digits separated by spaces/tabs.
    let chars: Vec<char> = value.chars().collect();
    let mut matches: Vec<(usize, usize, String)> = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let starts_number = chars[index].is_ascii_digit()
            || (chars[index] == '+'
                && index + 1 < chars.len()
                && chars[index + 1].is_ascii_digit());
        if !starts_number {
            index += 1;
            continue;
        }
        let start = index;
        if chars[index] == '+' {
            index += 1;
        }
        while index < chars.len() && chars[index].is_ascii_digit() {
            index += 1;
        }
        loop {
            let mut probe = index;
            while probe < chars.len() && (chars[probe] == ' ' || chars[probe] == '\t') {
                probe += 1;
            }
            if probe > index && probe < chars.len() && chars[probe].is_ascii_digit() {
                index = probe;
                while index < chars.len() && chars[index].is_ascii_digit() {
                    index += 1;
                }
            } else {
                break;
            }
        }
        let matched: String = chars[start..index].iter().collect();
        let digit_count = matched.chars().filter(|c| c.is_ascii_digit()).count();
        let passes = matched.starts_with('+') || digit_count >= 3;
        let ends_at_value_end = index == chars.len();
        let before_is_alphanumeric = start > 0 && chars[start - 1].is_alphanumeric();
        if passes && (ends_at_value_end || !before_is_alphanumeric) {
            matches.push((start, index, matched));
        }
    }
    if matches.is_empty() {
        return "ordinary";
    }
    let (only_start, only_end, only_text) = &matches[0];
    let code: String = only_text.chars().filter(|c| c.is_ascii_digit()).collect();
    if matches.len() != 1 || *only_end != chars.len() || !(4..=8).contains(&code.len()) {
        return "invalid";
    }
    if chars[..*only_start].iter().any(|c| c.is_alphanumeric()) {
        "wrapped"
    } else {
        "code"
    }
}

pub fn is_public_ipv4(host: &str) -> bool {
    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() != 4 {
        return false;
    }
    let mut octets = [0u32; 4];
    for (index, part) in parts.iter().enumerate() {
        match part.parse::<u32>() {
            Ok(value) if value <= 255 => octets[index] = value,
            _ => return false,
        }
    }
    let (a, b, c) = (octets[0], octets[1], octets[2]);
    !(a == 0
        || a == 10
        || a == 127
        || a >= 224
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && ((b == 0 && (c == 0 || c == 2)) || b == 168 || (b == 88 && c == 99)))
        || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
        || (a == 203 && b == 0 && c == 113))
}

pub fn previewable_url(value: &str) -> Option<String> {
    if value.chars().count() > 2048 {
        return None;
    }
    let mut url = url::Url::parse(value).ok()?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    if !url.username().is_empty() || url.password().is_some() {
        return None;
    }
    if let Some(port) = url.port()
        && port != 80
        && port != 443
    {
        return None;
    }
    let host_raw = url.host_str()?.to_lowercase();
    let host = host_raw.strip_suffix('.').unwrap_or(&host_raw).to_string();
    if !host.contains('.')
        || [
            "localhost",
            "local",
            "internal",
            "test",
            "invalid",
            "example",
        ]
        .iter()
        .any(|suffix| host == *suffix || host.ends_with(&format!(".{suffix}")))
        || (host.chars().filter(|c| *c == '.').count() == 3
            && host.chars().all(|c| c.is_ascii_digit() || c == '.')
            && !is_public_ipv4(&host))
        || host.contains(':')
    {
        return None;
    }
    if host.starts_with("auth.")
        || host.starts_with("login.")
        || host.starts_with("accounts.")
        || host == "connect.composio.dev"
        || host == "app.composio.dev"
    {
        return None;
    }
    let percent_decode = |text: &str| -> String {
        let bytes = text.as_bytes();
        let mut out: Vec<u8> = Vec::new();
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%'
                && index + 2 < bytes.len()
                && let Ok(byte) = u8::from_str_radix(
                    std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or(""),
                    16,
                )
            {
                out.push(byte);
                index += 3;
            } else {
                out.push(bytes[index]);
                index += 1;
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    };
    let decoded = format!(
        "{}{}",
        percent_decode(url.path()),
        url.fragment().map(percent_decode).unwrap_or_default()
    );
    let decoded_lower = decoded.to_lowercase();
    const SENSITIVE_PATHS: &[&str] = &[
        "vault",
        "credentials",
        "credential-requests",
        "payments",
        "payment-requests",
        "approval",
        "approvals",
        "consent",
        "reset",
        "auth",
        "oauth",
        "authorize",
        "login",
        "signin",
        "reset-password",
        "password-reset",
        "invite",
        "invitation",
        "unsubscribe",
        "logout",
        "signout",
        "confirm",
        "verify",
        "activate",
    ];
    let path_sensitive = decoded_lower
        .split(['/', '?', '#'])
        .any(|segment| SENSITIVE_PATHS.contains(&segment))
        || decoded_lower.starts_with("api/artifacts/")
        || decoded_lower.contains("/api/artifacts/");
    if path_sensitive {
        return None;
    }
    if [
        "access_token=",
        "access-token=",
        "refresh_token=",
        "refresh-token=",
        "password=",
        "secret=",
        "session=",
        "authorization=",
        "api_key=",
        "api-key=",
    ]
    .iter()
    .any(|needle| decoded_lower.contains(needle))
    {
        return None;
    }
    let sensitive_key = |key: &str| -> bool {
        let lower = key.to_lowercase();
        [
            "token",
            "secret",
            "password",
            "passcode",
            "credential",
            "signature",
            "session",
            "authorization",
        ]
        .iter()
        .any(|needle| lower.contains(needle))
            || [
                "key",
                "code",
                "auth",
                "sig",
                "jwt",
                "state",
                "nonce",
                "grant",
                "ticket",
                "challenge",
            ]
            .iter()
            .any(|needle| {
                lower == *needle
                    || lower.starts_with(&format!("{needle}_"))
                    || lower.starts_with(&format!("{needle}-"))
                    || lower.ends_with(&format!("_{needle}"))
                    || lower.ends_with(&format!("-{needle}"))
            })
    };
    for (key, param_value) in url.query_pairs() {
        let jwt_shape = {
            let parts: Vec<&str> = param_value.split('.').collect();
            parts.len() == 3
                && param_value.starts_with("eyJ")
                && parts.iter().all(|part| {
                    part.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
                })
        };
        if sensitive_key(&key)
            || (param_value.chars().count() >= 40
                && param_value
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'))
            || jwt_shape
        {
            return None;
        }
    }
    if url.path().split('/').any(|part| {
        part.chars().count() >= 64
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    }) {
        return None;
    }
    url.set_fragment(None);
    Some(url.to_string())
}

pub fn credential_url_test(text: &str) -> bool {
    // (?<![\w/])(?:[a-z][a-z\d+.-]*:)?//[^/\s?#<>]*@
    let chars: Vec<char> = text.chars().collect();
    for index in 0..chars.len().saturating_sub(1) {
        if !(chars[index] == '/' && chars[index + 1] == '/') {
            continue;
        }
        if index > 0 && (chars[index - 1].is_alphanumeric() || chars[index - 1] == '_') {
            continue;
        }
        let mut cursor = index + 2;
        let mut authority = String::new();
        while cursor < chars.len()
            && !['/', '?', '#', '<', '>'].contains(&chars[cursor])
            && !chars[cursor].is_whitespace()
        {
            authority.push(chars[cursor]);
            cursor += 1;
        }
        if authority.contains('@') {
            return true;
        }
    }
    false
}

// ---- action input (zod discriminated union) -----------------------------

#[derive(Debug, Clone)]
pub struct WakeCheck {
    pub kind: String,
    pub target: String,
    pub baseline: Option<String>,
    pub interval_minutes: Option<i64>,
    pub failures: Option<i64>,
}

impl WakeCheck {
    pub fn to_value(&self) -> Value {
        let mut out = json!({ "kind": self.kind, "target": self.target });
        if let Some(baseline) = &self.baseline {
            out["baseline"] = json!(baseline);
        }
        if let Some(interval) = self.interval_minutes {
            out["intervalMinutes"] = json!(interval);
        }
        if let Some(failures) = self.failures {
            out["failures"] = json!(failures);
        }
        out
    }

    pub fn parse(value: &Value) -> Option<Self> {
        let map = value.as_object()?;
        if map.keys().any(|key| {
            !["kind", "target", "baseline", "intervalMinutes", "failures"].contains(&key.as_str())
        }) {
            return None;
        }
        let kind = map.get("kind")?.as_str()?;
        if kind != "url_change" && kind != "file_exists" {
            return None;
        }
        let target = map.get("target")?.as_str()?.trim();
        if target.is_empty() || target.chars().count() > 2000 {
            return None;
        }
        let baseline = match map.get("baseline") {
            None => None,
            Some(Value::String(text)) if text.chars().count() <= 256 => Some(text.clone()),
            _ => return None,
        };
        let interval_minutes = match map.get("intervalMinutes") {
            None => None,
            Some(value) => {
                let number = value.as_i64()?;
                if !(1..=1440).contains(&number) {
                    return None;
                }
                Some(number)
            }
        };
        let failures = match map.get("failures") {
            None => None,
            Some(value) => {
                let number = value.as_i64()?;
                if !(0..=10).contains(&number) {
                    return None;
                }
                Some(number)
            }
        };
        Some(Self {
            kind: kind.to_string(),
            target: target.to_string(),
            baseline,
            interval_minutes,
            failures,
        })
    }
}

#[derive(Debug, Clone)]
pub enum TaskAction {
    List,
    Reply {
        ids: Vec<Uuid>,
        retry: bool,
    },
    Stop {
        id: Option<Uuid>,
    },
    Start {
        title: String,
        key: Option<String>,
        message: Option<String>,
        done_when: String,
        now: Option<String>,
        brief: Option<String>,
        steps: Option<Vec<String>>,
        waiting_for: Option<Vec<Value>>,
        next_check: Option<String>,
        model: Option<Value>,
    },
    Update {
        id: Uuid,
        title: Option<String>,
        now: Option<String>,
        steps: Option<Vec<String>>,
        step_index: Option<i64>,
        waiting_for: Option<Vec<Value>>,
        next_check: Option<String>,
        wake_check: Option<Option<WakeCheck>>,
    },
    Finish {
        id: Uuid,
        status: String,
        result: String,
        verified: Option<String>,
    },
}

fn action_object(raw: &Value) -> ServiceResult<&Map<String, Value>> {
    raw.as_object()
        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))
}

fn action_keys(map: &Map<String, Value>, allowed: &[&str]) -> ServiceResult<()> {
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ServiceError::bad_request("Invalid task action."));
        }
    }
    Ok(())
}

fn action_string(map: &Map<String, Value>, key: &str) -> ServiceResult<String> {
    let text = map
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(ServiceError::bad_request("Invalid task action."));
    }
    Ok(trimmed.to_string())
}

fn action_opt_string(map: &Map<String, Value>, key: &str) -> ServiceResult<Option<String>> {
    match map.get(key) {
        None => Ok(None),
        Some(_) => Ok(Some(action_string(map, key)?)),
    }
}

fn action_uuid(map: &Map<String, Value>, key: &str) -> ServiceResult<Uuid> {
    map.get(key)
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok())
        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))
}

fn action_strings(map: &Map<String, Value>, key: &str) -> ServiceResult<Option<Vec<String>>> {
    match map.get(key) {
        None => Ok(None),
        Some(value) => {
            let items = value
                .as_array()
                .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
            let mut out = Vec::new();
            for item in items {
                let text = item
                    .as_str()
                    .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Err(ServiceError::bad_request("Invalid task action."));
                }
                out.push(trimmed.to_string());
            }
            Ok(Some(out))
        }
    }
}

fn action_waits(map: &Map<String, Value>, key: &str) -> ServiceResult<Option<Vec<Value>>> {
    match map.get(key) {
        None => Ok(None),
        Some(value) => {
            let items = value
                .as_array()
                .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
            let mut out = Vec::new();
            for item in items {
                let entry = item
                    .as_object()
                    .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
                if entry.keys().any(|k| k != "who" && k != "via") {
                    return Err(ServiceError::bad_request("Invalid task action."));
                }
                let who = entry
                    .get("who")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|text| !text.is_empty())
                    .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
                let via = entry
                    .get("via")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|text| !text.is_empty())
                    .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
                out.push(json!({ "who": who, "via": via }));
            }
            Ok(Some(out))
        }
    }
}

fn action_next_check(map: &Map<String, Value>) -> ServiceResult<Option<String>> {
    match map.get("nextCheck") {
        None => Ok(None),
        Some(Value::String(text)) => {
            crate::schedules::parse_iso_offset(text.trim())?;
            Ok(Some(text.trim().to_string()))
        }
        Some(_) => Err(ServiceError::bad_request("Invalid task action.")),
    }
}

pub fn parse_task_action(raw: &Value) -> ServiceResult<TaskAction> {
    let map = action_object(raw)?;
    let action = map
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
    match action {
        "list" => {
            action_keys(map, &["action"])?;
            Ok(TaskAction::List)
        }
        "reply" => {
            action_keys(map, &["action", "ids", "retry"])?;
            let items = map
                .get("ids")
                .and_then(Value::as_array)
                .filter(|items| !items.is_empty())
                .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
            let mut ids = Vec::new();
            for item in items {
                ids.push(
                    item.as_str()
                        .and_then(|text| Uuid::parse_str(text).ok())
                        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?,
                );
            }
            let retry = match map.get("retry") {
                None => false,
                Some(Value::Bool(value)) => *value,
                Some(_) => return Err(ServiceError::bad_request("Invalid task action.")),
            };
            Ok(TaskAction::Reply { ids, retry })
        }
        "stop" => {
            action_keys(map, &["action", "id"])?;
            let id = match map.get("id") {
                None => None,
                Some(_) => Some(action_uuid(map, "id")?),
            };
            Ok(TaskAction::Stop { id })
        }
        "start" => {
            action_keys(
                map,
                &[
                    "action",
                    "title",
                    "key",
                    "message",
                    "doneWhen",
                    "now",
                    "brief",
                    "steps",
                    "waitingFor",
                    "nextCheck",
                    "model",
                ],
            )?;
            let key = action_opt_string(map, "key")?;
            if key.as_ref().is_some_and(|text| text.chars().count() > 200) {
                return Err(ServiceError::bad_request("Invalid task action."));
            }
            let model = match map.get("model") {
                None => None,
                Some(value) => Some(parse_model_selection(value)?),
            };
            Ok(TaskAction::Start {
                title: action_string(map, "title")?,
                key,
                message: action_opt_string(map, "message")?,
                done_when: action_string(map, "doneWhen")?,
                now: action_opt_string(map, "now")?,
                brief: action_opt_string(map, "brief")?,
                steps: action_strings(map, "steps")?,
                waiting_for: action_waits(map, "waitingFor")?,
                next_check: action_next_check(map)?,
                model,
            })
        }
        "update" => {
            action_keys(
                map,
                &[
                    "action",
                    "id",
                    "title",
                    "now",
                    "steps",
                    "stepIndex",
                    "waitingFor",
                    "nextCheck",
                    "wakeCheck",
                ],
            )?;
            let step_index = match map.get("stepIndex") {
                None => None,
                Some(value) => {
                    let number = value
                        .as_i64()
                        .filter(|number| *number >= 0)
                        .ok_or_else(|| ServiceError::bad_request("Invalid task action."))?;
                    Some(number)
                }
            };
            let wake_check = match map.get("wakeCheck") {
                None => None,
                Some(Value::Null) => Some(None),
                Some(value) => {
                    Some(Some(WakeCheck::parse(value).ok_or_else(|| {
                        ServiceError::bad_request("Invalid task action.")
                    })?))
                }
            };
            Ok(TaskAction::Update {
                id: action_uuid(map, "id")?,
                title: action_opt_string(map, "title")?,
                now: action_opt_string(map, "now")?,
                steps: action_strings(map, "steps")?,
                step_index,
                waiting_for: action_waits(map, "waitingFor")?,
                next_check: action_next_check(map)?,
                wake_check,
            })
        }
        "finish" => {
            action_keys(map, &["action", "id", "status", "result", "verified"])?;
            let status = action_string(map, "status")?;
            if status != "done" && status != "cancelled" {
                return Err(ServiceError::bad_request("Invalid task action."));
            }
            let verified = action_opt_string(map, "verified")?;
            if verified
                .as_ref()
                .is_some_and(|text| text.chars().count() > 500)
            {
                return Err(ServiceError::bad_request("Invalid task action."));
            }
            Ok(TaskAction::Finish {
                id: action_uuid(map, "id")?,
                status,
                result: action_string(map, "result")?,
                verified,
            })
        }
        _ => Err(ServiceError::bad_request("Invalid task action.")),
    }
}

// ---- task status projection ---------------------------------------------

#[derive(Debug, Clone)]
struct TaskRow {
    id: Uuid,
    message_id: Option<Uuid>,
    steps: Vec<String>,
    step_index: i32,
    revision: i32,
    applied_revision: i32,
    title: String,
    done_when: String,
    now_text: String,
    result: String,
    state: String,
    waiting_for: Vec<Value>,
    next_check: Option<OffsetDateTime>,
    created_at: OffsetDateTime,
    updated_at: OffsetDateTime,
    closed_at: Option<OffsetDateTime>,
    turn_status: Option<String>,
    answered: bool,
    question: Option<String>,
    question_message_id: Option<Uuid>,
    finish_message_id: Option<Uuid>,
    handoff: bool,
    model: Option<Value>,
    work: Option<String>,
    schedule_model: Option<Value>,
    bot_id: Option<Uuid>,
}

fn task_status(row: &TaskRow) -> String {
    if row.state != "open" {
        return row.state.clone();
    }
    match row.turn_status.as_deref() {
        Some("queued") => return "queued".into(),
        Some("running") => return "working".into(),
        Some("failed") => return "failed".into(),
        Some("waiting") if !row.answered => return "needs_you".into(),
        _ => {}
    }
    if !row.waiting_for.is_empty() {
        return "waiting".into();
    }
    if row.next_check.is_some() {
        return "scheduled".into();
    }
    "needs_you".into()
}

fn task_value(row: &TaskRow) -> Value {
    let status = task_status(row);
    let open = row.state == "open";
    let mut value = json!({
        "id": row.id.to_string(),
        "messageId": row.message_id.map(|id| id.to_string()),
        "steps": row.steps,
        "stepIndex": row.step_index,
        "revision": row.revision,
        "appliedRevision": row.applied_revision,
        "title": row.title,
        "doneWhen": row.done_when,
        "now": row.now_text,
        "result": row.result,
        "status": status,
        "question": if status == "needs_you" { row.question.clone() } else { None },
        "questionMessageId": if status == "needs_you" { row.question_message_id.map(|id| id.to_string()) } else { None },
        "finishMessageId": if status == "done" { row.finish_message_id.map(|id| id.to_string()) } else { None },
        "waitingFor": if open { row.waiting_for.clone() } else { Vec::new() },
        "nextCheck": if open {
            row.next_check.filter(|at| *at > OffsetDateTime::now_utc()).map(crate::schedules::iso_z)
        } else {
            None
        },
        "createdAt": crate::schedules::iso_z(row.created_at),
        "updatedAt": crate::schedules::iso_z(row.updated_at),
        "closedAt": row.closed_at.map(crate::schedules::iso_z),
        "botId": row.bot_id.map(|id| id.to_string()),
    });
    if status == "needs_you" && row.handoff {
        value["browserHandoff"] = json!(true);
    }
    if let Some(work) = &row.work {
        value["model"] = row.model.clone().unwrap_or(Value::Null);
        value["work"] = json!(work);
        if work == "schedule"
            && let Some(schedule_model) = &row.schedule_model
        {
            value["scheduleModel"] = schedule_model.clone();
        }
    }
    value
}

pub fn task_facts(task: &Value, detail: bool) -> Value {
    let index = task.get("stepIndex").and_then(Value::as_i64).unwrap_or(0) as usize;
    let mut out = json!({
        "title": task.get("title").cloned().unwrap_or(Value::Null),
        "status": task.get("status").cloned().unwrap_or(Value::Null),
        "now": task.get("now").cloned().unwrap_or(Value::Null),
    });
    if let Some(question) = task.get("question").filter(|v| !v.is_null()) {
        out["question"] = question.clone();
    }
    if task.get("browserHandoff").and_then(Value::as_bool) == Some(true) {
        out["browserHandoff"] = json!(true);
    }
    if let Some(result) = task
        .get("result")
        .filter(|v| v.as_str().is_some_and(|text| !text.is_empty()))
    {
        out["result"] = result.clone();
    }
    if detail {
        out["doneWhen"] = task.get("doneWhen").cloned().unwrap_or(Value::Null);
        let steps = task.get("steps").and_then(Value::as_array);
        if steps.is_some_and(|steps| !steps.is_empty()) {
            out["steps"] = task.get("steps").cloned().unwrap();
            out["stepIndex"] = json!(index);
        }
    } else if let Some(step) = task
        .get("steps")
        .and_then(Value::as_array)
        .and_then(|steps| steps.get(index))
    {
        out["step"] = step.clone();
        out["stepNumber"] = json!(index + 1);
        out["stepCount"] = json!(
            task.get("steps")
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
        );
    }
    if let Some(waiting) = task
        .get("waitingFor")
        .filter(|v| v.as_array().is_some_and(|items| !items.is_empty()))
    {
        out["waitingFor"] = waiting.clone();
    }
    if let Some(next_check) = task.get("nextCheck").filter(|v| !v.is_null()) {
        out["nextCheck"] = next_check.clone();
    }
    out
}

// ---- preferences quiet-time helpers (preferences.ts subset) -------------

#[derive(Debug, Clone)]
pub struct QuietPrefs {
    pub quiet_hours_enabled: bool,
    pub quiet_start: String,
    pub quiet_end: String,
    pub time_zone: Option<String>,
    pub proactive_paused: bool,
}

pub fn is_quiet_time(prefs: &QuietPrefs, now: OffsetDateTime) -> bool {
    if !prefs.quiet_hours_enabled {
        return false;
    }
    use time_tz::ToTimezone;
    let zone_name = prefs.time_zone.as_deref().unwrap_or("UTC");
    let Some(tz) = cron::resolve_zone(zone_name) else {
        return false;
    };
    let local = now.to_timezone(tz);
    let current = format!("{:02}:{:02}", local.hour(), local.minute());
    quiet_contains(&prefs.quiet_start, &prefs.quiet_end, &current)
}

fn quiet_contains(start: &str, end: &str, current: &str) -> bool {
    start != end
        && (if start < end {
            current >= start && current < end
        } else {
            current >= start || current < end
        })
}

pub fn delivery_time(prefs: &QuietPrefs, now: OffsetDateTime) -> Option<OffsetDateTime> {
    let minute_ms = 60_000i64;
    let now_ms = (now.unix_timestamp_nanos() / 1_000_000) as i64;
    let mut time = now_ms - now_ms % minute_ms;
    while time < now_ms + 2880 * minute_ms {
        let candidate =
            OffsetDateTime::from_unix_timestamp_nanos((time as i128) * 1_000_000).ok()?;
        if !is_quiet_time(prefs, candidate) {
            return Some(if time < now_ms { now } else { candidate });
        }
        time += minute_ms;
    }
    None
}

#[derive(Debug, Clone)]
pub struct WakeOutcome {
    pub changed: bool,
    pub baseline: Option<String>,
    pub summary: Option<String>,
}

#[async_trait]
pub trait WakeCheckPort: Send + Sync {
    async fn evaluate(
        &self,
        thread_id: Uuid,
        task_id: Uuid,
        check: &WakeCheck,
    ) -> Result<WakeOutcome, String>;
}

#[derive(Default)]
pub struct TaskPorts {
    pub analytics: Option<Arc<dyn ScheduleAnalytics>>,
    pub validate_model: Option<crate::schedules::ValidateModelPort>,
    pub evaluate_wake_check: Option<Arc<dyn WakeCheckPort>>,
    pub on_task_done: Option<Arc<dyn Fn(Uuid) + Send + Sync>>,
}

pub type DetailEventRow = (
    Uuid,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    OffsetDateTime,
);

pub type DeliverRow = (
    Uuid,
    Uuid,
    String,
    Option<String>,
    Option<Uuid>,
    bool,
    Option<String>,
    Option<String>,
    Uuid,
);

pub type CurrentTurn = (
    Option<Uuid>,
    Uuid,
    bool,
    Option<Uuid>,
    String,
    Option<String>,
    Option<Uuid>,
);

pub struct Tasks {
    pool: PgPool,
    owner_id: String,
    runtime: Arc<dyn TaskRuntime>,
    events: EventBus,
    ports: TaskPorts,
}

impl Tasks {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        runtime: Arc<dyn TaskRuntime>,
        events: EventBus,
    ) -> Self {
        Self::with_ports(pool, owner_id, runtime, events, TaskPorts::default())
    }

    pub fn with_ports(
        pool: PgPool,
        owner_id: String,
        runtime: Arc<dyn TaskRuntime>,
        events: EventBus,
        ports: TaskPorts,
    ) -> Self {
        Self {
            pool,
            owner_id,
            runtime,
            events,
            ports,
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn refresh(&self) {
        self.events.refresh();
    }

    fn capture(&self, event: &str, properties: Value) {
        if let Some(analytics) = &self.ports.analytics {
            analytics.capture(event, properties);
        }
    }

    fn validate_model_value(&self, choice: &Value) -> ServiceResult<Value> {
        match &self.ports.validate_model {
            Some(validate) => validate(choice),
            None => Err(ServiceError::bad_request("Model choices are unavailable.")),
        }
    }

    async fn lock_thread(&self, conn: &mut PgConnection) -> ServiceResult<Uuid> {
        let key = format!("thread:{}", self.owner_id);
        loop {
            let found: Option<(i32,)> =
                sqlx::query_as("SELECT 1 FROM nod_locks WHERE key=$1 FOR UPDATE")
                    .bind(&key)
                    .fetch_optional(&mut *conn)
                    .await?;
            if found.is_some() {
                break;
            }
            sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
                .bind(&key)
                .execute(&mut *conn)
                .await?;
        }
        let row: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL")
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        if let Some((id,)) = row {
            return Ok(id);
        }
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO threads(id,owner_id) VALUES($1,$2) \
             ON CONFLICT (owner_id) WHERE archived_at IS NULL DO NOTHING",
        )
        .bind(id)
        .bind(&self.owner_id)
        .execute(&mut *conn)
        .await?;
        let row: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL")
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        row.map(|(id,)| id)
            .ok_or_else(|| ServiceError::internal("active thread unavailable"))
    }

    async fn preferences(&self, conn: &mut PgConnection) -> ServiceResult<QuietPrefs> {
        let row: Option<(bool, String, String, Option<String>, bool)> = sqlx::query_as(
            "SELECT quiet_hours_enabled,quiet_start,quiet_end,time_zone,proactive_paused \
             FROM preferences WHERE owner_id=$1",
        )
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(match row {
            Some((enabled, start, end, zone, paused)) => QuietPrefs {
                quiet_hours_enabled: enabled,
                quiet_start: start,
                quiet_end: end,
                time_zone: zone,
                proactive_paused: paused,
            },
            None => QuietPrefs {
                quiet_hours_enabled: true,
                quiet_start: "22:00".into(),
                quiet_end: "08:00".into(),
                time_zone: None,
                proactive_paused: true,
            },
        })
    }

    pub async fn read_on(
        &self,
        conn: &mut PgConnection,
        filter_id: Option<Uuid>,
        closed: bool,
        thread: Option<Uuid>,
    ) -> ServiceResult<Vec<Value>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH ranked AS ( \
           SELECT t.*,row_number() OVER (ORDER BY t.state='open' DESC,COALESCE(t.closed_at,t.updated_at) DESC,t.id) AS position \
           FROM tasks t LEFT JOIN turns u ON u.id=t.turn_id AND u.owner_id=t.owner_id \
           WHERE t.owner_id=$1 AND ($2::uuid IS NULL OR t.id=$2) AND ($3 OR t.state='open') \
             AND ($4::uuid IS NULL OR u.thread_id=$4) \
         ) \
         SELECT t.id,t.title,t.done_when,t.now_text,t.result,t.state,t.waiting_for,t.next_check, \
           t.message_id,t.steps,t.step_index,t.revision,t.applied_revision, \
           t.created_at,t.updated_at,t.closed_at,COALESCE((SELECT r.status FROM turns r WHERE r.owner_id=t.owner_id AND r.session_id=t.session_id AND r.status='running'),u.status) AS turn_status, \
           EXISTS(SELECT 1 FROM turns n WHERE n.owner_id=u.owner_id AND n.thread_id=u.thread_id \
             AND n.session_id=u.session_id AND n.parent_turn_id=u.id) AS answered, \
           COALESCE({},false) AS handoff, \
           COALESCE(q.text,CASE WHEN u.status='cancelled' THEN continuation.text END) AS question, \
           COALESCE(q.id,CASE WHEN u.status='cancelled' THEN continuation.id END) AS question_message_id, \
           t.finish_message_id, \
           t.model,t.bot_id,CASE WHEN t.session_id=t.id THEN {} END AS work, \
           work_schedule.model AS schedule_model \
         FROM ranked t LEFT JOIN turns u ON u.id=t.turn_id AND u.owner_id=t.owner_id \
         {} \
         LEFT JOIN LATERAL (SELECT m.id,m.text FROM messages m \
           WHERE u.status='waiting' AND m.owner_id=u.owner_id AND m.turn_id=u.id AND m.role='assistant' AND m.text<>'' AND m.hidden_at IS NULL \
           ORDER BY m.created_at DESC,m.id DESC LIMIT 1) q ON true \
         LEFT JOIN messages continuation ON continuation.id=t.continuation_message_id \
           AND continuation.owner_id=t.owner_id AND continuation.thread_id=u.thread_id \
           AND continuation.turn_id=u.id AND continuation.role='assistant' AND continuation.hidden_at IS NULL \
         WHERE t.position<=100 OR t.source_message_id IN ( \
           SELECT requested.id FROM messages offer \
           CROSS JOIN LATERAL jsonb_array_elements(offer.suggestions->'tasks') idea \
           CROSS JOIN LATERAL ( \
             SELECT m.id FROM messages m WHERE m.owner_id=offer.owner_id AND m.thread_id=offer.thread_id \
               AND m.role='user' AND m.text=idea->>'title' AND (m.created_at,m.id)>(offer.created_at,offer.id) \
             ORDER BY m.created_at,m.id LIMIT 1 \
           ) requested \
           WHERE offer.owner_id=$1 AND offer.suggestions IS NOT NULL \
         ) \
         ORDER BY t.state='open' DESC,COALESCE(t.closed_at,t.updated_at) DESC,t.id",
            active_handoff_sql(),
            work_kind_sql("t", "NULL"),
            work_origin_sql("t")
        )))
        .bind(&self.owner_id)
        .bind(filter_id)
        .bind(closed)
        .bind(thread)
        .fetch_all(&mut *conn)
        .await?;
        let mut out = Vec::new();
        for row in rows {
            let steps_raw: Value = row.get("steps");
            let steps: Vec<String> = steps_raw
                .as_array()
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let waiting_raw: Value = row.get("waiting_for");
            let task = TaskRow {
                id: row.get("id"),
                message_id: row.get("message_id"),
                steps,
                step_index: row.get("step_index"),
                revision: row.get("revision"),
                applied_revision: row.get("applied_revision"),
                title: row.get("title"),
                done_when: row.get("done_when"),
                now_text: row.get("now_text"),
                result: row.get("result"),
                state: row.get("state"),
                waiting_for: waiting_raw.as_array().cloned().unwrap_or_default(),
                next_check: row.get("next_check"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
                closed_at: row.get("closed_at"),
                turn_status: row.get("turn_status"),
                answered: row.get("answered"),
                question: row.get("question"),
                question_message_id: row.get("question_message_id"),
                finish_message_id: row.get("finish_message_id"),
                handoff: row.get("handoff"),
                model: row.get("model"),
                work: row.get("work"),
                schedule_model: row.get("schedule_model"),
                bot_id: row.get("bot_id"),
            };
            out.push(task_value(&task));
        }
        Ok(out)
    }

    pub async fn read(&self, thread: Option<Uuid>) -> ServiceResult<Vec<Value>> {
        let mut conn = self.pool.acquire().await?;
        self.read_on(&mut conn, None, true, thread).await
    }

    pub async fn own_models(&self) -> ServiceResult<Vec<Value>> {
        let rows: Vec<(Uuid, String, Value)> = sqlx::query_as(
            "SELECT id,title,model FROM tasks WHERE owner_id=$1 AND session_id=id AND model IS NOT NULL \
             AND state='open' ORDER BY updated_at DESC",
        )
        .bind(&self.owner_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(id, title, model)| json!({ "id": id.to_string(), "title": title, "model": model }))
            .collect())
    }

    pub async fn model_task(&self, conn: &mut PgConnection, id: Uuid) -> ServiceResult<String> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT title FROM tasks WHERE id=$1 AND owner_id=$2 AND session_id=id")
                .bind(id)
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        row.map(|(title,)| title)
            .ok_or_else(|| ServiceError::not_found("This task has no model of its own to change."))
    }

    pub async fn work_of(&self, conn: &mut PgConnection, id: Uuid) -> ServiceResult<Option<Value>> {
        let tasks = self.read_on(conn, Some(id), true, None).await?;
        let task = tasks.first();
        Ok(task.and_then(|task| task.get("work")).map(|work| {
            json!({
                "kind": work,
                "schedule": task
                    .and_then(|t| t.get("scheduleModel"))
                    .cloned()
                    .unwrap_or(Value::Null),
            })
        }))
    }

    pub async fn set_model_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        model: Option<&Value>,
        actor: &str,
    ) -> ServiceResult<bool> {
        let choice = match model {
            Some(model) => Some(self.validate_model_value(model)?),
            None => None,
        };
        let result = sqlx::query(
            "UPDATE tasks SET model=$3::jsonb,updated_at=now() WHERE id=$1 AND owner_id=$2 AND session_id=id \
             AND model IS DISTINCT FROM $3::jsonb",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(choice.as_ref())
        .execute(&mut *conn)
        .await?;
        if result.rows_affected() == 0 {
            let exists: Option<(i32,)> =
                sqlx::query_as("SELECT 1 FROM tasks WHERE id=$1 AND owner_id=$2 AND session_id=id")
                    .bind(id)
                    .bind(&self.owner_id)
                    .fetch_optional(&mut *conn)
                    .await?;
            if exists.is_none() {
                return Err(ServiceError::not_found(
                    "This task has no model of its own to change.",
                ));
            }
            return Ok(false);
        }
        self.capture(
            "setting_changed",
            json!({
                "setting": "task_model",
                "actor": actor,
                "state": if choice.is_some() { "configured" } else { "default" },
            }),
        );
        Ok(true)
    }

    pub async fn link(
        &self,
        conn: &mut PgConnection,
        turn_id: Uuid,
        task_id: Uuid,
    ) -> ServiceResult<()> {
        sqlx::query("UPDATE turns SET task_id=$1 WHERE id=$2 AND owner_id=$3")
            .bind(task_id)
            .bind(turn_id)
            .bind(&self.owner_id)
            .execute(&mut *conn)
            .await?;
        sqlx::query(
            "UPDATE tasks t SET turn_id=$2 WHERE t.id=$1 AND t.owner_id=$3 \
             AND NOT EXISTS(SELECT 1 FROM turns c JOIN turns u ON u.id=$2 \
               WHERE c.id=t.turn_id AND (c.created_at,c.id)>(u.created_at,u.id))",
        )
        .bind(task_id)
        .bind(turn_id)
        .bind(&self.owner_id)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    pub async fn resolve_reply(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
        message_id: Uuid,
    ) -> ServiceResult<Option<ResolvedReply>> {
        let row: Option<(Uuid, Uuid, Uuid)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT t.id AS task_id,t.turn_id AS id,t.session_id,true AS background FROM tasks t \
           JOIN turns u ON u.id=t.turn_id AND u.owner_id=t.owner_id \
           JOIN messages m ON m.owner_id=t.owner_id AND m.thread_id=u.thread_id \
           LEFT JOIN turns mt ON mt.id=m.turn_id AND mt.owner_id=m.owner_id \
           LEFT JOIN messages parent ON parent.id=m.reply_to_message_id AND parent.owner_id=m.owner_id AND parent.thread_id=m.thread_id \
           LEFT JOIN turns pt ON pt.id=parent.turn_id AND pt.owner_id=parent.owner_id \
           WHERE t.owner_id=$1 AND u.thread_id=$2 AND m.id=$3 \
             AND {TASK_MESSAGE_SQL} ORDER BY t.updated_at DESC LIMIT 1"
        )))
        .bind(&self.owner_id)
        .bind(thread_id)
        .bind(message_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row.map(|(task_id, turn_id, session_id)| ResolvedReply {
            task_id,
            turn_id,
            session_id,
        }))
    }

    pub async fn record_input(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        turn_id: Uuid,
    ) -> ServiceResult<()> {
        let row: Option<(i32, Uuid)> = sqlx::query_as(
            "UPDATE tasks SET revision=revision+1,state='open',closed_at=NULL,finish_message_id=NULL,turn_id=$3,updated_at=now() \
             WHERE id=$1 AND owner_id=$2 RETURNING revision,session_id",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(turn_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((revision, session_id)) = row else {
            return Ok(());
        };
        sqlx::query("UPDATE turns SET task_id=$1,task_revision=$2 WHERE id=$3 AND owner_id=$4")
            .bind(id)
            .bind(revision)
            .bind(turn_id)
            .bind(&self.owner_id)
            .execute(&mut *conn)
            .await?;
        sqlx::query(
            "UPDATE approvals a SET status='expired' FROM turns u \
             WHERE u.id=a.turn_id AND u.owner_id=a.owner_id AND a.owner_id=$1 AND a.status='pending' \
               AND u.session_id=$2 AND u.id<>$3 AND u.status IN ('waiting','cancelled')",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE card_interactions SET status='superseded',updated_at=now() \
             WHERE owner_id=$1 AND session_id=$2 AND status='open' AND turn_id IS DISTINCT FROM $3",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE turns SET status='cancelled',finished_at=now() \
             WHERE session_id=$1 AND owner_id=$2 AND status='waiting' AND id<>$3",
        )
        .bind(session_id)
        .bind(&self.owner_id)
        .bind(turn_id)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    async fn deliver(
        &self,
        conn: &mut PgConnection,
        task_id: Uuid,
        source_message_id: Uuid,
        parent_turn_id: Uuid,
        retry: bool,
        source_prompt: Option<&str>,
    ) -> ServiceResult<()> {
        let handoff_sql = active_handoff_sql();
        let row: Option<DeliverRow> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT t.id,t.session_id,t.state,t.activity_key,t.source_message_id, \
                  COALESCE({handoff_sql},false) AS handoff, parent.channel,parent.channel_source_id,parent.thread_id \
                FROM tasks t \
                JOIN turns parent ON parent.id=$3 AND parent.owner_id=t.owner_id \
                JOIN turns u ON u.id=t.turn_id AND u.thread_id=parent.thread_id AND u.owner_id=t.owner_id \
                WHERE t.id=$1 AND t.owner_id=$2 FOR NO KEY UPDATE OF t"
            )))
            .bind(task_id)
            .bind(&self.owner_id)
            .bind(parent_turn_id)
            .fetch_optional(&mut *conn)
            .await?;
        let Some((
            _,
            session_id,
            state,
            activity_key,
            task_source_message_id,
            handoff,
            channel,
            channel_source_id,
            _task_thread_id,
        )) = row
        else {
            return Err(ServiceError::not_found("Task not found."));
        };
        if handoff {
            return Err(ServiceError::bad_request(
                "This task is waiting on an open browser handoff. Point the owner to the Browser panel or Open browser on the task card instead of sending a task reply.",
            ));
        }
        let source_id = format!("task-delivery:{session_id}:{source_message_id}");
        let prior: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM turns WHERE owner_id=$1 AND source_id=$2")
                .bind(&self.owner_id)
                .bind(&source_id)
                .fetch_optional(&mut *conn)
                .await?;
        if prior.is_some() {
            return Ok(());
        }
        let message: Option<(String, Uuid)> = sqlx::query_as(
            "SELECT text,thread_id FROM messages WHERE id=$1 AND owner_id=$2 AND role='user'",
        )
        .bind(source_message_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((message_text, _message_thread)) = message else {
            return Err(ServiceError::bad_request(
                "A task update needs an owner message.",
            ));
        };
        let text = source_prompt.unwrap_or(&message_text).to_string();
        let closed = state != "open";
        if closed {
            let bound = retry
                && state == "done"
                && session_id == task_id
                && activity_key.is_none()
                && task_source_message_id.is_some()
                && !message_text.trim().is_empty()
                && !bare_confirmation_answer(&message_text)
                && self
                    .retry_bound(conn, task_id, session_id, source_message_id, parent_turn_id)
                    .await?;
            if !bound {
                return Err(ServiceError::bad_request(
                    "That task is closed. To continue it, reply to one of its messages.",
                ));
            }
        }
        let resolved_parent = if closed {
            turn_id_of(conn, task_id).await?
        } else {
            parent_turn_id
        };
        let turn_id = self
            .runtime
            .enqueue_turn(
                conn,
                &text,
                &EnqueueOptions {
                    source: "task".to_string(),
                    source_id: Some(source_id),
                    session_id: Some(session_id),
                    parent_turn_id: Some(resolved_parent),
                    background: true,
                    channel,
                    channel_source_id,
                    ..EnqueueOptions::default()
                },
            )
            .await?;
        let claimed = sqlx::query(
            "UPDATE turns SET message_id=$1 WHERE id=$2 AND owner_id=$3 AND message_id IS NULL RETURNING id",
        )
        .bind(source_message_id)
        .bind(turn_id)
        .bind(&self.owner_id)
        .execute(&mut *conn)
        .await?;
        if claimed.rows_affected() == 0 {
            return Ok(());
        }
        self.record_input(conn, task_id, turn_id).await
    }

    async fn retry_bound(
        &self,
        conn: &mut PgConnection,
        task_id: Uuid,
        _session_id: Uuid,
        source_message_id: Uuid,
        parent_turn_id: Uuid,
    ) -> ServiceResult<bool> {
        let withdrawn_m = withdrawn_sql("m");
        let withdrawn_a = withdrawn_sql("answered");
        let reaction_a = reaction_reply_sql("a");
        let task_turn: Option<(Uuid, Uuid)> =
            sqlx::query_as("SELECT turn_id,thread_id FROM tasks WHERE id=$1 AND owner_id=$2")
                .bind(task_id)
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        let Some((task_turn_id, thread_id)) = task_turn else {
            return Ok(false);
        };
        let row: Option<(i32,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "WITH answered AS ( \
               SELECT a.id,a.owner_id,a.turn_id,a.role FROM messages m \
               JOIN turns u ON u.id=m.turn_id AND u.id=$5 AND u.owner_id=m.owner_id AND u.source='user' \
               JOIN messages a ON a.owner_id=m.owner_id AND a.thread_id=m.thread_id \
               LEFT JOIN turns r ON r.id=a.turn_id AND r.owner_id=a.owner_id \
               WHERE m.id=$3 AND m.owner_id=$1 AND m.thread_id=$2 AND m.hidden_at IS NULL \
                 AND m.reply_to_message_id IS NULL AND m.approval_answer IS NULL AND NOT {withdrawn_m} \
                 AND a.hidden_at IS NULL \
                 AND a.created_at>m.created_at - interval '24 hours' \
                 AND (a.created_at,a.id)<(m.created_at,m.id) \
                 AND CASE WHEN u.channel='web' THEN NOT {reaction_a} \
                   ELSE COALESCE(r.channel,a.delivered_channel,'web')=u.channel END \
               ORDER BY a.created_at DESC,a.id DESC LIMIT 1 \
             ) SELECT 1 FROM answered WHERE role='assistant' AND turn_id=$4 AND NOT {withdrawn_a} \
               AND NOT EXISTS (SELECT 1 FROM approvals p WHERE p.owner_id=$1 AND p.turn_id=$4 \
                 AND (p.confirmation_message_id=answered.id OR p.status IN ('pending','confirmed','executing')))"
        )))
        .bind(&self.owner_id)
        .bind(thread_id)
        .bind(source_message_id)
        .bind(task_turn_id)
        .bind(parent_turn_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row.is_some())
    }

    pub async fn stop_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        thread_id: Uuid,
        actor: &str,
    ) -> ServiceResult<CancelledTurns> {
        let row: Option<(Uuid,)> = sqlx::query_as(
            "SELECT t.session_id FROM tasks t JOIN turns u ON u.id=t.turn_id \
             WHERE t.id=$1 AND t.owner_id=$2 AND u.thread_id=$3 FOR NO KEY UPDATE OF t",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((session_id,)) = row else {
            return Err(ServiceError::not_found("Task not found."));
        };
        let cancelled = self
            .runtime
            .cancel_turns(
                conn,
                thread_id,
                &CancelScope {
                    session_id: Some(session_id),
                    background: false,
                    bot_id: None,
                    all: false,
                },
                actor,
            )
            .await?;
        let updated = sqlx::query(
            "UPDATE tasks SET state='cancelled',closed_at=now(),updated_at=now() \
             WHERE id=$1 AND owner_id=$2 AND state='open'",
        )
        .bind(id)
        .bind(&self.owner_id)
        .execute(&mut *conn)
        .await?;
        sqlx::query(
            "UPDATE card_interactions SET status='cancelled',updated_at=now() \
             WHERE owner_id=$1 AND session_id=$2 AND status='open'",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .execute(&mut *conn)
        .await?;
        // `cancel_turns` already closes linked open tasks, so this
        // task's own UPDATE often affects 0 rows; analytics fire on
        // either path (exactly once: the UPDATE only fires when the
        // cancel-scope close missed this task).
        let closed_by_cancel = cancelled
            .tasks
            .iter()
            .any(|task| task.session_id == session_id);
        if updated.rows_affected() > 0 || closed_by_cancel {
            self.capture(
                "task_finished",
                json!({ "status": "cancelled", "actor": actor }),
            );
        }
        Ok(cancelled)
    }

    pub async fn after_stop(&self, cancelled: &CancelledTurns) {
        self.runtime.abort_turns(&cancelled.ids);
        for session in &cancelled.browsers {
            let _ = self.runtime.clear_browser(*session).await;
        }
        self.refresh();
    }

    #[allow(clippy::too_many_arguments)]
    /// Every named task must belong to the acting chat (upstream
    /// tasks.ts `own`): another chat's task is refused outright.
    async fn own_chat(
        &self,
        conn: &mut PgConnection,
        ids: &[Uuid],
        bot_id: Option<Uuid>,
    ) -> ServiceResult<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let found: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM tasks WHERE owner_id=$1 AND id=ANY($2::uuid[]) \
             AND bot_id IS NOT DISTINCT FROM $3::uuid",
        )
        .bind(&self.owner_id)
        .bind(ids)
        .bind(bot_id)
        .fetch_all(&mut *conn)
        .await?;
        let unique: HashSet<Uuid> = ids.iter().copied().collect();
        if found.len() != unique.len() {
            return Err(ServiceError::bad_request(
                "That task belongs to another chat.",
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn act(
        &self,
        conn: &mut PgConnection,
        turn: &TurnRef,
        request: &Value,
        source_message_id: Option<Uuid>,
        prior_message_id: Option<Uuid>,
        prior_handoff: bool,
        source_prompt: Option<&str>,
    ) -> ServiceResult<ActOutcome> {
        let action = parse_task_action(request)?;
        let current: Option<CurrentTurn> = sqlx::query_as(
            "SELECT task_id,session_id,proactive,message_id,channel,channel_source_id,bot_id \
                 FROM turns WHERE id=$1 AND owner_id=$2",
        )
        .bind(turn.turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((
            current_task_id,
            current_session_id,
            current_proactive,
            current_message_id,
            current_channel,
            current_channel_source_id,
            current_bot_id,
        )) = current
        else {
            return Err(ServiceError::not_found("Turn not found."));
        };
        // Chat scope (upstream tasks.ts `act`): the acting turn's
        // chat owns the tasks it can list, reply to, and stop.
        let chat_session = current_session_id == turn.thread_id
            || current_bot_id.is_some_and(|bot| current_session_id == bot);
        let same_chat = |tasks: Vec<Value>| -> Vec<Value> {
            tasks
                .into_iter()
                .filter(|task| {
                    task.get("botId")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        == current_bot_id.map(|bot| bot.to_string())
                })
                .collect()
        };
        if matches!(action, TaskAction::List) {
            let tasks = self.read_on(conn, None, true, None).await?;
            return Ok(ActOutcome::Shown(json!({ "tasks": same_chat(tasks) })));
        }
        match action {
            TaskAction::List => unreachable!(),
            TaskAction::Reply { ids, retry } => {
                if current_task_id.is_some() || !chat_session || source_message_id.is_none() {
                    return Err(ServiceError::bad_request(
                        "Only a chat can send owner updates to tasks.",
                    ));
                }
                let unique: Vec<Uuid> = {
                    let mut seen = HashSet::new();
                    ids.into_iter().filter(|id| seen.insert(*id)).collect()
                };
                if retry && unique.len() != 1 {
                    return Err(ServiceError::bad_request("A retry must name one task."));
                }
                self.own_chat(conn, &unique, current_bot_id).await?;
                for id in &unique {
                    self.deliver(
                        conn,
                        *id,
                        source_message_id.unwrap(),
                        turn.turn_id,
                        retry,
                        source_prompt,
                    )
                    .await?;
                }
                let tasks = self.read_on(conn, None, true, None).await?;
                Ok(ActOutcome::Shown(json!({ "tasks": same_chat(tasks) })))
            }
            TaskAction::Stop { id } => {
                if current_task_id.is_some() {
                    return Err(ServiceError::bad_request(
                        "Use finish to close your own task.",
                    ));
                }
                if !chat_session || source_message_id.is_none() {
                    return Err(ServiceError::bad_request("Only a chat can stop tasks."));
                }
                match id {
                    None => {
                        let cancelled = self
                            .runtime
                            .cancel_turns(
                                conn,
                                turn.thread_id,
                                &CancelScope {
                                    session_id: None,
                                    background: true,
                                    bot_id: current_bot_id,
                                    all: false,
                                },
                                "agent",
                            )
                            .await?;
                        let sessions: HashSet<Uuid> =
                            cancelled.tasks.iter().map(|task| task.session_id).collect();
                        let titles: Vec<String> = cancelled
                            .tasks
                            .iter()
                            .map(|task| task.title.clone())
                            .collect();
                        let other_runs = cancelled
                            .browsers
                            .iter()
                            .filter(|id| !sessions.contains(id))
                            .count();
                        let shown = json!({
                            "stopped": { "tasks": titles, "otherRuns": other_runs },
                            "cancelled": cancelled_value(&cancelled),
                        });
                        Ok(ActOutcome::Stopped { shown, cancelled })
                    }
                    Some(id) => {
                        self.own_chat(conn, &[id], current_bot_id).await?;
                        let cancelled = self.stop_on(conn, id, turn.thread_id, "agent").await?;
                        let task = self
                            .read_on(conn, Some(id), true, None)
                            .await?
                            .into_iter()
                            .next();
                        Ok(ActOutcome::Stopped {
                            shown: json!({ "task": task, "cancelled": cancelled_value(&cancelled) }),
                            cancelled,
                        })
                    }
                }
            }
            TaskAction::Start { .. } | TaskAction::Update { .. } | TaskAction::Finish { .. } => {
                self.act_mutate(
                    conn,
                    turn,
                    &action,
                    (
                        current_task_id,
                        current_session_id,
                        current_proactive,
                        current_message_id,
                        current_channel,
                        current_channel_source_id,
                        current_bot_id,
                    ),
                    source_message_id,
                    prior_message_id,
                    prior_handoff,
                    source_prompt,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn act_mutate(
        &self,
        conn: &mut PgConnection,
        turn: &TurnRef,
        action: &TaskAction,
        current: CurrentTurn,
        source_message_id: Option<Uuid>,
        prior_message_id: Option<Uuid>,
        prior_handoff: bool,
        source_prompt: Option<&str>,
    ) -> ServiceResult<ActOutcome> {
        let (
            current_task_id,
            current_session_id,
            current_proactive,
            current_message_id,
            current_channel,
            current_channel_source_id,
            current_bot_id,
        ) = current;
        let chat_session = current_session_id == turn.thread_id
            || current_bot_id.is_some_and(|bot| current_session_id == bot);
        let task_id: Uuid;
        let mut wake_at: Option<OffsetDateTime> = None;
        match action {
            TaskAction::Start {
                title,
                key,
                message,
                done_when,
                now,
                brief,
                steps,
                waiting_for,
                next_check,
                model,
            } => {
                if current_task_id.is_some() {
                    return Err(ServiceError::bad_request(
                        "This session already has a task. Use update.",
                    ));
                }
                let mut start_after: Option<OffsetDateTime> = None;
                if current_proactive {
                    let Some(key) = key else {
                        return Err(ServiceError::bad_request(
                            "Use a stable source record and change as the key for this work.",
                        ));
                    };
                    let prefs = self.preferences(conn).await?;
                    if prefs.proactive_paused {
                        return Err(ServiceError::bad_request("Private preparation is paused."));
                    }
                    if is_quiet_time(&prefs, OffsetDateTime::now_utc()) {
                        start_after = delivery_time(&prefs, OffsetDateTime::now_utc());
                    }
                    let existing: Option<(Uuid,)> = sqlx::query_as(
                        "SELECT t.id FROM tasks t JOIN turns u ON u.id=t.turn_id AND u.owner_id=t.owner_id \
                         WHERE t.owner_id=$1 AND u.thread_id=$2 AND t.activity_key=$3",
                    )
                    .bind(&self.owner_id)
                    .bind(turn.thread_id)
                    .bind(format!("{}:{}", turn.thread_id, key))
                    .fetch_optional(&mut *conn)
                    .await?;
                    if let Some((existing_id,)) = existing {
                        let task = self
                            .read_on(conn, Some(existing_id), true, None)
                            .await?
                            .into_iter()
                            .next();
                        return Ok(ActOutcome::Shown(task.unwrap_or(Value::Null)));
                    }
                }
                let id = Uuid::new_v4();
                let independent = current_proactive || chat_session;
                if model.is_some()
                    && (current_proactive || !independent || source_message_id.is_none())
                {
                    return Err(ServiceError::bad_request(
                        "Only a task you start from chat can have its own model.",
                    ));
                }
                let validated_model = match model {
                    Some(model) => Some(self.validate_model_value(model)?),
                    None => None,
                };
                if independent && !current_proactive && source_message_id.is_none() {
                    return Err(ServiceError::bad_request(
                        "A new task needs an owner request.",
                    ));
                }
                let prior: Option<(Uuid, String)> = match (prior_message_id, source_message_id) {
                    (Some(prior_id), Some(_)) => sqlx::query_as(
                        "SELECT m.id,m.text FROM messages m WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 \
                         AND m.turn_id=$4 AND m.role='assistant' AND m.hidden_at IS NULL \
                         AND m.attachments='[]'::jsonb AND m.presentation IS NULL AND m.answer_choices IS NULL \
                         AND NOT EXISTS(SELECT 1 FROM tasks t WHERE t.owner_id=m.owner_id AND t.message_id=m.id)",
                    )
                    .bind(prior_id)
                    .bind(&self.owner_id)
                    .bind(turn.thread_id)
                    .bind(turn.turn_id)
                    .fetch_optional(&mut *conn)
                    .await?,
                    _ => None,
                };
                let start_message = message
                    .clone()
                    .or_else(|| now.clone())
                    .unwrap_or_else(|| title.clone());
                let message_id: Option<Uuid> = if current_proactive {
                    None
                } else if let Some((prior_id, prior_text)) = &prior {
                    if resembles_task_acknowledgement(prior_text, &start_message, prior_handoff) {
                        Some(*prior_id)
                    } else {
                        Some(
                            self.insert_task_message(conn, turn, &start_message, source_message_id)
                                .await?,
                        )
                    }
                } else {
                    Some(
                        self.insert_task_message(conn, turn, &start_message, source_message_id)
                            .await?,
                    )
                };
                let session_id = if independent { id } else { current_session_id };
                let activity_key = if current_proactive {
                    key.as_ref()
                        .map(|key| format!("{}:{}", turn.thread_id, key))
                } else {
                    None
                };
                let next_check_at = next_check
                    .as_deref()
                    .map(crate::schedules::parse_iso_offset)
                    .transpose()?;
                sqlx::query(
                    "INSERT INTO tasks(id,owner_id,turn_id,session_id,source_message_id,message_id,title,done_when,brief,now_text,steps,waiting_for,next_check,applied_revision,activity_key,model,bot_id) \
                     VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)",
                )
                .bind(id)
                .bind(&self.owner_id)
                .bind(turn.turn_id)
                .bind(session_id)
                .bind(source_message_id.or(current_message_id))
                .bind(message_id)
                .bind(title)
                .bind(done_when)
                .bind(brief.clone().unwrap_or_else(|| done_when.clone()))
                .bind(now.clone().unwrap_or_else(|| start_message.clone()))
                .bind(json!(steps.clone().unwrap_or_default()))
                .bind(json!(waiting_for.clone().unwrap_or_default()))
                .bind(next_check_at)
                .bind(if independent { 0 } else { 1 })
                .bind(activity_key)
                .bind(validated_model.as_ref())
                .bind(current_bot_id)
                .execute(&mut *conn)
                .await?;
                if independent {
                    let source: Option<(String,)> = match source_message_id {
                        Some(id) => sqlx::query_as(
                            "SELECT text FROM messages WHERE id=$1 AND owner_id=$2 AND role='user'",
                        )
                        .bind(id)
                        .bind(&self.owner_id)
                        .fetch_optional(&mut *conn)
                        .await?,
                        None => None,
                    };
                    if source.is_none() && !current_proactive {
                        return Err(ServiceError::bad_request("Owner request not found."));
                    }
                    let prompt = if current_proactive {
                        brief.clone().unwrap_or_else(|| done_when.clone())
                    } else if let Some(prompt) = source_prompt {
                        prompt.to_string()
                    } else {
                        source.map(|(text,)| text).unwrap_or_default()
                    };
                    let child = self
                        .runtime
                        .enqueue_turn(
                            conn,
                            &prompt,
                            &EnqueueOptions {
                                source: if current_proactive { "event" } else { "task" }
                                    .to_string(),
                                proactive: false,
                                session_id: Some(id),
                                parent_turn_id: Some(turn.turn_id),
                                channel: Some(current_channel),
                                channel_source_id: current_channel_source_id,
                                background: true,
                                start_after,
                                ..EnqueueOptions::default()
                            },
                        )
                        .await?;
                    // This is a new independent task session. It keeps its event
                    // origin for trust checks, but is not the read-only observer.
                    sqlx::query("UPDATE turns SET message_id=$1,task_revision=1,proactive=false WHERE id=$2 AND owner_id=$3 AND session_id=$4")
                        .bind(source_message_id)
                        .bind(child)
                        .bind(&self.owner_id)
                        .bind(id)
                        .execute(&mut *conn)
                        .await?;
                    self.link(conn, child, id).await?;
                } else {
                    self.link(conn, turn.turn_id, id).await?;
                }
                task_id = id;
                wake_at = next_check_at;
            }
            TaskAction::Update {
                id,
                title,
                now,
                steps,
                step_index,
                waiting_for,
                next_check,
                wake_check,
            } => {
                if current_task_id != Some(*id) {
                    return Err(ServiceError::bad_request(
                        "Only the task session can change its progress or result.",
                    ));
                }
                if let Some(Some(check)) = wake_check {
                    if check.kind == "url_change" {
                        let valid = previewable_url(&check.target)
                            .is_some_and(|url| url.starts_with("https://"));
                        if !valid {
                            return Err(ServiceError::bad_request(
                                "wakeCheck url_change requires a public HTTPS URL without embedded credentials.",
                            ));
                        }
                    } else if check.target.starts_with('/')
                        || check
                            .target
                            .split(['\\', '/'])
                            .any(|segment| segment == "..")
                    {
                        return Err(ServiceError::bad_request(
                            "wakeCheck file_exists requires a relative path inside the task folder.",
                        ));
                    }
                }
                let next_check_at = next_check
                    .as_deref()
                    .map(crate::schedules::parse_iso_offset)
                    .transpose()?;
                let wake_json = wake_check.as_ref().map(|check| match check {
                    Some(check) => check.to_value(),
                    None => Value::Null,
                });
                let updated = sqlx::query(sqlx::AssertSqlSafe(
                    "UPDATE tasks SET title=COALESCE($8,title),now_text=COALESCE($3,now_text),steps=COALESCE($4,steps),step_index=COALESCE($5,step_index), \
               waiting_for=COALESCE($6,waiting_for),next_check=COALESCE($7,next_check), \
               wake_check=CASE WHEN $9::boolean THEN $10::jsonb ELSE wake_check END,updated_at=now() \
               WHERE id=$1 AND owner_id=$2 AND state='open' \
                 AND COALESCE($5,step_index)<GREATEST(jsonb_array_length(COALESCE($4,steps)),1)"
                        .to_string(),
                ))
                .bind(*id)
                .bind(&self.owner_id)
                .bind(now.clone())
                .bind(steps.as_ref().map(|steps| json!(steps)))
                .bind(step_index.map(|index| index as i32))
                .bind(waiting_for.as_ref().map(|waits| json!(waits)))
                .bind(next_check_at)
                .bind(title.clone())
                .bind(wake_check.is_some())
                .bind(wake_json.as_ref().filter(|value| !value.is_null()))
                .execute(&mut *conn)
                .await?;
                if updated.rows_affected() == 0 {
                    return Err(ServiceError::bad_request(
                        "The task is closed, its step index is out of range, or it has an owner update to read.",
                    ));
                }
                task_id = *id;
                wake_at = next_check_at;
            }
            TaskAction::Finish {
                id,
                status,
                result,
                verified,
            } => {
                if current_task_id != Some(*id) {
                    return Err(ServiceError::bad_request(
                        "Only the task session can change its progress or result.",
                    ));
                }
                let updated = sqlx::query(
                    "UPDATE tasks SET state=$3,result=$4,verified_note=COALESCE($5,verified_note), \
               finish_message_id=CASE WHEN $3='done' AND $6::uuid IS DISTINCT FROM message_id THEN $6 ELSE finish_message_id END, \
               wake_check=NULL,closed_at=now(),updated_at=now() \
               WHERE id=$1 AND owner_id=$2 AND state='open' AND applied_revision=revision",
                )
                .bind(*id)
                .bind(&self.owner_id)
                .bind(status)
                .bind(result)
                .bind(verified.clone())
                .bind(prior_message_id)
                .execute(&mut *conn)
                .await?;
                if updated.rows_affected() == 0 {
                    return Err(ServiceError::bad_request(
                        "The task is closed, its step index is out of range, or it has an owner update to read.",
                    ));
                }
                self.capture(
                    "task_finished",
                    json!({ "status": status, "actor": "agent" }),
                );
                if status == "done"
                    && let Some(on_done) = &self.ports.on_task_done
                {
                    on_done(*id);
                }
                if current_session_id != turn.thread_id
                    && Some(current_session_id) != current_bot_id
                {
                    let _ = self.runtime.clear_browser(current_session_id).await;
                }
                task_id = *id;
            }
            _ => unreachable!(),
        }
        if let Some(at) = wake_at {
            self.runtime.wake_thread_at(conn, at).await?;
        }
        let shown = self
            .read_on(conn, Some(task_id), true, None)
            .await?
            .into_iter()
            .next()
            .unwrap_or(Value::Null);
        Ok(ActOutcome::Shown(shown))
    }

    async fn insert_task_message(
        &self,
        conn: &mut PgConnection,
        turn: &TurnRef,
        start_message: &str,
        source_message_id: Option<Uuid>,
    ) -> ServiceResult<Uuid> {
        let reply_to = match source_message_id {
            Some(source_id) => {
                let other: Option<(i32,)> = sqlx::query_as(
                    "SELECT 1 FROM messages WHERE owner_id=$1 AND thread_id=$2 AND turn_id=$3 \
                     AND role='user' AND id<>$4",
                )
                .bind(&self.owner_id)
                .bind(turn.thread_id)
                .bind(turn.turn_id)
                .bind(source_id)
                .fetch_optional(&mut *conn)
                .await?;
                if other.is_some() {
                    Some(source_id)
                } else {
                    None
                }
            }
            None => None,
        };
        self.runtime
            .insert_assistant_message(conn, turn, start_message, reply_to)
            .await
    }

    pub async fn execute(
        &self,
        turn: &TurnRef,
        raw: &Value,
        source_message_id: Option<Uuid>,
        prior_message_id: Option<Uuid>,
        prior_handoff: bool,
        source_prompt: Option<&str>,
    ) -> ServiceResult<Value> {
        let mut tx = self.pool.begin().await?;
        self.lock_thread(tx.as_mut()).await?;
        let owner_id = self.owner_id.clone();
        let outcome = with_turn_lock(tx.as_mut(), &owner_id, turn.turn_id, async move |conn| {
            self.act(
                conn,
                turn,
                raw,
                source_message_id,
                prior_message_id,
                prior_handoff,
                source_prompt,
            )
            .await
        })
        .await?;
        tx.commit().await?;
        match outcome {
            ActOutcome::Shown(value) => {
                self.refresh();
                Ok(value)
            }
            ActOutcome::Stopped {
                mut shown,
                cancelled,
            } => {
                self.after_stop(&cancelled).await;
                if let Some(object) = shown.as_object_mut() {
                    object.remove("cancelled");
                }
                Ok(shown)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedReply {
    pub task_id: Uuid,
    pub turn_id: Uuid,
    pub session_id: Uuid,
}

pub enum ActOutcome {
    Shown(Value),
    Stopped {
        shown: Value,
        cancelled: CancelledTurns,
    },
}

fn cancelled_value(cancelled: &CancelledTurns) -> Value {
    json!({
        "tasks": cancelled.tasks.iter().map(|task| json!({
            "title": task.title,
            "sessionId": task.session_id.to_string(),
        })).collect::<Vec<_>>(),
        "ids": cancelled.ids.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
        "browsers": cancelled.browsers.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
    })
}

impl Tasks {
    pub async fn inherit(&self, turn: &TurnRef) -> ServiceResult<()> {
        let mut tx = self.pool.begin().await?;
        let owner_id = self.owner_id.clone();
        let turn_id = turn.turn_id;
        let inner_owner = owner_id.clone();
        with_turn_lock(tx.as_mut(), &owner_id, turn_id, async move |conn| {
                let parent: Option<(Uuid,)> = sqlx::query_as(
                    "SELECT t.id FROM turns u JOIN tasks t ON t.session_id=u.session_id AND t.owner_id=u.owner_id \
                     WHERE u.id=$1 AND u.owner_id=$2 AND u.task_id IS NULL ORDER BY t.created_at DESC LIMIT 1",
                )
                .bind(turn_id)
                .bind(&inner_owner)
                .fetch_optional(&mut *conn)
                .await?;
                if let Some((parent_id,)) = parent {
                    self.link(conn, turn_id, parent_id).await?;
                }
                sqlx::query(
                    "UPDATE turns p SET status='cancelled',finished_at=now() FROM turns u \
                     WHERE u.id=$1 AND u.owner_id=$2 AND u.task_id IS NOT NULL AND u.source IN ('user','task') \
                       AND p.owner_id=u.owner_id AND p.session_id=u.session_id AND p.id<>u.id AND p.status='waiting'",
                )
                .bind(turn_id)
                .bind(&inner_owner)
                .execute(&mut *conn)
                .await?;
                sqlx::query(
                    "UPDATE tasks t SET applied_revision=GREATEST(t.applied_revision,u.task_revision) FROM turns u \
                     WHERE u.id=$1 AND u.task_id=t.id AND t.owner_id=$2",
                )
                .bind(turn_id)
                .bind(&inner_owner)
                .execute(&mut *conn)
                .await?;
            Ok(())
        })
        .await?;
        tx.commit().await?;
        self.refresh();
        Ok(())
    }

    pub async fn settle(
        &self,
        turn: &TurnRef,
        result: &str,
        finish_message_id: Option<Uuid>,
    ) -> ServiceResult<()> {
        let mut tx = self.pool.begin().await?;
        self.lock_thread(tx.as_mut()).await?;
        let owner_id = self.owner_id.clone();
        let turn_id = turn.turn_id;
        let result_owned = result.to_string();
        let inner_owner = owner_id.clone();
        let settled_session: Option<(Uuid, Option<Uuid>)> = with_turn_lock(
            tx.as_mut(),
            &owner_id,
            turn_id,
            async move |conn| {
                if result_owned.is_empty() {
                    if let Some(finish_id) = finish_message_id {
                        sqlx::query(
                            "UPDATE tasks t SET finish_message_id=$3,updated_at=now() \
                             FROM turns u WHERE u.id=$1 AND u.owner_id=$2 AND t.id=u.task_id AND t.owner_id=u.owner_id \
                               AND t.state='done' AND t.finish_message_id IS NULL AND t.message_id IS DISTINCT FROM $3",
                        )
                        .bind(turn_id)
                        .bind(&inner_owner)
                        .bind(finish_id)
                        .execute(&mut *conn)
                        .await?;
                    }
                    return Ok(None);
                }
                let row: Option<(Uuid, Uuid, Option<Uuid>)> = sqlx::query_as(
                    "UPDATE tasks t SET state='done',result=$3, \
                    finish_message_id=CASE WHEN $4::uuid IS DISTINCT FROM t.message_id THEN COALESCE($4,t.finish_message_id) ELSE t.finish_message_id END, \
                    closed_at=now(),updated_at=now() \
                    FROM turns u WHERE u.id=$1 AND u.owner_id=$2 AND t.id=u.task_id AND t.owner_id=u.owner_id \
                      AND t.state='open' AND t.applied_revision=t.revision AND (t.waiting_for='[]'::jsonb OR t.session_id IS DISTINCT FROM t.id) \
                      AND (t.next_check IS NULL OR t.next_check<=now()) \
                    RETURNING t.id,t.session_id,t.bot_id",
                )
                .bind(turn_id)
                .bind(&inner_owner)
                .bind(&result_owned)
                .bind(finish_message_id)
                .fetch_optional(&mut *conn)
                .await?;
                Ok(row.map(|(_, session_id, bot_id)| (session_id, bot_id)))
            },
        )
        .await?;
        // Re-read done task id for onTaskDone when settled.
        let done_task_id: Option<Uuid> = match settled_session {
            Some((settled, _bot)) => {
                let row: Option<(Uuid,)> = sqlx::query_as(
                    "SELECT id FROM tasks WHERE owner_id=$1 AND session_id=$2 AND state='done' \
                     ORDER BY updated_at DESC LIMIT 1",
                )
                .bind(&self.owner_id)
                .bind(settled)
                .fetch_optional(tx.as_mut())
                .await?;
                row.map(|(id,)| id)
            }
            None => None,
        };
        tx.commit().await?;
        if let Some((session_id, settled_bot)) = settled_session {
            self.capture(
                "task_finished",
                json!({ "status": "done", "actor": "agent" }),
            );
            if let (Some(done_id), Some(on_done)) = (done_task_id, &self.ports.on_task_done) {
                on_done(done_id);
            }
            if session_id != turn.thread_id && Some(session_id) != settled_bot {
                let runtime = self.runtime.clone();
                tokio::spawn(async move {
                    let _ = runtime.clear_browser(session_id).await;
                });
            }
        }
        self.refresh();
        Ok(())
    }

    pub async fn context(&self, turn: &TurnRef) -> ServiceResult<Option<Value>> {
        let row: Option<(Uuid, String, String, String, i32, Option<Uuid>)> = sqlx::query_as(
            "SELECT t.id,t.title,t.brief,t.done_when,t.revision,t.message_id \
             FROM tasks t JOIN turns u ON u.task_id=t.id AND u.owner_id=t.owner_id \
             WHERE u.id=$1 AND t.owner_id=$2",
        )
        .bind(turn.turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(
            row.map(|(id, title, brief, done_when, revision, message_id)| {
                json!({
                    "id": id.to_string(),
                    "title": title,
                    "brief": brief,
                    "doneWhen": done_when,
                    "revision": revision,
                    "messageId": message_id.map(|id| id.to_string()),
                })
            }),
        )
    }

    pub async fn resume_due(&self, thread_id: Uuid) -> ServiceResult<()> {
        let (ordinary, prechecks) = {
            let mut tx = self.pool.begin().await?;
            let locked = self.lock_thread(tx.as_mut()).await?;
            if locked != thread_id {
                tx.rollback().await.ok();
                return Ok(());
            }
            let waiting_u = waiting_turn_sql("u", None);
            let rows: Vec<(Uuid, Option<Uuid>, OffsetDateTime, Option<Value>)> =
                sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "WITH due AS ( \
                       SELECT t.id,t.next_check,t.wake_check,t.turn_id \
                       FROM tasks t JOIN turns origin ON origin.id=t.turn_id AND origin.owner_id=t.owner_id \
                         AND origin.session_id=t.session_id AND origin.task_id=t.id AND origin.thread_id=$2 \
                       WHERE t.owner_id=$1 AND t.state='open' AND t.next_check<=now() \
                         AND (t.activity_key IS NULL OR NOT EXISTS (SELECT 1 FROM preferences p WHERE p.owner_id=t.owner_id AND p.proactive_paused)) \
                         AND EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=t.owner_id AND u.session_id=t.session_id AND u.thread_id=$2) \
                         AND NOT EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=t.owner_id AND u.session_id=t.session_id \
                           AND (u.status IN ('queued','running') OR ({waiting_u}))) \
                     ) \
                     SELECT due.id,due.turn_id,due.next_check,due.wake_check FROM due"
                )))
                .bind(&self.owner_id)
                .bind(thread_id)
                .fetch_all(tx.as_mut())
                .await?;
            let mut plain: Vec<(Uuid, Option<Uuid>, OffsetDateTime, Option<Value>)> = Vec::new();
            let mut with_check: Vec<(Uuid, Option<Uuid>, OffsetDateTime, Option<Value>)> =
                Vec::new();
            for row in rows {
                let parsed = row.3.as_ref().and_then(WakeCheck::parse);
                // A completed replay must skip the evaluator, which could
                // otherwise reschedule the already consumed instant.
                if parsed.is_some()
                    && self.ports.evaluate_wake_check.is_some()
                    && !self
                        .timer_identity(tx.as_mut(), thread_id, row.0, row.2)
                        .await?
                        .1
                {
                    with_check.push(row);
                } else {
                    plain.push(row);
                }
            }
            tx.commit().await?;
            (plain, with_check)
        };
        // Each timer owns one transaction. Report the first error only
        // after unrelated timers (including evaluated ones) have run.
        let mut failure = None;
        let mut resumed = false;
        for (task_id, turn_id, next_check, _) in ordinary {
            match self
                .claim_wake(thread_id, task_id, turn_id, next_check, "")
                .await
            {
                Ok(woke) => resumed |= woke,
                Err(err) => {
                    failure.get_or_insert(err);
                }
            }
        }
        let port = self.ports.evaluate_wake_check.clone();
        let Some(port) = port else {
            if resumed {
                self.refresh();
            }
            return failure.map_or(Ok(()), Err);
        };
        for (task_id, turn_id, next_check, raw_check) in prechecks {
            let Some(parsed_check) = raw_check.as_ref().and_then(WakeCheck::parse) else {
                continue;
            };
            let outcome_result = port.evaluate(thread_id, task_id, &parsed_check).await;
            let outcome = match outcome_result {
                Ok(outcome) => outcome,
                Err(error) => {
                    tracing::error!(event = "task_wake_check_failed", thread_id = %thread_id, task_id = %task_id, error = %error, "task wake check failed");
                    let failures = parsed_check.failures.unwrap_or(0) + 1;
                    let failed_reason = error.chars().take(200).collect::<String>();
                    if failures >= 3 {
                        WakeOutcome {
                            changed: true,
                            baseline: None,
                            summary: Some(format!(
                                "Wake check failed {failures} times in a row ({failed_reason})."
                            )),
                        }
                    } else {
                        let minutes = parsed_check.interval_minutes.unwrap_or(15);
                        let next_at = OffsetDateTime::now_utc() + Duration::minutes(minutes);
                        let _ = self
                            .reschedule_wake(
                                thread_id,
                                task_id,
                                next_check,
                                &WakeCheck {
                                    failures: Some(failures),
                                    ..parsed_check.clone()
                                },
                                next_at,
                            )
                            .await;
                        continue;
                    }
                }
            };
            if !outcome.changed {
                let minutes = parsed_check.interval_minutes.unwrap_or(15);
                let next_at = OffsetDateTime::now_utc() + Duration::minutes(minutes);
                let mut next_wake = parsed_check.clone();
                next_wake.failures = None;
                if let Some(baseline) = &outcome.baseline {
                    next_wake.baseline = Some(baseline.clone());
                }
                let _ = self
                    .reschedule_wake(thread_id, task_id, next_check, &next_wake, next_at)
                    .await;
                continue;
            }
            let summary = outcome
                .summary
                .as_ref()
                .map(|summary| format!(" Pre-check detected: {summary}"))
                .unwrap_or_default();
            match self
                .claim_wake(thread_id, task_id, turn_id, next_check, &summary)
                .await
            {
                Ok(woke) => resumed |= woke,
                Err(err) => {
                    failure.get_or_insert(err);
                }
            }
        }
        if resumed {
            self.refresh();
        }
        failure.map_or(Ok(()), Err)
    }

    async fn reschedule_wake(
        &self,
        thread_id: Uuid,
        task_id: Uuid,
        expected_next_check: OffsetDateTime,
        wake_check: &WakeCheck,
        next_at: OffsetDateTime,
    ) -> ServiceResult<()> {
        let mut tx = self.pool.begin().await?;
        let locked = self.lock_thread(tx.as_mut()).await?;
        if locked != thread_id {
            tx.rollback().await.ok();
            return Ok(());
        }
        let waiting_u = waiting_turn_sql("u", None);
        let result = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tasks SET next_check=$3,wake_check=$4::jsonb,updated_at=now() \
             WHERE id=$1 AND owner_id=$2 AND state='open' AND next_check=$5 \
               AND NOT EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=tasks.owner_id AND u.session_id=tasks.session_id \
                 AND (u.status IN ('queued','running') OR ({waiting_u})))"
        )))
        .bind(task_id)
        .bind(&self.owner_id)
        .bind(next_at)
        .bind(wake_check.to_value())
        .bind(expected_next_check)
        .execute(tx.as_mut())
        .await?;
        if result.rows_affected() > 0 {
            self.runtime.wake_thread_at(tx.as_mut(), next_at).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn timer_identity(
        &self,
        conn: &mut PgConnection,
        thread_id: Uuid,
        task_id: Uuid,
        expected_next_check: OffsetDateTime,
    ) -> ServiceResult<(String, bool)> {
        let source_id = format!(
            "task-check:{}:{}",
            task_id,
            expected_next_check.unix_timestamp_nanos() / 1_000_000
        );
        // Re-arming an already consumed instant is idempotent. Preserve
        // the current task pointer and never requeue the old delivery.
        let consumed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM turns WHERE owner_id=$1 AND source_id=$2
             AND task_id=$3 AND thread_id=$4 AND source='resume'
             AND status IN ('succeeded','failed','cancelled'))",
        )
        .bind(&self.owner_id)
        .bind(&source_id)
        .bind(task_id)
        .bind(thread_id)
        .fetch_one(conn)
        .await?;
        Ok((source_id, consumed))
    }

    async fn claim_wake(
        &self,
        thread_id: Uuid,
        task_id: Uuid,
        turn_id: Option<Uuid>,
        expected_next_check: OffsetDateTime,
        summary: &str,
    ) -> ServiceResult<bool> {
        let Some(turn_id) = turn_id else {
            return Ok(false);
        };
        let mut tx = self.pool.begin().await?;
        let locked = self.lock_thread(tx.as_mut()).await?;
        if locked != thread_id {
            tx.rollback().await.ok();
            return Ok(false);
        }
        let waiting_u = waiting_turn_sql("u", None);
        let claimed = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tasks SET next_check=NULL,wake_check=NULL,updated_at=now() \
             WHERE id=$1 AND owner_id=$2 AND state='open' AND next_check=$3 AND turn_id=$4 \
               AND (activity_key IS NULL OR NOT EXISTS (SELECT 1 FROM preferences p WHERE p.owner_id=tasks.owner_id AND p.proactive_paused)) \
               AND NOT EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=tasks.owner_id AND u.session_id=tasks.session_id \
                 AND (u.status IN ('queued','running') OR ({waiting_u})))"
        )))
        .bind(task_id)
        .bind(&self.owner_id)
        .bind(expected_next_check)
        .bind(turn_id)
        .execute(tx.as_mut())
        .await?;
        if claimed.rows_affected() == 0 {
            tx.rollback().await.ok();
            return Ok(false);
        }
        let (source_id, consumed) = self
            .timer_identity(tx.as_mut(), thread_id, task_id, expected_next_check)
            .await?;
        if consumed {
            tx.commit().await?;
            // Clearing next_check also changes the task list.
            return Ok(true);
        }
        self.runtime
            .resume_turn(
                tx.as_mut(),
                turn_id,
                &source_id,
                &format!(
                    "This task's planned check is due.{summary} Check what changed, then update or finish the task."
                ),
                false,
            )
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    pub async fn wake_due(&self) -> ServiceResult<()> {
        let thread_id = {
            let mut tx = self.pool.begin().await?;
            let id = self.lock_thread(tx.as_mut()).await?;
            tx.commit().await?;
            id
        };
        self.resume_due(thread_id).await
    }

    pub async fn schedule_draft(&self, id: Uuid) -> ServiceResult<Value> {
        let task: Option<(String,)> =
            sqlx::query_as("SELECT title FROM tasks WHERE id=$1 AND owner_id=$2 AND state='done'")
                .bind(id)
                .bind(&self.owner_id)
                .fetch_optional(&self.pool)
                .await?;
        let Some((title,)) = task else {
            return Err(ServiceError::not_found("Completed task not found."));
        };
        let withdrawn_m = withdrawn_sql("m");
        let messages: Vec<(String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT m.text,jsonb_array_length(m.attachments)>0 AS has_attachments \
             FROM messages m JOIN tasks t ON t.id=$1 AND t.owner_id=m.owner_id \
             WHERE m.owner_id=$2 AND m.role='user' AND NOT {withdrawn_m} AND (m.id=t.source_message_id OR m.id IN \
               (SELECT u.message_id FROM turns u WHERE u.task_id=t.id AND u.owner_id=t.owner_id) OR m.turn_id IN \
               (SELECT u.id FROM turns u WHERE u.task_id=t.id AND u.owner_id=t.owner_id)) \
             ORDER BY m.created_at,m.id"
        )))
        .bind(id)
        .bind(&self.owner_id)
        .fetch_all(&self.pool)
        .await?;
        let placeholders = [
            "Security code sent securely.",
            "Security code received securely.",
        ];
        let requests: Vec<&str> = messages
            .iter()
            .map(|(text, _)| text.as_str())
            .filter(|text| {
                !placeholders.contains(text)
                    && !memory_tree::is_unsafe_strs(&[text])
                    && !credential_url_test(text)
                    && classify_verification_kind(text) == "ordinary"
            })
            .collect();
        Ok(json!({
            "title": title,
            "prompt": requests.join("\n\n"),
            "omittedSensitive": requests.len() != messages.len(),
            "hasAttachments": messages.iter().any(|(_, has)| *has),
        }))
    }

    pub async fn chat_command(
        &self,
        conn: &mut PgConnection,
        command: &str,
        reply_to_message_id: Option<Uuid>,
        has_reply: bool,
        channel: &str,
    ) -> ServiceResult<ChatOutcome> {
        let thread_id = self.lock_thread(conn).await?;
        if command == "clear" {
            self.runtime.clear_chat_context(conn, thread_id).await?;
            return Ok(ChatOutcome {
                thread_id,
                replies: vec![json!({ "text": CHAT_CLEARED_MESSAGE })],
                cancelled: None,
            });
        }
        let time_zone: Option<(Option<String>,)> =
            sqlx::query_as("SELECT time_zone FROM preferences WHERE owner_id=$1")
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        let time_zone = time_zone.and_then(|(zone,)| zone);
        let make_reply = |data: Value, reply_to: Option<Uuid>| -> Value {
            let mut presentation_data = data;
            if let Some(zone) = &time_zone {
                presentation_data["timeZone"] = json!(zone);
            }
            let mut reply = json!({
                "text": "",
                "presentation": { "kind": "command", "command": command, "data": presentation_data },
            });
            if let Some(reply_to) = reply_to {
                reply["replyToMessageId"] = json!(reply_to.to_string());
            }
            reply
        };
        let target = match reply_to_message_id {
            Some(message_id) => self.resolve_reply(conn, thread_id, message_id).await?,
            None => None,
        };
        if has_reply && target.is_none() {
            return Ok(ChatOutcome {
                thread_id,
                replies: vec![make_reply(
                    json!({ "repliedTo": "not_a_task_message" }),
                    None,
                )],
                cancelled: None,
            });
        }
        let cancelled = if command == "stop" {
            match &target {
                Some(target) => Some(
                    self.stop_on(conn, target.task_id, thread_id, "owner")
                        .await?,
                ),
                None => Some(
                    self.runtime
                        .cancel_turns(
                            conn,
                            thread_id,
                            &CancelScope {
                                session_id: None,
                                background: false,
                                bot_id: None,
                                all: false,
                            },
                            "owner",
                        )
                        .await?,
                ),
            }
        } else {
            None
        };
        let tasks = match &target {
            Some(target) => self.read_on(conn, Some(target.task_id), true, None).await?,
            None => self.read_on(conn, None, true, None).await?,
        };
        let replies = if command == "stop" && target.is_none() {
            vec![make_reply(
                json!({ "stopped": "all_active_work_and_open_tasks" }),
                None,
            )]
        } else if !tasks.is_empty() {
            tasks
                .iter()
                .enumerate()
                .map(|(index, task)| {
                    let mut data = json!({
                        "task": task_facts(task, target.is_some() || command == "status"),
                    });
                    if index == 0 {
                        data["first"] = json!(true);
                    }
                    let reply_to = task
                        .get("questionMessageId")
                        .and_then(Value::as_str)
                        .and_then(|text| Uuid::parse_str(text).ok())
                        .or_else(|| {
                            task.get("messageId")
                                .and_then(Value::as_str)
                                .and_then(|text| Uuid::parse_str(text).ok())
                        });
                    make_reply(data, reply_to)
                })
                .collect()
        } else {
            vec![make_reply(json!({ "tasks": [] }), None)]
        };
        let _ = channel;
        Ok(ChatOutcome {
            thread_id,
            replies,
            cancelled,
        })
    }
}

pub const CHAT_CLEARED_MESSAGE: &str = "Started a fresh chat. Your tasks, files, accounts and memory are still here. Previous messages are available in search.";

pub struct ChatOutcome {
    pub thread_id: Uuid,
    pub replies: Vec<Value>,
    pub cancelled: Option<CancelledTurns>,
}

async fn turn_id_of(conn: &mut PgConnection, task_id: Uuid) -> ServiceResult<Uuid> {
    let row: Option<(Uuid,)> = sqlx::query_as("SELECT turn_id FROM tasks WHERE id=$1")
        .bind(task_id)
        .fetch_optional(&mut *conn)
        .await?;
    row.map(|(id,)| id)
        .ok_or_else(|| ServiceError::not_found("Task not found."))
}

// ---- presentation labels (action-presentation.ts subset) ----------------
// The full label tables land with the Phase 4 presentation port; the
// pattern rules below are exact, and unknown tools fall back to their
// recorded summary (upstream falls back to the table entry or summary).

pub fn tool_title(summary: &str) -> String {
    if let Some(rest) = summary.strip_prefix("browser ") {
        return format!("Browser: {}", rest.replace('_', " "));
    }
    if summary.starts_with("computer ") {
        return "Used an app".to_string();
    }
    if let Some(rest) = summary.strip_prefix("mcp  ")
        && let Some(server) = rest.split("  ").next()
        && rest.contains("  ")
    {
        return format!("Used {server}");
    }
    summary.to_string()
}

pub fn recorded_action(action: &str, target: Option<&str>) -> Value {
    if action == "NOD_browser"
        && let Some(target) = target
    {
        return json!({ "label": format!("Browser: {target}") });
    }
    let mut out = json!({ "label": action });
    if let Some(target) = target {
        out["target"] = json!(target);
    }
    out
}

const WORKSPACE_COMMANDS_SQL: &str = "SELECT s.id,u.owner_id,u.task_id,s.turn_id, \
  s.command->>'command' AS command,e.command AS result, \
  CASE WHEN e.type='tool_complete' THEN 'finished' WHEN e.type='tool_failed' THEN 'failed' \
    WHEN u.status='running' THEN 'running' ELSE 'interrupted' END AS state, \
  s.parent_run_id IS NOT NULL AS helper,s.created_at AS \"startedAt\",e.created_at AS \"finishedAt\" \
  FROM turn_events s JOIN turns u ON u.id=s.turn_id \
  LEFT JOIN LATERAL ( \
    SELECT c.type,c.command,c.created_at FROM turn_events c \
    WHERE c.turn_id=s.turn_id AND c.call_id=s.call_id AND c.type IN ('tool_complete','tool_failed') \
    ORDER BY c.created_at,c.id LIMIT 1 \
  ) e ON true \
  WHERE s.type='tool_start' AND s.call_id IS NOT NULL AND s.command->>'command' IS NOT NULL";

// ---- HTTP routes ----------------------------------------------------------

use axum::extract::{Path, State};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};

fn svc(state: &crate::AppState) -> Result<Arc<Tasks>, crate::ApiError> {
    state.tasks.clone().ok_or_else(|| {
        crate::ApiError::new(
            crate::status_code(503),
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn path_id(raw: &str) -> ServiceResult<Uuid> {
    Uuid::parse_str(raw).map_err(|_| ServiceError::bad_request("Invalid id."))
}

async fn list_handler(
    State(state): State<crate::AppState>,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(Value::Array(svc(&state)?.read(None).await?)))
}

async fn patch_title_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&raw_id)?;
    let map = body
        .as_object()
        .ok_or_else(|| ServiceError::bad_request("Invalid title."))?;
    if map.keys().any(|key| key != "title") {
        return Err(ServiceError::bad_request("Invalid title.").into());
    }
    let title = map
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty() && text.chars().count() <= 160)
        .ok_or_else(|| ServiceError::bad_request("Invalid title."))?;
    let result =
        sqlx::query("UPDATE tasks SET title=$3,updated_at=now() WHERE id=$1 AND owner_id=$2")
            .bind(id)
            .bind(&service.owner_id)
            .bind(title)
            .execute(service.pool())
            .await
            .map_err(|error| crate::ApiError::internal("patch_title", error))?;
    if result.rows_affected() == 0 {
        return Err(ServiceError::not_found("Task not found.").into());
    }
    service.refresh();
    Ok(Json(json!({ "ok": true })))
}

async fn put_model_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&raw_id)?;
    let map = body
        .as_object()
        .ok_or_else(|| ServiceError::bad_request("Invalid model."))?;
    if map.keys().any(|key| key != "model") || !map.contains_key("model") {
        return Err(ServiceError::bad_request("Invalid model.").into());
    }
    let model = match map.get("model") {
        Some(Value::Null) => None,
        Some(value) => Some(parse_model_selection(value)?),
        None => None,
    };
    let mut tx = service.pool.begin().await?;
    let changed = service
        .set_model_on(tx.as_mut(), id, model.as_ref(), "owner")
        .await?;
    let task = service
        .read_on(tx.as_mut(), Some(id), true, None)
        .await?
        .into_iter()
        .next();
    tx.commit().await?;
    if changed {
        service.refresh();
    }
    Ok(Json(task.unwrap_or(Value::Null)))
}

async fn detail_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&raw_id)?;
    let mut conn = service.pool.acquire().await?;
    let task = service
        .read_on(&mut conn, Some(id), true, None)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| ServiceError::not_found("Task not found."))?;
    let events: Vec<DetailEventRow> =
        sqlx::query_as(
            "SELECT e.id,e.type,e.summary,e.site,e.run_id AS \"runId\",e.parent_run_id AS \"parentRunId\",e.created_at AS \"createdAt\" \
             FROM turn_events e JOIN turns u ON u.id=e.turn_id \
             WHERE u.task_id=$1 AND u.owner_id=$2 AND e.type IN ('step','tool_complete','tool_failed') \
               AND NOT (e.type='tool_complete' AND e.summary='apps') \
             UNION ALL \
             SELECT a.id,'action',a.action,a.target,NULL,NULL,a.created_at \
             FROM app_actions a JOIN turns u ON u.id=a.turn_id \
             WHERE u.task_id=$1 AND u.owner_id=$2 AND a.owner_id=$2 \
             UNION ALL \
             SELECT m.id,'message',m.text,NULL,NULL,NULL,m.created_at \
             FROM messages m JOIN turns u ON u.id=m.turn_id \
             WHERE u.task_id=$1 AND u.owner_id=$2 AND m.owner_id=$2 AND m.role='assistant' AND m.text<>'' AND m.hidden_at IS NULL \
             ORDER BY 7,1",
        )
        .bind(id)
        .bind(&service.owner_id)
        .fetch_all(&mut *conn)
        .await?;
    let events: Vec<Value> = events
        .into_iter()
        .map(
            |(event_id, event_type, summary, site, run_id, parent_run_id, created_at)| {
                let base = json!({
                    "id": event_id.to_string(),
                    "type": event_type,
                    "summary": summary,
                    "site": site,
                    "runId": run_id,
                    "parentRunId": parent_run_id,
                    "createdAt": crate::schedules::iso_z(created_at),
                });
                if event_type == "action" {
                    let recorded = recorded_action(&summary, site.as_deref());
                    let mut out = base;
                    out["type"] = json!("tool_complete");
                    out["summary"] = recorded.get("label").cloned().unwrap_or(Value::Null);
                    out["site"] = recorded.get("target").cloned().unwrap_or(Value::Null);
                    out
                } else if event_type == "message" || event_type == "step" {
                    base
                } else {
                    let mut out = base;
                    out["summary"] = json!(tool_title(&summary));
                    out
                }
            },
        )
        .collect();
    Ok(Json(json!({ "task": task, "events": events })))
}

async fn commands_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&raw_id)?;
    let exists: Option<(i32,)> = sqlx::query_as("SELECT 1 FROM tasks WHERE id=$1 AND owner_id=$2")
        .bind(id)
        .bind(&service.owner_id)
        .fetch_optional(service.pool())
        .await
        .map_err(|error| crate::ApiError::internal("task_commands_exists", error))?;
    if exists.is_none() {
        return Err(ServiceError::not_found("Task not found.").into());
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT * FROM ({WORKSPACE_COMMANDS_SQL}) commands \
         WHERE task_id=$1 AND owner_id=$2 \
         ORDER BY \"startedAt\" DESC,id DESC LIMIT 200 \
       ) recent ORDER BY \"startedAt\",id"
    )))
    .bind(id)
    .bind(&service.owner_id)
    .fetch_all(service.pool())
    .await
    .map_err(|error| crate::ApiError::internal("task_commands", error))?;
    let commands: Vec<Value> = rows
        .iter()
        .map(|row| {
            let result: Option<Value> = row.get("result");
            json!({
                "id": row.get::<Uuid, _>("id").to_string(),
                "command": row.get::<Option<String>, _>("command"),
                "state": row.get::<String, _>("state"),
                "exitCode": result.as_ref().and_then(|value| value.get("exitCode")).filter(|v| v.is_number()),
                "output": result.as_ref().and_then(|value| value.get("output")).and_then(Value::as_str).unwrap_or(""),
                "helper": row.get::<bool, _>("helper"),
                "startedAt": crate::schedules::iso_z(row.get::<OffsetDateTime, _>("startedAt")),
                "finishedAt": row
                    .get::<Option<OffsetDateTime>, _>("finishedAt")
                    .map(crate::schedules::iso_z),
            })
        })
        .collect();
    Ok(Json(json!({ "commands": commands })))
}

async fn stop_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&raw_id)?;
    let cancelled = {
        let _guard = cancellation_lock().lock().await;
        let mut tx = service.pool.begin().await?;
        let thread_id = service.lock_thread(tx.as_mut()).await?;
        let cancelled = service.stop_on(tx.as_mut(), id, thread_id, "owner").await?;
        tx.commit().await?;
        cancelled
    };
    service.after_stop(&cancelled).await;
    Ok(Json(json!({ "ok": true })))
}

async fn schedule_draft_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(svc(&state)?.schedule_draft(path_id(&raw_id)?).await?))
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/tasks", get(list_handler))
        .route("/api/tasks/{id}", patch(patch_title_handler))
        .route("/api/tasks/{id}/model", put(put_model_handler))
        .route("/api/tasks/{id}", get(detail_handler))
        .route("/api/tasks/{id}/commands", get(commands_handler))
        .route("/api/tasks/{id}/stop", post(stop_handler))
        .route(
            "/api/tasks/{id}/schedule-draft",
            get(schedule_draft_handler),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_validation_matches_upstream_regex() {
        // Upstream: ^[a-z][a-z0-9:_-]{0,79}$ (thread.ts:735).
        assert!(channel_is_valid("web"));
        assert!(channel_is_valid("telegram"));
        assert!(channel_is_valid("a"));
        assert!(channel_is_valid("channel-1_x:y"));
        assert!(channel_is_valid(&"a".repeat(80)));
        assert!(!channel_is_valid(""));
        assert!(!channel_is_valid("Web"));
        assert!(!channel_is_valid("1web"));
        assert!(!channel_is_valid("-web"));
        assert!(!channel_is_valid("web/chat"));
        assert!(!channel_is_valid("web chat"));
        assert!(!channel_is_valid(&"a".repeat(81)));
    }

    #[test]
    fn validated_channel_defaults_to_web_and_rejects_invalid() {
        assert_eq!(validated_channel(None).expect("default"), "web");
        assert_eq!(
            validated_channel(Some("telegram")).expect("valid"),
            "telegram"
        );
        let error = validated_channel(Some("Web")).expect_err("invalid channel");
        assert_eq!(error.to_string(), "Invalid conversation channel.");
    }

    #[test]
    fn source_id_validation_bounds() {
        // Upstream: non-blank, at most 500 chars (thread.ts:733).
        assert!(validate_source_id(None).is_ok());
        assert!(validate_source_id(Some("task-delivery:s:m")).is_ok());
        assert!(validate_source_id(Some(&"x".repeat(500))).is_ok());
        assert!(validate_source_id(Some("")).is_err());
        assert!(validate_source_id(Some("  ")).is_err());
        assert!(validate_source_id(Some(&"x".repeat(501))).is_err());
    }

    #[test]
    fn proactive_session_overrides_explicit_session() {
        let explicit = Uuid::new_v4();
        let observer = Uuid::new_v4();
        assert_eq!(
            resolve_session_id(true, Some(explicit), Some(observer)),
            Some(observer)
        );
        assert_eq!(
            resolve_session_id(false, Some(explicit), Some(observer)),
            Some(explicit)
        );
        assert_eq!(resolve_session_id(false, None, Some(observer)), None);
    }

    #[test]
    fn browsers_exclude_main_session_and_dedupe() {
        let thread = Uuid::new_v4();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        assert_eq!(
            browsers_of(thread, &[thread, a, a], &[b, a, thread]),
            vec![a, b]
        );
        assert!(browsers_of(thread, &[thread], &[]).is_empty());
    }

    #[test]
    fn live_fence_matches_only_current_registration() {
        let registry = TurnRegistry::new();
        let turn = Uuid::new_v4();
        let thread = Uuid::new_v4();
        assert!(!live_fence_matches(&registry, turn, 1));
        registry.register(turn, thread, 3);
        assert!(live_fence_matches(&registry, turn, 3));
        assert!(!live_fence_matches(&registry, turn, 2));
        // Superseded registration: the stale fence no longer matches.
        registry.register(turn, thread, 4);
        assert!(!live_fence_matches(&registry, turn, 3));
        assert!(live_fence_matches(&registry, turn, 4));
        registry.unregister(turn, 4);
        assert!(!live_fence_matches(&registry, turn, 4));
    }

    #[test]
    fn abort_turns_cancels_registry_tokens() {
        let registry = Arc::new(TurnRegistry::new());
        let runtime = ThreadTaskRuntime::new(
            "owner-test",
            registry.clone(),
            Arc::new(Notify::new()),
            Arc::new(AtomicBool::new(false)),
        );
        let turn = Uuid::new_v4();
        let token = registry.register(turn, Uuid::new_v4(), 1);
        runtime.abort_turns(&[turn]);
        assert!(token.is_cancelled());
        // Unknown ids are a no-op, so post-commit re-abort is safe.
        runtime.abort_turns(&[Uuid::new_v4()]);
    }

    #[tokio::test]
    async fn delayed_wake_notifies_after_the_delay() {
        let wake = Arc::new(Notify::new());
        let shutdown = Arc::new(AtomicBool::new(false));
        arm_delayed_wake(
            OffsetDateTime::now_utc() + time::Duration::milliseconds(30),
            &wake,
            &shutdown,
        );
        tokio::time::timeout(std::time::Duration::from_secs(2), wake.notified())
            .await
            .expect("delayed wake fires");
    }

    #[tokio::test]
    async fn delayed_wake_is_suppressed_on_shutdown() {
        let wake = Arc::new(Notify::new());
        let shutdown = Arc::new(AtomicBool::new(true));
        arm_delayed_wake(
            OffsetDateTime::now_utc() + time::Duration::milliseconds(30),
            &wake,
            &shutdown,
        );
        let fired =
            tokio::time::timeout(std::time::Duration::from_millis(300), wake.notified()).await;
        assert!(fired.is_err(), "shutdown suppresses the wake");
    }

    #[tokio::test]
    async fn clear_browser_default_is_a_noop() {
        // Browser clearing stays with the Slice 8 browser port; the
        // trait default is Ok and production inherits it.
        let runtime = ThreadTaskRuntime::new(
            "owner-test",
            Arc::new(TurnRegistry::new()),
            Arc::new(Notify::new()),
            Arc::new(AtomicBool::new(false)),
        );
        assert!(runtime.clear_browser(Uuid::new_v4()).await.is_ok());
    }

    // Regression pin for area cancel-scope-bot on the production
    // `ThreadTaskRuntime` path: with no session restriction,
    // `bot_id=Some(..)` together with `all=true` cancels every live
    // chat in the thread (main, both bots, background) and leaves
    // terminal turns untouched.
    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn cancel_scope_bot_with_all_thread_runtime_cancels_every_chat() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("cancel-scope-tasks-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let bot_a = Uuid::new_v4();
        let bot_b = Uuid::new_v4();
        let bg_session = Uuid::new_v4();
        let main_turn = Uuid::new_v4();
        let bot_a_turn = Uuid::new_v4();
        let bot_b_turn = Uuid::new_v4();
        let bg_turn = Uuid::new_v4();
        let done_bot_turn = Uuid::new_v4();
        let thread_id = {
            let mut conn = pool.acquire().await.unwrap();
            let thread_id = lock_active_thread(&mut conn, &owner).await.unwrap();
            for (id, session_id, bot_id, background, status) in [
                (main_turn, thread_id, None, false, "queued"),
                (bot_a_turn, bot_a, Some(bot_a), false, "queued"),
                (bot_b_turn, bot_b, Some(bot_b), false, "running"),
                (bg_turn, bg_session, None, true, "queued"),
                (done_bot_turn, bot_a, Some(bot_a), false, "succeeded"),
            ] {
                sqlx::query(
                    "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,background,bot_id,fence_token) \
                     VALUES($1,$2,$3,$4,'user','cancel scope work',$5,$6,$7,1)",
                )
                .bind(id)
                .bind(&owner)
                .bind(thread_id)
                .bind(session_id)
                .bind(status)
                .bind(background)
                .bind(bot_id)
                .execute(&mut *conn)
                .await
                .unwrap();
            }
            thread_id
        };
        let registry = Arc::new(TurnRegistry::new());
        registry.register(bot_b_turn, thread_id, 1);
        let runtime = ThreadTaskRuntime::new(
            owner.clone(),
            registry.clone(),
            Arc::new(Notify::new()),
            Arc::new(AtomicBool::new(false)),
        );
        let mut conn = pool.acquire().await.unwrap();
        let cancelled = runtime
            .cancel_turns(
                &mut conn,
                thread_id,
                &CancelScope {
                    session_id: None,
                    background: false,
                    bot_id: Some(bot_a),
                    all: true,
                },
                "agent",
            )
            .await
            .unwrap();
        let mut ids = cancelled.ids.clone();
        ids.sort();
        let mut expected = vec![main_turn, bot_a_turn, bot_b_turn, bg_turn];
        expected.sort();
        assert_eq!(ids, expected);
        assert!(
            registry
                .token(bot_b_turn)
                .expect("registered token")
                .is_cancelled()
        );
        for turn in [main_turn, bot_a_turn, bot_b_turn, bg_turn] {
            let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
                .bind(turn)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(status, "cancelled");
        }
        let (status,): (String,) = sqlx::query_as("SELECT status FROM turns WHERE id = $1")
            .bind(done_bot_turn)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "succeeded");
    }
}
