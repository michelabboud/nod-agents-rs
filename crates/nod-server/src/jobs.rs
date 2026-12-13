//! In-schema job store replacing pg-boss (Phase 2 slice G).
//!
//! Upstream runs schedules, thread drains and maintenance through
//! pg-boss queues in the same Postgres. This module replicates the
//! subset upstream uses, on `nod_jobs`/`nod_job_schedules` tables in
//! the application schema:
//!
//! - `create_queue(name, defaults)` — queue-level retry defaults.
//! - `send` — insert a job (with `db.executeSql` semantics: callers
//!   pass the connection of their own transaction, so job rows commit
//!   and roll back with the caller's writes, exactly as upstream).
//!   Singleton keys dedupe against live jobs per `singletonOn`.
//! - `cancel` / `get_job_by_id` — by queue and id.
//! - `schedule` — pg-boss cron registration (name = queue unless the
//!   caller overrides); `materialize_due` emits due cron jobs and
//!   advances each schedule once, rescheduling from `now` after
//!   downtime, as pg-boss does.
//! - Workers claim ready jobs (`FOR UPDATE SKIP LOCKED`, highest
//!   priority first), run the handler, then complete, fail with
//!   retry/backoff, defer (requeue untouched — used while a handler
//!   port is unavailable), or expire (claim older than
//!   `expire_in_seconds` since start/heartbeat is reclaimed through
//!   the same retry path).
//!
//! States mirror pg-boss: created, active, completed, failed,
//! cancelled. Retry delay: `retry_delay` seconds, multiplied by
//! `2^retry_count` when backoff is on (pg-boss semantics).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, Postgres, Row};
use time::{Duration as TimeDuration, OffsetDateTime};
use tokio::time::Instant;
use uuid::Uuid;

use crate::cron;

#[derive(Debug, Clone)]
pub struct Job {
    pub id: Uuid,
    pub queue: String,
    pub name: String,
    pub data: Value,
    pub priority: i32,
    pub retry_limit: i32,
    pub retry_delay_secs: i32,
    pub retry_backoff: bool,
    pub expire_in_secs: i32,
    pub singleton_key: Option<String>,
    pub state: String,
    pub start_after: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub retry_count: i32,
    pub last_error: Option<String>,
    pub claim_id: Option<Uuid>,
}

impl Job {
    fn from_row(row: &sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.try_get("id")?,
            queue: row.try_get("queue")?,
            name: row.try_get("name")?,
            data: row.try_get("data")?,
            priority: row.try_get("priority")?,
            retry_limit: row.try_get("retry_limit")?,
            retry_delay_secs: row.try_get("retry_delay_secs")?,
            retry_backoff: row.try_get("retry_backoff")?,
            expire_in_secs: row.try_get("expire_in_secs")?,
            singleton_key: row.try_get("singleton_key")?,
            state: row.try_get("state")?,
            start_after: row.try_get("start_after")?,
            started_at: row.try_get("started_at")?,
            retry_count: row.try_get("retry_count")?,
            last_error: row.try_get("last_error")?,
            claim_id: row.try_get("claim_id")?,
        })
    }
}

pub const JOB_COLUMNS: &str = "id,queue,name,data,priority,retry_limit,retry_delay_secs,\
     retry_backoff,expire_in_secs,singleton_key,state,start_after,started_at,\
     retry_count,last_error,claim_id";

// Old queue defaults could store zero. Give those jobs the shortest renewable lease.
const MIN_JOB_EXPIRY_SECS: i32 = 1;

#[derive(Debug, Clone, Default)]
pub struct QueueDefaults {
    pub retry_limit: i32,
    pub retry_delay_secs: i32,
    pub retry_backoff: bool,
    pub expire_in_secs: i32,
}

#[derive(Debug, Clone, Default)]
pub struct SendOptions {
    pub start_after: Option<OffsetDateTime>,
    pub retry_limit: Option<i32>,
    pub retry_delay: Option<i32>,
    pub retry_backoff: Option<bool>,
    pub expire_in_seconds: Option<i32>,
    pub singleton_key: Option<String>,
    /// pg-boss `singletonOn`: space-separated union of `running` and
    /// `exec_time`. Unset with a key dedupes against created/active.
    pub singleton_on: Option<String>,
    pub priority: Option<i32>,
}

#[derive(Debug)]
pub enum JobError {
    Db(sqlx::Error),
    Cron(String),
    LostClaim,
    LeaseUnconfirmed,
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobError::Db(error) => write!(f, "database operation failed: {error}"),
            JobError::Cron(message) => write!(f, "{message}"),
            JobError::LostClaim => write!(f, "job claim ownership lost"),
            JobError::LeaseUnconfirmed => {
                write!(f, "job claim expired without a confirmed renewal")
            }
        }
    }
}

impl std::error::Error for JobError {}

impl From<sqlx::Error> for JobError {
    fn from(error: sqlx::Error) -> Self {
        JobError::Db(error)
    }
}

impl From<cron::CronError> for JobError {
    fn from(error: cron::CronError) -> Self {
        JobError::Cron(error.to_string())
    }
}

pub async fn create_queue(
    conn: &mut PgConnection,
    name: &str,
    defaults: QueueDefaults,
) -> Result<(), JobError> {
    sqlx::query(
        "INSERT INTO nod_job_queues(name,retry_limit,retry_delay_secs,retry_backoff,expire_in_secs) \
         VALUES($1,$2,$3,$4,$5) \
         ON CONFLICT(name) DO UPDATE SET retry_limit=EXCLUDED.retry_limit,\
           retry_delay_secs=EXCLUDED.retry_delay_secs,retry_backoff=EXCLUDED.retry_backoff,\
           expire_in_secs=EXCLUDED.expire_in_secs",
    )
    .bind(name)
    .bind(defaults.retry_limit)
    .bind(defaults.retry_delay_secs)
    .bind(defaults.retry_backoff)
    .bind(defaults.expire_in_secs)
    .execute(conn)
    .await?;
    Ok(())
}

async fn queue_defaults(conn: &mut PgConnection, queue: &str) -> Result<QueueDefaults, JobError> {
    let row = sqlx::query(
        "SELECT retry_limit,retry_delay_secs,retry_backoff,expire_in_secs \
         FROM nod_job_queues WHERE name=$1",
    )
    .bind(queue)
    .fetch_optional(conn)
    .await?;
    Ok(match row {
        Some(row) => QueueDefaults {
            retry_limit: row.get("retry_limit"),
            retry_delay_secs: row.get("retry_delay_secs"),
            retry_backoff: row.get("retry_backoff"),
            expire_in_secs: row.get("expire_in_secs"),
        },
        None => QueueDefaults {
            retry_limit: 0,
            retry_delay_secs: 0,
            retry_backoff: false,
            expire_in_secs: 900,
        },
    })
}

/// pg-boss `send(queue, data, options)`. On a singleton hit the
/// existing job id is returned, as pg-boss does.
pub async fn send_on(
    conn: &mut PgConnection,
    queue: &str,
    data: Value,
    options: &SendOptions,
) -> Result<Uuid, JobError> {
    let defaults = queue_defaults(conn, queue).await?;
    let start_after = options.start_after.unwrap_or_else(OffsetDateTime::now_utc);
    let retry_limit = options.retry_limit.unwrap_or(defaults.retry_limit);
    let retry_delay = options.retry_delay.unwrap_or(defaults.retry_delay_secs);
    let retry_backoff = options.retry_backoff.unwrap_or(defaults.retry_backoff);
    let expire_in = options.expire_in_seconds.unwrap_or(defaults.expire_in_secs);
    let singleton_on = options.singleton_on.as_deref().unwrap_or("");
    let dedupe_running = options.singleton_key.is_some()
        && (singleton_on.is_empty()
            || singleton_on
                .split_whitespace()
                .any(|part| part == "running"));
    let dedupe_exec_time = options.singleton_key.as_ref().is_some_and(|_| {
        singleton_on
            .split_whitespace()
            .any(|part| part == "exec_time")
    });

    let existing: Option<(Uuid,)> = if dedupe_running || dedupe_exec_time {
        sqlx::query_as(
            "SELECT id FROM nod_jobs WHERE queue=$1 AND singleton_key=$2 \
             AND (($3 AND state IN ('created','active')) \
               OR ($4 AND start_after=$5 AND state IN ('created','active','completed','failed'))) \
             ORDER BY created_at LIMIT 1",
        )
        .bind(queue)
        .bind(options.singleton_key.as_deref().unwrap_or(""))
        .bind(dedupe_running)
        .bind(dedupe_exec_time)
        .bind(start_after)
        .fetch_optional(&mut *conn)
        .await?
    } else {
        None
    };
    if let Some((id,)) = existing {
        return Ok(id);
    }

    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO nod_jobs(id,queue,name,data,priority,retry_limit,retry_delay_secs,\
           retry_backoff,expire_in_secs,singleton_key,singleton_on,start_after) \
         VALUES($1,$2,'',$3,$4,$5,$6,$7,$8,$9,$10,$11)",
    )
    .bind(id)
    .bind(queue)
    .bind(&data)
    .bind(options.priority.unwrap_or(0))
    .bind(retry_limit)
    .bind(retry_delay)
    .bind(retry_backoff)
    .bind(expire_in)
    .bind(options.singleton_key.as_deref())
    .bind(options.singleton_on.as_deref())
    .bind(start_after)
    .execute(conn)
    .await?;
    Ok(id)
}

pub async fn send(
    pool: &PgPool,
    queue: &str,
    data: Value,
    options: &SendOptions,
) -> Result<Uuid, JobError> {
    let mut conn = pool.acquire().await?;
    send_on(&mut conn, queue, data, options).await
}

/// pg-boss `cancel(queue, id)` on the caller's connection.
pub async fn cancel_on(conn: &mut PgConnection, queue: &str, id: Uuid) -> Result<bool, JobError> {
    let result = sqlx::query(
        "UPDATE nod_jobs SET state='cancelled',updated_at=now() \
         WHERE id=$1 AND queue=$2 AND state IN ('created','active')",
    )
    .bind(id)
    .bind(queue)
    .execute(conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

pub async fn get_job_by_id_on(
    conn: &mut PgConnection,
    queue: &str,
    id: Uuid,
) -> Result<Option<Job>, JobError> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {JOB_COLUMNS} FROM nod_jobs WHERE id=$1 AND queue=$2"
    )))
    .bind(id)
    .bind(queue)
    .fetch_optional(conn)
    .await?;
    Ok(row.as_ref().map(Job::from_row).transpose()?)
}

pub async fn get_job_by_id(pool: &PgPool, queue: &str, id: Uuid) -> Result<Option<Job>, JobError> {
    let mut conn = pool.acquire().await?;
    get_job_by_id_on(&mut conn, queue, id).await
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleOptions {
    pub queue: Option<String>,
    pub key: String,
    pub time_zone: String,
    pub retry_limit: Option<i32>,
    pub retry_delay: Option<i32>,
    pub retry_backoff: Option<bool>,
    pub expire_in_seconds: Option<i32>,
}

/// pg-boss `schedule(name, cron, data, options)`: registers (or
/// replaces) the cron row; the next fire is the first occurrence
/// strictly after now.
pub async fn schedule(
    pool: PgPool,
    name: &str,
    cron_text: &str,
    data: Value,
    options: &ScheduleOptions,
) -> Result<(), JobError> {
    let queue = options.queue.as_deref().unwrap_or(name);
    let zone = if options.time_zone.is_empty() {
        "UTC"
    } else {
        options.time_zone.as_str()
    };
    let next = cron::next_occurrence(cron_text, zone, OffsetDateTime::now_utc())?
        .ok_or_else(|| JobError::Cron("cron expression has no future occurrence".into()))?;
    let mut conn = pool.acquire().await?;
    sqlx::query(
        "INSERT INTO nod_job_schedules(queue,name,cron,time_zone,data,key,retry_limit,\
           retry_delay_secs,retry_backoff,expire_in_secs,next_run_at) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) \
         ON CONFLICT(queue,name,key) DO UPDATE SET cron=EXCLUDED.cron,\
           time_zone=EXCLUDED.time_zone,data=EXCLUDED.data,\
           retry_limit=EXCLUDED.retry_limit,retry_delay_secs=EXCLUDED.retry_delay_secs,\
           retry_backoff=EXCLUDED.retry_backoff,expire_in_secs=EXCLUDED.expire_in_secs,\
           next_run_at=EXCLUDED.next_run_at,updated_at=now()",
    )
    .bind(queue)
    .bind(name)
    .bind(cron_text)
    .bind(zone)
    .bind(&data)
    .bind(&options.key)
    .bind(options.retry_limit)
    .bind(options.retry_delay)
    .bind(options.retry_backoff)
    .bind(options.expire_in_seconds)
    .bind(next)
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Emits one job per due cron schedule and advances it. After
/// downtime the missed slot still fires once and the schedule next
/// lands strictly after now (pg-boss behaviour).
pub async fn materialize_due(pool: &PgPool, now: OffsetDateTime) -> Result<Vec<Job>, JobError> {
    let mut tx = pool.begin().await?;
    let rows = sqlx::query(
        "SELECT queue,name,cron,time_zone,data,key,retry_limit,retry_delay_secs,retry_backoff,\
           expire_in_secs,next_run_at FROM nod_job_schedules \
         WHERE next_run_at<=$1 ORDER BY next_run_at FOR UPDATE SKIP LOCKED",
    )
    .bind(now)
    .fetch_all(tx.as_mut())
    .await?;
    let mut emitted = Vec::new();
    for row in rows {
        let queue: String = row.get("queue");
        let name: String = row.get("name");
        let cron_text: String = row.get("cron");
        let zone: String = row.get("time_zone");
        let data: Value = row.get("data");
        let scheduled_for: OffsetDateTime = row.get("next_run_at");
        let defaults = QueueDefaults {
            retry_limit: row.get::<Option<i32>, _>("retry_limit").unwrap_or(0),
            retry_delay_secs: row.get::<Option<i32>, _>("retry_delay_secs").unwrap_or(0),
            retry_backoff: row.get::<Option<bool>, _>("retry_backoff").unwrap_or(false),
            expire_in_secs: row.get::<Option<i32>, _>("expire_in_secs").unwrap_or(900),
        };
        let mut job_data = data.as_object().cloned().unwrap_or_default();
        job_data.insert(
            "_cronScheduledFor".to_string(),
            json!(scheduled_for.to_string()),
        );
        let id = send_on(
            tx.as_mut(),
            &queue,
            Value::Object(job_data),
            &SendOptions {
                start_after: Some(scheduled_for),
                retry_limit: Some(defaults.retry_limit),
                retry_delay: Some(defaults.retry_delay_secs),
                retry_backoff: Some(defaults.retry_backoff),
                expire_in_seconds: Some(defaults.expire_in_secs),
                ..SendOptions::default()
            },
        )
        .await?;
        // pg-boss cron jobs carry the schedule name as the job name.
        sqlx::query("UPDATE nod_jobs SET name=$2 WHERE id=$1")
            .bind(id)
            .bind(&name)
            .execute(tx.as_mut())
            .await?;
        let after_slot = cron::next_occurrence(&cron_text, &zone, scheduled_for)?;
        let next_run = match after_slot {
            Some(candidate) if candidate > now => Some(candidate),
            _ => cron::next_occurrence(&cron_text, &zone, now)?,
        };
        match next_run {
            Some(next) => {
                sqlx::query(
                    "UPDATE nod_job_schedules SET next_run_at=$4,updated_at=now() \
                     WHERE queue=$1 AND name=$2 AND key=$3",
                )
                .bind(&queue)
                .bind(&name)
                .bind(row.get::<String, _>("key"))
                .bind(next)
                .execute(tx.as_mut())
                .await?;
            }
            None => {
                sqlx::query("DELETE FROM nod_job_schedules WHERE queue=$1 AND name=$2 AND key=$3")
                    .bind(&queue)
                    .bind(&name)
                    .bind(row.get::<String, _>("key"))
                    .execute(tx.as_mut())
                    .await?;
            }
        }
        if let Some(job) = get_job_by_id_on(tx.as_mut(), &queue, id).await? {
            emitted.push(job);
        }
    }
    tx.commit().await?;
    Ok(emitted)
}

fn retry_delay(retry_delay_secs: i32, retry_backoff: bool, retry_count: i32) -> i64 {
    let base = i64::from(retry_delay_secs.max(0));
    if retry_backoff {
        base.saturating_mul(1i64 << retry_count.min(20))
    } else {
        base
    }
}

/// Reclaims active jobs past their expiry (no heartbeat since start
/// or last heartbeat) through the normal retry path.
pub async fn reclaim_expired(
    pool: &PgPool,
    queue: Option<&str>,
    now: OffsetDateTime,
) -> Result<u64, JobError> {
    let mut tx = pool.begin().await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {JOB_COLUMNS} FROM nod_jobs WHERE state='active' \
         AND COALESCE(heartbeat_at,started_at) + GREATEST(expire_in_secs,$3) * interval '1 second' <= $1 \
         AND ($2::text IS NULL OR queue=$2) FOR UPDATE"
    )))
    .bind(now)
    .bind(queue)
    .bind(MIN_JOB_EXPIRY_SECS)
    .fetch_all(tx.as_mut())
    .await?;
    let mut count = 0u64;
    for row in rows {
        let job = Job::from_row(&row)?;
        if job.retry_count < job.retry_limit {
            let delay = retry_delay(job.retry_delay_secs, job.retry_backoff, job.retry_count);
            sqlx::query(
                "UPDATE nod_jobs SET state='created',retry_count=retry_count+1,\
                   started_at=NULL,heartbeat_at=NULL,claim_id=NULL,\
                   start_after=$3 + $4 * interval '1 second',\
                   last_error='job expired',updated_at=now() WHERE id=$1 AND queue=$2",
            )
            .bind(job.id)
            .bind(&job.queue)
            .bind(now)
            .bind(delay)
            .execute(tx.as_mut())
            .await?;
        } else {
            sqlx::query(
                "UPDATE nod_jobs SET state='failed',completed_at=now(),claim_id=NULL,\
                   last_error='job expired',updated_at=now() WHERE id=$1 AND queue=$2",
            )
            .bind(job.id)
            .bind(&job.queue)
            .execute(tx.as_mut())
            .await?;
        }
        count += 1;
    }
    tx.commit().await?;
    Ok(count)
}

/// Claims the next ready job: highest priority, then earliest
/// start_after/creation (pg-boss order).
pub async fn claim_next(
    pool: &PgPool,
    queue: &str,
    name: Option<&str>,
    now: OffsetDateTime,
) -> Result<Option<Job>, JobError> {
    let claim_id = Uuid::new_v4();
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE nod_jobs SET state='active',started_at=$3,heartbeat_at=$3,claim_id=$4,updated_at=now() \
         WHERE id=(SELECT id FROM nod_jobs WHERE queue=$1 AND state='created' \
           AND start_after<=$3 AND ($2::text IS NULL OR name=$2) \
           ORDER BY priority DESC,start_after,created_at FOR UPDATE SKIP LOCKED LIMIT 1) \
         RETURNING {JOB_COLUMNS}"
    )))
    .bind(queue)
    .bind(name)
    .bind(now)
    .bind(claim_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.as_ref().map(Job::from_row).transpose()?)
}

pub async fn complete(pool: &PgPool, job: &Job) -> Result<(), JobError> {
    let result = sqlx::query(
        "UPDATE nod_jobs SET state='completed',completed_at=now(),claim_id=NULL,updated_at=now() \
         WHERE id=$1 AND queue=$2 AND state='active' AND claim_id IS NOT DISTINCT FROM $3",
    )
    .bind(job.id)
    .bind(&job.queue)
    .bind(job.claim_id)
    .execute(pool)
    .await?;
    if result.rows_affected() != 1 {
        return Err(JobError::LostClaim);
    }
    Ok(())
}

/// Marks a claimed job failed; with retries left it returns to
/// `created` after the retry delay instead.
pub async fn fail(pool: &PgPool, job: &Job, message: &str) -> Result<(), JobError> {
    let now = OffsetDateTime::now_utc();
    let result = if job.retry_count < job.retry_limit {
        let delay = retry_delay(job.retry_delay_secs, job.retry_backoff, job.retry_count);
        sqlx::query(
            "UPDATE nod_jobs SET state='created',retry_count=retry_count+1,started_at=NULL,\
               heartbeat_at=NULL,claim_id=NULL,start_after=$3 + $4 * interval '1 second',\
               last_error=$5,updated_at=now() \
             WHERE id=$1 AND queue=$2 AND state='active' AND claim_id IS NOT DISTINCT FROM $6",
        )
        .bind(job.id)
        .bind(&job.queue)
        .bind(now)
        .bind(delay)
        .bind(message)
        .bind(job.claim_id)
        .execute(pool)
        .await?
    } else {
        sqlx::query(
            "UPDATE nod_jobs SET state='failed',completed_at=now(),claim_id=NULL,last_error=$3,updated_at=now() \
             WHERE id=$1 AND queue=$2 AND state='active' AND claim_id IS NOT DISTINCT FROM $4",
        )
        .bind(job.id)
        .bind(&job.queue)
        .bind(message)
        .bind(job.claim_id)
        .execute(pool)
        .await?
    };
    if result.rows_affected() != 1 {
        return Err(JobError::LostClaim);
    }
    Ok(())
}

/// Returns a claimed job to `created` at `until` without consuming a
/// retry — the seam for handlers whose port is not wired yet.
pub async fn defer(
    pool: &PgPool,
    job: &Job,
    until: OffsetDateTime,
    message: &str,
) -> Result<(), JobError> {
    let result = sqlx::query(
        "UPDATE nod_jobs SET state='created',started_at=NULL,heartbeat_at=NULL,claim_id=NULL,\
           start_after=$3,last_error=$4,updated_at=now() \
         WHERE id=$1 AND queue=$2 AND state='active' AND claim_id IS NOT DISTINCT FROM $5",
    )
    .bind(job.id)
    .bind(&job.queue)
    .bind(until)
    .bind(message)
    .bind(job.claim_id)
    .execute(pool)
    .await?;
    if result.rows_affected() != 1 {
        return Err(JobError::LostClaim);
    }
    Ok(())
}

pub async fn heartbeat(pool: &PgPool, job: &Job) -> Result<(), JobError> {
    let result = sqlx::query(
        "UPDATE nod_jobs SET heartbeat_at=now(),updated_at=now() \
         WHERE id=$1 AND queue=$2 AND state='active' AND claim_id IS NOT DISTINCT FROM $3",
    )
    .bind(job.id)
    .bind(&job.queue)
    .bind(job.claim_id)
    .execute(pool)
    .await?;
    if result.rows_affected() != 1 {
        return Err(JobError::LostClaim);
    }
    Ok(())
}

#[derive(Debug)]
pub enum JobFailure {
    /// Handler failed; retry/fail per the job's policy.
    Failed(String),
    /// Handler port unavailable right now; requeue untouched.
    Defer {
        until: OffsetDateTime,
        message: String,
    },
}

#[async_trait]
pub trait JobHandler: Send + Sync {
    /// The worker may drop this future on claim loss. Effects already submitted
    /// need their own ownership check or must be safe to repeat.
    async fn handle(&self, job: &Job) -> Result<(), JobFailure>;
}

/// One claim/run/settle cycle. Returns true when a job ran.
pub async fn process_one(
    pool: &PgPool,
    queue: &str,
    name: Option<&str>,
    handler: &dyn JobHandler,
) -> Result<bool, JobError> {
    reclaim_expired(pool, Some(queue), OffsetDateTime::now_utc()).await?;
    let claimed_at = Instant::now();
    let Some(job) = claim_next(pool, queue, name, OffsetDateTime::now_utc()).await? else {
        return Ok(false);
    };
    let lease = Duration::from_secs(job.expire_in_secs.max(MIN_JOB_EXPIRY_SECS) as u64);
    if claimed_at.elapsed() >= lease {
        return Err(JobError::LeaseUnconfirmed);
    }
    // Dropping either branch drops its work, even when the handler unwinds.
    let outcome = tokio::select! {
        biased;
        error = renew_claim(pool, &job, claimed_at, lease) => return Err(error),
        outcome = handler.handle(&job) => outcome,
    };
    match outcome {
        Ok(()) => complete(pool, &job).await?,
        Err(JobFailure::Failed(message)) => fail(pool, &job, &message).await?,
        Err(JobFailure::Defer { until, message }) => defer(pool, &job, until, &message).await?,
    }
    Ok(true)
}

async fn renew_claim(pool: &PgPool, job: &Job, claimed_at: Instant, lease: Duration) -> JobError {
    let interval = (lease / 3).min(Duration::from_secs(15));
    let mut next_attempt = claimed_at + interval;
    let mut expires_at = claimed_at + lease;
    loop {
        tokio::time::sleep_until(next_attempt.min(expires_at)).await;
        let started = Instant::now();
        if started >= expires_at {
            return JobError::LeaseUnconfirmed;
        }
        match tokio::time::timeout_at(expires_at, heartbeat(pool, job)).await {
            Ok(Ok(())) => expires_at = started + lease,
            Ok(Err(JobError::LostClaim)) => return JobError::LostClaim,
            Ok(Err(error)) => {
                tracing::warn!(job_id = %job.id, queue = %job.queue, %error, "could not renew job claim; retrying before expiry");
            }
            Err(_) => return JobError::LeaseUnconfirmed,
        }
        next_attempt = started + interval;
    }
}

/// Worker loop: drains a queue until shutdown. Idle polling is
/// bounded (250 ms) — pg-boss polls its own table the same way.
pub async fn run_worker(
    pool: PgPool,
    queue: String,
    name: Option<String>,
    handler: Arc<dyn JobHandler>,
    shutdown: Arc<AtomicBool>,
) {
    while !shutdown.load(Ordering::SeqCst) {
        match process_one(&pool, &queue, name.as_deref(), handler.as_ref()).await {
            Ok(true) => continue,
            Ok(false) => tokio::time::sleep(Duration::from_millis(250)).await,
            Err(error) => {
                tracing::error!(event = "job_worker_failed", queue, error = %error, "job worker iteration failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// Cron materialization + expiry reclaim loop (pg-boss's internal
/// maintenance timer).
pub async fn run_maintenance(pool: PgPool, shutdown: Arc<AtomicBool>) {
    while !shutdown.load(Ordering::SeqCst) {
        let now = OffsetDateTime::now_utc();
        if let Err(error) = materialize_due(&pool, now).await {
            tracing::error!(event = "job_cron_materialize_failed", error = %error, "cron materialization failed");
        }
        if let Err(error) = reclaim_expired(&pool, None, now).await {
            tracing::error!(event = "job_reclaim_failed", error = %error, "expired job reclaim failed");
        }
        tokio::time::sleep(Duration::from_secs(15)).await;
    }
}

/// `previewSchedule` over the stored queue jobs is not needed; this
/// is the schedules service's preview entry (pg-boss preview of a
/// cron string in a zone).
pub fn preview_schedule(
    cron_text: &str,
    time_zone: &str,
    count: usize,
    from: OffsetDateTime,
) -> Result<Vec<OffsetDateTime>, JobError> {
    Ok(cron::preview(cron_text, time_zone, count, from)?)
}

pub fn now_plus(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::now_utc() + TimeDuration::seconds(seconds)
}

pub type ExecutorTx<'a> = sqlx::Transaction<'a, Postgres>;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn invalid_claim_id_type_is_a_database_decode_error() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let row = sqlx::query(
            "SELECT $1::uuid AS id, 'test'::text AS queue, 'test'::text AS name, \
             '{}'::jsonb AS data, 0::int AS priority, 0::int AS retry_limit, \
             0::int AS retry_delay_secs, false AS retry_backoff, 60::int AS expire_in_secs, \
             NULL::text AS singleton_key, 'active'::text AS state, now() AS start_after, \
             now() AS started_at, 0::int AS retry_count, NULL::text AS last_error, \
             'invalid'::text AS claim_id",
        )
        .bind(Uuid::new_v4())
        .fetch_one(&pool)
        .await
        .unwrap();
        let error = Job::from_row(&row).unwrap_err();
        assert!(
            matches!(error, sqlx::Error::ColumnDecode { index, .. } if index.contains("claim_id"))
        );
    }
}
