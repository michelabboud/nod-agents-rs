//! Schedules service (port of upstream `src/server/schedules.ts`):
//! CRUD with revision-checked owner-instruction provenance, next-run
//! maintenance through the in-schema job store (`jobs.rs`, replacing
//! pg-boss), dispatch of due runs into agent turns, run history with
//! costs, and the first-brief planner.
//!
//! Turn creation/cancellation is the injected `TaskRuntime` port
//! (`tasks.rs`); production wires the Phase 4 runtime there and
//! fails closed until then. Cost/pricing/watch/owner-channel/
//! first-brief/phone-offer/analytics are injected ports as upstream;
//! absent ports degrade exactly as upstream degrades.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use base64::Engine;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::{PgConnection, PgPool, Row};
use time::{Duration, OffsetDateTime};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::cron;
use crate::events::EventBus;
use crate::jobs::{self, Job, JobFailure, JobHandler, SendOptions};
use crate::tasks::{CancelScope, CancelledTurns, EnqueueOptions, TaskRuntime};
use crate::thread::MODEL_UNCONFIGURED_TEXT;
use crate::trust;

#[derive(Debug, Clone)]
pub struct ServiceError {
    pub status: u16,
    pub message: String,
    pub code: Option<String>,
    pub not_run: bool,
    /// Extra JSON body fields merged into the error response
    /// (upstream workspace-selection errors carry `workspaces`).
    pub extra: Option<Box<Value>>,
}

impl ServiceError {
    pub fn bad_request(message: &str) -> Self {
        Self {
            status: 400,
            message: message.into(),
            code: None,
            not_run: false,
            extra: None,
        }
    }
    pub fn not_found(message: &str) -> Self {
        Self {
            status: 404,
            message: message.into(),
            code: None,
            not_run: false,
            extra: None,
        }
    }
    pub fn conflict(message: &str) -> Self {
        Self {
            status: 409,
            message: message.into(),
            code: None,
            not_run: false,
            extra: None,
        }
    }
    pub fn not_run(message: &str) -> Self {
        Self {
            status: 409,
            message: message.into(),
            code: None,
            not_run: true,
            extra: None,
        }
    }
    pub fn with_workspaces(message: &str, workspaces: Value) -> Self {
        Self {
            status: 400,
            message: message.into(),
            code: None,
            not_run: false,
            extra: Some(Box::new(json!({ "workspaces": workspaces }))),
        }
    }

    pub fn unavailable_runtime() -> Self {
        Self {
            status: 409,
            message: MODEL_UNCONFIGURED_TEXT.into(),
            code: Some("runtime_unavailable".into()),
            not_run: false,
            extra: None,
        }
    }
    pub fn db(error: sqlx::Error) -> Self {
        let (status, message) = match error {
            sqlx::Error::PoolTimedOut => (503, "The database is busy. Retry shortly."),
            sqlx::Error::PoolClosed | sqlx::Error::Io(_) | sqlx::Error::Tls(_) => (
                503,
                "The database connection is unavailable. Check the server connection.",
            ),
            sqlx::Error::Database(ref db)
                if db
                    .code()
                    .is_some_and(|code| matches!(code.as_ref(), "40001" | "40P01")) =>
            {
                (
                    409,
                    "A concurrent update interrupted this operation. Refresh and retry.",
                )
            }
            sqlx::Error::RowNotFound => (
                404,
                "The task or schedule no longer exists. Refresh the list.",
            ),
            sqlx::Error::Database(ref db)
                if db.is_unique_violation() || db.is_foreign_key_violation() =>
            {
                (
                    409,
                    "The task or schedule conflicts with another record. Refresh and retry.",
                )
            }
            sqlx::Error::Database(ref db)
                if db.is_check_violation()
                    || matches!(db.kind(), sqlx::error::ErrorKind::NotNullViolation) =>
            {
                (
                    400,
                    "The database rejected a task or schedule field. Check the supplied values.",
                )
            }
            sqlx::Error::Protocol(_) | sqlx::Error::Configuration(_) => (
                503,
                "The database connection could not be established. Check server configuration.",
            ),
            sqlx::Error::ColumnDecode { .. }
            | sqlx::Error::Decode(_)
            | sqlx::Error::ColumnNotFound(_) => (
                500,
                "The stored task or schedule could not be read. Check the database schema.",
            ),
            _ => (
                500,
                "The task or schedule database operation failed. Check the server logs.",
            ),
        };
        let sqlstate = error.as_database_error().and_then(|db| db.code());
        tracing::error!(event = "schedules_database_error", ?sqlstate, "{}", message);
        Self {
            status,
            message: message.into(),
            code: Some("schedule_database".into()),
            not_run: false,
            extra: None,
        }
    }
    pub fn internal(message: &str) -> Self {
        Self {
            status: 500,
            message: message.into(),
            code: None,
            not_run: false,
            extra: None,
        }
    }
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ServiceError {}

impl From<sqlx::Error> for ServiceError {
    fn from(error: sqlx::Error) -> Self {
        ServiceError::db(error)
    }
}

impl From<jobs::JobError> for ServiceError {
    fn from(error: jobs::JobError) -> Self {
        match error {
            jobs::JobError::Db(inner) => ServiceError::db(inner),
            jobs::JobError::Cron(message) => ServiceError::internal(&message),
            jobs::JobError::LostClaim | jobs::JobError::LeaseUnconfirmed => {
                ServiceError::internal(&error.to_string())
            }
        }
    }
}

impl From<ServiceError> for crate::ApiError {
    fn from(error: ServiceError) -> Self {
        if error.status >= 500 && error.code.as_deref() != Some("schedule_database") {
            crate::ApiError::internal("schedules_tasks", &error.message)
        } else if let Some(code) = &error.code {
            let mut api =
                crate::ApiError::with_code(crate::status_code(error.status), &error.message, code);
            api.extra = error.extra.clone();
            api
        } else {
            let mut api = crate::ApiError::new(crate::status_code(error.status), &error.message);
            api.extra = error.extra.clone();
            api
        }
    }
}

pub type ServiceResult<T> = Result<T, ServiceError>;

/// Serializes retirement transactions (upstream
/// `cancellationTransaction`): pause/cancel/delete/stop paths run
/// one at a time so lock ordering with turn threads cannot deadlock.
pub fn cancellation_lock() -> &'static Arc<AsyncMutex<()>> {
    static LOCK: OnceLock<Arc<AsyncMutex<()>>> = OnceLock::new();
    LOCK.get_or_init(|| Arc::new(AsyncMutex::new(())))
}

/// Port of upstream `awake.ts`: milliseconds since the last late
/// timer tick (system sleep/wake detection), used to settle runs
/// briefly after wake. The ticker spawns once, mirroring the
/// module-level `setInterval`.
struct AwakeState {
    last_tick_ms: i64,
    awake_since_ms: i64,
}

fn awake_state() -> &'static Mutex<AwakeState> {
    static STATE: OnceLock<Mutex<AwakeState>> = OnceLock::new();
    STATE.get_or_init(|| {
        let now = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
        Mutex::new(AwakeState {
            last_tick_ms: now,
            awake_since_ms: i64::MIN / 4,
        })
    })
}

pub fn spawn_awake_ticker() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        awake_state();
        tokio::spawn(async {
            let mut last = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                let tick = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
                if let Ok(mut state) = awake_state().lock() {
                    if tick < last || tick - last > 15_000 {
                        state.awake_since_ms = tick;
                    }
                    state.last_tick_ms = tick;
                }
                last = tick;
            }
        });
    });
}

pub fn awake_ms() -> i64 {
    let at = (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
    let state = awake_state().lock().unwrap();
    if at - state.last_tick_ms > 15_000 {
        0
    } else {
        (at - state.awake_since_ms).max(0)
    }
}

// ---- injected ports -------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct WorkUsage {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub cache_write_1h: Option<f64>,
    pub agent_usd: f64,
    pub other_usd: f64,
    pub models: Vec<String>,
    pub pricing_signatures: Option<Vec<Option<String>>>,
    pub tokens_above: Option<Vec<(f64, Vec<f64>)>>,
    pub unpriced: bool,
    pub recorded_usd: Option<f64>,
    pub work: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct WorkPrice {
    pub model_id: String,
    pub pricing: Value,
    pub audio: bool,
    pub plan: bool,
}

#[async_trait]
pub trait SessionCostsPort: Send + Sync {
    async fn session_costs(
        &self,
        session_ids: &[Uuid],
    ) -> Result<HashMap<String, Option<f64>>, String>;
}

#[async_trait]
pub trait SessionUsagePort: Send + Sync {
    async fn session_usage(
        &self,
        session_ids: &[Uuid],
    ) -> Result<HashMap<String, WorkUsage>, String>;
}

#[async_trait]
pub trait RecentUsagePort: Send + Sync {
    async fn recent_turn_usage(
        &self,
        turn_id: Option<Uuid>,
        project_at_api_rates: bool,
    ) -> Result<Vec<WorkUsage>, String>;
}

#[async_trait]
pub trait WatchPort: Send + Sync {
    async fn watchable(&self, connection_ids: &[Uuid]) -> bool;
    async fn watch_state(&self, connection_ids: &[Uuid]) -> Option<String>;
}

#[async_trait]
pub trait OwnerChannelPort: Send + Sync {
    async fn owner_channel(&self, conn: &mut PgConnection) -> (String, Option<String>);
}

#[async_trait]
pub trait FirstBriefPort: Send + Sync {
    async fn connected(&self) -> bool;
    fn model_ready(&self) -> bool;
    async fn time_zone(&self) -> Option<String>;
}

#[async_trait]
pub trait PhoneOfferPort: Send + Sync {
    async fn offer(&self) -> Option<Value>;
    async fn saved(&self, conn: &mut PgConnection, turn_id: Uuid) -> Result<(), ServiceError>;
}

pub trait WorkPricingPort: Send + Sync {
    fn work_pricing(&self, own: Option<&Value>) -> Option<WorkPrice>;
    fn model_paused(&self, model: Option<&Value>) -> bool {
        let _ = model;
        false
    }
}

pub trait ScheduleAnalytics: Send + Sync {
    fn capture(&self, event: &str, properties: Value);
}

pub struct NoopScheduleAnalytics;

impl ScheduleAnalytics for NoopScheduleAnalytics {
    fn capture(&self, _event: &str, _properties: Value) {}
}

pub type ValidateModelPort = Arc<dyn Fn(&Value) -> Result<Value, ServiceError> + Send + Sync>;

#[derive(Default)]
pub struct SchedulePorts {
    pub session_costs: Option<Arc<dyn SessionCostsPort>>,
    pub session_usage: Option<Arc<dyn SessionUsagePort>>,
    pub recent_usage: Option<Arc<dyn RecentUsagePort>>,
    pub watch: Option<Arc<dyn WatchPort>>,
    pub owner_channel: Option<Arc<dyn OwnerChannelPort>>,
    pub first_brief: Option<Arc<dyn FirstBriefPort>>,
    pub phone_offer: Option<Arc<dyn PhoneOfferPort>>,
    pub work_pricing: Option<Arc<dyn WorkPricingPort>>,
    pub validate_model: Option<ValidateModelPort>,
    pub analytics: Option<Arc<dyn ScheduleAnalytics>>,
    pub approvals: Option<Arc<crate::approvals::Approvals>>,
}

// ---- pricing (shared/models.ts) ------------------------------------

fn pricing_number(value: &Value, key: &str) -> Option<f64> {
    value.get(key).and_then(Value::as_f64)
}

pub fn bounded_price(pricing: &Value) -> bool {
    if pricing.is_null() || pricing.as_str() == Some("variable") {
        return false;
    }
    let prices = [
        pricing_number(pricing, "input"),
        pricing_number(pricing, "output"),
        pricing_number(pricing, "cacheRead"),
        pricing_number(pricing, "cacheWrite"),
    ];
    prices
        .iter()
        .all(|p| p.is_none_or(|v| v.is_finite() && v >= 0.0))
        && prices
            .iter()
            .flatten()
            .fold(0.0f64, |acc, value| acc.max(*value))
            > 0.0
}

fn supports_long_cache_writes(api: Option<&str>) -> bool {
    matches!(
        api,
        Some("anthropic-messages") | Some("bedrock-converse-stream")
    )
}

pub fn pricing_signature(pricing: &Value, api: Option<&str>) -> Option<String> {
    if pricing.is_null() || pricing.as_str() == Some("variable") || !bounded_price(pricing) {
        return None;
    }
    let rates = |v: &Value| -> Option<[f64; 4]> {
        Some([
            pricing_number(v, "input")?,
            pricing_number(v, "output")?,
            pricing_number(v, "cacheRead").unwrap_or(pricing_number(v, "input")?),
            pricing_number(v, "cacheWrite").unwrap_or(pricing_number(v, "input")?),
        ])
    };
    let base = rates(pricing)?;
    let mut parts: Vec<Value> = base.iter().map(|n| json!(n)).collect();
    if let Some(tiers) = pricing.get("tiers").and_then(Value::as_array) {
        for tier in tiers {
            let threshold = pricing_number(tier, "inputTokensAbove")?;
            let tier_rates = rates(tier)?;
            if !threshold.is_finite() || threshold < 0.0 {
                return None;
            }
            parts.push(json!(threshold));
            parts.extend(tier_rates.iter().map(|n| json!(n)));
        }
    }
    let long = pricing
        .get("longCacheWrites")
        .and_then(Value::as_bool)
        .unwrap_or_else(|| supports_long_cache_writes(api));
    if long {
        parts.push(json!("1h"));
    }
    serde_json::to_string(&Value::Array(parts)).ok()
}

pub fn can_reuse_work_cost(usage: &WorkUsage, model_id: &str, pricing: &Value) -> bool {
    let Some(signature) = pricing_signature(pricing, None) else {
        return false;
    };
    usage.models.len() == 1
        && usage.models[0] == model_id
        && usage
            .pricing_signatures
            .as_ref()
            .is_some_and(|sigs| sigs.len() == 1 && sigs[0].as_deref() == Some(signature.as_str()))
}

pub fn reprice_usd(usage: &WorkUsage, pricing: &Value, audio: bool) -> Option<f64> {
    if audio || pricing.is_null() || pricing.as_str() == Some("variable") {
        return None;
    }
    let charge = |tokens: [f64; 5], rates: &Value| -> Option<f64> {
        let long_writes = if pricing
            .get("longCacheWrites")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            tokens[4]
        } else {
            0.0
        };
        Some(
            tokens[0] * pricing_number(rates, "input")?
                + tokens[1] * pricing_number(rates, "output")?
                + tokens[2]
                    * pricing_number(rates, "cacheRead").unwrap_or(pricing_number(rates, "input")?)
                + (tokens[3] - long_writes)
                    * pricing_number(rates, "cacheWrite")
                        .unwrap_or(pricing_number(rates, "input")?)
                + long_writes * pricing_number(rates, "input")? * 2.0,
        )
    };
    let usage_tokens = [
        usage.input,
        usage.output,
        usage.cache_read,
        usage.cache_write,
        usage.cache_write_1h.unwrap_or(0.0),
    ];
    let mut total = charge(usage_tokens, pricing)?;
    let mut current_rates: Value = pricing.clone();
    let mut previous_threshold: Option<f64> = None;
    let mut tiers: Vec<&Value> = pricing
        .get("tiers")
        .and_then(Value::as_array)
        .map(|tiers| tiers.iter().collect())
        .unwrap_or_default();
    tiers.sort_by(|a, b| {
        pricing_number(a, "inputTokensAbove")
            .unwrap_or(0.0)
            .partial_cmp(&pricing_number(b, "inputTokensAbove").unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    for tier in tiers {
        let threshold = pricing_number(tier, "inputTokensAbove")?;
        if Some(threshold) == previous_threshold {
            continue;
        }
        let above = usage
            .tokens_above
            .as_ref()
            .and_then(|rows| rows.iter().find(|(t, _)| *t == threshold))
            .map(|(_, tokens)| tokens.clone())?;
        let mut five = [0.0f64; 5];
        for (index, value) in above.iter().enumerate().take(5) {
            five[index] = *value;
        }
        total += charge(five, tier)? - charge(five, &current_rates)?;
        current_rates = tier.clone();
        previous_threshold = Some(threshold);
    }
    Some(usage.other_usd + total / 1e6)
}

// ---- rows and SQL ----------------------------------------------------

pub const SCHEDULE_COLUMNS: &str = "id,title,prompt,kind,cron,run_at AS \"runAt\",\
     time_zone AS \"timeZone\",enabled,revision,next_run_at AS \"nextRun\",job_id AS \"jobId\",\
     authority,baseline_observation AS \"baselineObservation\",watch,watch_marker AS \"watchMarker\",\
     model,default_key AS \"defaultKey\",bot_id AS \"botId\"";

const WAITING_TURN_U: &str = "u.status='waiting' \
    AND EXISTS(SELECT 1 FROM threads wt WHERE wt.id=u.thread_id AND wt.owner_id=u.owner_id AND wt.archived_at IS NULL) \
    AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id \
      AND newer.id<>u.id AND (newer.started_at>=u.started_at))";

const RUN_TURN: &str = "JOIN LATERAL ( \
  SELECT u.* FROM turns u WHERE u.owner_id=r.owner_id AND (u.id=r.turn_id OR u.session_id=r.turn_id) \
    AND (u.id=r.turn_id OR NOT (u.status='succeeded' AND u.started_at IS NULL \
      AND u.message_id IS NOT NULL AND u.source IN ('user','task'))) \
  ORDER BY CASE WHEN u.status='running' THEN 0 WHEN u.status='queued' THEN 1 \
    WHEN u.status='waiting' \
    AND EXISTS(SELECT 1 FROM threads wt WHERE wt.id=u.thread_id AND wt.owner_id=u.owner_id AND wt.archived_at IS NULL) \
    AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id \
      AND newer.id<>u.id AND (newer.started_at>=u.started_at)) THEN 2 ELSE 3 END,u.created_at DESC,u.id DESC LIMIT 1 \
) u ON true";

const ACTIVE_THREAD_M: &str = "m.thread_id=(SELECT th.id FROM threads th WHERE th.owner_id=m.owner_id AND th.archived_at IS NULL)";

const RUN_COLUMNS: &str = "r.id,r.schedule_id AS \"scheduleId\",r.title,r.turn_id AS \"turnId\", \
  r.scheduled_for AS \"scheduledFor\",r.time_zone AS \"timeZone\",r.created_at AS \"createdAt\", \
  u.status,u.error,r.observation,r.observed_at AS \"observedAt\", \
  COALESCE(last_msg.channel,root.channel) AS delivery_channel,last_msg.id IS NOT NULL AS has_message, \
  o.state AS delivery_state,o.reason AS delivery_reason, \
  m.id AS \"messageId\",m.text AS \"messageText\",files.id AS \"attachmentMessageId\", \
  (u.status='succeeded' AND u.error IS NULL AND r.observation IS NULL AND NOT EXISTS ( \
    SELECT 1 FROM turns st JOIN messages sm ON sm.turn_id=st.id AND sm.owner_id=st.owner_id \
    WHERE st.owner_id=r.owner_id AND (st.id=r.turn_id OR st.session_id=r.turn_id) AND sm.role='assistant' \
  )) AS quiet, \
  to_char(r.created_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS \"cursorAt\"";

fn run_joins() -> String {
    format!(
        "{RUN_TURN} \
  LEFT JOIN LATERAL ( \
    SELECT m.id,left(m.text,4000) AS text \
    FROM turns st JOIN messages m ON m.turn_id=st.id AND m.owner_id=st.owner_id \
    WHERE st.owner_id=r.owner_id AND (st.id=r.turn_id OR st.session_id=r.turn_id) \
      AND m.role='assistant' AND m.hidden_at IS NULL AND {ACTIVE_THREAD_M} \
    ORDER BY (m.text<>'') DESC,st.created_at DESC,m.created_at DESC,m.id DESC LIMIT 1 \
  ) m ON true \
  LEFT JOIN LATERAL ( \
    SELECT m.id \
    FROM turns st JOIN messages m ON m.turn_id=st.id AND m.owner_id=st.owner_id \
    WHERE st.owner_id=r.owner_id AND (st.id=r.turn_id OR st.session_id=r.turn_id) \
      AND m.role='assistant' AND m.hidden_at IS NULL AND {ACTIVE_THREAD_M} \
      AND jsonb_array_length(m.attachments)>0 \
    ORDER BY st.created_at DESC,m.created_at DESC,m.id DESC LIMIT 1 \
  ) files ON true \
  LEFT JOIN turns root ON root.id=r.turn_id AND root.owner_id=r.owner_id \
  LEFT JOIN LATERAL ( \
    SELECT sm.id,st.channel FROM turns st JOIN messages sm ON sm.turn_id=st.id AND sm.owner_id=st.owner_id \
    WHERE st.owner_id=r.owner_id AND (st.id=r.turn_id OR st.session_id=r.turn_id) \
      AND sm.role='assistant' AND sm.hidden_at IS NULL \
    ORDER BY sm.created_at DESC,sm.id DESC LIMIT 1 \
  ) last_msg ON true LEFT JOIN channel_outbox o ON o.message_id=last_msg.id"
    )
}

#[derive(Debug, Clone)]
pub struct ScheduleRow {
    pub id: Uuid,
    pub title: String,
    pub prompt: String,
    pub kind: String,
    pub cron: Option<String>,
    pub run_at: Option<OffsetDateTime>,
    pub time_zone: String,
    pub enabled: bool,
    pub revision: i32,
    pub next_run: Option<OffsetDateTime>,
    pub job_id: Option<Uuid>,
    pub authority: Option<Value>,
    pub baseline_observation: Option<Value>,
    pub watch: Option<Vec<Uuid>>,
    pub watch_marker: Option<String>,
    pub model: Option<Value>,
    pub default_key: Option<String>,
    pub bot_id: Option<Uuid>,
}

impl ScheduleRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Self {
        let watch: Option<Value> = row.try_get("watch").ok().flatten();
        Self {
            id: row.get("id"),
            title: row.get("title"),
            prompt: row.get("prompt"),
            kind: row.get("kind"),
            cron: row.get("cron"),
            run_at: row.get("runAt"),
            time_zone: row.get("timeZone"),
            enabled: row.get("enabled"),
            revision: row.get("revision"),
            next_run: row.get("nextRun"),
            job_id: row.get("jobId"),
            authority: row.get("authority"),
            baseline_observation: row.get("baselineObservation"),
            watch: watch.and_then(|value| {
                value.as_array().map(|items| {
                    items
                        .iter()
                        .filter_map(|item| Uuid::parse_str(item.as_str()?).ok())
                        .collect()
                })
            }),
            watch_marker: row.get("watchMarker"),
            model: row.get("model"),
            default_key: row.get("defaultKey"),
            bot_id: row.try_get("botId").ok().flatten(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunRow {
    pub id: Uuid,
    pub schedule_id: Uuid,
    pub title: String,
    pub turn_id: Uuid,
    pub scheduled_for: OffsetDateTime,
    pub time_zone: String,
    pub created_at: OffsetDateTime,
    pub status: String,
    pub error: Option<String>,
    pub observation: Option<Value>,
    pub observed_at: Option<OffsetDateTime>,
    pub message_id: Option<Uuid>,
    pub message_text: Option<String>,
    pub attachment_message_id: Option<Uuid>,
    pub delivery: Value,
    pub quiet: bool,
    pub cursor_at: String,
}

impl RunRow {
    fn from_row(row: &sqlx::postgres::PgRow) -> Self {
        Self {
            id: row.get("id"),
            schedule_id: row.get("scheduleId"),
            title: row.get("title"),
            turn_id: row.get("turnId"),
            scheduled_for: row.get("scheduledFor"),
            time_zone: row.get("timeZone"),
            created_at: row.get("createdAt"),
            status: row.get("status"),
            error: row.get("error"),
            observation: row.get("observation"),
            observed_at: row.get("observedAt"),
            message_id: row.get("messageId"),
            message_text: row.get("messageText"),
            attachment_message_id: row.get("attachmentMessageId"),
            delivery: delivery_value(
                row.get("status"),
                row.get("delivery_channel"),
                row.get("has_message"),
                row.get("delivery_state"),
                row.get("delivery_reason"),
            ),
            quiet: row.get("quiet"),
            cursor_at: row.get("cursorAt"),
        }
    }
}

// ---- pure helpers -----------------------------------------------------

pub fn iso_z(value: OffsetDateTime) -> String {
    value
        .to_offset(time::UtcOffset::UTC)
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
        .replace("+00:00", "Z")
}

pub fn shorten(text: &str, limit: usize) -> String {
    // Upstream segments grapheme clusters; chars are the portable
    // approximation (identical for BMP text without combining marks).
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= limit {
        return text.to_string();
    }
    let head: String = chars[..limit.saturating_sub(1)].iter().collect();
    format!("{}…", head.trim_end())
}

pub fn preview_text(text: &str) -> String {
    shorten(&text.split_whitespace().collect::<Vec<_>>().join(" "), 160)
}

pub fn cadence_of(kind: &str, cron_text: Option<&str>) -> &'static str {
    let fields: Vec<&str> = cron_text
        .map(|text| text.split_whitespace().collect())
        .unwrap_or_default();
    let get = |index: usize| fields.get(index).copied();
    let numeric = |value: Option<&str>| {
        value.is_some_and(|v| v.bytes().all(|b| b.is_ascii_digit()) && !v.is_empty())
    };
    let (minute, hour, day, month, weekday) = (get(0), get(1), get(2), get(3), get(4));
    if kind == "once" {
        return "once";
    }
    if numeric(minute) && month == Some("*") {
        if hour == Some("*") && day == Some("*") && weekday == Some("*") {
            return "hourly";
        }
        if numeric(hour) {
            if day == Some("*") && weekday == Some("*") {
                return "daily";
            }
            if day == Some("*") && numeric(weekday) {
                return "weekly";
            }
            if numeric(day) && weekday == Some("*") {
                return "monthly";
            }
        }
    }
    "custom"
}

pub fn schedule_analytics(row: &ScheduleRow) -> Value {
    let mut properties = json!({
        "schedule_kind": row.kind,
        "cadence": cadence_of(&row.kind, row.cron.as_deref()),
    });
    if let Some(key) = &row.default_key {
        properties["default_key"] = json!(key);
    }
    properties
}

pub const SKIPPED_COUNT_LIMIT: usize = 100;
pub const SCHEDULE_LATE_AFTER_MS: i128 = 10 * 60_000;

fn format_en_gb(value: OffsetDateTime, time_zone: &str) -> String {
    use time_tz::ToTimezone;
    let Some(tz) = cron::resolve_zone(time_zone) else {
        return iso_z(value);
    };
    let local = value.to_timezone(tz);
    let weekday = match local.weekday() {
        time::Weekday::Monday => "Mon",
        time::Weekday::Tuesday => "Tue",
        time::Weekday::Wednesday => "Wed",
        time::Weekday::Thursday => "Thu",
        time::Weekday::Friday => "Fri",
        time::Weekday::Saturday => "Sat",
        time::Weekday::Sunday => "Sun",
    };
    let month = match local.month() {
        time::Month::January => "Jan",
        time::Month::February => "Feb",
        time::Month::March => "Mar",
        time::Month::April => "Apr",
        time::Month::May => "May",
        time::Month::June => "Jun",
        time::Month::July => "Jul",
        time::Month::August => "Aug",
        time::Month::September => "Sep",
        time::Month::October => "Oct",
        time::Month::November => "Nov",
        time::Month::December => "Dec",
    };
    let offset = local.offset();
    let offset_text = if offset.whole_minutes() == 0 {
        "GMT".to_string()
    } else {
        let sign = if offset.whole_seconds() < 0 { "-" } else { "+" };
        let hours = offset.whole_hours().abs();
        let minutes = offset.whole_minutes().abs() % 60;
        if minutes == 0 {
            format!("GMT{sign}{hours}")
        } else {
            format!("GMT{sign}{hours}:{minutes:02}")
        }
    };
    format!(
        "{weekday} {} {} {} {:02}:{:02} {offset_text}",
        local.day(),
        month,
        local.year(),
        local.hour(),
        local.minute()
    )
}

// Preview prefers text in the active thread. Delivery follows the newest
// visible assistant message, including attachment-only follow-ups.
fn delivery_value(
    status: &str,
    channel: Option<&str>,
    has_message: bool,
    state: Option<&str>,
    reason: Option<&str>,
) -> Value {
    let Some(channel) = channel else {
        return Value::Null;
    };
    if matches!(status, "queued" | "running") {
        return Value::Null;
    }
    let target = channel
        .split(':')
        .next()
        .filter(|provider| matches!(*provider, "telegram" | "whatsapp"))
        .unwrap_or("web");
    let result = match state {
        _ if !has_message => "nothing_sent",
        Some("blocked") => "blocked",
        Some("uncertain") => "not_confirmed",
        Some("pending" | "preparing" | "sending") => "waiting",
        Some("sent") => "sent",
        _ => "not_routed",
    };
    let reason = reason.filter(|r| {
        result == "blocked"
            && matches!(
                *r,
                "message_owner_changed"
                    | "question_closed"
                    | "channel_access_changed"
                    | "reply_window_closed"
                    | "message_changed"
                    | "presentation_unavailable"
                    | "thread_changed"
                    | "service_refused"
            )
    });
    json!({"target":target,"result":result,"reason":reason})
}

fn run_value(row: &RunRow) -> Value {
    let message_preview = row.message_text.as_ref().map(|text| preview_text(text));
    json!({
        "id": row.id.to_string(),
        "scheduleId": row.schedule_id.to_string(),
        "title": row.title,
        "turnId": row.turn_id.to_string(),
        "scheduledFor": iso_z(row.scheduled_for),
        "timeZone": row.time_zone,
        "createdAt": iso_z(row.created_at),
        "status": row.status,
        "error": row.error,
        "observation": row.observation.as_ref().map(|observation| {
            let mut value = observation.clone();
            if let Some(observed_at) = row.observed_at {
                value["checkedAt"] = json!(iso_z(observed_at));
            }
            value
        }),
        "messageId": row.message_id.map(|id| id.to_string()),
        "messagePreview": message_preview.filter(|text| !text.is_empty()),
        "messageText": row.message_text,
        "attachmentMessageId": row.attachment_message_id.map(|id| id.to_string()),
        "delivery":row.delivery,
        "quiet": row.quiet,
    })
}

// ---- input parsing (zod schemas, strict) ------------------------------

pub(crate) fn invalid(message: &str) -> ServiceError {
    ServiceError::bad_request(message)
}

fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains('\0'),
        Value::Array(items) => items.iter().any(contains_nul),
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key.contains('\0') || contains_nul(value)),
        _ => false,
    }
}

fn as_object(value: &Value) -> Result<&Map<String, Value>, ServiceError> {
    value
        .as_object()
        .ok_or_else(|| invalid("Expected an object."))
}

fn strict_keys(map: &Map<String, Value>, allowed: &[&str]) -> Result<(), ServiceError> {
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(&format!("Unrecognised key: {key}")));
        }
    }
    Ok(())
}

fn trimmed_string(map: &Map<String, Value>, key: &str) -> Result<String, ServiceError> {
    let text = map
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(&format!("Invalid {key}.")))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(invalid(&format!("Invalid {key}.")));
    }
    Ok(trimmed.to_string())
}

fn optional_trimmed_string(
    map: &Map<String, Value>,
    key: &str,
) -> Result<Option<String>, ServiceError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                Err(invalid(&format!("Invalid {key}.")))
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(_) => Err(invalid(&format!("Invalid {key}."))),
    }
}

pub fn parse_iso_offset(text: &str) -> Result<OffsetDateTime, ServiceError> {
    OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
        .map_err(|_| invalid("Invalid date and time."))
}

fn parse_watch(value: &Value) -> Result<Vec<Uuid>, ServiceError> {
    let items = value.as_array().ok_or_else(|| invalid("Invalid watch."))?;
    if items.is_empty() || items.len() > 10 {
        return Err(invalid("Invalid watch."));
    }
    items
        .iter()
        .map(|item| {
            item.as_str()
                .and_then(|text| Uuid::parse_str(text).ok())
                .ok_or_else(|| invalid("Invalid watch."))
        })
        .collect()
}

fn validate_observation(value: &Value, verified_only: bool) -> Result<Value, ServiceError> {
    let map = as_object(value)?;
    strict_keys(map, &["status", "sourceUrl", "summary", "value"])?;
    let status = map.get("status").and_then(Value::as_str).unwrap_or("");
    let expected = if verified_only {
        &["verified"][..]
    } else {
        &["verified", "unavailable"][..]
    };
    if !expected.contains(&status) {
        return Err(invalid("Invalid observation."));
    }
    let url = trimmed_string(map, "sourceUrl")?;
    if !(url.starts_with("https://") || url.starts_with("http://")) || !url.contains("://") {
        return Err(invalid("Invalid observation."));
    }
    trimmed_string(map, "summary")?;
    match status {
        "verified" => {
            trimmed_string(map, "value")?;
        }
        _ => {
            if map.get("value") != Some(&Value::Null) {
                return Err(invalid("Invalid observation."));
            }
        }
    }
    Ok(value.clone())
}

/// Upstream `modelSelectionInput`: strict {connectionId uuid,
/// modelId 1..200, effort enum}.
pub fn parse_model_selection(value: &Value) -> Result<Value, ServiceError> {
    let map = as_object(value)?;
    strict_keys(map, &["connectionId", "modelId", "effort"])?;
    let connection = map
        .get("connectionId")
        .and_then(Value::as_str)
        .and_then(|text| Uuid::parse_str(text).ok())
        .ok_or_else(|| invalid("Invalid model."))?;
    let model_id = trimmed_string(map, "modelId")?;
    if model_id.chars().count() > 200 {
        return Err(invalid("Invalid model."));
    }
    let effort = map.get("effort").and_then(Value::as_str).unwrap_or("");
    if !nod_shared::is_valid_effort(effort) {
        return Err(invalid("Invalid model."));
    }
    Ok(json!({
        "connectionId": connection.to_string(),
        "modelId": model_id,
        "effort": effort,
    }))
}

#[derive(Debug, Clone)]
pub struct CreateInput {
    pub kind: String,
    pub cron: Option<String>,
    pub run_at: Option<OffsetDateTime>,
    pub run_at_raw: Option<String>,
    pub time_zone: String,
    pub title: String,
    pub prompt: String,
    pub baseline_observation: Option<Value>,
    pub watch: Option<Vec<Uuid>>,
    pub model: Option<Value>,
    pub bot_id: Option<Uuid>,
}

struct TimingFields {
    kind: String,
    cron: Option<String>,
    run_at: Option<OffsetDateTime>,
    run_at_raw: Option<String>,
    time_zone: String,
}

fn parse_timing_fields(map: &Map<String, Value>) -> Result<TimingFields, ServiceError> {
    let kind = match map.get("kind") {
        None | Some(Value::Null) => "recurring".to_string(),
        Some(Value::String(text)) if text == "once" || text == "recurring" => text.clone(),
        _ => return Err(invalid("Invalid kind.")),
    };
    let cron = optional_trimmed_string(map, "cron")?;
    let (run_at, run_at_raw) = match map.get("runAt") {
        None | Some(Value::Null) => (None, None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            (Some(parse_iso_offset(trimmed)?), Some(trimmed.to_string()))
        }
        Some(_) => return Err(invalid("Invalid runAt.")),
    };
    let time_zone = trimmed_string(map, "timeZone")?;
    Ok(TimingFields {
        kind,
        cron,
        run_at,
        run_at_raw,
        time_zone,
    })
}

pub fn parse_create_input(raw: &Value) -> Result<CreateInput, ServiceError> {
    if contains_nul(raw) {
        return Err(invalid("Schedule text must not contain a null character."));
    }
    let map = as_object(raw)?;
    strict_keys(
        map,
        &[
            "kind",
            "cron",
            "runAt",
            "timeZone",
            "title",
            "prompt",
            "baselineObservation",
            "watch",
            "model",
            "botId",
        ],
    )?;
    let TimingFields {
        kind,
        cron,
        run_at,
        run_at_raw,
        time_zone,
    } = parse_timing_fields(map)?;
    let baseline_observation = match map.get("baselineObservation") {
        None => None,
        Some(value) => Some(validate_observation(value, true)?),
    };
    let watch = match map.get("watch") {
        None => None,
        Some(value) => Some(parse_watch(value)?),
    };
    let model = match map.get("model") {
        None => None,
        Some(value) => Some(parse_model_selection(value)?),
    };
    let bot_id = match map.get("botId") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => {
            Some(Uuid::parse_str(text.trim()).map_err(|_| invalid("Invalid botId."))?)
        }
        Some(_) => return Err(invalid("Invalid botId.")),
    };
    Ok(CreateInput {
        kind,
        cron,
        run_at,
        run_at_raw,
        time_zone,
        title: trimmed_string(map, "title")?,
        prompt: trimmed_string(map, "prompt")?,
        baseline_observation,
        watch,
        model,
        bot_id,
    })
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateInput {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub cron: Option<Option<String>>,
    #[serde(default)]
    pub run_at: Option<Option<String>>,
    #[serde(default)]
    pub time_zone: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub baseline_observation: Option<Value>,
    #[serde(default)]
    pub watch: Option<Option<Vec<Uuid>>>,
    /// Parsed run_at instant (from run_at text), resolved at parse.
    #[serde(skip)]
    pub run_at_instant: Option<Option<OffsetDateTime>>,
    #[serde(skip)]
    pub run_at_raw: Option<String>,
}

impl UpdateInput {
    pub fn is_empty(&self) -> bool {
        self.title.is_none()
            && self.prompt.is_none()
            && self.kind.is_none()
            && self.cron.is_none()
            && self.run_at.is_none()
            && self.time_zone.is_none()
            && self.enabled.is_none()
            && self.baseline_observation.is_none()
            && self.watch.is_none()
    }
}

pub fn parse_update_input(raw: &Value) -> Result<UpdateInput, ServiceError> {
    if contains_nul(raw) {
        return Err(invalid("Schedule text must not contain a null character."));
    }
    let map = as_object(raw)?;
    strict_keys(
        map,
        &[
            "title",
            "prompt",
            "kind",
            "cron",
            "runAt",
            "timeZone",
            "enabled",
            "baselineObservation",
            "watch",
        ],
    )?;
    let mut input: UpdateInput =
        serde_json::from_value(raw.clone()).map_err(|_| invalid("Invalid schedule update."))?;
    // Serde treats a null Option as absent. Preserve explicit removal
    // through validation and the serialized approval snapshot.
    if map.get("watch").is_some_and(Value::is_null) {
        input.watch = Some(None);
    }
    // zod trims strings and enforces minimum lengths.
    for field in [&mut input.title, &mut input.prompt, &mut input.time_zone] {
        if let Some(text) = field {
            let trimmed = text.trim().to_string();
            if trimmed.is_empty() {
                return Err(invalid("Invalid schedule update."));
            }
            *field = Some(trimmed);
        }
    }
    if let Some(kind) = &input.kind
        && kind != "once"
        && kind != "recurring"
    {
        return Err(invalid("Invalid kind."));
    }
    if let Some(Some(cron_text)) = &input.cron {
        let trimmed = cron_text.trim();
        if trimmed.is_empty() {
            return Err(invalid("Invalid cron."));
        }
        input.cron = Some(Some(trimmed.to_string()));
    }
    if let Some(run_at) = &input.run_at {
        if let Some(text) = run_at {
            let trimmed = text.trim().to_string();
            input.run_at_instant = Some(Some(parse_iso_offset(&trimmed)?));
            input.run_at_raw = Some(trimmed);
        } else {
            input.run_at_instant = Some(None);
        }
    }
    if let Some(value) = &input.baseline_observation {
        validate_observation(value, true)?;
    }
    if let Some(Some(_)) = &input.watch
        && input.watch.as_ref().unwrap().as_ref().unwrap().len() > 10
    {
        return Err(invalid("Invalid watch."));
    }
    if let Some(Some(items)) = &input.watch
        && items.is_empty()
    {
        return Err(invalid("Invalid watch."));
    }
    Ok(input)
}

#[derive(Debug, Clone, Default)]
pub struct ScheduleProvenance {
    pub turn_id: Option<Uuid>,
    pub source_message_id: Option<Uuid>,
    pub expected_revision: Option<i32>,
    pub instruction_change: Option<Value>,
}

// ---- owner instruction evidence (owner-instructions.ts subset) -------

pub fn owner_edit(fields: &Value) -> Value {
    json!({
        "messages": [{
            "id": Value::Null,
            "at": iso_z(OffsetDateTime::now_utc()),
            "text": fields.get("prompt").and_then(Value::as_str).unwrap_or(""),
            "fields": fields,
        }],
    })
}

pub fn merge_owner_instructions(previous: Option<&Value>, next: &Value) -> Value {
    let mut messages: Vec<Value> = previous
        .and_then(|value| value.get("messages"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(next_messages) = next.get("messages").and_then(Value::as_array) {
        for message in next_messages {
            let id = message.get("id").and_then(Value::as_str);
            let index = id.and_then(|id| {
                messages
                    .iter()
                    .position(|entry| entry.get("id").and_then(Value::as_str) == Some(id))
            });
            match index {
                None => messages.push(message.clone()),
                Some(index) => {
                    let can_authorize = message.get("canAuthorize").and_then(Value::as_bool);
                    let existing_can = messages[index].get("canAuthorize").and_then(Value::as_bool);
                    if can_authorize != Some(false) && existing_can == Some(false) {
                        messages[index] = message.clone();
                    }
                }
            }
        }
    }
    let mut approvals: Vec<Value> = previous
        .and_then(|value| value.get("approvals"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let previous_ids: Vec<String> = approvals
        .iter()
        .filter_map(|entry| entry.get("id").and_then(Value::as_str).map(str::to_string))
        .collect();
    if let Some(next_approvals) = next.get("approvals").and_then(Value::as_array) {
        for approval in next_approvals {
            let id = approval.get("id").and_then(Value::as_str);
            if !id.is_some_and(|id| previous_ids.iter().any(|seen| seen == id)) {
                approvals.push(approval.clone());
            }
        }
    }
    fn message_at(value: &Value) -> &str {
        value.get("at").and_then(Value::as_str).unwrap_or("")
    }
    messages.sort_by(|a, b| message_at(a).cmp(message_at(b)));
    let mut out = json!({ "messages": messages });
    let requires = previous
        .and_then(|value| value.get("requiresReplacement"))
        .and_then(Value::as_bool)
        == Some(true)
        || next.get("requiresReplacement").and_then(Value::as_bool) == Some(true);
    if requires {
        out["requiresReplacement"] = json!(true);
    }
    if !approvals.is_empty() {
        out["approvals"] = json!(approvals);
    }
    out
}

const WITHDRAWN_M: &str = "EXISTS(SELECT 1 FROM turns w WHERE w.owner_id=m.owner_id AND w.withdrawn \
    AND (w.id=m.turn_id OR w.message_id=m.id))";

pub fn instruction_source_message_ids(evidence: &Value) -> Vec<Uuid> {
    let mut ids: Vec<Uuid> = Vec::new();
    if let Some(messages) = evidence.get("messages").and_then(Value::as_array) {
        for message in messages {
            for source in [
                message.get("id").and_then(Value::as_str),
                message
                    .get("replyTo")
                    .and_then(|reply| reply.get("id"))
                    .and_then(Value::as_str),
            ]
            .into_iter()
            .flatten()
            {
                if let Ok(id) = Uuid::parse_str(source)
                    && !ids.contains(&id)
                {
                    ids.push(id);
                }
            }
        }
    }
    ids
}

pub async fn validate_owner_instructions(
    conn: &mut PgConnection,
    owner_id: &str,
    evidence: &Value,
) -> ServiceResult<()> {
    trust::validate_saved_instructions(evidence)
        .map_err(|message| ServiceError::bad_request(&message))?;
    let ids = instruction_source_message_ids(evidence);
    if ids.is_empty() {
        return Ok(());
    }
    let found: Vec<(Uuid,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT m.id FROM messages m WHERE m.owner_id=$1 AND m.id=ANY($2::uuid[]) \
         AND m.hidden_at IS NULL AND NOT {WITHDRAWN_M}"
    )))
    .bind(owner_id)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await?;
    if found.len() != ids.len() {
        return Err(ServiceError {
            status: 409,
            message: "The saved owner instruction contains a withdrawn or unavailable message. Supply a complete replacement instruction.".into(),
            code: Some("owner_instruction_unavailable".into()),
            not_run: true,
            extra: None,
        });
    }
    Ok(())
}

async fn owner_chat_revision(
    conn: &mut PgConnection,
    owner_id: &str,
    thread_id: Uuid,
    same_chat_as: Option<Uuid>,
) -> Result<Option<Uuid>, ServiceError> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        "SELECT m.id FROM messages m WHERE m.owner_id=$1 AND m.thread_id=$2 AND m.role='user' AND m.hidden_at IS NULL \
         AND m.bot_id IS NOT DISTINCT FROM (SELECT x.bot_id FROM messages x WHERE x.id=$3::uuid AND x.owner_id=$1) \
         AND EXISTS (SELECT 1 FROM turns s WHERE s.owner_id=$1 AND s.thread_id=m.thread_id AND s.source='user' AND (s.message_id=m.id OR s.id=m.turn_id)) \
         AND NOT EXISTS (SELECT 1 FROM turns u WHERE u.owner_id=$1 AND (u.message_id=m.id OR u.id=m.turn_id) AND to_jsonb(u)->>'task_id' IS NOT NULL) \
         ORDER BY m.created_at DESC,m.id DESC LIMIT 1",
    )
    .bind(owner_id)
    .bind(thread_id)
    .bind(same_chat_as)
    .fetch_optional(&mut *conn)
    .await?;
    Ok(row.map(|(id,)| id))
}

pub async fn validate_instruction_change(
    conn: &mut PgConnection,
    owner_id: &str,
    change: &Value,
) -> ServiceResult<()> {
    let evidence = change
        .get("evidence")
        .ok_or_else(|| invalid("Missing instruction evidence."))?;
    validate_owner_instructions(conn, owner_id, evidence).await?;
    if let Some(previous) = change.get("previousEvidence") {
        trust::validate_saved_instructions(previous)
            .map_err(|message| ServiceError::bad_request(&message))?;
    }
    // validateInstructionRevision
    if let Some(chat) = change.get("chat") {
        let thread_id = chat
            .get("threadId")
            .and_then(Value::as_str)
            .and_then(|text| Uuid::parse_str(text).ok())
            .ok_or_else(|| invalid("Invalid instruction change."))?;
        let expected = chat.get("id").and_then(Value::as_str).map(str::to_string);
        let current = owner_chat_revision(
            conn,
            owner_id,
            thread_id,
            expected.as_deref().and_then(|id| Uuid::parse_str(id).ok()),
        )
        .await?;
        if current.map(|id| id.to_string()) != expected {
            return Err(ServiceError::not_run(
                "The owner changed this request while the instruction was being checked. The earlier change did not run.",
            ));
        }
    }
    if let Some(rules_expected) = change.get("rules").and_then(Value::as_str) {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT rules FROM preferences WHERE owner_id=$1 FOR SHARE")
                .bind(owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        let rules = row
            .map(|(text,)| text.trim().to_string())
            .unwrap_or_default();
        if rules != rules_expected {
            return Err(ServiceError::not_run(
                "The owner rules changed while the instruction was being checked. The earlier change did not run.",
            ));
        }
    }
    if let Some(standing_expected) = change.get("standingInstruction").and_then(Value::as_str) {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT notification_rule FROM preferences WHERE owner_id=$1 FOR SHARE")
                .bind(owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        let standing = row
            .map(|(text,)| text.trim().to_string())
            .unwrap_or_default();
        if standing != standing_expected {
            return Err(ServiceError::not_run(
                "The standing instruction changed while the action was being checked. The earlier change did not run.",
            ));
        }
    }
    if let Some(task) = change.get("task") {
        let task_id = task
            .get("id")
            .and_then(Value::as_str)
            .and_then(|text| Uuid::parse_str(text).ok())
            .ok_or_else(|| invalid("Invalid instruction change."))?;
        let expected_revision = task.get("revision").and_then(Value::as_i64);
        let row: Option<(i32,)> =
            sqlx::query_as("SELECT revision FROM tasks WHERE id=$1 AND owner_id=$2 FOR SHARE")
                .bind(task_id)
                .bind(owner_id)
                .fetch_optional(&mut *conn)
                .await?;
        if row.map(|(revision,)| i64::from(revision)) != expected_revision {
            return Err(ServiceError::not_run(
                "The owner changed this task while the instruction was being checked. The earlier change did not run.",
            ));
        }
    }
    Ok(())
}

// ---- service -----------------------------------------------------------

pub struct TimingSpec<'a> {
    pub kind: &'a str,
    pub has_watch: bool,
    pub cron_text: Option<&'a str>,
    pub run_at: Option<OffsetDateTime>,
    pub time_zone: &'a str,
    pub enabled: bool,
    pub zone_changed: bool,
}

pub const SCHEDULE_QUEUE: &str = "scheduled-task";
const SETTLE_AFTER_WAKE_MS: i64 = 90_000;

pub const FIRST_BRIEF_TITLE: &str = "Your first morning brief";
pub const FIRST_BRIEF_PROMPT: &str = "Give me a short morning brief from my connected apps, the way a sharp chief of staff would: tell me only what I would regret missing. Look at what came in since yesterday morning, and at older threads only when someone is still waiting on me or a deadline is near. A point earns its place only if a person is waiting on my answer, or missing it soon would cost me money, access or a deadline. Automated notices, such as bot updates, CI results, security alerts, receipts and newsletters, count only when they need me to act and would cost me if missed. Before you include anything, look for a newer message about it, such as my reply or a paid, merged, closed or cancelled notice, and leave it out if it's done. Put the one that matters most first: a person waiting on me comes before an automated notice, and the nearer deadline comes first. Then at most two more, and one is fine. Write each point as one or two short sentences: what it is and what I should do, with the deadline in bold. Say why it matters only when that isn't obvious, and when it's a decision, suggest the answer. Make the few key words a link to the place where I can act on it; never add a separate \"open\" link or link a whole sentence. Re-check the source before you state a date or status. Don't open with a summary of my day, a list of the apps you checked or a count of what you left out, and don't add caveats about what you couldn't verify; name an app only if you couldn't read it. If nothing needs me, say so in one line. Never act for me. This is a one-time brief. End with one short question offering to send me this brief every morning at 8:00.";
pub const MORNING_BRIEF_CRON: &str = "0 8 * * *";

pub struct Schedules {
    pool: PgPool,
    owner_id: String,
    runtime: Arc<dyn TaskRuntime>,
    events: EventBus,
    ports: SchedulePorts,
    runs_per_month_cache: Mutex<HashMap<String, Option<f64>>>,
}

impl Schedules {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        runtime: Arc<dyn TaskRuntime>,
        events: EventBus,
    ) -> Self {
        Self::with_ports(pool, owner_id, runtime, events, SchedulePorts::default())
    }

    pub fn with_ports(
        pool: PgPool,
        owner_id: String,
        runtime: Arc<dyn TaskRuntime>,
        events: EventBus,
        ports: SchedulePorts,
    ) -> Self {
        Self {
            pool,
            owner_id,
            runtime,
            events,
            ports,
            runs_per_month_cache: Mutex::new(HashMap::new()),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn now() -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }

    fn refresh(&self) {
        self.events.refresh();
    }

    fn capture(&self, event: &str, properties: Value) {
        if let Some(analytics) = &self.ports.analytics {
            analytics.capture(event, properties);
        }
    }

    async fn lock_key(&self, conn: &mut PgConnection, key: &str) -> ServiceResult<()> {
        // vault_use::lock_key body (nod_locks row lock), on a bare
        // connection so tx and pool callers share it.
        loop {
            let found: Option<(i32,)> =
                sqlx::query_as("SELECT 1 FROM nod_locks WHERE key=$1 FOR UPDATE")
                    .bind(key)
                    .fetch_optional(&mut *conn)
                    .await?;
            if found.is_some() {
                return Ok(());
            }
            sqlx::query("INSERT INTO nod_locks(key) VALUES($1) ON CONFLICT DO NOTHING")
                .bind(key)
                .execute(&mut *conn)
                .await?;
        }
    }

    async fn lock_thread(&self, conn: &mut PgConnection) -> ServiceResult<Uuid> {
        self.lock_key(conn, &format!("thread:{}", self.owner_id))
            .await?;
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

    fn validate_timing(&self, spec: &TimingSpec<'_>) -> ServiceResult<()> {
        let TimingSpec {
            kind,
            has_watch,
            cron_text,
            run_at,
            time_zone,
            enabled,
            zone_changed,
        } = spec;
        let (kind, has_watch, run_at, enabled, zone_changed) =
            (*kind, *has_watch, *run_at, *enabled, *zone_changed);
        if zone_changed && !cron::iana_time_zone(time_zone) {
            return Err(invalid("Choose a valid time zone."));
        }
        if kind == "once" {
            if has_watch {
                return Err(invalid("Only a recurring schedule can watch accounts."));
            }
            if run_at.is_none() || cron_text.is_some() {
                return Err(invalid(
                    "A one-off schedule needs one exact date and time, with its UTC offset.",
                ));
            }
            if enabled && run_at.unwrap() <= Self::now() {
                return Err(invalid("Choose a future date and time."));
            }
        } else {
            let valid_shape = cron_text
                .is_some_and(|text| !text.is_empty() && text.split_whitespace().count() == 5);
            if !valid_shape || run_at.is_some() {
                return Err(invalid(
                    "Use a five-field cron schedule for recurring work.",
                ));
            }
            if cron::validate(cron_text.unwrap(), time_zone).is_err() {
                return Err(invalid("Check the schedule and time zone."));
            }
        }
        Ok(())
    }

    fn next_occurrence(
        &self,
        row: &ScheduleRow,
        after: OffsetDateTime,
    ) -> ServiceResult<Option<OffsetDateTime>> {
        if !row.enabled {
            return Ok(None);
        }
        if row.kind == "once" {
            return Ok(row.run_at);
        }
        let cron_text = row
            .cron
            .as_deref()
            .ok_or_else(|| invalid("Check the schedule and time zone."))?;
        cron::next_occurrence(cron_text, &row.time_zone, after)
            .map_err(|_| invalid("Check the schedule and time zone."))
    }

    pub async fn schedule_default(
        &self,
        conn: &mut PgConnection,
        turn_id: Uuid,
    ) -> ServiceResult<Option<String>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "WITH RECURSIVE chain AS ( \
               SELECT id,parent_turn_id,ARRAY[id] AS path FROM turns WHERE id=$1 AND owner_id=$2 \
               UNION ALL \
               SELECT u.id,u.parent_turn_id,c.path||u.id FROM chain c \
               JOIN turns u ON u.id=c.parent_turn_id AND u.owner_id=$2 WHERE NOT u.id=ANY(c.path) \
             ) SELECT s.default_key AS key FROM chain c \
             JOIN schedule_runs r ON r.turn_id=c.id AND r.owner_id=$2 \
             JOIN schedules s ON s.id=r.schedule_id AND s.owner_id=r.owner_id LIMIT 1",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row.and_then(|(key,)| key))
    }

    pub async fn schedule_cache(&self, turn_id: Uuid) -> ServiceResult<Option<String>> {
        let row: Option<(String, String, OffsetDateTime)> = sqlx::query_as(
            "SELECT s.cron,s.time_zone AS \"timeZone\",r.scheduled_for AS \"scheduledFor\" \
             FROM schedule_runs r JOIN schedules s ON s.id=r.schedule_id AND s.owner_id=r.owner_id \
             WHERE r.turn_id=$1 AND r.owner_id=$2 AND r.schedule_revision=s.revision \
               AND s.enabled AND s.kind='recurring' AND s.cron IS NOT NULL",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some((cron_text, time_zone, scheduled_for)) = row else {
            return Ok(None);
        };
        let next = cron::next_occurrence(&cron_text, &time_zone, scheduled_for)
            .ok()
            .flatten();
        let Some(next) = next else {
            return Ok(None);
        };
        let gap_ms = (next - scheduled_for).whole_milliseconds();
        if gap_ms <= 0 || gap_ms > 55 * 60_000 {
            return Ok(None);
        }
        Ok(Some(
            if gap_ms > 5 * 60_000 { "long" } else { "short" }.to_string(),
        ))
    }

    fn missed_fires(
        &self,
        row: &ScheduleRow,
        due: OffsetDateTime,
        started: OffsetDateTime,
    ) -> ServiceResult<Vec<OffsetDateTime>> {
        let mut fires = Vec::new();
        if row.kind == "recurring" && (started - due).whole_milliseconds() > SCHEDULE_LATE_AFTER_MS
        {
            let mut next = self.next_occurrence(row, due)?;
            while let Some(at) = next {
                if at > started || fires.len() >= SKIPPED_COUNT_LIMIT {
                    break;
                }
                fires.push(at);
                next = self.next_occurrence(row, at)?;
            }
        }
        Ok(fires)
    }

    fn late_note(
        &self,
        row: &ScheduleRow,
        due: OffsetDateTime,
        started: OffsetDateTime,
        skipped: usize,
    ) -> String {
        if (started - due).whole_milliseconds() <= SCHEDULE_LATE_AFTER_MS {
            return String::new();
        }
        let gap = if skipped > 0 {
            format!(
                " {} later {} skipped.",
                if skipped >= SKIPPED_COUNT_LIMIT {
                    format!("{SKIPPED_COUNT_LIMIT} or more")
                } else {
                    skipped.to_string()
                },
                if skipped == 1 { "run was" } else { "runs were" }
            )
        } else {
            String::new()
        };
        format!(
            "\nThis run was due at {} and started at {}.{}",
            format_en_gb(due, &row.time_zone),
            format_en_gb(started, &row.time_zone),
            gap
        )
    }

    async fn enqueue(
        &self,
        conn: &mut PgConnection,
        row: &ScheduleRow,
        due: Option<OffsetDateTime>,
        start_after: Option<OffsetDateTime>,
    ) -> ServiceResult<ScheduleRow> {
        let mut updated = row.clone();
        if let Some(due_at) = due {
            let job_id = jobs::send_on(
                conn,
                SCHEDULE_QUEUE,
                json!({
                    "scheduleId": row.id.to_string(),
                    "revision": row.revision,
                    "scheduledFor": iso_z(due_at),
                }),
                &SendOptions {
                    start_after: Some(start_after.unwrap_or(due_at)),
                    retry_limit: Some(5),
                    retry_delay: Some(15),
                    retry_backoff: Some(true),
                    expire_in_seconds: Some(60),
                    ..SendOptions::default()
                },
            )
            .await?;
            updated.job_id = Some(job_id);
        } else {
            updated.job_id = None;
        }
        updated.next_run = due;
        sqlx::query("UPDATE schedules SET job_id=$3,next_run_at=$4 WHERE id=$1 AND owner_id=$2")
            .bind(row.id)
            .bind(&self.owner_id)
            .bind(updated.job_id)
            .bind(due)
            .execute(&mut *conn)
            .await?;
        Ok(updated)
    }

    async fn cancel_pending(
        &self,
        conn: &mut PgConnection,
        row: &ScheduleRow,
    ) -> ServiceResult<()> {
        if let Some(job_id) = row.job_id {
            jobs::cancel_on(conn, SCHEDULE_QUEUE, job_id).await?;
        }
        Ok(())
    }

    pub async fn active_run(
        &self,
        conn: &mut PgConnection,
        schedule_id: Uuid,
    ) -> ServiceResult<Option<Value>> {
        let row: Option<(Uuid, Uuid, String, Option<Uuid>)> = sqlx::query_as(
            sqlx::AssertSqlSafe(format!(
                "SELECT r.id AS \"runId\",u.id AS \"turnId\",u.status, \
              (SELECT m.id FROM messages m WHERE u.status='waiting' \
                AND m.owner_id=u.owner_id AND m.thread_id=u.thread_id AND m.turn_id=u.id \
                AND m.role='assistant' AND m.text<>'' AND m.hidden_at IS NULL AND {ACTIVE_THREAD_M} \
                ORDER BY m.created_at DESC,m.id DESC LIMIT 1) AS \"questionMessageId\" \
              FROM schedule_runs r \
             JOIN turns u ON u.owner_id=r.owner_id AND u.session_id=r.turn_id \
             WHERE r.owner_id=$1 AND r.schedule_id=$2 AND (u.status IN ('queued','running') \
               OR ({WAITING_TURN_U})) \
             ORDER BY (u.status='running') DESC,(u.status='queued') DESC,u.created_at DESC,u.id DESC LIMIT 1"
            )),
        )
        .bind(&self.owner_id)
        .bind(schedule_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row.map(|(run_id, turn_id, status, question)| {
            json!({
                "runId": run_id.to_string(),
                "turnId": turn_id.to_string(),
                "status": status,
                "questionMessageId": question.map(|id| id.to_string()),
            })
        }))
    }

    async fn start_run(
        &self,
        conn: &mut PgConnection,
        row: &ScheduleRow,
        job_id: Uuid,
        scheduled_for: OffsetDateTime,
        note: &str,
        missed: &[OffsetDateTime],
    ) -> ServiceResult<Uuid> {
        // Bot schedules always run in the web chat (upstream
        // `channel: schedule.botId ? 'web' : ...`).
        let (channel, channel_source_id) = if row.bot_id.is_some() {
            ("web".to_string(), None)
        } else {
            match &self.ports.owner_channel {
                Some(port) => port.owner_channel(conn).await,
                None => ("web".to_string(), None),
            }
        };
        let turn_id = self
            .runtime
            .enqueue_turn(
                conn,
                &format!(
                    "Scheduled task: {}\n{}\nDo this run now; the schedule already decided its timing. Deliver what this schedule asks for in this run with send_message (or ask_user when blocked on a necessary question), even when an earlier message covered the same ground. The owner sees only what you send with it, never your final text. When it asks for nothing to be sent, message the owner only about a useful result, a problem or a necessary question, and otherwise reply with NO_REPLY.{}",
                    row.title, row.prompt, note
                ),
                &EnqueueOptions {
                    source: "schedule".to_string(),
                    source_id: Some(format!("schedule:{}:{}", row.id, job_id)),
                    channel: Some(channel),
                    channel_source_id,
                    background: true,
                    bot_id: row.bot_id,
                    ..EnqueueOptions::default()
                },
            )
            .await?;
        let paused: Vec<Value> = sqlx::query_scalar(
            "UPDATE schedules s SET skipped='[]'::jsonb \
             FROM (SELECT skipped FROM schedules WHERE id=$1 AND owner_id=$2) old \
             WHERE s.id=$1 AND s.owner_id=$2 RETURNING old.skipped",
        )
        .bind(row.id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?
        .and_then(|value: Value| value.as_array().cloned())
        .unwrap_or_default();
        let mut skipped = paused;
        for at in missed {
            skipped.push(json!({ "at": iso_z(*at), "reason": "stopped" }));
        }
        if skipped.len() > SKIPPED_COUNT_LIMIT {
            skipped.drain(0..skipped.len() - SKIPPED_COUNT_LIMIT);
        }
        sqlx::query(
            "INSERT INTO schedule_runs(id,owner_id,schedule_id,schedule_revision,job_id,title,turn_id,scheduled_for,time_zone,authority,baseline_observation,skipped) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
        )
        .bind(Uuid::new_v4())
        .bind(&self.owner_id)
        .bind(row.id)
        .bind(row.revision)
        .bind(job_id)
        .bind(&row.title)
        .bind(turn_id)
        .bind(scheduled_for)
        .bind(&row.time_zone)
        .bind(row.authority.as_ref())
        .bind(row.baseline_observation.as_ref())
        .bind(json!(skipped))
        .execute(&mut *conn)
        .await?;
        Ok(turn_id)
    }

    fn assert_revision(&self, row: &ScheduleRow, expected: Option<i32>) -> ServiceResult<()> {
        if let Some(expected) = expected
            && row.revision != expected
        {
            return Err(ServiceError::conflict(
                "The schedule changed. Review it before asking again.",
            ));
        }
        Ok(())
    }

    pub async fn read_on(&self, conn: &mut PgConnection, id: Uuid) -> ServiceResult<ScheduleRow> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2"
        )))
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        row.map(|row| ScheduleRow::from_row(&row))
            .ok_or_else(|| ServiceError::not_found("Schedule not found."))
    }

    pub async fn run_now(&self, id: Uuid, raw: &Value) -> ServiceResult<Value> {
        let map = as_object(raw)?;
        strict_keys(map, &["requestId", "expectedRevision"])?;
        let request_id = map
            .get("requestId")
            .and_then(Value::as_str)
            .and_then(|text| Uuid::parse_str(text).ok())
            .ok_or_else(|| invalid("Invalid requestId."))?;
        let expected = map
            .get("expectedRevision")
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid("Invalid expectedRevision."))?;
        if expected < 0 {
            return Err(invalid("Invalid expectedRevision."));
        }
        let mut tx = self.pool.begin().await?;
        let turn_id = self
            .run_now_on(tx.as_mut(), id, request_id, expected as i32)
            .await?;
        tx.commit().await?;
        self.refresh();
        let mut conn = self.pool.acquire().await?;
        let active = self.active_run(&mut conn, id).await?;
        Ok(json!({
            "turnId": turn_id.to_string(),
            "activeRun": active,
        }))
    }

    async fn run_now_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        request_id: Uuid,
        expected_revision: i32,
    ) -> ServiceResult<Uuid> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 FOR UPDATE"
        )))
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?
        .map(|row| ScheduleRow::from_row(&row))
        .ok_or_else(|| ServiceError::not_found("Schedule not found."))?;
        let previous: Option<(Uuid,)> = sqlx::query_as(
            "SELECT turn_id AS \"turnId\" FROM schedule_runs \
             WHERE job_id=$1 AND schedule_id=$2 AND owner_id=$3",
        )
        .bind(request_id)
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        if let Some((turn_id,)) = previous {
            return Ok(turn_id);
        }
        self.assert_revision(&row, Some(expected_revision))?;
        if self.active_run(conn, id).await?.is_some() {
            return Err(ServiceError::conflict(
                "This schedule already has a run in progress or waiting for your answer.",
            ));
        }
        self.start_run(
            conn,
            &row,
            request_id,
            Self::now(),
            "\nThe owner started this run with Run now.",
            &[],
        )
        .await
    }

    pub async fn stop_run(&self, id: Uuid, turn_id: Uuid) -> ServiceResult<Value> {
        let cancelled = {
            let _guard = cancellation_lock().lock().await;
            let mut tx = self.pool.begin().await?;
            let thread_id = self.lock_thread(tx.as_mut()).await?;
            let session: Option<(Uuid,)> = sqlx::query_as(
                "SELECT r.turn_id AS \"sessionId\" FROM schedule_runs r \
                 JOIN turns u ON u.session_id=r.turn_id AND u.owner_id=r.owner_id \
                 WHERE r.owner_id=$1 AND r.schedule_id=$2 AND u.id=$3 AND u.thread_id=$4",
            )
            .bind(&self.owner_id)
            .bind(id)
            .bind(turn_id)
            .bind(thread_id)
            .fetch_optional(tx.as_mut())
            .await?;
            let Some((session_id,)) = session else {
                return Err(ServiceError::not_found("Schedule run not found."));
            };
            let cancelled = self
                .runtime
                .cancel_turns(
                    tx.as_mut(),
                    thread_id,
                    &crate::tasks::CancelScope {
                        session_id: Some(session_id),
                        background: false,
                        bot_id: None,
                        all: false,
                    },
                    "owner",
                )
                .await?;
            tx.commit().await?;
            cancelled
        };
        self.finish_waiting_run_cancellation(cancelled).await;
        self.refresh();
        Ok(json!({ "ok": true }))
    }

    pub async fn cancel_waiting_run(&self, id: Uuid) -> ServiceResult<()> {
        let cancelled = {
            let _guard = cancellation_lock().lock().await;
            let mut tx = self.pool.begin().await?;
            let cancelled = self.cancel_waiting_run_on(tx.as_mut(), id).await?;
            if cancelled.is_some() {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            cancelled
        };
        if let Some(cancelled) = cancelled {
            let refresh = !cancelled.ids.is_empty();
            self.finish_waiting_run_cancellation(cancelled).await;
            if refresh {
                self.refresh();
            }
        }
        Ok(())
    }

    async fn cancel_waiting_run_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
    ) -> ServiceResult<Option<CancelledTurns>> {
        self.lock_key(conn, &format!("thread:{}", self.owner_id))
            .await?;
        let run = self.active_run(conn, id).await?;
        let Some(turn_id) = run
            .as_ref()
            .filter(|value| value["status"] == "waiting")
            .and_then(|value| value["turnId"].as_str())
            .and_then(|text| Uuid::parse_str(text).ok())
        else {
            return Ok(None);
        };
        let session: Option<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT r.turn_id,u.thread_id FROM schedule_runs r \
             JOIN turns u ON u.session_id=r.turn_id AND u.owner_id=r.owner_id \
             JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id \
             WHERE r.owner_id=$1 AND r.schedule_id=$2 AND u.id=$3 AND th.archived_at IS NULL",
        )
        .bind(&self.owner_id)
        .bind(id)
        .bind(turn_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((session_id, thread_id)) = session else {
            return Ok(None);
        };
        sqlx::query(
            "UPDATE approvals a SET status='expired' FROM turns u \
             WHERE u.id=a.turn_id AND u.owner_id=a.owner_id AND a.owner_id=$1 \
               AND u.session_id=$2 AND a.status='pending'",
        )
        .bind(&self.owner_id)
        .bind(session_id)
        .execute(&mut *conn)
        .await?;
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
                "agent",
            )
            .await?;
        // Durable outbox, same tx as the cancellation commit:
        // if the caller is dropped during commit or the runtime
        // dies mid-clear, the pending rows survive and the
        // sweep retries instead of leaking browser sessions.
        for session in &cancelled.browsers {
            sqlx::query(
                "INSERT INTO browser_cleanup_pending(owner_id, session_id) VALUES($1,$2) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&self.owner_id)
            .bind(session)
            .execute(&mut *conn)
            .await?;
        }
        Ok(Some(cancelled))
    }

    async fn finish_waiting_run_cancellation(&self, cancelled: CancelledTurns) {
        self.runtime.abort_turns(&cancelled.ids);
        if cancelled.browsers.is_empty() {
            return;
        }
        // The cancellation is already committed (with durable
        // outbox rows), so browser cleanup must survive the caller
        // future being dropped (claim loss or shutdown racing the
        // handler in jobs::process_one). Run it in a detached
        // spawned task, bounded per browser so a wedged clear
        // cannot leak a forever-stuck task. Outbox rows are
        // deleted only after a successful clear; failures stay
        // for the startup/dispatch sweep. Non-cancellable callers
        // still await the handle below, preserving the
        // wait-for-cleanup behavior.
        let runtime = Arc::clone(&self.runtime);
        let pool = self.pool.clone();
        let owner_id = self.owner_id.clone();
        let browsers = cancelled.browsers;
        let cleanup = tokio::spawn(async move {
            for session in &browsers {
                let cleared = tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    runtime.clear_browser(*session),
                )
                .await;
                match cleared {
                    Ok(Ok(())) => {
                        if let Err(error) = sqlx::query(
                            "DELETE FROM browser_cleanup_pending \
                             WHERE owner_id = $1 AND session_id = $2",
                        )
                        .bind(&owner_id)
                        .bind(session)
                        .execute(&pool)
                        .await
                        {
                            tracing::warn!(%session, %error, "browser cleared but outbox delete failed; sweep will retry");
                        }
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(%session, %error, "could not clear browser for cancelled schedule run; sweep will retry");
                    }
                    Err(_) => {
                        tracing::warn!(%session, "timed out clearing browser for cancelled schedule run; sweep will retry");
                    }
                }
            }
        });
        let _ = cleanup.await;
    }

    /// Clear browser sessions whose cancellation committed but
    /// whose cleanup never finished (caller dropped during the
    /// commit await, runtime teardown mid-clear, wedged clear).
    /// Rows delete only after a successful clear, so the sweep
    /// is idempotent and retries failures on the next pass.
    /// Runs at startup (`initialize`) and before each dispatch.
    pub async fn sweep_browser_cleanups(&self) -> ServiceResult<()> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT session_id FROM browser_cleanup_pending \
             WHERE owner_id = $1 ORDER BY created_at LIMIT 64",
        )
        .bind(&self.owner_id)
        .fetch_all(&self.pool)
        .await?;
        for (session,) in rows {
            match tokio::time::timeout(
                std::time::Duration::from_secs(15),
                self.runtime.clear_browser(session),
            )
            .await
            {
                Ok(Ok(())) => {
                    sqlx::query(
                        "DELETE FROM browser_cleanup_pending \
                         WHERE owner_id = $1 AND session_id = $2",
                    )
                    .bind(&self.owner_id)
                    .bind(session)
                    .execute(&self.pool)
                    .await?;
                }
                Ok(Err(error)) => {
                    tracing::warn!(%session, %error, "browser cleanup sweep clear failed; will retry");
                }
                Err(_) => {
                    tracing::warn!(%session, "browser cleanup sweep timed out; will retry");
                }
            }
        }
        Ok(())
    }

    fn current(&self, row: &ScheduleRow, job: &Job) -> bool {
        row.enabled
            && row.job_id == Some(job.id)
            && row.revision
                == job
                    .data
                    .get("revision")
                    .and_then(Value::as_i64)
                    .unwrap_or(-1) as i32
            && row.next_run.is_some_and(|next| {
                iso_z(next)
                    == job
                        .data
                        .get("scheduledFor")
                        .and_then(Value::as_str)
                        .unwrap_or("")
            })
    }

    async fn dispatch(&self, job: &Job) -> Result<(), JobFailure> {
        let map_err = |error: ServiceError| -> JobFailure {
            if error.code.as_deref() == Some("runtime_unavailable") {
                JobFailure::Defer {
                    until: Self::now() + Duration::seconds(60),
                    message: error.message,
                }
            } else {
                JobFailure::Failed(error.message)
            }
        };
        // Periodic outbox sweep before dispatch work.
        if let Err(error) = self.sweep_browser_cleanups().await {
            tracing::warn!(%error, "browser cleanup sweep failed");
        }
        let schedule_id = job
            .data
            .get("scheduleId")
            .and_then(Value::as_str)
            .and_then(|text| Uuid::parse_str(text).ok())
            .ok_or_else(|| JobFailure::Failed("schedule job missing scheduleId".into()))?;
        let settle = SETTLE_AFTER_WAKE_MS - awake_ms();
        if settle > 0 {
            let mut tx = self
                .pool
                .begin()
                .await
                .map_err(|e| map_err(ServiceError::db(e)))?;
            if let Some(row) = self
                .lock_current_job(tx.as_mut(), schedule_id, job)
                .await
                .map_err(map_err)?
            {
                self.enqueue(
                    tx.as_mut(),
                    &row,
                    row.next_run,
                    Some(Self::now() + Duration::milliseconds(settle)),
                )
                .await
                .map_err(map_err)?;
            }
            tx.commit()
                .await
                .map_err(|e| map_err(ServiceError::db(e)))?;
            return Ok(());
        }
        self.dispatch_due(schedule_id, job).await.map_err(map_err)
    }

    async fn dispatch_due(&self, schedule_id: Uuid, job: &Job) -> ServiceResult<()> {
        let marker = if let Some(port) = &self.ports.watch {
            let watched = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 \
                 AND kind='recurring' AND watch IS NOT NULL"
            )))
            .bind(schedule_id)
            .bind(&self.owner_id)
            .fetch_optional(&self.pool)
            .await?
            .map(|row| ScheduleRow::from_row(&row))
            .filter(|row| self.current(row, job))
            .and_then(|row| row.watch);
            match watched {
                Some(watch) if !watch.is_empty() => port.watch_state(&watch).await,
                _ => None,
            }
        } else {
            None
        };
        let cancelled = {
            let _guard = cancellation_lock().lock().await;
            let mut tx = self.pool.begin().await?;
            let Some(row) = self.lock_current_job(tx.as_mut(), schedule_id, job).await? else {
                tx.rollback().await?;
                return Ok(());
            };
            let cancelled = if row.kind == "recurring" {
                self.cancel_waiting_run_on(tx.as_mut(), row.id).await?
            } else {
                None
            };
            self.dispatch_accept(tx.as_mut(), &row, job.id, marker)
                .await?;
            tx.commit().await?;
            cancelled
        };
        if let Some(cancelled) = cancelled {
            self.finish_waiting_run_cancellation(cancelled).await;
        }
        self.refresh();
        Ok(())
    }

    async fn lock_current_job(
        &self,
        conn: &mut PgConnection,
        schedule_id: Uuid,
        job: &Job,
    ) -> ServiceResult<Option<ScheduleRow>> {
        // Schedule edits lock schedule then job, and start_run takes the
        // thread lock under the schedule lock. Keep that order for cancellation.
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 FOR UPDATE"
        )))
        .bind(schedule_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?
        .map(|row| ScheduleRow::from_row(&row));
        let Some(row) = row.filter(|row| self.current(row, job)) else {
            return Ok(None);
        };
        let claim: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM nod_jobs WHERE id=$1 AND queue=$2 AND state='active' \
             AND claim_id=$3 FOR UPDATE",
        )
        .bind(job.id)
        .bind(SCHEDULE_QUEUE)
        .bind(job.claim_id)
        .fetch_optional(conn)
        .await?;
        Ok(claim.map(|_| row))
    }

    async fn dispatch_accept(
        &self,
        conn: &mut PgConnection,
        row: &ScheduleRow,
        job_id: Uuid,
        marker: Option<String>,
    ) -> ServiceResult<()> {
        let busy = self.active_run(conn, row.id).await?;
        if row.kind == "once" && busy.is_some() {
            self.enqueue(conn, row, Some(Self::now() + Duration::seconds(60)), None)
                .await?;
            return Ok(());
        }
        if row.kind == "once" {
            sqlx::query("UPDATE schedules SET enabled=false WHERE id=$1 AND owner_id=$2")
                .bind(row.id)
                .bind(&self.owner_id)
                .execute(&mut *conn)
                .await?;
            let mut disabled = row.clone();
            disabled.enabled = false;
            self.enqueue(conn, &disabled, None, None).await?;
        } else {
            let after = std::cmp::max(Self::now(), row.next_run.unwrap_or_else(Self::now));
            let next = self.next_occurrence(row, after)?;
            self.enqueue(conn, row, next, None).await?;
        }
        if busy.is_some() {
            return Ok(());
        }
        let model_paused = self
            .ports
            .work_pricing
            .as_ref()
            .is_some_and(|port| port.model_paused(row.model.as_ref()));
        if row.kind == "recurring" && model_paused {
            let failed: Option<(bool,)> = sqlx::query_as(
                "SELECT model_failed AS \"modelFailed\" FROM schedule_runs \
                 WHERE owner_id=$1 AND schedule_id=$2 ORDER BY created_at DESC,id DESC LIMIT 1",
            )
            .bind(&self.owner_id)
            .bind(row.id)
            .fetch_optional(&mut *conn)
            .await?;
            if failed.is_some_and(|(model_failed,)| model_failed) {
                sqlx::query(
                    "UPDATE schedules SET skipped=(CASE WHEN jsonb_array_length(skipped)>=$4 \
                       THEN skipped-0 ELSE skipped END) \
                       ||jsonb_build_array(jsonb_build_object('at',$3::text,'reason','paused')) \
                     WHERE id=$1 AND owner_id=$2",
                )
                .bind(row.id)
                .bind(&self.owner_id)
                .bind(row.next_run.map(iso_z))
                .bind(SKIPPED_COUNT_LIMIT as i32)
                .execute(&mut *conn)
                .await?;
                return Ok(());
            }
        }
        if let Some(marker) = &marker {
            let unchanged = format!("{}:{}", row.revision, marker);
            if row.watch_marker.as_deref() == Some(unchanged.as_str()) {
                let status: Option<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                    "SELECT u.status FROM schedule_runs r {RUN_TURN} \
                     WHERE r.owner_id=$1 AND r.schedule_id=$2 \
                     ORDER BY r.scheduled_for DESC,r.created_at DESC,r.id DESC LIMIT 1"
                )))
                .bind(&self.owner_id)
                .bind(row.id)
                .fetch_optional(&mut *conn)
                .await?;
                if status.is_some_and(|(status,)| status == "succeeded") {
                    return Ok(());
                }
            }
            sqlx::query("UPDATE schedules SET watch_marker=$3 WHERE id=$1 AND owner_id=$2")
                .bind(row.id)
                .bind(&self.owner_id)
                .bind(&unchanged)
                .execute(&mut *conn)
                .await?;
        }
        let due = if row.kind == "once" {
            row.run_at.unwrap_or_else(Self::now)
        } else {
            row.next_run.unwrap_or_else(Self::now)
        };
        let started = Self::now();
        let missed = self.missed_fires(row, due, started)?;
        let note = self.late_note(row, due, started, missed.len());
        self.start_run(conn, row, job_id, due, &note, &missed)
            .await?;
        Ok(())
    }

    /// Schema statements live in `db.rs` (canonical initializer);
    /// upstream's legacy authority-column migration is a no-op on
    /// schemas this server creates. This re-enqueues every schedule
    /// whose stored job is missing or finished, as upstream does.
    pub async fn initialize(&self) -> ServiceResult<()> {
        let fresh: (bool,) = sqlx::query_as("SELECT to_regclass('first_briefs') IS NULL AS fresh")
            .fetch_one(&self.pool)
            .await?;
        if fresh.0 {
            sqlx::query(
                "INSERT INTO first_briefs(owner_id) SELECT DISTINCT owner_id FROM messages \
                 ON CONFLICT DO NOTHING",
            )
            .execute(&self.pool)
            .await?;
        }
        let mut conn = self.pool.acquire().await?;
        jobs::create_queue(
            &mut conn,
            SCHEDULE_QUEUE,
            jobs::QueueDefaults {
                retry_limit: 5,
                retry_delay_secs: 15,
                retry_backoff: true,
                expire_in_secs: 900,
            },
        )
        .await?;
        drop(conn);
        let ids: Vec<(Uuid,)> =
            sqlx::query_as("SELECT id FROM schedules WHERE owner_id=$1 ORDER BY id")
                .bind(&self.owner_id)
                .fetch_all(&self.pool)
                .await?;
        for (id,) in ids {
            let mut tx = self.pool.begin().await?;
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 FOR UPDATE"
            )))
            .bind(id)
            .bind(&self.owner_id)
            .fetch_optional(tx.as_mut())
            .await?
            .map(|row| ScheduleRow::from_row(&row));
            let Some(row) = row else {
                continue;
            };
            let existing = match row.job_id {
                Some(job_id) => jobs::get_job_by_id_on(tx.as_mut(), SCHEDULE_QUEUE, job_id).await?,
                None => None,
            };
            if row.enabled
                && existing.is_some_and(|job| matches!(job.state.as_str(), "created" | "active"))
            {
                tx.commit().await?;
                continue;
            }
            self.cancel_pending(tx.as_mut(), &row).await?;
            let due = if row.enabled {
                match row.next_run {
                    Some(next) => Some(next),
                    None => self.next_occurrence(&row, Self::now())?,
                }
            } else {
                None
            };
            self.enqueue(tx.as_mut(), &row, due, None).await?;
            tx.commit().await?;
        }
        // Startup outbox sweep: browser sessions whose clear
        // never finished (dropped caller, teardown) retry here.
        if let Err(error) = self.sweep_browser_cleanups().await {
            tracing::warn!(%error, "browser cleanup startup sweep failed");
        }
        Ok(())
    }

    pub async fn history_on(
        &self,
        conn: &mut PgConnection,
        raw: &Value,
        include_costs: bool,
    ) -> ServiceResult<Value> {
        let map = as_object(raw)?;
        strict_keys(map, &["limit", "cursor", "scheduleId"])?;
        let limit = match map.get("limit") {
            None => 20usize,
            Some(value) => {
                let number = value
                    .as_i64()
                    .or_else(|| value.as_f64().map(|v| v as i64))
                    .ok_or_else(|| invalid("Invalid limit."))?;
                if !(1..=100).contains(&number) {
                    return Err(invalid("Invalid limit."));
                }
                number as usize
            }
        };
        let schedule_id = match map.get("scheduleId") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .and_then(|text| Uuid::parse_str(text).ok())
                    .ok_or_else(|| invalid("Invalid scheduleId."))?,
            ),
        };
        let cursor: Option<(OffsetDateTime, Uuid)> = match map.get("cursor") {
            None => None,
            Some(value) => {
                let text = value.as_str().unwrap_or("");
                if text.is_empty() || text.len() > 500 {
                    return Err(invalid("This history cursor is invalid."));
                }
                let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(text)
                    .map_err(|_| invalid("This history cursor is invalid."))?;
                let parsed: Value = serde_json::from_slice(&decoded)
                    .map_err(|_| invalid("This history cursor is invalid."))?;
                let created_at = parsed
                    .get("createdAt")
                    .and_then(Value::as_str)
                    .and_then(|text| {
                        OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                            .ok()
                    })
                    .ok_or_else(|| invalid("This history cursor is invalid."))?;
                let id = parsed
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(|text| Uuid::parse_str(text).ok())
                    .ok_or_else(|| invalid("This history cursor is invalid."))?;
                Some((created_at, id))
            }
        };
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM schedule_runs r {} \
             WHERE r.owner_id=$1 AND ($2::uuid IS NULL OR r.schedule_id=$2) \
               AND ($3::timestamptz IS NULL OR (r.created_at,r.id)<($3::timestamptz,$4::uuid)) \
             ORDER BY r.created_at DESC,r.id DESC LIMIT $5",
            run_joins()
        )))
        .bind(&self.owner_id)
        .bind(schedule_id)
        .bind(cursor.map(|(at, _)| at))
        .bind(cursor.map(|(_, id)| id))
        .bind(limit as i64 + 1)
        .fetch_all(&mut *conn)
        .await?
        .iter()
        .map(RunRow::from_row)
        .collect::<Vec<_>>();
        let page: Vec<&RunRow> = rows.iter().take(limit).collect();
        let last = page.last();
        let costs: Option<HashMap<String, Option<f64>>> = if include_costs {
            match &self.ports.session_costs {
                Some(port) => {
                    let ids: Vec<Uuid> = page.iter().map(|row| row.turn_id).collect();
                    match port.session_costs(&ids).await {
                        Ok(map) => Some(map),
                        Err(cause) => {
                            tracing::error!(event = "schedule_costs_unavailable", error = %cause, "schedule costs unavailable");
                            None
                        }
                    }
                }
                None => None,
            }
        } else {
            None
        };
        let runs: Vec<Value> = page
            .iter()
            .map(|row| {
                let mut value = run_value(row);
                if let Some(costs) = &costs {
                    value["costUsd"] =
                        json!(costs.get(&row.turn_id.to_string()).copied().flatten());
                }
                value
            })
            .collect();
        let next_cursor = if rows.len() > limit {
            last.map(|row| {
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
                    json!({ "createdAt": row.cursor_at, "id": row.id.to_string() }).to_string(),
                )
            })
        } else {
            None
        };
        Ok(json!({
            "runs": runs,
            "nextCursor": next_cursor,
        }))
    }

    pub async fn history(&self, raw: &Value) -> ServiceResult<Value> {
        let mut conn = self.pool.acquire().await?;
        self.history_on(&mut conn, raw, true).await
    }

    pub async fn record_observation_on(
        &self,
        conn: &mut PgConnection,
        turn_id: Uuid,
        raw: &Value,
    ) -> ServiceResult<Value> {
        let input = validate_observation(raw, false)?;
        let row: Option<(Uuid, Uuid, Option<Value>, Option<Value>)> = sqlx::query_as(
            "SELECT r.id,r.schedule_id AS \"scheduleId\",r.baseline_observation AS \"baselineObservation\", \
               r.observation \
             FROM schedule_runs r JOIN turns u ON u.session_id=r.turn_id AND u.owner_id=r.owner_id \
             JOIN threads th ON th.id=u.thread_id AND th.owner_id=u.owner_id AND th.archived_at IS NULL \
             WHERE u.id=$1 AND r.owner_id=$2 AND u.status='running' \
             FOR UPDATE OF r,u",
        )
        .bind(turn_id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let Some((run_id, schedule_id, baseline, existing)) = row else {
            return Err(invalid("This task has no active scheduled run."));
        };
        if existing.is_some() {
            return Err(invalid("This run already has a saved observation."));
        }
        let previous_row: Option<(Value,)> = sqlx::query_as(
            "SELECT observation FROM schedule_runs \
             WHERE owner_id=$1 AND schedule_id=$2 AND observation->>'status'='verified' \
             ORDER BY observed_at DESC,id DESC LIMIT 1",
        )
        .bind(&self.owner_id)
        .bind(schedule_id)
        .fetch_optional(&mut *conn)
        .await?;
        let mut candidates: Vec<Value> = Vec::new();
        if let Some((observation,)) = previous_row {
            candidates.push(observation);
        }
        if let Some(baseline) = baseline {
            candidates.push(baseline);
        }
        fn checked_at(value: &Value) -> &str {
            value.get("checkedAt").and_then(Value::as_str).unwrap_or("")
        }
        candidates.sort_by(|a, b| checked_at(b).cmp(checked_at(a)));
        let prior = candidates.into_iter().next();
        let checked_at = Self::now();
        let mut observation = input;
        observation["checkedAt"] = json!(iso_z(checked_at));
        sqlx::query(
            "UPDATE schedule_runs SET observation=$3,observed_at=$4 WHERE id=$1 AND owner_id=$2",
        )
        .bind(run_id)
        .bind(&self.owner_id)
        .bind(&observation)
        .bind(checked_at)
        .execute(&mut *conn)
        .await?;
        Ok(json!({
            "observation": observation,
            "previous": prior,
        }))
    }

    pub async fn record_observation(&self, turn_id: Uuid, raw: &Value) -> ServiceResult<Value> {
        let mut tx = self.pool.begin().await?;
        let result = self
            .record_observation_on(tx.as_mut(), turn_id, raw)
            .await?;
        tx.commit().await?;
        self.refresh();
        Ok(result)
    }

    fn runs_per_month(&self, row: &ScheduleRow) -> Option<f64> {
        let from = Self::now();
        let day_bucket = from.unix_timestamp().div_euclid(86_400);
        let cache_key = format!(
            "{}\0{}\0{}",
            row.cron.as_deref().unwrap_or(""),
            row.time_zone,
            day_bucket
        );
        if let Ok(cache) = self.runs_per_month_cache.lock()
            && let Some(rate) = cache.get(&cache_key)
        {
            return *rate;
        }
        let month_ms: i64 = 30 * 86_400_000;
        let mut collected: Vec<i64> = Vec::new();
        let mut failed = false;
        while collected.len() < 200
            && (collected.len() < 2
                || collected.last().unwrap() - collected.first().unwrap() < 365 * 86_400_000)
        {
            let page_from = collected
                .last()
                .copied()
                .map(|ms| {
                    OffsetDateTime::from_unix_timestamp_nanos((ms as i128) * 1_000_000).unwrap()
                })
                .unwrap_or(from);
            let count = if collected.is_empty() {
                2
            } else {
                std::cmp::min(20, 200 - collected.len())
            };
            match cron::preview(
                row.cron.as_deref().unwrap_or(""),
                &row.time_zone,
                count,
                page_from,
            ) {
                Ok(page) => {
                    if page.is_empty() {
                        break;
                    }
                    collected.extend(
                        page.iter()
                            .map(|at| (at.unix_timestamp_nanos() / 1_000_000) as i64),
                    );
                }
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        if failed && collected.len() < 2 {
            self.store_runs_per_month(cache_key, None);
            return None;
        }
        let rate = if collected.len() < 2 {
            None
        } else {
            Some(
                ((collected.len() - 1) as i64 * month_ms) as f64
                    / (collected.last().unwrap() - collected.first().unwrap()) as f64,
            )
        };
        self.store_runs_per_month(cache_key, rate);
        rate
    }

    fn store_runs_per_month(&self, key: String, rate: Option<f64>) {
        if let Ok(mut cache) = self.runs_per_month_cache.lock() {
            if cache.len() > 512 {
                cache.clear();
            }
            cache.insert(key, rate);
        }
    }

    pub async fn monthly_costs(
        &self,
        conn: &mut PgConnection,
        rows: &[ScheduleRow],
        turn_id: Option<Uuid>,
    ) -> ServiceResult<HashMap<Uuid, (f64, f64)>> {
        let recurring: Vec<&ScheduleRow> = rows
            .iter()
            .filter(|row| row.kind == "recurring" && row.enabled && row.cron.is_some())
            .collect();
        let mut monthly: HashMap<Uuid, (f64, f64)> = HashMap::new();
        let Some(costs_port) = &self.ports.session_costs else {
            return Ok(monthly);
        };
        if recurring.is_empty() {
            return Ok(monthly);
        }
        let runs: Vec<(Uuid, Uuid, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT schedule_id,turn_id,latest FROM ( \
               SELECT r.schedule_id,r.turn_id, \
                 row_number() OVER (PARTITION BY r.schedule_id ORDER BY r.scheduled_for DESC,r.created_at DESC,r.id DESC) AS recent, \
                 row_number() OVER (ORDER BY r.scheduled_for DESC,r.created_at DESC,r.id DESC)<=10 AS latest \
               FROM schedule_runs r {RUN_TURN} \
               WHERE r.owner_id=$2 AND u.status NOT IN ('queued','running','waiting')) runs \
             WHERE (recent<=10 AND schedule_id=ANY($1::uuid[])) OR latest"
        )))
        .bind(
            recurring
                .iter()
                .map(|row| row.id)
                .collect::<Vec<_>>(),
        )
        .bind(&self.owner_id)
        .fetch_all(&mut *conn)
        .await?;
        let sessions: Vec<Uuid> = runs.iter().map(|(_, turn_id, _)| *turn_id).collect();
        let usage: Option<HashMap<String, WorkUsage>> = if self.ports.work_pricing.is_some() {
            match &self.ports.session_usage {
                Some(port) => port.session_usage(&sessions).await.ok(),
                None => None,
            }
        } else {
            None
        };
        let costs: HashMap<String, Option<f64>> = if usage.is_some() {
            HashMap::new()
        } else {
            costs_port
                .session_costs(&sessions)
                .await
                .map_err(|message| ServiceError::internal(&message))?
        };
        let forecast = |spent: Option<&WorkUsage>,
                        recorded: Option<f64>,
                        target: Option<&WorkPrice>|
         -> Option<f64> {
            match (spent, target) {
                (Some(spent), Some(target)) => {
                    if can_reuse_work_cost(spent, &target.model_id, &target.pricing) {
                        recorded
                    } else {
                        let cost = reprice_usd(spent, &target.pricing, target.audio);
                        let tokens =
                            spent.input + spent.output + spent.cache_read + spent.cache_write;
                        match cost {
                            Some(0.0) if tokens == 0.0 => None,
                            other => other,
                        }
                    }
                }
                _ => match recorded {
                    Some(value) if value > 0.0 => Some(value),
                    _ => None,
                },
            }
        };
        let priced_runs =
            |target: Option<&WorkPrice>, keep: &dyn Fn(Uuid, bool) -> bool| -> Vec<f64> {
                runs.iter()
                    .flat_map(|(schedule_id, run_turn_id, latest)| {
                        if !keep(*schedule_id, *latest) {
                            return None;
                        }
                        let spent = usage
                            .as_ref()
                            .and_then(|map| map.get(&run_turn_id.to_string()));
                        if spent.is_some_and(|usage| usage.unpriced) {
                            return None;
                        }
                        let recorded = match spent {
                            Some(spent) => Some(spent.agent_usd + spent.other_usd),
                            None => costs.get(&run_turn_id.to_string()).copied().flatten(),
                        };
                        forecast(spent, recorded, target)
                            .filter(|cost| cost.is_finite() && *cost >= 0.0)
                    })
                    .collect()
            };
        let mut recent_fallback: Option<Vec<WorkUsage>> = None;
        for row in &recurring {
            let target = self
                .ports
                .work_pricing
                .as_ref()
                .and_then(|port| port.work_pricing(row.model.as_ref()));
            if target.as_ref().is_some_and(|target| target.plan)
                || (self.ports.work_pricing.is_some() && target.is_none())
            {
                continue;
            }
            let own = priced_runs(target.as_ref(), &|schedule_id, _| schedule_id == row.id);
            let recent = priced_runs(target.as_ref(), &|_, latest| latest);
            let priced = if runs
                .iter()
                .any(|(schedule_id, _, _)| *schedule_id == row.id)
            {
                own
            } else if !recent.is_empty() {
                recent
            } else {
                if recent_fallback.is_none() {
                    let project = target.is_some();
                    recent_fallback = Some(match &self.ports.recent_usage {
                        Some(port) => port
                            .recent_turn_usage(turn_id, project)
                            .await
                            .unwrap_or_default(),
                        None => Vec::new(),
                    });
                }
                let recent_samples = recent_fallback.as_ref().unwrap();
                let priced: Vec<(f64, bool)> = recent_samples
                    .iter()
                    .filter_map(|sample| {
                        forecast(Some(sample), sample.recorded_usd, target.as_ref())
                            .filter(|cost| cost.is_finite() && *cost >= 0.0)
                            .map(|cost| (cost, sample.work.unwrap_or(false)))
                    })
                    .collect();
                let work_costs: Vec<f64> = priced
                    .iter()
                    .filter(|(_, work)| *work)
                    .map(|(cost, _)| *cost)
                    .collect();
                if work_costs.is_empty() {
                    priced.iter().map(|(cost, _)| *cost).collect()
                } else {
                    work_costs
                }
            };
            if !priced.iter().any(|cost| *cost > 0.0) {
                continue;
            }
            let Some(count) = self.runs_per_month(row) else {
                continue;
            };
            let mut sorted = priced.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let run_usd = (sorted[sorted.len() / 2] + sorted[sorted.len().div_ceil(2) - 1]) / 2.0;
            monthly.insert(row.id, (run_usd * count, run_usd));
        }
        Ok(monthly)
    }

    pub async fn value_on(
        &self,
        conn: &mut PgConnection,
        row: &ScheduleRow,
        monthly: Option<&HashMap<Uuid, (f64, f64)>>,
        turn_id: Option<Uuid>,
    ) -> ServiceResult<Value> {
        let history = self
            .history_on(
                conn,
                &json!({ "limit": 1, "scheduleId": row.id.to_string() }),
                false,
            )
            .await?;
        let last_run = history
            .get("runs")
            .and_then(Value::as_array)
            .and_then(|runs| runs.first().cloned());
        let active = self.active_run(conn, row.id).await?;
        let monthly_owned;
        let monthly_map = match monthly {
            Some(map) => map,
            None => {
                monthly_owned = self
                    .monthly_costs(conn, std::slice::from_ref(row), turn_id)
                    .await?;
                &monthly_owned
            }
        };
        let (monthly_usd, run_usd) = monthly_map
            .get(&row.id)
            .map(|(monthly, run)| (json!(monthly), json!(run)))
            .unwrap_or((Value::Null, Value::Null));
        Ok(json!({
            "id": row.id.to_string(),
            "title": row.title,
            "prompt": row.prompt,
            "kind": row.kind,
            "cron": row.cron,
            "runAt": row.run_at.map(iso_z),
            "timeZone": row.time_zone,
            "enabled": row.enabled,
            "revision": row.revision,
            "nextRun": row.next_run.map(iso_z),
            "lastRun": last_run,
            "activeRun": active,
            "baselineObservation": row.baseline_observation,
            "watch": row.watch.as_ref().map(|ids| {
                ids.iter().map(|id| json!(id.to_string())).collect::<Vec<_>>()
            }),
            "model": row.model,
            "botId": row.bot_id.map(|id| id.to_string()),
            "monthlyUsd": monthly_usd,
            "runUsd": run_usd,
        }))
    }

    pub async fn get(&self, id: Uuid) -> ServiceResult<Value> {
        let mut conn = self.pool.acquire().await?;
        let row = self.read_on(&mut conn, id).await?;
        self.value_on(&mut conn, &row, None, None).await
    }

    async fn latest_runs_by_schedule(&self, ids: &[Uuid]) -> ServiceResult<HashMap<Uuid, Value>> {
        let mut map = HashMap::new();
        if ids.is_empty() {
            return Ok(map);
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT ON (r.schedule_id) {RUN_COLUMNS} \
             FROM ( \
               SELECT DISTINCT ON (schedule_id) * \
               FROM schedule_runs \
               WHERE owner_id=$1 AND schedule_id=ANY($2::uuid[]) \
               ORDER BY schedule_id,created_at DESC,id DESC \
             ) r {} \
             ORDER BY r.schedule_id",
            run_joins()
        )))
        .bind(&self.owner_id)
        .bind(ids)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(RunRow::from_row)
        .collect::<Vec<_>>();
        for row in rows {
            map.insert(row.schedule_id, run_value(&row));
        }
        Ok(map)
    }

    async fn active_runs_by_schedule(&self, ids: &[Uuid]) -> ServiceResult<HashMap<Uuid, Value>> {
        let mut map = HashMap::new();
        if ids.is_empty() {
            return Ok(map);
        }
        let rows: Vec<(Uuid, Uuid, Uuid, String, Option<Uuid>)> = sqlx::query_as(
            sqlx::AssertSqlSafe(format!(
                "SELECT DISTINCT ON (r.schedule_id) \
                   r.schedule_id AS \"scheduleId\",r.id AS \"runId\",u.id AS \"turnId\",u.status, \
                   (SELECT m.id FROM messages m WHERE u.status='waiting' \
                     AND m.owner_id=u.owner_id AND m.thread_id=u.thread_id AND m.turn_id=u.id \
                     AND m.role='assistant' AND m.text<>'' AND m.hidden_at IS NULL AND {ACTIVE_THREAD_M} \
                     ORDER BY m.created_at DESC,m.id DESC LIMIT 1) AS \"questionMessageId\" \
                 FROM schedule_runs r \
                 JOIN turns u ON u.owner_id=r.owner_id AND u.session_id=r.turn_id \
                 WHERE r.owner_id=$1 AND r.schedule_id=ANY($2::uuid[]) AND (u.status IN ('queued','running') \
                   OR ({WAITING_TURN_U})) \
                 ORDER BY r.schedule_id,(u.status='running') DESC,(u.status='queued') DESC,u.created_at DESC,u.id DESC"
            )),
        )
        .bind(&self.owner_id)
        .bind(ids)
        .fetch_all(&self.pool)
        .await?;
        for (schedule_id, run_id, turn_id, status, question) in rows {
            map.insert(
                schedule_id,
                json!({
                    "runId": run_id.to_string(),
                    "turnId": turn_id.to_string(),
                    "status": status,
                    "questionMessageId": question.map(|id| id.to_string()),
                }),
            );
        }
        Ok(map)
    }

    pub async fn list(&self, page: bool) -> ServiceResult<Vec<Value>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules \
             WHERE owner_id=$1 AND NOT ($2 AND default_key IS NOT DISTINCT FROM 'first-brief') \
             ORDER BY created_at DESC,id"
        )))
        .bind(&self.owner_id)
        .bind(page)
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(ScheduleRow::from_row)
        .collect::<Vec<_>>();
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
        let mut conn = self.pool.acquire().await?;
        let monthly = self.monthly_costs(&mut conn, &rows, None).await?;
        drop(conn);
        let last_runs = self.latest_runs_by_schedule(&ids).await?;
        let active_runs = self.active_runs_by_schedule(&ids).await?;
        Ok(rows
            .iter()
            .map(|row| {
                let (monthly_usd, run_usd) = monthly
                    .get(&row.id)
                    .map(|(monthly, run)| (json!(monthly), json!(run)))
                    .unwrap_or((Value::Null, Value::Null));
                json!({
                    "id": row.id.to_string(),
                    "title": row.title,
                    "prompt": row.prompt,
                    "kind": row.kind,
                    "cron": row.cron,
                    "runAt": row.run_at.map(iso_z),
                    "timeZone": row.time_zone,
                    "enabled": row.enabled,
                    "revision": row.revision,
                    "nextRun": row.next_run.map(iso_z),
                    "lastRun": last_runs.get(&row.id).cloned(),
                    "activeRun": active_runs.get(&row.id).cloned(),
                    "baselineObservation": row.baseline_observation,
                    "watch": row.watch.as_ref().map(|ids| {
                        ids.iter().map(|id| json!(id.to_string())).collect::<Vec<_>>()
                    }),
                    "model": row.model,
                    "monthlyUsd": monthly_usd,
                    "runUsd": run_usd,
                })
            })
            .collect())
    }
}

#[async_trait]
impl JobHandler for Schedules {
    async fn handle(&self, job: &Job) -> Result<(), JobFailure> {
        self.dispatch(job).await
    }
}

// ---- create/update/remove --------------------------------------------

pub fn definition_from_row(row: &ScheduleRow) -> Value {
    let mut out = json!({
        "title": row.title,
        "prompt": row.prompt,
        "kind": row.kind,
        "cron": row.cron,
        "runAt": row.run_at.map(iso_z),
        "timeZone": row.time_zone,
        "enabled": row.enabled,
        "watch": row.watch.as_ref().map(|ids| {
            ids.iter().map(|id| json!(id.to_string())).collect::<Vec<_>>()
        }),
    });
    if let Some(bot) = row.bot_id {
        out["botId"] = json!(bot.to_string());
    }
    out
}

pub fn definition_from_create(input: &CreateInput) -> Value {
    let mut out = json!({
        "title": input.title,
        "prompt": input.prompt,
        "kind": input.kind,
        "cron": input.cron,
        "runAt": input.run_at.map(iso_z),
        "timeZone": input.time_zone,
        "enabled": true,
        "watch": input.watch.as_ref().map(|ids| {
            ids.iter().map(|id| json!(id.to_string())).collect::<Vec<_>>()
        }),
    });
    if let Some(bot) = input.bot_id {
        out["botId"] = json!(bot.to_string());
    }
    out
}

fn create_input_json(input: &CreateInput) -> Value {
    let mut out = json!({
        "kind": input.kind,
        "cron": input.cron,
        "runAt": input.run_at_raw,
        "timeZone": input.time_zone,
        "title": input.title,
        "prompt": input.prompt,
    });
    if let Some(baseline) = &input.baseline_observation {
        out["baselineObservation"] = baseline.clone();
    }
    if let Some(watch) = &input.watch {
        out["watch"] = json!(watch.iter().map(|id| id.to_string()).collect::<Vec<_>>());
    }
    if let Some(model) = &input.model {
        out["model"] = model.clone();
    }
    if let Some(bot) = input.bot_id {
        out["botId"] = json!(bot.to_string());
    }
    out
}

fn update_input_json(input: &UpdateInput) -> Value {
    let mut out = Map::new();
    if let Some(value) = &input.title {
        out.insert("title".into(), json!(value));
    }
    if let Some(value) = &input.prompt {
        out.insert("prompt".into(), json!(value));
    }
    if let Some(value) = &input.kind {
        out.insert("kind".into(), json!(value));
    }
    if let Some(value) = &input.cron {
        out.insert("cron".into(), json!(value));
    }
    if let Some(value) = &input.run_at {
        out.insert("runAt".into(), json!(value));
    }
    if let Some(value) = &input.time_zone {
        out.insert("timeZone".into(), json!(value));
    }
    if let Some(value) = input.enabled {
        out.insert("enabled".into(), json!(value));
    }
    if let Some(value) = &input.baseline_observation {
        out.insert("baselineObservation".into(), value.clone());
    }
    if let Some(value) = &input.watch {
        out.insert(
            "watch".into(),
            json!(
                value
                    .as_ref()
                    .map(|ids| ids.iter().map(|id| id.to_string()).collect::<Vec<_>>())
            ),
        );
    }
    Value::Object(out)
}

impl Schedules {
    async fn validate_watch(&self, watch: Option<&[Uuid]>) -> ServiceResult<()> {
        let Some(ids) = watch else {
            return Ok(());
        };
        let watchable = match &self.ports.watch {
            Some(port) => port.watchable(ids).await,
            None => false,
        };
        if !watchable {
            return Err(invalid(
                "One of these accounts has no change signal, so this schedule cannot skip unchanged runs. Save it without watch.",
            ));
        }
        Ok(())
    }

    fn validate_model_value(&self, model: &Value) -> ServiceResult<Value> {
        match &self.ports.validate_model {
            Some(validate) => validate(model),
            None => Err(invalid("Model choices are unavailable.")),
        }
    }

    pub fn validate_create(&self, raw: &Value) -> ServiceResult<CreateInput> {
        let mut input = parse_create_input(raw)?;
        if let Some(model) = &input.model {
            let validated = self.validate_model_value(model)?;
            input.model = Some(validated);
        }
        self.validate_timing(&TimingSpec {
            kind: &input.kind,
            has_watch: input.watch.is_some(),
            cron_text: input.cron.as_deref(),
            run_at: input.run_at,
            time_zone: &input.time_zone,
            enabled: true,
            zone_changed: true,
        })?;
        Ok(input)
    }

    pub fn update_value(
        &self,
        previous: &ScheduleRow,
        input: &UpdateInput,
    ) -> ServiceResult<ScheduleRow> {
        let mut next = previous.clone();
        if let Some(kind) = &input.kind
            && *kind != previous.kind
        {
            next.cron = None;
            next.run_at = None;
        }
        if let Some(title) = &input.title {
            next.title = title.clone();
        }
        if let Some(prompt) = &input.prompt {
            next.prompt = prompt.clone();
        }
        if let Some(kind) = &input.kind {
            next.kind = kind.clone();
        }
        if let Some(cron_text) = &input.cron {
            next.cron = cron_text.clone();
        }
        if let Some(time_zone) = &input.time_zone {
            next.time_zone = time_zone.clone();
        }
        if let Some(enabled) = input.enabled {
            next.enabled = enabled;
        }
        if let Some(baseline) = &input.baseline_observation {
            next.baseline_observation = Some(baseline.clone());
        }
        let inherited_watch = if previous.kind == "once" || input.kind.as_deref() == Some("once") {
            None
        } else {
            previous.watch.clone()
        };
        next.watch = match &input.watch {
            Some(watch) => watch.clone(),
            None => inherited_watch,
        };
        next.run_at = match &input.run_at {
            None => {
                if input.kind.as_deref() == Some("recurring") {
                    None
                } else {
                    previous.run_at
                }
            }
            Some(_) => input.run_at_instant.flatten(),
        };
        let enabled_for_timing =
            next.enabled && (input.enabled == Some(true) || input.run_at.is_some());
        self.validate_timing(&TimingSpec {
            kind: &next.kind,
            has_watch: next.watch.is_some(),
            cron_text: next.cron.as_deref(),
            run_at: next.run_at,
            time_zone: &next.time_zone,
            enabled: enabled_for_timing,
            zone_changed: input.time_zone.is_some(),
        })?;
        Ok(next)
    }

    pub async fn validate_update_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        raw: &Value,
        expected_revision: Option<i32>,
    ) -> ServiceResult<UpdateInput> {
        let input = parse_update_input(raw)?;
        if input.is_empty() {
            return Err(invalid("Choose a schedule detail to update."));
        }
        let previous = self.read_on(conn, id).await?;
        if let Some(bot) = previous.bot_id {
            self.active_bot_name(conn, bot).await?;
        }
        self.assert_revision(&previous, expected_revision)?;
        self.update_value(&previous, &input)?;
        Ok(input)
    }

    async fn source_provenance(
        &self,
        conn: &mut PgConnection,
        provenance: &ScheduleProvenance,
    ) -> ServiceResult<ScheduleProvenance> {
        let Some(turn_id) = provenance.turn_id else {
            return Ok(provenance.clone());
        };
        match provenance.source_message_id {
            None => {
                let found: Option<(i32,)> = sqlx::query_as(
                    "SELECT 1 FROM turns u JOIN threads th ON th.id=u.thread_id \
                     WHERE u.id=$1 AND u.owner_id=$2 AND th.archived_at IS NULL FOR SHARE OF u",
                )
                .bind(turn_id)
                .bind(&self.owner_id)
                .fetch_optional(&mut *conn)
                .await?;
                if found.is_none() {
                    return Err(invalid("The schedule instruction is unavailable."));
                }
                Ok(provenance.clone())
            }
            Some(message_id) => {
                let row: Option<(Uuid,)> = sqlx::query_as(
                    "SELECT m.turn_id FROM turns u \
                     JOIN messages m ON m.thread_id=u.thread_id AND m.owner_id=u.owner_id \
                     JOIN threads th ON th.id=u.thread_id AND th.archived_at IS NULL \
                     WHERE u.id=$1 AND u.owner_id=$2 AND m.id=$3 AND m.role='user' \
                       AND m.turn_id IS NOT NULL FOR SHARE OF u",
                )
                .bind(turn_id)
                .bind(&self.owner_id)
                .bind(message_id)
                .fetch_optional(&mut *conn)
                .await?;
                let Some((source_turn,)) = row else {
                    return Err(invalid("The schedule instruction is unavailable."));
                };
                Ok(ScheduleProvenance {
                    turn_id: Some(source_turn),
                    source_message_id: Some(message_id),
                    expected_revision: provenance.expected_revision,
                    instruction_change: provenance.instruction_change.clone(),
                })
            }
        }
    }

    async fn authority(
        &self,
        conn: &mut PgConnection,
        input: &Value,
        provenance: Option<&ScheduleProvenance>,
    ) -> ServiceResult<Option<Value>> {
        let Some(provenance) = provenance else {
            return Ok(Some(owner_edit(input)));
        };
        let Some(change) = &provenance.instruction_change else {
            return Err(ServiceError::not_run(
                "The schedule change has no checked owner instruction. Ask for this change again.",
            ));
        };
        validate_instruction_change(conn, &self.owner_id, change).await?;
        Ok(change.get("evidence").cloned())
    }

    pub async fn prepare_change_async(&self, action: &str, args: &Value) -> ServiceResult<Value> {
        if action == "schedule_create" {
            let input = self.validate_create(args)?;
            let bot_name = match input.bot_id {
                Some(bot) => {
                    let mut conn = self.pool.acquire().await?;
                    Some(self.active_bot_name(&mut conn, bot).await?)
                }
                None => None,
            };
            let mut out = json!({
                "input": create_input_json(&input),
                "before": Value::Null,
                "changes": create_input_json(&input),
                "after": definition_from_create(&input),
            });
            if let Some(name) = bot_name {
                out["botName"] = json!(name);
            }
            return Ok(out);
        }
        let map = as_object(args)?;
        let id_text = map
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("Invalid schedule id."))?;
        let id = Uuid::parse_str(id_text).map_err(|_| invalid("Invalid schedule id."))?;
        let pause_or_cancel = action == "schedule_pause" || action == "schedule_cancel";
        let input = if pause_or_cancel {
            UpdateInput {
                enabled: Some(false),
                ..UpdateInput::default()
            }
        } else {
            let mut fields = map.clone();
            fields.remove("id");
            parse_update_input(&Value::Object(fields))?
        };
        let mut conn = self.pool.acquire().await?;
        let previous = self.read_on(&mut conn, id).await?;
        let bot_name = match previous.bot_id {
            Some(bot) => Some(self.active_bot_name(&mut conn, bot).await?),
            None => None,
        };
        drop(conn);
        let after = self.update_value(&previous, &input)?;
        let input_value = if pause_or_cancel {
            json!({ "id": id.to_string() })
        } else {
            let mut value = update_input_json(&input);
            value["id"] = json!(id.to_string());
            value
        };
        let mut out = json!({
            "input": input_value,
            "evidence": previous.authority.clone().unwrap_or_else(|| json!({ "messages": [] })),
            "before": definition_from_row(&previous),
            "changes": update_input_json(&input),
            "after": definition_from_row(&after),
            "revision": previous.revision,
        });
        if let Some(name) = bot_name {
            out["botName"] = json!(name);
        }
        Ok(out)
    }

    fn assert_change(
        &self,
        provenance: Option<&ScheduleProvenance>,
        next_definition: &Value,
    ) -> ServiceResult<()> {
        if let Some(change) = provenance.and_then(|p| p.instruction_change.as_ref())
            && change.get("after") != Some(next_definition)
        {
            return Err(ServiceError::not_run(
                "The proposed schedule differs from the schedule that was checked. The change did not run.",
            ));
        }
        Ok(())
    }

    /// Active-bot check for schedule ownership (upstream
    /// `activeBotName`): a bot schedule must name a live bot.
    async fn active_bot_name(&self, conn: &mut PgConnection, id: Uuid) -> ServiceResult<String> {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT name FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL",
        )
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        row.map(|(name,)| name)
            .ok_or_else(|| ServiceError::not_run("Choose an active bot for this schedule."))
    }

    async fn duplicate(
        &self,
        conn: &mut PgConnection,
        input: &CreateInput,
        turn_id: Option<Uuid>,
    ) -> ServiceResult<Option<ScheduleRow>> {
        self.lock_key(conn, &format!("schedules:{}", self.owner_id))
            .await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE owner_id=$1 AND enabled AND kind=$2 \
               AND cron IS NOT DISTINCT FROM $3 AND run_at IS NOT DISTINCT FROM $4::timestamptz \
               AND time_zone=$5 \
               AND watch IS NOT DISTINCT FROM $8::jsonb \
               AND bot_id IS NOT DISTINCT FROM COALESCE($10::uuid, (SELECT u.bot_id FROM turns u WHERE u.id=$9::uuid AND u.owner_id=$1)) \
               AND (lower(btrim(title))=lower(btrim($6)) OR prompt=$7) ORDER BY created_at LIMIT 1"
        )))
        .bind(&self.owner_id)
        .bind(&input.kind)
        .bind(input.cron.as_deref())
        .bind(input.run_at)
        .bind(&input.time_zone)
        .bind(&input.title)
        .bind(&input.prompt)
        .bind(
            input
                .watch
                .as_ref()
                .map(|ids| json!(ids.iter().map(|id| id.to_string()).collect::<Vec<_>>())),
        )
        .bind(turn_id)
        .bind(input.bot_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(row.map(|row| ScheduleRow::from_row(&row)))
    }

    async fn answers_first_brief(
        &self,
        conn: &mut PgConnection,
        instructions: Option<&Value>,
    ) -> ServiceResult<bool> {
        let mut replies: Vec<Uuid> = Vec::new();
        if let Some(messages) = instructions
            .and_then(|value| value.get("messages"))
            .and_then(Value::as_array)
        {
            for message in messages {
                if let Some(id) = message
                    .get("replyTo")
                    .and_then(|reply| reply.get("id"))
                    .and_then(Value::as_str)
                    .and_then(|text| Uuid::parse_str(text).ok())
                {
                    replies.push(id);
                }
            }
        }
        if replies.is_empty() {
            return Ok(false);
        }
        let turns: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT turn_id FROM messages \
             WHERE owner_id=$1 AND id=ANY($2::uuid[]) AND role='assistant' AND turn_id IS NOT NULL",
        )
        .bind(&self.owner_id)
        .bind(&replies)
        .fetch_all(&mut *conn)
        .await?;
        for (turn_id,) in turns {
            if self.schedule_default(conn, turn_id).await?.as_deref() == Some("first-brief") {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub async fn create_on(
        &self,
        conn: &mut PgConnection,
        raw: &Value,
        provenance: Option<&ScheduleProvenance>,
        planned: Option<&str>,
    ) -> ServiceResult<Value> {
        let input = self.validate_create(raw)?;
        self.validate_watch(input.watch.as_deref()).await?;
        let provenance = match provenance {
            Some(provenance) => Some(self.source_provenance(conn, provenance).await?),
            None => None,
        };
        self.assert_change(provenance.as_ref(), &definition_from_create(&input))?;
        if let Some(bot) = input.bot_id {
            self.active_bot_name(conn, bot).await?;
        }
        let authorized = self.authority(conn, raw, provenance.as_ref()).await?;
        let key = match planned {
            Some(planned) => Some(planned.to_string()),
            None => {
                if cadence_of(&input.kind, input.cron.as_deref()) == "daily"
                    && self.answers_first_brief(conn, authorized.as_ref()).await?
                {
                    Some("morning-brief".to_string())
                } else {
                    None
                }
            }
        };
        if provenance.is_some()
            && let Some(existing) = self
                .duplicate(conn, &input, provenance.as_ref().and_then(|p| p.turn_id))
                .await?
        {
            if let Some(model) = &input.model {
                let updated: Option<ScheduleRow> = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE schedules SET model=$3::jsonb WHERE id=$1 AND owner_id=$2 \
                       AND model IS DISTINCT FROM $3::jsonb RETURNING {SCHEDULE_COLUMNS}"
                )))
                .bind(existing.id)
                .bind(&self.owner_id)
                .bind(model)
                .fetch_optional(&mut *conn)
                .await?
                .map(|row| ScheduleRow::from_row(&row));
                if let Some(updated) = updated {
                    self.model_changed("agent", Some(model));
                    let mut value = self.value_on(conn, &updated, None, None).await?;
                    value["existing"] = json!(true);
                    return Ok(value);
                }
            }
            let mut value = self.value_on(conn, &existing, None, None).await?;
            value["existing"] = json!(true);
            return Ok(value);
        }
        let baseline = input.baseline_observation.as_ref().map(|observation| {
            let mut value = observation.clone();
            value["checkedAt"] = json!(iso_z(Self::now()));
            value
        });
        let saved = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO schedules(id,owner_id,title,prompt,kind,cron,run_at,time_zone,authority,baseline_observation,watch,model,default_key,bot_id) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,COALESCE($15::uuid,(SELECT u.bot_id FROM turns u WHERE u.id=$14::uuid AND u.owner_id=$2))) RETURNING {SCHEDULE_COLUMNS}"
        )))
        .bind(Uuid::new_v4())
        .bind(&self.owner_id)
        .bind(&input.title)
        .bind(&input.prompt)
        .bind(&input.kind)
        .bind(input.cron.as_deref())
        .bind(input.run_at)
        .bind(&input.time_zone)
        .bind(authorized.as_ref())
        .bind(baseline.as_ref())
        .bind(input.watch.as_ref().map(|ids| {
            json!(ids.iter().map(|id| id.to_string()).collect::<Vec<_>>())
        }))
        .bind(input.model.as_ref())
        .bind(key.as_deref())
        .bind(provenance.as_ref().and_then(|p| p.turn_id))
        .bind(input.bot_id)
        .fetch_one(&mut *conn)
        .await?;
        let saved = ScheduleRow::from_row(&saved);
        if let Some(turn_id) = provenance.as_ref().and_then(|p| p.turn_id)
            && let Some(phone) = &self.ports.phone_offer
        {
            phone.saved(conn, turn_id).await?;
        }
        let due = self.next_occurrence(&saved, Self::now())?;
        let row = self.enqueue(conn, &saved, due, None).await?;
        let mut properties = schedule_analytics(&row);
        properties["operation"] = json!("create");
        properties["actor"] = json!(if planned.is_some() {
            "system"
        } else if provenance.is_some() {
            "agent"
        } else {
            "user"
        });
        self.capture("schedule_changed", properties);
        self.refresh();
        self.value_on(
            conn,
            &row,
            None,
            provenance.as_ref().and_then(|p| p.turn_id),
        )
        .await
    }

    pub async fn create(
        &self,
        raw: &Value,
        provenance: Option<&ScheduleProvenance>,
    ) -> ServiceResult<Value> {
        let mut tx = self.pool.begin().await?;
        let value = self.create_on(tx.as_mut(), raw, provenance, None).await?;
        tx.commit().await?;
        Ok(value)
    }

    pub async fn plan_first_brief(&self) -> ServiceResult<()> {
        let Some(planning) = &self.ports.first_brief else {
            return Ok(());
        };
        let settled: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM first_briefs WHERE owner_id=$1")
                .bind(&self.owner_id)
                .fetch_optional(&self.pool)
                .await?;
        if settled.is_some() {
            return Ok(());
        }
        if !planning.model_ready() || !planning.connected().await {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        self.lock_key(tx.as_mut(), &format!("schedules:{}", self.owner_id))
            .await?;
        let claimed =
            sqlx::query("INSERT INTO first_briefs(owner_id) VALUES($1) ON CONFLICT DO NOTHING")
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await?;
        if claimed.rows_affected() == 0 {
            tx.rollback().await.ok();
            return Ok(());
        }
        let own: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM schedules WHERE owner_id=$1 LIMIT 1")
                .bind(&self.owner_id)
                .fetch_optional(tx.as_mut())
                .await?;
        if own.is_some() {
            tx.commit().await?;
            return Ok(());
        }
        let time_zone = planning.time_zone().await.unwrap_or_else(host_time_zone);
        let now = Self::now();
        let run_at = cron::preview(MORNING_BRIEF_CRON, &time_zone, 2, now)
            .map_err(|_| ServiceError::internal("morning brief preview failed"))?
            .into_iter()
            .find(|at| local_day(*at, &time_zone) != local_day(now, &time_zone))
            .ok_or_else(|| ServiceError::internal("no morning brief slot"))?;
        let raw = json!({
            "title": FIRST_BRIEF_TITLE,
            "prompt": FIRST_BRIEF_PROMPT,
            "kind": "once",
            "runAt": iso_z(run_at),
            "timeZone": time_zone,
        });
        self.create_on(tx.as_mut(), &raw, None, Some("first-brief"))
            .await?;
        tx.commit().await?;
        Ok(())
    }

    fn model_changed(&self, actor: &str, choice: Option<&Value>) {
        self.refresh();
        self.capture(
            "setting_changed",
            json!({
                "setting": "schedule_model",
                "actor": actor,
                "state": if choice.is_some() { "configured" } else { "default" },
            }),
        );
    }

    pub async fn update_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        raw: &Value,
        provenance: Option<&ScheduleProvenance>,
        expected_revision: Option<i32>,
    ) -> ServiceResult<(Value, bool)> {
        let input = parse_update_input(raw)?;
        if input.is_empty() {
            return Err(invalid("Choose a schedule detail to update."));
        }
        let previous = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 FOR UPDATE"
        )))
        .bind(id)
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?
        .map(|row| ScheduleRow::from_row(&row))
        .ok_or_else(|| ServiceError::not_found("Schedule not found."))?;
        let expected = provenance
            .as_ref()
            .and_then(|p| p.expected_revision)
            .or(expected_revision);
        if let Some(bot) = previous.bot_id {
            self.active_bot_name(conn, bot).await?;
        }
        self.assert_revision(&previous, expected)?;
        if !previous.enabled && input.enabled == Some(false) && only_enabled(&input) {
            let value = self
                .value_on(conn, &previous, None, provenance.and_then(|p| p.turn_id))
                .await?;
            return Ok((value, false));
        }
        let next = self.update_value(&previous, &input)?;
        self.validate_watch(input.watch.as_ref().and_then(|w| w.as_deref()))
            .await?;
        let provenance = match provenance {
            Some(provenance) => Some(self.source_provenance(conn, provenance).await?),
            None => None,
        };
        self.assert_change(provenance.as_ref(), &definition_from_row(&next))?;
        let fresh = self.authority(conn, raw, provenance.as_ref()).await?;
        let replace = provenance
            .as_ref()
            .and_then(|p| p.instruction_change.as_ref())
            .and_then(|change| change.get("replaceInstruction"))
            .and_then(Value::as_bool)
            == Some(true);
        let authorized = if (provenance.is_none() && input.prompt.is_some()) || replace {
            fresh
        } else if let Some(fresh) = fresh {
            Some(merge_owner_instructions(
                previous.authority.as_ref(),
                &fresh,
            ))
        } else {
            previous.authority.clone()
        };
        self.cancel_pending(conn, &previous).await?;
        let timing_changed = input.kind.is_some()
            || input.cron.is_some()
            || input.run_at.is_some()
            || input.time_zone.is_some()
            || input.enabled.is_some();
        let baseline = input.baseline_observation.as_ref().map(|observation| {
            let mut value = observation.clone();
            value["checkedAt"] = json!(iso_z(Self::now()));
            value
        });
        let saved = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE schedules SET title=$3,prompt=$4,kind=$5,cron=$6,run_at=$7,time_zone=$8, \
               enabled=$9,authority=$10::jsonb, \
               baseline_observation=COALESCE($11::jsonb,baseline_observation), \
               watch=$12::jsonb,skipped=CASE WHEN $13 THEN '[]'::jsonb ELSE skipped END, \
               revision=revision+1 WHERE id=$1 AND owner_id=$2 RETURNING {SCHEDULE_COLUMNS}"
        )))
        .bind(id)
        .bind(&self.owner_id)
        .bind(&next.title)
        .bind(&next.prompt)
        .bind(&next.kind)
        .bind(next.cron.as_deref())
        .bind(next.run_at)
        .bind(&next.time_zone)
        .bind(next.enabled)
        .bind(authorized.as_ref())
        .bind(baseline.as_ref())
        .bind(
            next.watch
                .as_ref()
                .map(|ids| json!(ids.iter().map(|id| id.to_string()).collect::<Vec<_>>())),
        )
        .bind(timing_changed)
        .fetch_one(&mut *conn)
        .await?;
        let saved = ScheduleRow::from_row(&saved);
        let due = if !timing_changed && saved.enabled && previous.next_run.is_some() {
            previous.next_run
        } else {
            self.next_occurrence(&saved, Self::now())?
        };
        let row = self.enqueue(conn, &saved, due, None).await?;
        let disabled = input.enabled == Some(false);
        let mut properties = schedule_analytics(&row);
        properties["operation"] = json!("update");
        properties["actor"] = json!(if provenance.is_some() {
            "agent"
        } else {
            "user"
        });
        self.capture("schedule_changed", properties);
        let value = self
            .value_on(conn, &row, None, provenance.and_then(|p| p.turn_id))
            .await?;
        Ok((value, disabled))
    }

    pub async fn update(
        &self,
        id: Uuid,
        raw: &Value,
        provenance: Option<&ScheduleProvenance>,
        expected_revision: Option<i32>,
    ) -> ServiceResult<Value> {
        let disabling = raw.get("enabled").and_then(Value::as_bool) == Some(false);
        let (value, disabled) = if disabling {
            let _guard = cancellation_lock().lock().await;
            let mut tx = self.pool.begin().await?;
            let outcome = self
                .update_on(tx.as_mut(), id, raw, provenance, expected_revision)
                .await?;
            tx.commit().await?;
            outcome
        } else {
            let mut tx = self.pool.begin().await?;
            let outcome = self
                .update_on(tx.as_mut(), id, raw, provenance, expected_revision)
                .await?;
            tx.commit().await?;
            outcome
        };
        if disabled && let Some(approvals) = &self.ports.approvals {
            approvals
                .retire_schedule_confirmations(&id.to_string(), true)
                .await
                .map_err(|error| ServiceError::internal(&error.to_string()))?;
        }
        self.refresh();
        if let Err(error) = self.cancel_waiting_run(id).await {
            tracing::error!(event = "schedule_run_cancel_failed", error = %error, "schedule run cancel failed");
        }
        Ok(value)
    }

    pub async fn set_model_on(
        &self,
        conn: &mut PgConnection,
        id: Uuid,
        model: Option<&Value>,
        actor: &str,
    ) -> ServiceResult<Value> {
        let choice = match model {
            Some(model) => Some(self.validate_model_value(model)?),
            None => None,
        };
        let changed = sqlx::query(
            "UPDATE schedules SET model=$3::jsonb WHERE id=$1 AND owner_id=$2 \
             AND model IS DISTINCT FROM $3::jsonb",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(choice.as_ref())
        .execute(&mut *conn)
        .await?;
        let updated = changed.rows_affected() > 0;
        if !updated {
            self.read_on(conn, id).await?;
        } else {
            self.model_changed(actor, choice.as_ref());
        }
        let row = self.read_on(conn, id).await?;
        self.value_on(conn, &row, None, None).await
    }

    pub async fn set_model(
        &self,
        id: Uuid,
        model: Option<&Value>,
        actor: &str,
    ) -> ServiceResult<Value> {
        let mut tx = self.pool.begin().await?;
        let value = self.set_model_on(tx.as_mut(), id, model, actor).await?;
        tx.commit().await?;
        Ok(value)
    }

    pub async fn remove(&self, id: Uuid) -> ServiceResult<Value> {
        let row = {
            let _guard = cancellation_lock().lock().await;
            let mut tx = self.pool.begin().await?;
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SCHEDULE_COLUMNS} FROM schedules WHERE id=$1 AND owner_id=$2 FOR UPDATE"
            )))
            .bind(id)
            .bind(&self.owner_id)
            .fetch_optional(tx.as_mut())
            .await?
            .map(|row| ScheduleRow::from_row(&row))
            .ok_or_else(|| ServiceError::not_found("Schedule not found."))?;
            self.cancel_pending(tx.as_mut(), &row).await?;
            sqlx::query("DELETE FROM schedules WHERE id=$1 AND owner_id=$2")
                .bind(id)
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await?;
            tx.commit().await?;
            row
        };
        if let Some(approvals) = &self.ports.approvals {
            approvals
                .retire_schedule_confirmations(&id.to_string(), true)
                .await
                .map_err(|error| ServiceError::internal(&error.to_string()))?;
        }
        self.cancel_waiting_run(id).await?;
        self.refresh();
        let mut properties = schedule_analytics(&row);
        properties["operation"] = json!("delete");
        properties["actor"] = json!("user");
        self.capture("schedule_changed", properties);
        Ok(json!({ "ok": true }))
    }
}

fn only_enabled(input: &UpdateInput) -> bool {
    input.enabled.is_some()
        && input.title.is_none()
        && input.prompt.is_none()
        && input.kind.is_none()
        && input.cron.is_none()
        && input.run_at.is_none()
        && input.time_zone.is_none()
        && input.baseline_observation.is_none()
        && input.watch.is_none()
}

fn local_day(at: OffsetDateTime, time_zone: &str) -> (i32, u32, u8) {
    use time_tz::ToTimezone;
    match cron::resolve_zone(time_zone) {
        Some(tz) => {
            let local = at.to_timezone(tz);
            (local.year(), local.month() as u32, local.day())
        }
        None => (at.year(), at.month() as u32, at.day()),
    }
}

// ---- HTTP routes -------------------------------------------------------

use axum::extract::{Path, Query, State};
use axum::routing::{delete, get, patch, post, put};
use axum::{Json, Router};

fn svc(state: &crate::AppState) -> Result<Arc<Schedules>, crate::ApiError> {
    state.schedules.clone().ok_or_else(|| {
        crate::ApiError::new(
            crate::status_code(503),
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn path_id(raw: &str) -> ServiceResult<Uuid> {
    Uuid::parse_str(raw).map_err(|_| invalid("Invalid id."))
}

async fn list_handler(
    State(state): State<crate::AppState>,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(serde_json::json!(svc(&state)?.list(true).await?)))
}

async fn create_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let mut value = service.create(&body, None).await?;
    if let Some(phone) = &service.ports.phone_offer
        && let Some(offer) = phone.offer().await
    {
        value["phoneOffer"] = offer;
    }
    Ok(Json(value))
}

async fn run_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(svc(&state)?.run_now(path_id(&raw_id)?, &body).await?))
}

async fn stop_run_handler(
    State(state): State<crate::AppState>,
    Path((raw_id, raw_turn)): Path<(String, String)>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(
        svc(&state)?
            .stop_run(path_id(&raw_id)?, path_id(&raw_turn)?)
            .await?,
    ))
}

async fn preview_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let map = as_object(&body)?;
    strict_keys(map, &["cron", "runAt", "timeZone"])?;
    let picked = parse_update_input(&body)?;
    let mut conn = service
        .pool
        .acquire()
        .await
        .map_err(|error| crate::ApiError::internal("preview_conn", error))?;
    let previous = service.read_on(&mut conn, path_id(&raw_id)?).await?;
    drop(conn);
    let next = service.update_value(&previous, &picked)?;
    service.validate_timing(&TimingSpec {
        kind: &next.kind,
        has_watch: next.watch.is_some(),
        cron_text: next.cron.as_deref(),
        run_at: next.run_at,
        time_zone: &next.time_zone,
        enabled: false,
        zone_changed: true,
    })?;
    if next.kind == "once" && next.run_at.is_some_and(|run_at| run_at <= Schedules::now()) {
        return Ok(Json(json!({ "nextRun": Value::Null })));
    }
    let synthetic = ScheduleRow {
        cron: next.cron.clone(),
        time_zone: next.time_zone.clone(),
        run_at: next.run_at,
        enabled: true,
        ..previous
    };
    let next_run = service.next_occurrence(&synthetic, Schedules::now())?;
    Ok(Json(json!({ "nextRun": next_run.map(iso_z) })))
}

async fn patch_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let mut fields = as_object(&body)?.clone();
    let expected = match fields.remove("expectedRevision") {
        None => None,
        Some(Value::Null) => None,
        Some(value) => {
            let number = value
                .as_i64()
                .ok_or_else(|| invalid("Invalid expectedRevision."))?;
            if number < 0 {
                return Err(invalid("Invalid expectedRevision.").into());
            }
            Some(number as i32)
        }
    };
    let updated = service
        .update(path_id(&raw_id)?, &Value::Object(fields), None, expected)
        .await?;
    Ok(Json(updated))
}

async fn put_model_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let map = as_object(&body)?;
    strict_keys(map, &["model"])?;
    let model = match map.get("model") {
        None => return Err(invalid("Invalid model.").into()),
        Some(Value::Null) => None,
        Some(value) => Some(parse_model_selection(value)?),
    };
    Ok(Json(
        service
            .set_model(path_id(&raw_id)?, model.as_ref(), "owner")
            .await?,
    ))
}

async fn delete_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(svc(&state)?.remove(path_id(&raw_id)?).await?))
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    limit: Option<String>,
    cursor: Option<String>,
    #[serde(rename = "scheduleId")]
    schedule_id: Option<String>,
}

async fn history_handler(
    State(state): State<crate::AppState>,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<Value>, crate::ApiError> {
    let mut raw = Map::new();
    if let Some(limit) = &query.limit {
        raw.insert(
            "limit".into(),
            match limit.parse::<i64>() {
                Ok(parsed) => json!(parsed),
                Err(_) => json!(limit),
            },
        );
    }
    if let Some(cursor) = &query.cursor {
        raw.insert("cursor".into(), json!(cursor));
    }
    if let Some(schedule_id) = &query.schedule_id {
        raw.insert("scheduleId".into(), json!(schedule_id));
    }
    Ok(Json(svc(&state)?.history(&Value::Object(raw)).await?))
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/schedules", get(list_handler))
        .route("/api/schedules", post(create_handler))
        .route("/api/schedules/{id}/run", post(run_handler))
        .route(
            "/api/schedules/{id}/runs/{turnId}/stop",
            post(stop_run_handler),
        )
        .route("/api/schedules/{id}/preview", post(preview_handler))
        .route("/api/schedules/{id}", patch(patch_handler))
        .route("/api/schedules/{id}/model", put(put_model_handler))
        .route("/api/schedules/{id}", delete(delete_handler))
        .route("/api/schedule-runs", get(history_handler))
}

fn host_time_zone() -> String {
    if let Ok(tz) = std::env::var("TZ")
        && !tz.is_empty()
    {
        let name = tz.trim_start_matches(':');
        if cron::iana_time_zone(name) {
            return name.to_string();
        }
    }
    if let Ok(target) = std::fs::read_link("/etc/localtime")
        && let Some(text) = target.to_str()
        && let Some(index) = text.find("zoneinfo/")
    {
        let name = &text[index + "zoneinfo/".len()..];
        if cron::iana_time_zone(name) {
            return name.to_string();
        }
    }
    "UTC".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::ThreadTaskRuntime;
    use nod_runtime::registry::TurnRegistry;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct StalledWatch {
        entered: Notify,
        release: Notify,
    }

    #[async_trait]
    impl WatchPort for StalledWatch {
        async fn watchable(&self, _connection_ids: &[Uuid]) -> bool {
            true
        }

        async fn watch_state(&self, _connection_ids: &[Uuid]) -> Option<String> {
            self.entered.notify_one();
            self.release.notified().await;
            Some("stale watch marker".into())
        }
    }

    async fn mark_run_waiting(pool: &PgPool, turn_id: Uuid) {
        sqlx::query(
            "UPDATE turns SET status='waiting',waiting_reason='question',started_at=now() WHERE id=$1",
        )
        .bind(turn_id)
        .execute(pool)
        .await
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn stale_dispatch_cannot_cancel_waiting_runs_after_reclaim() {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = PgPool::connect(&url).await.unwrap();

        // Exercise both the changed claim on the same job and the changed
        // schedule after that replacement claim has dispatched a run.
        for successor_dispatched in [false, true] {
            let owner = format!("stale-schedule-{}", Uuid::new_v4());
            crate::db::initialize_database(&pool, &owner).await.unwrap();
            let runtime = Arc::new(ThreadTaskRuntime::new(
                owner.clone(),
                Arc::new(TurnRegistry::new()),
                Arc::new(Notify::new()),
                Arc::new(AtomicBool::new(false)),
            ));
            let successor = Schedules::new(
                pool.clone(),
                owner.clone(),
                runtime.clone(),
                EventBus::new(),
            );
            let watch = Arc::new(StalledWatch::default());
            let stale = Schedules::with_ports(
                pool.clone(),
                owner.clone(),
                runtime,
                EventBus::new(),
                SchedulePorts {
                    watch: Some(watch.clone()),
                    ..Default::default()
                },
            );
            stale.initialize().await.unwrap();
            let watched_account = Uuid::new_v4();
            let schedule = stale
                .create(
                    &json!({
                        "title":"Check", "prompt":"Check the inbox", "cron":"0 9 * * *",
                        "timeZone":"UTC", "watch":[watched_account]
                    }),
                    None,
                )
                .await
                .unwrap();
            let schedule_id: Uuid = serde_json::from_value(schedule["id"].clone()).unwrap();
            let job_id: Uuid = sqlx::query_scalar("SELECT job_id FROM schedules WHERE id=$1")
                .bind(schedule_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            sqlx::query(
                "UPDATE nod_jobs SET name=$2,start_after=now()-interval '1 second',retry_delay_secs=0 WHERE id=$1",
            )
            .bind(job_id)
            .bind(&owner)
            .execute(&pool)
            .await
            .unwrap();
            let run = successor
                .run_now(
                    schedule_id,
                    &json!({"requestId": Uuid::new_v4(), "expectedRevision": schedule["revision"]}),
                )
                .await
                .unwrap();
            let original_turn: Uuid = serde_json::from_value(run["turnId"].clone()).unwrap();
            mark_run_waiting(&pool, original_turn).await;

            let first = jobs::claim_next(
                &pool,
                SCHEDULE_QUEUE,
                Some(&owner),
                OffsetDateTime::now_utc(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(first.id, job_id);
            let replace_claim = async {
                watch.entered.notified().await;
                sqlx::query("UPDATE nod_jobs SET heartbeat_at=now()-interval '1 hour' WHERE id=$1")
                    .bind(job_id)
                    .execute(&pool)
                    .await
                    .unwrap();
                jobs::reclaim_expired(&pool, Some(SCHEDULE_QUEUE), OffsetDateTime::now_utc())
                    .await
                    .unwrap();
                let second = jobs::claim_next(
                    &pool,
                    SCHEDULE_QUEUE,
                    Some(&owner),
                    OffsetDateTime::now_utc(),
                )
                .await
                .unwrap()
                .expect("replacement claim");
                assert_eq!(second.id, first.id);
                assert_ne!(second.claim_id, first.claim_id);

                let waiting_turn = if successor_dispatched {
                    successor.dispatch_due(schedule_id, &second).await.unwrap();
                    jobs::complete(&pool, &second).await.unwrap();
                    let next_turn: Uuid = sqlx::query_scalar(
                        "SELECT turn_id FROM schedule_runs WHERE owner_id=$1 AND schedule_id=$2 AND job_id=$3",
                    )
                    .bind(&owner)
                    .bind(schedule_id)
                    .bind(job_id)
                    .fetch_one(&pool)
                    .await
                    .expect("successor publishes a replacement run");
                    mark_run_waiting(&pool, next_turn).await;
                    next_turn
                } else {
                    original_turn
                };
                watch.release.notify_one();
                waiting_turn
            };

            let (stale_result, waiting_turn) =
                tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    tokio::join!(stale.dispatch_due(schedule_id, &first), replace_claim)
                })
                .await
                .expect("both dispatches reach the barrier and return");
            stale_result.unwrap();
            let active = successor.get(schedule_id).await.unwrap();
            assert_eq!(active["activeRun"]["turnId"], waiting_turn.to_string());
            assert_eq!(active["activeRun"]["status"], "waiting");
            let current_job: Uuid = sqlx::query_scalar("SELECT job_id FROM schedules WHERE id=$1")
                .bind(schedule_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(current_job != job_id, successor_dispatched);
            successor.cancel_waiting_run(schedule_id).await.unwrap();
            let status: String = sqlx::query_scalar("SELECT status FROM turns WHERE id=$1")
                .bind(waiting_turn)
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(status, "cancelled", "owner can still cancel a waiting run");
        }
    }

    /// Runtime whose `clear_browser` blocks on a barrier so a test can
    /// drop the caller future mid-cleanup.
    struct BarrierRuntime {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        finished: Arc<Notify>,
        aborted: Mutex<Vec<Uuid>>,
        cleared: Mutex<Vec<Uuid>>,
    }

    #[async_trait]
    impl TaskRuntime for BarrierRuntime {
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
            _turn: &crate::tasks::TurnRef,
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
        fn abort_turns(&self, ids: &[Uuid]) {
            self.aborted.lock().unwrap().extend(ids.iter().copied());
        }
        async fn clear_browser(&self, session_id: Uuid) -> ServiceResult<()> {
            self.entered.notify_one();
            self.release.notified().await;
            self.cleared.lock().unwrap().push(session_id);
            self.finished.notify_one();
            Ok(())
        }
    }

    struct RecordingRuntime {
        cleared: Mutex<Vec<Uuid>>,
        fail: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl TaskRuntime for RecordingRuntime {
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
            _turn: &crate::tasks::TurnRef,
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

        async fn clear_browser(&self, session_id: Uuid) -> ServiceResult<()> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(ServiceError::unavailable_runtime());
            }
            self.cleared.lock().unwrap().push(session_id);
            Ok(())
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn browser_cleanup_outbox_sweeps_and_retries() {
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = PgPool::connect(&url).await.unwrap();
        let owner = format!("browser-outbox-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let runtime = Arc::new(RecordingRuntime {
            cleared: Mutex::new(Vec::new()),
            fail: std::sync::atomic::AtomicBool::new(false),
        });
        let schedules = Schedules::new(
            pool.clone(),
            owner.clone(),
            runtime.clone(),
            EventBus::new(),
        );
        let pending = |pool: PgPool, owner: String| async move {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM browser_cleanup_pending WHERE owner_id=$1",
            )
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
            count
        };
        let session_a = Uuid::new_v4();
        let session_b = Uuid::new_v4();
        for session in [session_a, session_b] {
            sqlx::query("INSERT INTO browser_cleanup_pending(owner_id, session_id) VALUES($1,$2)")
                .bind(&owner)
                .bind(session)
                .execute(&pool)
                .await
                .unwrap();
        }
        schedules.sweep_browser_cleanups().await.unwrap();
        {
            let cleared = runtime.cleared.lock().unwrap();
            assert!(cleared.contains(&session_a) && cleared.contains(&session_b));
        }
        assert_eq!(pending(pool.clone(), owner.clone()).await, 0);

        // A failing clear keeps the row for the next sweep.
        let session_c = Uuid::new_v4();
        sqlx::query("INSERT INTO browser_cleanup_pending(owner_id, session_id) VALUES($1,$2)")
            .bind(&owner)
            .bind(session_c)
            .execute(&pool)
            .await
            .unwrap();
        runtime
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        schedules.sweep_browser_cleanups().await.unwrap();
        assert_eq!(pending(pool.clone(), owner.clone()).await, 1);
        runtime
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        schedules.sweep_browser_cleanups().await.unwrap();
        assert_eq!(pending(pool, owner).await, 0);
        assert!(runtime.cleared.lock().unwrap().contains(&session_c));
    }

    #[tokio::test]
    async fn browser_cleanup_survives_caller_drop_after_commit() {
        let runtime = Arc::new(BarrierRuntime {
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            finished: Arc::new(Notify::new()),
            aborted: Mutex::new(Vec::new()),
            cleared: Mutex::new(Vec::new()),
        });
        let pool = PgPool::connect_lazy("postgres://nod:nod@127.0.0.1:1/nod").expect("lazy pool");
        let schedules = Schedules::new(pool, "owner-test".into(), runtime.clone(), EventBus::new());
        let turn = Uuid::new_v4();
        let session = Uuid::new_v4();
        let caller = tokio::spawn(async move {
            schedules
                .finish_waiting_run_cancellation(CancelledTurns {
                    tasks: Vec::new(),
                    ids: vec![turn],
                    browsers: vec![session],
                })
                .await;
        });

        // Cleanup is under way in the detached task, and the turn abort
        // ran synchronously before it.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runtime.entered.notified(),
        )
        .await
        .expect("browser cleanup starts");
        assert_eq!(*runtime.aborted.lock().unwrap(), vec![turn]);

        // Dropping the caller future (claim loss or shutdown after the
        // commit) must not abort the cleanup.
        caller.abort();
        let _ = caller.await;
        runtime.release.notify_one();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            runtime.finished.notified(),
        )
        .await
        .expect("browser cleanup completes after caller drop");
        assert_eq!(*runtime.cleared.lock().unwrap(), vec![session]);
    }

    // ---- bot scoping (schedules-bot-scope) ---------------------------
    // Pins current reviewed behavior: create/update require an
    // active (unarchived, own-owner) bot via `active_bot_name`, and
    // bot schedules always run on channel `web` (`start_run`).

    fn bot_scope_create_json(bot_id: Option<Uuid>) -> Value {
        json!({
            "title": "Bot check",
            "prompt": "Check the inbox",
            "cron": "0 9 * * *",
            "timeZone": "UTC",
            "botId": bot_id.map(|id| id.to_string()),
        })
    }

    fn assert_choose_active_bot(error: &ServiceError) {
        assert_eq!(error.status, 409);
        assert!(error.not_run, "bot rejection must be a not_run error");
        assert_eq!(error.message, "Choose an active bot for this schedule.");
    }

    async fn insert_bot_scope_bot(pool: &PgPool, owner: &str, name: &str) -> Uuid {
        let id = Uuid::new_v4();
        let uid = 100_000 + (Uuid::new_v4().as_u128() % 800_000) as i32;
        sqlx::query(
            "INSERT INTO bots(id, owner_id, name, model, uid) \
             VALUES($1,$2,$3,'{}'::jsonb,$4)",
        )
        .bind(id)
        .bind(owner)
        .bind(name)
        .bind(uid)
        .execute(pool)
        .await
        .unwrap();
        id
    }

    async fn bot_scope_test_schedules(
        pool: &PgPool,
        owner: &str,
        runtime: Arc<dyn TaskRuntime>,
    ) -> Schedules {
        crate::db::initialize_database(pool, owner).await.unwrap();
        let schedules = Schedules::new(pool.clone(), owner.into(), runtime, EventBus::new());
        schedules.initialize().await.unwrap();
        schedules
    }

    fn bot_scope_runtime(owner: &str) -> Arc<ThreadTaskRuntime> {
        Arc::new(ThreadTaskRuntime::new(
            owner.to_string(),
            Arc::new(TurnRegistry::new()),
            Arc::new(Notify::new()),
            Arc::new(AtomicBool::new(false)),
        ))
    }

    #[test]
    fn schedules_bot_scope_parse_create_bot_id_variants() {
        let bot = Uuid::new_v4();
        let parsed = parse_create_input(&bot_scope_create_json(Some(bot))).unwrap();
        assert_eq!(parsed.bot_id, Some(bot));
        // Explicit null and an absent key both mean "no bot".
        let nulled = parse_create_input(&bot_scope_create_json(None)).unwrap();
        assert_eq!(nulled.bot_id, None);
        let mut absent = bot_scope_create_json(None);
        absent.as_object_mut().unwrap().remove("botId");
        assert_eq!(parse_create_input(&absent).unwrap().bot_id, None);
        // Malformed and non-string bot ids are rejected at parse time.
        for bad in [json!("not-a-uuid"), json!(42)] {
            let mut raw = bot_scope_create_json(None);
            raw["botId"] = bad;
            let error = parse_create_input(&raw).unwrap_err();
            assert_eq!(error.status, 400);
            assert_eq!(error.message, "Invalid botId.");
        }
    }

    #[test]
    fn watch_patch_distinguishes_clear_replace_and_omission() {
        let id = Uuid::new_v4();
        assert_eq!(
            parse_update_input(&json!({"title":"x"})).unwrap().watch,
            None
        );
        let clear = parse_update_input(&json!({"watch":null})).unwrap();
        assert!(!clear.is_empty());
        assert_eq!(clear.watch, Some(None));
        assert_eq!(update_input_json(&clear), json!({"watch":null}));
        assert_eq!(
            parse_update_input(&json!({"watch":[id]})).unwrap().watch,
            Some(Some(vec![id]))
        );
        assert!(parse_update_input(&json!({"title":"a\0b"})).is_err());
    }

    #[test]
    fn database_error_reports_safe_actionable_category() {
        let error = crate::ApiError::from(ServiceError::db(sqlx::Error::PoolTimedOut));
        assert_eq!(error.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert!(error.message().contains("busy"));
        let missing = ServiceError::db(sqlx::Error::RowNotFound);
        assert_eq!(missing.status, 404);
        let protocol = ServiceError::db(sqlx::Error::Protocol("private detail".into()));
        assert_eq!(protocol.status, 503);
        assert!(!protocol.message.contains("private"));
    }

    #[test]
    fn schedules_bot_scope_parse_update_rejects_bot_id() {
        // `botId` is immutable after create: update input has no bot
        // field, so supplying one is an unrecognised key.
        let error =
            parse_update_input(&json!({"title": "Renamed", "botId": Uuid::new_v4().to_string()}))
                .unwrap_err();
        assert_eq!(error.status, 400);
        assert_eq!(error.message, "Unrecognised key: botId");
        // The same update without `botId` parses cleanly.
        assert!(parse_update_input(&json!({"title": "Renamed"})).is_ok());
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedules_bot_scope_create_rejects_unknown_bot() {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .unwrap();
        let owner = format!("bot-scope-unknown-{}", Uuid::new_v4());
        let schedules = bot_scope_test_schedules(&pool, &owner, bot_scope_runtime(&owner)).await;
        let raw = bot_scope_create_json(Some(Uuid::new_v4()));
        // Both the agent prepare path and the create path reject.
        let prepared = schedules
            .prepare_change_async("schedule_create", &raw)
            .await;
        assert_choose_active_bot(&prepared.unwrap_err());
        let created = schedules.create(&raw, None).await;
        assert_choose_active_bot(&created.unwrap_err());
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM schedules WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0, "rejected bot create must not persist a schedule");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedules_bot_scope_create_rejects_archived_and_foreign_bot() {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .unwrap();
        let owner = format!("bot-scope-archived-{}", Uuid::new_v4());
        let schedules = bot_scope_test_schedules(&pool, &owner, bot_scope_runtime(&owner)).await;
        // Archived bot owned by the caller.
        let archived = insert_bot_scope_bot(&pool, &owner, "ArchivedBot").await;
        sqlx::query("UPDATE bots SET archived_at=now() WHERE id=$1")
            .bind(archived)
            .execute(&pool)
            .await
            .unwrap();
        assert_choose_active_bot(
            &schedules
                .create(&bot_scope_create_json(Some(archived)), None)
                .await
                .unwrap_err(),
        );
        // Active bot belonging to a different owner.
        let foreign_owner = format!("bot-scope-foreign-{}", Uuid::new_v4());
        let foreign = insert_bot_scope_bot(&pool, &foreign_owner, "ForeignBot").await;
        assert_choose_active_bot(
            &schedules
                .create(&bot_scope_create_json(Some(foreign)), None)
                .await
                .unwrap_err(),
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM schedules WHERE owner_id=$1")
            .bind(&owner)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedules_bot_scope_create_with_active_bot_persists_bot_id() {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .unwrap();
        let owner = format!("bot-scope-active-{}", Uuid::new_v4());
        let schedules = bot_scope_test_schedules(&pool, &owner, bot_scope_runtime(&owner)).await;
        let bot = insert_bot_scope_bot(&pool, &owner, "ActiveBot").await;
        // Prepare path resolves the bot name for confirmation UI.
        let prepared = schedules
            .prepare_change_async("schedule_create", &bot_scope_create_json(Some(bot)))
            .await
            .unwrap();
        assert_eq!(prepared["botName"], "ActiveBot");
        assert_eq!(prepared["after"]["botId"], bot.to_string());
        assert!(prepared["before"].is_null());
        // Create persists the bot and reports it back.
        let created = schedules
            .create(&bot_scope_create_json(Some(bot)), None)
            .await
            .unwrap();
        assert_eq!(created["botId"], bot.to_string());
        let stored: Option<Uuid> = sqlx::query_scalar("SELECT bot_id FROM schedules WHERE id=$1")
            .bind(Uuid::parse_str(created["id"].as_str().unwrap()).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, Some(bot));
        // Control: a bot-less create still works and stores no bot.
        let plain = schedules
            .create(&bot_scope_create_json(None), None)
            .await
            .unwrap();
        assert!(plain["botId"].is_null());
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedules_bot_scope_update_rejects_archived_bot() {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .unwrap();
        let owner = format!("bot-scope-update-{}", Uuid::new_v4());
        let schedules = bot_scope_test_schedules(&pool, &owner, bot_scope_runtime(&owner)).await;
        let bot = insert_bot_scope_bot(&pool, &owner, "UpdatableBot").await;
        let created = schedules
            .create(&bot_scope_create_json(Some(bot)), None)
            .await
            .unwrap();
        let id: Uuid = serde_json::from_value(created["id"].clone()).unwrap();
        // While the bot is active, updates (incl. prepare) succeed.
        let renamed = schedules
            .update(id, &json!({"title": "Renamed"}), None, None)
            .await
            .unwrap();
        assert_eq!(renamed["title"], "Renamed");
        assert_eq!(renamed["botId"], bot.to_string());
        let prepared = schedules
            .prepare_change_async("schedule_pause", &json!({"id": id.to_string()}))
            .await
            .unwrap();
        assert_eq!(prepared["botName"], "UpdatableBot");
        // Archiving the bot blocks every later update, even though
        // the update itself cannot change `botId`.
        sqlx::query("UPDATE bots SET archived_at=now() WHERE id=$1")
            .bind(bot)
            .execute(&pool)
            .await
            .unwrap();
        assert_choose_active_bot(
            &schedules
                .update(id, &json!({"title": "Too late"}), None, None)
                .await
                .unwrap_err(),
        );
        assert_choose_active_bot(
            &schedules
                .prepare_change_async("schedule_pause", &json!({"id": id.to_string()}))
                .await
                .unwrap_err(),
        );
        let title: String = sqlx::query_scalar("SELECT title FROM schedules WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(title, "Renamed", "blocked update must not persist");
    }

    struct FixedOwnerChannel(&'static str);

    #[async_trait]
    impl OwnerChannelPort for FixedOwnerChannel {
        async fn owner_channel(&self, _conn: &mut PgConnection) -> (String, Option<String>) {
            (self.0.to_string(), None)
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedules_bot_scope_bot_run_forces_web_channel() {
        let pool =
            PgPool::connect(&std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set"))
                .await
                .unwrap();
        let owner = format!("bot-scope-channel-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        // Owner channel port would deliver everywhere else on
        // `telegram`; bot schedules must still be forced to `web`.
        let schedules = Schedules::with_ports(
            pool.clone(),
            owner.clone(),
            bot_scope_runtime(&owner),
            EventBus::new(),
            SchedulePorts {
                owner_channel: Some(Arc::new(FixedOwnerChannel("telegram"))),
                ..Default::default()
            },
        );
        schedules.initialize().await.unwrap();
        let bot = insert_bot_scope_bot(&pool, &owner, "ChannelBot").await;
        async fn run_now_turn(
            schedules: &Schedules,
            pool: &PgPool,
            created: &Value,
        ) -> (String, Option<Uuid>) {
            let id: Uuid = serde_json::from_value(created["id"].clone()).unwrap();
            let run = schedules
                .run_now(
                    id,
                    &json!({"requestId": Uuid::new_v4(), "expectedRevision": created["revision"]}),
                )
                .await
                .unwrap();
            let turn_id: Uuid = serde_json::from_value(run["turnId"].clone()).unwrap();
            sqlx::query_as::<_, (String, Option<Uuid>)>(
                "SELECT channel, bot_id FROM turns WHERE id=$1",
            )
            .bind(turn_id)
            .fetch_one(pool)
            .await
            .unwrap()
        }
        // A bot schedule uses web delivery and retains the selected bot.
        let bot_schedule = schedules
            .create(&bot_scope_create_json(Some(bot)), None)
            .await
            .unwrap();
        let (channel, turn_bot) = run_now_turn(&schedules, &pool, &bot_schedule).await;
        assert_eq!(channel, "web");
        assert_eq!(turn_bot, Some(bot));
        // Control: a bot-less schedule uses the owner channel port.
        let plain_schedule = schedules
            .create(&bot_scope_create_json(None), None)
            .await
            .unwrap();
        let (channel, turn_bot) = run_now_turn(&schedules, &pool, &plain_schedule).await;
        assert_eq!(channel, "telegram");
        assert_eq!(turn_bot, None);
        let id: Uuid = serde_json::from_value(plain_schedule["id"].clone()).unwrap();
        let filter = json!({"scheduleId":id});
        let queued = schedules.history(&filter).await.unwrap();
        assert_eq!(queued["runs"][0].get("delivery"), Some(&Value::Null));
        let turn: Uuid = serde_json::from_value(queued["runs"][0]["turnId"].clone()).unwrap();
        sqlx::query("UPDATE turns SET status='succeeded' WHERE id=$1")
            .bind(turn)
            .execute(&pool)
            .await
            .unwrap();
        let latest = schedules.latest_runs_by_schedule(&[id]).await.unwrap();
        assert_eq!(
            latest[&id]["delivery"],
            json!({"target":"telegram","result":"nothing_sent","reason":null})
        );
        let message = Uuid::new_v4();
        sqlx::query("INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) SELECT $1,owner_id,'assistant','result',thread_id,id FROM turns WHERE id=$2")
            .bind(message).bind(turn).execute(&pool).await.unwrap();
        assert_eq!(
            schedules.history(&filter).await.unwrap()["runs"][0]["delivery"]["result"],
            "not_routed"
        );
        sqlx::query("INSERT INTO channel_inbox(source_id,provider,account_id,sender_id,thread_id,text,received_at,state,message_id,owner_id,channel) VALUES($1,'telegram','acct','sender','thread','sample',now(),'submitted',$2,$3,'telegram')")
            .bind(&owner).bind(Uuid::new_v4()).bind(&owner).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO channel_outbox(message_id,source_id) VALUES($1,$2)")
            .bind(message)
            .bind(&owner)
            .execute(&pool)
            .await
            .unwrap();
        for (state, result) in [
            ("pending", "waiting"),
            ("preparing", "waiting"),
            ("sending", "waiting"),
            ("uncertain", "not_confirmed"),
            ("sent", "sent"),
            ("blocked", "blocked"),
        ] {
            sqlx::query("UPDATE channel_outbox SET state=$2,reason='channel_access_changed' WHERE message_id=$1").bind(message).bind(state).execute(&pool).await.unwrap();
            let expected = json!({"target":"telegram","result":result,"reason":(state=="blocked").then_some("channel_access_changed")});
            assert_eq!(
                schedules.history(&filter).await.unwrap()["runs"][0]["delivery"],
                expected
            );
            assert_eq!(
                schedules.latest_runs_by_schedule(&[id]).await.unwrap()[&id]["delivery"],
                expected
            );
        }
    }
}
