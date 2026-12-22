//! Nod server: HTTP API, policy and storage (port of `src/server`).
//!
//! Phase 0 shipped health/configuration. Phase 1a adds local access
//! control, chat state/messages, transactional intake, the bounded
//! claim worker and the SSE event stream. Unknown `/api/*` paths stay
//! a JSON 404 for every method and unknown non-API document paths
//! serve the web client shell (see the `web` module). Route order
//! matters (specific before parameterized),
//! mirroring upstream registration order.

pub mod access;
pub mod account;
pub mod added_skills;
pub mod analytics;
pub mod approvals;
pub mod artifacts;
pub mod bot_themes;
pub mod bots;
pub mod browser_handoff;
pub mod channel_settings;
pub mod channel_transports;
pub mod channels;
pub mod composition;
pub mod cron;
pub mod curator;
pub mod db;
pub mod evals;
pub mod events;
pub mod feedback;
pub mod history;
pub mod integration_browser;
pub mod integration_connection;
pub mod integration_identity;
pub mod integrations;
pub mod jobs;
pub mod learned_skills;
pub mod ledger;
pub mod link_previews;
pub mod local_files;
pub mod memory;
pub mod memory_learning;
pub mod memory_lint;
pub mod memory_ops;
pub mod memory_recall;
pub mod memory_tree;
pub mod models;
pub mod objects;
pub mod onboarding_suggestions;
pub mod payments;
pub mod personal_data;
pub mod redaction;
pub mod schedule_ideas;
pub mod schedules;
pub mod speech;
pub mod task_classification;
pub mod tasks;
pub mod thread;
pub mod traces;
pub mod trust;
pub mod trust_jev;
pub mod vault;
pub mod vault_use;
pub mod web;

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderValue, StatusCode, header},
    middleware,
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use nod_shared::{Configuration, HealthResponse};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use time::OffsetDateTime;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use access::{AccessError, AuthConfig};
pub use composition::{Config, ConfigError};
pub use events::EventBus;

#[derive(Clone)]
pub struct AppState {
    pub pool: Option<PgPool>,
    pub configuration: Configuration,
    pub web_root: PathBuf,
    pub owner_id: String,
    pub burst_coalesce_ms: u64,
    pub auth: AuthConfig,
    pub events: EventBus,
    /// Shared shutdown token (Plan 03 slice 3A): cancelled the
    /// moment SIGTERM/SIGINT is handled in `main`, so open SSE
    /// (`/api/events`) and browser-handoff streams end immediately
    /// instead of holding graceful drain until SIGKILL. Clones
    /// share one cancellation state; cancelling a child token
    /// (a handoff stream) never cancels this parent.
    pub shutdown_token: CancellationToken,
    pub wake: Arc<Notify>,
    pub privacy_notice: Option<String>,
    pub rate_limiter: Arc<access::RateLimiter>,
    pub rate_limit_enabled: bool,
    pub data_root: PathBuf,
    pub vault_keys: Option<Arc<vault::CheckedKeyStore>>,
    pub approvals: Option<Arc<approvals::Approvals>>,
    pub payments: Option<Arc<payments::Payments>>,
    /// Part A browser computer when one is configured
    /// (Slice 8): `None` (the fail-closed default) means
    /// browser tools and confirmed `NOD_browser` replays
    /// never touch a page.
    pub browser: Option<Arc<dyn nod_ports::Computer>>,
    /// Workspace engine retained for bot retirement
    /// (`Workspace::retire_bot` via the bots DELETE and startup
    /// sweeps); `None` skips the workspace leg (schedules and
    /// browser session still retire).
    pub workspace: Option<Arc<dyn nod_ports::Workspace>>,
    pub memory: Option<Arc<memory::MemoryService>>,
    pub learned_skills: Option<Arc<crate::learned_skills::LearnedSkills>>,
    pub added_skills: Option<Arc<crate::added_skills::AddedSkills>>,
    pub schedules: Option<Arc<schedules::Schedules>>,
    pub speech: Option<Arc<speech::SpeechService>>,
    pub tasks: Option<Arc<tasks::Tasks>>,
    pub schedule_ideas: Option<Arc<schedule_ideas::ScheduleIdeas>>,
    pub task_classification: Option<Arc<task_classification::TaskClassification>>,
    pub models: Option<Arc<models::Models>>,
    pub analytics: Option<Arc<analytics::AnalyticsService>>,
    pub traces: Option<Arc<traces::ModelTraces>>,
    /// Onboarding updates-email delivery (n8n webhook) behind
    /// `POST /api/onboarding/updates-email`; `None` keeps the
    /// route on its documented 404 branch.
    pub onboarding_email: Option<Arc<nod_providers::N8nOnboardingEmail>>,
    pub link_previews: Option<Arc<link_previews::CachedIcons>>,
    pub feedback: Option<Arc<feedback::FeedbackService>>,
    pub channel_settings: Option<Arc<channel_settings::ChannelSettings>>,
    pub integrations: Option<Arc<integrations::Integrations>>,
    /// Live turn registry (Phase 4 Slice 1): the stop endpoint needs
    /// it to abort in-process executors, not only DB-cancel their
    /// turns. The worker/sweep loops capture the same `Arc` directly.
    pub turn_registry: Option<Arc<nod_runtime::registry::TurnRegistry>>,
    /// Pending browser-handoff frame acks keyed by client view id
    /// (upstream `browserFrameAcks`): the stream endpoint registers
    /// each frame it writes and pauses until `frame-ack` signals.
    pub browser_frame_acks: browser_handoff::FrameAcks,
    /// Onboarding first-task suggestions service (upstream
    /// `createOnboardingSuggestions`); `None` makes the
    /// suggestions route build an ephemeral fallback service.
    pub onboarding_suggestions: Option<Arc<onboarding_suggestions::OnboardingSuggestions>>,
    /// Hosted integration connection browser (upstream
    /// `createHostedIntegrationBrowser`); wired into the
    /// Composio proxy in hosted mode only. `None` in desktop
    /// mode, where the connect routes do not register.
    pub integration_browser: Option<Arc<integration_browser::HostedIntegrationBrowser>>,
}

impl AppState {
    pub fn new(pool: Option<PgPool>, configuration: Configuration, web_root: PathBuf) -> Self {
        Self {
            pool,
            configuration,
            web_root,
            owner_id: "local-development".to_string(),
            burst_coalesce_ms: 900,
            auth: AuthConfig::default(),
            events: EventBus::new(),
            shutdown_token: CancellationToken::new(),
            wake: Arc::new(Notify::new()),
            privacy_notice: None,
            rate_limiter: Arc::new(access::RateLimiter::new()),
            rate_limit_enabled: true,
            data_root: PathBuf::from(".local"),
            vault_keys: None,
            approvals: None,
            payments: None,
            browser: None,
            workspace: None,
            memory: None,
            learned_skills: None,
            added_skills: None,
            schedules: None,
            speech: None,
            tasks: None,
            schedule_ideas: None,
            task_classification: None,
            models: None,
            analytics: None,
            traces: None,
            onboarding_email: None,
            link_previews: None,
            feedback: None,
            channel_settings: None,
            integrations: None,
            turn_registry: None,
            browser_frame_acks: Default::default(),
            onboarding_suggestions: None,
            integration_browser: None,
        }
    }

    fn require_pool(&self) -> Result<&PgPool, ApiError> {
        self.pool.as_ref().ok_or_else(|| {
            ApiError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "database not configured: set DATABASE_URL (see docker-compose.yaml)",
            )
        })
    }
}

pub(crate) fn status_code(status: u16) -> StatusCode {
    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

pub struct ApiError {
    status: StatusCode,
    message: String,
    code: Option<String>,
    pub(crate) extra: Option<Box<serde_json::Value>>,
}

impl ApiError {
    pub fn message(&self) -> &str {
        &self.message
    }

    fn new(status: StatusCode, message: &str) -> Self {
        Self {
            status,
            message: message.to_string(),
            code: None,
            extra: None,
        }
    }
    fn with_code(status: StatusCode, message: &str, code: &str) -> Self {
        Self {
            status,
            message: message.to_string(),
            code: Some(code.to_string()),
            extra: None,
        }
    }
    fn internal(context: &str, error: impl std::fmt::Display) -> Self {
        tracing::error!(event = "request_failed", context, error = %error, "request failed");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.")
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        ApiError::internal("database", error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut body = json!({ "error": self.message });
        if let Some(extra) = &self.extra
            && let Some(map) = extra.as_object()
        {
            for (key, value) in map {
                body[key] = value.clone();
            }
        }
        if let Some(code) = &self.code {
            body["code"] = json!(code);
        }
        (self.status, Json(body)).into_response()
    }
}

/// Shared guard for bodyless mutating routes (slice 5A): accepts an
/// empty body or `{}`, rejects any other body with 400. Web `post(...)`
/// calls send `{}` or no body; unknown fields must never be silently
/// ignored on a mutating route.
#[derive(Debug, Default)]
pub struct EmptyOrEmptyObject;

impl<S> axum::extract::FromRequest<S> for EmptyOrEmptyObject
where
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(
        req: axum::extract::Request,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        let bytes = axum::body::to_bytes(req.into_body(), 1_048_576)
            .await
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid request body."))?;
        if bytes.is_empty() {
            return Ok(Self);
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid request body."))?;
        if value.as_object().is_some_and(|object| object.is_empty()) {
            Ok(Self)
        } else {
            Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Invalid request body.",
            ))
        }
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

async fn health(State(state): State<AppState>) -> Response {
    let Some(pool) = &state.pool else {
        tracing::error!(
            event = "database_health_check_failed",
            reason = "database not configured",
            "database health check failed"
        );
        return access::with_security_headers(
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "ok": false, "error": "database not configured: set DATABASE_URL (see docker-compose.yaml)" })),
            )
                .into_response(),
        );
    };
    access::with_security_headers(match sqlx::query("SELECT 1").execute(pool).await {
        Ok(_) => Json(HealthResponse { ok: true }).into_response(),
        Err(error) => {
            tracing::error!(
                event = "database_health_check_failed",
                error = %error,
                "database health check failed"
            );
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "ok": false, "error": "database unavailable" })),
            )
                .into_response()
        }
    })
}

fn effective_configuration(state: &AppState) -> Configuration {
    match &state.models {
        Some(models) => models.configuration_for(&state.configuration),
        None => models::configuration_without_model(&state.configuration),
    }
}

async fn configuration(State(state): State<AppState>) -> Json<Configuration> {
    Json(effective_configuration(&state))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessRequest {
    key: String,
}

async fn access_exchange(
    State(state): State<AppState>,
    body: Result<Json<AccessRequest>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Json(body) = match body {
        Ok(body) => body,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "Invalid access request." })),
            )
                .into_response();
        }
    };
    let Some(want) = &state.auth.access_key else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "This link is no longer valid." })),
        )
            .into_response();
    };
    if !access::timing_safe_eq(want, &body.key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "This link is no longer valid." })),
        )
            .into_response();
    }
    let mut cookie = format!(
        "{}={}; Path=/; HttpOnly; SameSite=Strict; Max-Age=34560000",
        state.auth.cookie_name(),
        want
    );
    if state.auth.secure_cookie {
        cookie.push_str("; Secure");
    }
    let mut response = StatusCode::NO_CONTENT.into_response();
    if let Ok(value) = HeaderValue::from_str(&cookie) {
        response.headers_mut().insert(header::SET_COOKIE, value);
    }
    response
}

async fn privacy(State(state): State<AppState>) -> Response {
    let mut response = Json(json!({ "content": state.privacy_notice })).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct StateResponse {
    thread_id: Uuid,
    messages: Vec<thread::MessageView>,
    has_more: bool,
    bots: Vec<nod_shared::Bot>,
}

async fn chat_state(State(state): State<AppState>) -> ApiResult<StateResponse> {
    let pool = state.require_pool()?;
    let (thread_id, mut messages, has_more) =
        thread::state_messages(pool, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("state_messages", e))?;
    // Scope the main chat to `bot_id IS NULL` (slice 6E): bot
    // messages share the thread row until slice 6F splits sessions,
    // so drop them by id here; `bots` carries their cards.
    let bot_message_ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM messages WHERE owner_id=$1 AND thread_id=$2 AND bot_id IS NOT NULL",
    )
    .bind(&state.owner_id)
    .bind(thread_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("state_bot_messages", e))?;
    if !bot_message_ids.is_empty() {
        messages.retain(|message| !bot_message_ids.contains(&message.id));
    }
    let bots = bots::list_bots(pool, &state.owner_id, None)
        .await
        .map_err(|e| ApiError::internal("state_bots", e))?;
    Ok(Json(StateResponse {
        thread_id,
        messages,
        has_more,
        bots,
    }))
}

#[derive(Debug, Deserialize)]
struct MessagesQuery {
    before: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MessagesResponse {
    thread_id: Uuid,
    messages: Vec<thread::MessageView>,
    has_more: bool,
}

fn parse_before_cursor(raw: &str) -> Result<(OffsetDateTime, Option<Uuid>), ApiError> {
    if let Some((ts_raw, id_raw)) = raw.split_once('|') {
        let ts = OffsetDateTime::parse(ts_raw, &time::format_description::well_known::Rfc3339)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid before cursor."))?;
        let id = Uuid::parse_str(id_raw)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid before cursor."))?;
        Ok((ts, Some(id)))
    } else {
        let ts = OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid before cursor."))?;
        Ok((ts, None))
    }
}

async fn list_messages(
    State(state): State<AppState>,
    Query(query): Query<MessagesQuery>,
) -> ApiResult<MessagesResponse> {
    let pool = state.require_pool()?;
    let before = query
        .before
        .as_deref()
        .map(parse_before_cursor)
        .transpose()?;
    let (thread_id, messages, has_more) = thread::list_messages(pool, &state.owner_id, before)
        .await
        .map_err(|e| ApiError::internal("list_messages", e))?;
    Ok(Json(MessagesResponse {
        thread_id,
        messages,
        has_more,
    }))
}

/// `GET /api/desktop/status` (upstream app.ts, desktop mode only):
/// running turns with source/visible/task flags, next enabled
/// schedule, and enabled channel providers. Outside desktop mode
/// the route does not exist upstream, so the handler answers the
/// same JSON 404 as the catch-all.
async fn desktop_status(State(state): State<AppState>) -> ApiResult<Value> {
    if !state.auth.desktop {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Route not found."));
    }
    let pool = state.require_pool()?;
    let running: Vec<(String, bool, bool)> = sqlx::query_as(
        "SELECT source, source IN ('user','task','resume') AS visible, \
         task_id IS NOT NULL AS task \
         FROM turns WHERE owner_id = $1 AND status = 'running'",
    )
    .bind(&state.owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("desktop_status_running", e))?;
    let next: Option<(String, OffsetDateTime)> = sqlx::query_as(
        "SELECT title, next_run_at AS at FROM schedules \
         WHERE owner_id = $1 AND enabled AND next_run_at > now() \
         ORDER BY next_run_at LIMIT 1",
    )
    .bind(&state.owner_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| ApiError::internal("desktop_status_next", e))?;
    let channels: Vec<(String,)> = sqlx::query_as(
        "SELECT provider FROM channel_settings WHERE owner_id = $1 AND enabled \
         ORDER BY provider",
    )
    .bind(&state.owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("desktop_status_channels", e))?;
    Ok(Json(json!({
        "running": running
            .into_iter()
            .map(|(source, visible, task)| json!({
                "source": source, "visible": visible, "task": task,
            }))
            .collect::<Vec<_>>(),
        "next": next.map(|(title, at)| json!({
            "title": title,
            "at": at.format(&time::format_description::well_known::Rfc3339).unwrap_or_default(),
        })),
        "channels": channels.into_iter().map(|(provider,)| provider).collect::<Vec<_>>(),
    })))
}

#[derive(Debug, Deserialize)]
struct SearchQuery {
    q: Option<String>,
    #[serde(rename = "botId")]
    bot_id: Option<String>,
}

/// `GET /api/messages/search?q=` (upstream app.ts): trimmed query of
/// 1..200 chars; hits are the newest 50 by text match.
async fn search_messages(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
) -> ApiResult<Vec<thread::SearchMessageView>> {
    let q = query.q.unwrap_or_default();
    let q = q.trim();
    if q.is_empty() || q.chars().count() > 200 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid search query.",
        ));
    }
    let pool = state.require_pool()?;
    let mut bot_filter: Option<Uuid> = None;
    if let Some(raw_bot_id) = &query.bot_id {
        let bot_id = Uuid::parse_str(raw_bot_id)
            .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid search query."))?;
        if !bots::active_bot(pool, &state.owner_id, bot_id)
            .await
            .map_err(|e| ApiError::internal("search_bot", e))?
        {
            return Err(ApiError::new(
                StatusCode::NOT_FOUND,
                "This bot was removed.",
            ));
        }
        bot_filter = Some(bot_id);
    }
    let rows = thread::search_messages(pool, &state.owner_id, q, bot_filter)
        .await
        .map_err(|e| ApiError::internal("search_messages", e))?;
    Ok(Json(rows))
}

/// `GET /api/prepared/{id}` (upstream proactivity.ts
/// `registerRoutes`): one prepared issue in `publicIssue`
/// shape. The freshness predicate excludes rows whose
/// recorded sources no longer match the live
/// `proactive_sources` catalog revisions; the producer
/// that writes issues is the separate tools-area slice,
/// so until it lands every id answers the upstream 404.
async fn prepared_issue(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid prepared work id."))?;
    let pool = state.require_pool()?;
    let catalog: (Value,) = sqlx::query_as(
        "SELECT COALESCE(jsonb_agg(jsonb_build_object('id',source_id,'revision',revision)),'[]'::jsonb) \
         FROM proactive_sources WHERE owner_id=$1",
    )
    .bind(&state.owner_id)
    .fetch_one(pool)
    .await
    .map_err(|e| ApiError::internal("prepared_catalog", e))?;
    let row = sqlx::query(
        "SELECT * FROM proactive_issues WHERE owner_id=$1 AND id=$2 \
         AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(sources) s WHERE NOT EXISTS( \
           SELECT 1 FROM jsonb_array_elements($3::jsonb) a WHERE a->>'id'=s->>'sourceId' AND a->>'revision'=s->>'revision'))",
    )
    .bind(&state.owner_id)
    .bind(id)
    .bind(catalog.0)
    .fetch_optional(pool)
    .await
    .map_err(|e| ApiError::internal("prepared_issue", e))?;
    let Some(row) = row else {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "This prepared work is unavailable.",
        ));
    };
    use sqlx::Row as _;
    let proposal: Value = row.get("proposal");
    let sources: Value = row.get("sources");
    let field = |key: &str| proposal.get(key).cloned().unwrap_or(Value::Null);
    let public_sources: Vec<Value> = sources
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|source| match source.as_object() {
            Some(object) => {
                let mut stripped = object.clone();
                stripped.remove("revision");
                Value::Object(stripped)
            }
            None => source,
        })
        .collect();
    let stamp = |column: &str| -> Option<String> {
        row.try_get::<Option<OffsetDateTime>, _>(column)
            .unwrap_or(None)
            .map(vault::iso_millis)
    };
    Ok(Json(json!({
        "id": id,
        "url": format!("/prepared/{id}"),
        "matterKey": field("matterKey"),
        "primary": field("primary"),
        "category": field("category"),
        "title": field("title"),
        "summary": field("summary"),
        "benefit": field("benefit"),
        "delayCost": field("delayCost"),
        "draft": field("draft"),
        "unknowns": field("unknowns"),
        "impact": field("impact"),
        "sources": public_sources,
        "state": row.try_get::<String, _>("state").unwrap_or_default(),
        "deadline": field("deadline"),
        "nextCheck": stamp("next_check"),
        "snoozedUntil": stamp("snoozed_until"),
        "notifiedAt": stamp("notified_at"),
        "feedback": row.try_get::<Option<String>, _>("feedback").unwrap_or(None),
        "updatedAt": vault::iso_millis(row.get::<OffsetDateTime, _>("updated_at")),
    })))
}

/// `GET /api/messages/around/{id}` (upstream app.ts): the ±1 day
/// window around a hit message, hit first.
async fn around_message(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
) -> ApiResult<Vec<thread::MessageView>> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid message id."))?;
    let pool = state.require_pool()?;
    let rows = thread::around_messages(pool, &state.owner_id, id)
        .await
        .map_err(|e| ApiError::internal("around_messages", e))?;
    let Some(rows) = rows else {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Message not found."));
    };
    Ok(Json(rows))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReactionRequest {
    // The `reaction` key must be present (slice 5A): a string sets
    // the reaction, explicit null clears it; a missing key is a 400.
    // Plain `Option<Option<String>>` would silently default a missing
    // key to None, so presence is enforced by the deserializer below.
    #[serde(deserialize_with = "de_required_option")]
    reaction: Option<Option<String>>,
}

fn de_required_option<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Key presence itself is enforced by the derive: with
    // `deserialize_with` and no `default`, a missing field errors
    // before this runs. Present null -> None (clear), present
    // string -> Some(..) (set).
    Option::<Option<String>>::deserialize(deserializer)
}

/// `POST /api/messages/{id}/reaction` (upstream app.ts): store the
/// owner's emoji reaction; a new reaction also relays as a reply
/// message when a model is ready (upstream `llmReady` wake).
async fn react_to_message(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
    body: Result<Json<ReactionRequest>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Value> {
    let Json(body) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid reaction request."))?;
    let reaction = body.reaction.flatten();
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid message id."))?;
    if let Some(reaction) = &reaction
        && !thread::is_message_reaction(reaction)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Choose one emoji reaction.",
        ));
    }
    let pool = state.require_pool()?.clone();
    let stored = thread::react_to_assistant_message(
        &pool,
        &state.owner_id,
        id,
        reaction.as_deref(),
        effective_configuration(&state).llm_ready,
        Some("web"),
        state.burst_coalesce_ms,
    )
    .await
    .map_err(|error| match error {
        thread::IntakeError::BadRequest(message) => {
            ApiError::new(StatusCode::BAD_REQUEST, &message)
        }
        thread::IntakeError::Conflict(message) => ApiError::new(StatusCode::CONFLICT, &message),
        thread::IntakeError::Db(db_error) => ApiError::internal("react_to_message", db_error),
    })?;
    let Some(stored) = stored else {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Message not found."));
    };
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Json(json!({ "ok": true, "reaction": stored })))
}

/// `POST /api/messages/{id}/pass` (upstream app.ts, `eb8d0dd5` +
/// hardening `197b9a86`): send a pass card's body to the target
/// bot's chat as the owner's message. Idempotent by
/// `source_id = "pass:<id>"`: replays return the prior submission
/// with `alreadySent: true` before any target/waiting checks.
/// Refuses while the target bot waits on a question or a pending
/// approval (`bot_waiting`, 409) — the owner answers there first.
async fn pass_message(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid message id."))?;
    if !effective_configuration(&state).llm_ready {
        return Err(ApiError::with_code(
            StatusCode::SERVICE_UNAVAILABLE,
            "Choose a model in Models before sending a message.",
            "model_required",
        ));
    }
    let pool = state.require_pool()?.clone();
    let owner_id = state.owner_id.clone();
    let source_id = format!("pass:{id}");
    let not_found = || {
        ApiError::with_code(
            StatusCode::NOT_FOUND,
            "Message not found.",
            "pass_not_found",
        )
    };
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("pass_tx", e))?;
    thread::lock_thread(&mut tx, &owner_id)
        .await
        .map_err(|e| ApiError::internal("pass_lock", e))?;
    let thread_id = thread::active_thread_tx(&mut tx, &owner_id)
        .await
        .map_err(|e| ApiError::internal("pass_thread", e))?;
    let found: Option<(Option<Value>, Option<Uuid>, OffsetDateTime)> = sqlx::query_as(
        "SELECT presentation,bot_id,created_at FROM messages \
         WHERE id=$1 AND owner_id=$2 AND thread_id=$3 AND role='assistant' AND hidden_at IS NULL",
    )
    .bind(id)
    .bind(&owner_id)
    .bind(thread_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("pass_lookup", e))?;
    let Some((presentation, source_bot, created_at)) = found else {
        return Err(not_found());
    };
    let Some(presentation) = presentation else {
        return Err(not_found());
    };
    let visual = thread::validate_presentation_input(&presentation)
        .ok()
        .filter(|value| value.get("type").and_then(Value::as_str) == Some("pass"))
        .ok_or_else(not_found)?;
    let target_id = visual
        .get("botId")
        .and_then(Value::as_str)
        .and_then(|raw| Uuid::parse_str(raw).ok())
        .ok_or_else(not_found)?;
    let body = visual
        .get("body")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if let Some(source_bot) = source_bot {
        let active: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL",
        )
        .bind(source_bot)
        .bind(&owner_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("pass_source_bot", e))?;
        if active.is_none() {
            return Err(not_found());
        }
    } else {
        let cleared: Option<(Option<OffsetDateTime>,)> =
            sqlx::query_as("SELECT chat_cleared_at FROM threads WHERE id=$1 AND owner_id=$2")
                .bind(thread_id)
                .bind(&owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(|e| ApiError::internal("pass_cleared", e))?;
        let cleared_at = cleared.and_then(|(at,)| at);
        if cleared_at.is_some_and(|cleared_at| created_at < cleared_at) {
            return Err(not_found());
        }
    }
    let prior: Option<(Uuid, Option<Uuid>)> =
        sqlx::query_as("SELECT id,message_id FROM turns WHERE owner_id=$1 AND source_id=$2")
            .bind(&owner_id)
            .bind(&source_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| ApiError::internal("pass_prior", e))?;
    if let Some((prior_turn, prior_message)) = prior {
        let message_id = match prior_message {
            Some(message_id) => Some(message_id),
            None => {
                let latest: Option<(Uuid,)> = sqlx::query_as(
                    "SELECT id FROM messages WHERE owner_id=$1 AND turn_id=$2 \
                     AND role='user' ORDER BY created_at DESC, id DESC LIMIT 1",
                )
                .bind(&owner_id)
                .bind(prior_turn)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(|e| ApiError::internal("pass_prior_message", e))?;
                latest.map(|(message_id,)| message_id)
            }
        };
        return Ok(Json(json!({
            "botId": target_id,
            "alreadySent": true,
            "submitted": {
                "threadId": thread_id,
                "turnId": prior_turn,
                "messageId": message_id,
            },
        })));
    }
    let target: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT id,name FROM bots WHERE id=$1 AND owner_id=$2 AND archived_at IS NULL FOR SHARE",
    )
    .bind(target_id)
    .bind(&owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("pass_target", e))?;
    let Some((target_id, target_name)) = target else {
        return Err(ApiError::with_code(
            StatusCode::NOT_FOUND,
            "This bot was removed.",
            "bot_removed",
        ));
    };
    let waiting_sql = format!(
        "SELECT 1 FROM turns u \
         WHERE u.owner_id=$1 AND u.thread_id=$2 AND u.session_id=$3 \
           AND ((u.status='waiting' AND NOT {}) \
             OR (u.status IN ('running','waiting') \
               AND EXISTS (SELECT 1 FROM approvals a WHERE a.owner_id=$1 AND a.turn_id=u.id AND a.status='pending'))) \
         LIMIT 1",
        thread::LATER_SUPERSEDING_TURN_SQL
    );
    let waiting: Option<(i32,)> = sqlx::query_as(sqlx::AssertSqlSafe(waiting_sql.as_str()))
        .bind(&owner_id)
        .bind(thread_id)
        .bind(target_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("pass_waiting", e))?;
    if waiting.is_some() {
        return Err(ApiError::with_code(
            StatusCode::CONFLICT,
            &format!("{target_name} is waiting for your answer in its chat."),
            "bot_waiting",
        ));
    }
    // Upstream also captures `owner_message_accepted` on insert via
    // analytics; the Rust capture is the route-table middleware
    // (analytics.rs, outside this slice), and vendor analytics are
    // forced off in this build, so no capture happens here.
    let options = thread::SubmitUserMessageOptions {
        bot_id: Some(target_id),
        source_id: Some(source_id),
        channel: Some("web".to_string()),
        skip_confirmation: true,
        ..thread::SubmitUserMessageOptions::default()
    };
    let submitted = thread::submit_user_message_on_conn(
        tx.as_mut(),
        &owner_id,
        &body,
        &options,
        state.burst_coalesce_ms,
    )
    .await
    .map_err(|error| match error {
        thread::IntakeError::Conflict(message) => ApiError::new(StatusCode::CONFLICT, &message),
        thread::IntakeError::BadRequest(message) => {
            ApiError::new(StatusCode::BAD_REQUEST, &message)
        }
        thread::IntakeError::Db(db_error) => ApiError::internal("pass_submit", db_error),
    })?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("pass_commit", e))?;
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Json(json!({
        "botId": target_id,
        "alreadySent": false,
        "submitted": {
            "threadId": submitted.thread_id,
            "turnId": submitted.turn_id,
            "messageId": submitted.message_id,
        },
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResetRequest {
    thread_id: Uuid,
    #[serde(default)]
    forget: bool,
}

/// `POST /api/conversation/reset` (upstream app.ts): only in
/// development (configuration gate); `forget` additionally needs
/// the learned-memory clear, which upstream wires only outside
/// desktop mode. Archives the active thread and returns the new
/// thread id. Browser discard has no Rust port (`browsers` is the
/// cancelled-turn browser list the core reports).
async fn reset_conversation(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> ApiResult<Value> {
    if !state.configuration.conversation_reset_enabled {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Not found."));
    }
    let request: ResetRequest = serde_json::from_value(body)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid reset request."))?;
    if request.forget {
        let forget_learned = !state.auth.desktop && state.memory.is_some();
        if !forget_learned {
            return Err(ApiError::new(StatusCode::NOT_FOUND, "Not found."));
        }
        state
            .memory
            .as_ref()
            .expect("checked above")
            .control(&json!({ "clear": true }))
            .await
            .map_err(|e| ApiError::internal("reset_forget", e))?;
    }
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("reset_tx", e))?;
    let active = thread::lock_active_thread_on_conn(tx.as_mut(), &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("reset_lock", e))?;
    if active != request.thread_id {
        return Err(ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "This conversation has changed. Reload it before clearing messages.",
        ));
    }
    let scope = tasks::CancelScope {
        session_id: None,
        background: false,
        bot_id: None,
        // Reset archives the whole thread (upstream
        // `cancelTurns(thread, { all: true })` in resetThread).
        all: true,
    };
    let cancelled = thread::cancel_turns_for_reset(
        tx.as_mut(),
        &state.owner_id,
        request.thread_id,
        &scope,
        state.turn_registry.as_deref(),
    )
    .await
    .map_err(|e| ApiError::internal("reset_cancel", e))?;
    sqlx::query("UPDATE threads SET archived_at = now(), updated_at = now() WHERE id = $1")
        .bind(request.thread_id)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("reset_archive", e))?;
    let new_thread_id = thread::active_thread_tx(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("reset_new_thread", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("reset_commit", e))?;
    state.events.refresh();
    Ok(Json(json!({
        "ok": true,
        "threadId": new_thread_id,
        "previousThreadId": request.thread_id,
        "browsers": cancelled,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RestartContextRequest {
    thread_id: Uuid,
    turn_id: Uuid,
}

/// `POST /api/conversation/restart-context` (upstream app.ts):
/// restart the chat context after a context-exhausted failure
/// (upstream `chatRecovery` gate) by stamping `chat_restarted_at`.
async fn restart_context(
    State(state): State<AppState>,
    body: Result<Json<RestartContextRequest>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Value> {
    let Json(body) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid restart request."))?;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("restart_tx", e))?;
    let active = thread::lock_active_thread_on_conn(tx.as_mut(), &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("restart_lock", e))?;
    let recovered: Option<(Uuid,)> = if active == body.thread_id {
        sqlx::query_as(
            "SELECT u.id AS turn_id FROM (\
               SELECT id, status, context_exhausted, created_at FROM turns \
               WHERE owner_id = $1 AND thread_id = $2 AND session_id = $2 \
               ORDER BY created_at DESC, id DESC LIMIT 1) u \
             JOIN threads th ON th.id = $2 AND th.owner_id = $1 AND th.archived_at IS NULL \
             WHERE u.status = 'failed' AND u.context_exhausted \
               AND u.created_at > COALESCE(th.chat_restarted_at, '-infinity') \
               AND NOT EXISTS (SELECT 1 FROM turns active \
                 WHERE active.owner_id = $1 AND active.thread_id = $2 \
                   AND active.session_id = $2 AND active.status IN ('queued','running'))",
        )
        .bind(&state.owner_id)
        .bind(body.thread_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("restart_recovery", e))?
    } else {
        None
    };
    if recovered.as_ref().map(|(id,)| *id) != Some(body.turn_id) {
        tx.rollback().await.ok();
        return Err(ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "This chat no longer needs a context restart. Reload it before trying again.",
        ));
    }
    sqlx::query(
        "UPDATE threads SET chat_restarted_at = now(), updated_at = now() \
         WHERE id = $1 AND owner_id = $2",
    )
    .bind(body.thread_id)
    .bind(&state.owner_id)
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("restart_stamp", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("restart_commit", e))?;
    state.events.refresh();
    Ok(Json(json!({ "ok": true })))
}

fn choice_answer_text(options: &[Value]) -> String {
    options
        .iter()
        .map(|option| {
            let label = option
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let detail = option
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if !detail.is_empty() && detail.to_lowercase() != label.to_lowercase() {
                format!("{label}: {detail}")
            } else {
                label.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `POST /api/interactions/{id}/select` (upstream app.ts +
/// card-interactions.ts `selectInteraction`): validate the picked
/// options against the open card, mark it selected, and submit the
/// choice text as the owner's answer in the same transaction.
async fn select_interaction(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
    Json(body): Json<Value>,
) -> ApiResult<Value> {
    let not_found = || {
        interaction_error(
            StatusCode::NOT_FOUND,
            "Interaction not found.",
            "not_found",
            "not_found",
        )
    };
    let id = Uuid::parse_str(&raw_id).map_err(|_| not_found())?;
    // Strict allowlist (slice 5A): only `optionIds`, every element a
    // string; mixed shapes are a 400, never silently filtered away.
    fn invalid_selection() -> ApiError {
        ApiError::new(StatusCode::BAD_REQUEST, "Invalid selection.")
    }
    let Some(object) = body.as_object() else {
        return Err(invalid_selection());
    };
    if object.keys().any(|key| key != "optionIds") {
        return Err(invalid_selection());
    }
    let option_ids: Vec<String> = object
        .get("optionIds")
        .and_then(Value::as_array)
        .filter(|items| (1..=6).contains(&items.len()))
        .ok_or_else(invalid_selection)?
        .iter()
        .map(|item| item.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid_selection)?;
    if !effective_configuration(&state).llm_ready {
        return Err(ApiError::with_code(
            StatusCode::SERVICE_UNAVAILABLE,
            "Choose a model in Models before sending a message.",
            "model_required",
        ));
    }
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("select_tx", e))?;
    thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("select_lock", e))?;
    #[allow(clippy::type_complexity)]
    let row: Option<(
        Uuid,
        String,
        Value,
        bool,
        Uuid,
        Option<Value>,
        Option<OffsetDateTime>,
        Option<i32>,
        Option<Uuid>,
        Option<i32>,
        Option<Uuid>,
    )> = sqlx::query_as(
        "SELECT ci.message_id, ci.status, ci.options, ci.multiple, ci.session_id, \
         ci.selected_option_ids, ci.valid_until, ci.task_revision, ci.task_id, t.revision, m.bot_id \
         FROM card_interactions ci \
         LEFT JOIN tasks t ON t.id = ci.task_id AND t.owner_id = ci.owner_id \
         LEFT JOIN messages m ON m.id = ci.message_id AND m.owner_id = ci.owner_id \
         WHERE ci.id = $1 AND ci.owner_id = $2 FOR UPDATE OF ci",
    )
    .bind(id)
    .bind(&state.owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("select_read", e))?;
    let Some((
        message_id,
        status,
        options,
        multiple,
        _session_id,
        selected_ids,
        valid_until,
        task_revision,
        task_id,
        current_revision,
        message_bot_id,
    )) = row
    else {
        tx.rollback().await.ok();
        return Err(not_found());
    };
    let options: Vec<Value> = options.as_array().cloned().unwrap_or_default();
    // Already-selected replay with the same option set.
    if status == "selected"
        && let Some(existing) = selected_ids.as_ref().and_then(Value::as_array)
        && existing.len() == option_ids.len()
        && option_ids
            .iter()
            .all(|oid| existing.iter().any(|v| v.as_str() == Some(oid.as_str())))
    {
        tx.rollback().await.ok();
        return Ok(Json(json!({
            "interactionId": id,
            "status": status,
            "selectedOptionIds": option_ids,
            "alreadySelected": true,
        })));
    }
    if status != "open" {
        tx.rollback().await.ok();
        return Err(interaction_error(
            StatusCode::CONFLICT,
            "This card is no longer open for selection.",
            "closed",
            &status,
        ));
    }
    if valid_until.is_some_and(|until| until < OffsetDateTime::now_utc()) {
        sqlx::query(
            "UPDATE card_interactions SET status = 'expired', updated_at = now() \
             WHERE id = $1 AND owner_id = $2",
        )
        .bind(id)
        .bind(&state.owner_id)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("select_expire", e))?;
        tx.commit()
            .await
            .map_err(|e| ApiError::internal("select_expire_commit", e))?;
        return Err(interaction_error(
            StatusCode::CONFLICT,
            "This card option has expired.",
            "expired",
            "expired",
        ));
    }
    if task_id.is_some()
        && task_revision.is_some()
        && current_revision.is_some()
        && current_revision != task_revision
    {
        sqlx::query(
            "UPDATE card_interactions SET status = 'superseded', updated_at = now() \
             WHERE id = $1 AND owner_id = $2",
        )
        .bind(id)
        .bind(&state.owner_id)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("select_supersede", e))?;
        tx.commit()
            .await
            .map_err(|e| ApiError::internal("select_supersede_commit", e))?;
        return Err(interaction_error(
            StatusCode::CONFLICT,
            "This card is no longer open for selection.",
            "closed",
            "superseded",
        ));
    }
    let mut unique: Vec<String> = Vec::new();
    for oid in &option_ids {
        if !unique.contains(oid) {
            unique.push(oid.clone());
        }
    }
    // Intake validates the answer text in the displayed option order.
    let selected: Vec<Value> = options
        .into_iter()
        .filter(|option| {
            option
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| unique.iter().any(|selected| selected == id))
        })
        .collect();
    if unique.is_empty()
        || unique.len() != option_ids.len()
        || selected.len() != unique.len()
        || (!multiple && selected.len() != 1)
    {
        tx.rollback().await.ok();
        return Err(interaction_error(
            StatusCode::BAD_REQUEST,
            "Choose an available option.",
            "invalid_option",
            &status,
        ));
    }
    sqlx::query(
        "UPDATE card_interactions SET status = 'selected', selected_option_ids = $3::jsonb, \
         updated_at = now() WHERE id = $1 AND owner_id = $2",
    )
    .bind(id)
    .bind(&state.owner_id)
    .bind(json!(unique.clone()))
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("select_mark", e))?;
    let text = choice_answer_text(&selected);
    let options_in = thread::SubmitUserMessageOptions {
        reply_to_message_id: Some(message_id),
        question_answer: Some(json!({ "choiceIds": unique.clone() })),
        channel: Some("web".to_string()),
        // Card replies route to the card message's chat (upstream
        // app.ts select handler), bot chats included.
        bot_id: message_bot_id,
        ..thread::SubmitUserMessageOptions::default()
    };
    let outcome = thread::submit_user_message_on_conn(
        tx.as_mut(),
        &state.owner_id,
        &text,
        &options_in,
        state.burst_coalesce_ms,
    )
    .await
    .map_err(|error| match error {
        thread::IntakeError::BadRequest(message) => {
            ApiError::new(StatusCode::BAD_REQUEST, &message)
        }
        thread::IntakeError::Conflict(message) => ApiError::new(StatusCode::CONFLICT, &message),
        thread::IntakeError::Db(db_error) => ApiError::internal("select_submit", db_error),
    })?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("select_commit", e))?;
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Json(json!({
        "interactionId": id,
        "status": "selected",
        "selectedOptionIds": unique,
        "alreadySelected": false,
        "submitted": {
            "messageId": outcome.message_id,
            "turnId": outcome.turn_id,
            "threadId": outcome.thread_id,
        },
    })))
}

fn interaction_error(
    status: StatusCode,
    message: &str,
    code: &str,
    interaction_status: &str,
) -> ApiError {
    let mut error = ApiError::with_code(status, message, &format!("interaction_{code}"));
    error.extra = Some(Box::new(json!({ "status": interaction_status })));
    error
}

/// `chatClearedAt` (upstream `z.iso.datetime().nullable().optional()`):
/// absent skips the check, explicit null pins the pre-clear NULL, a
/// string pins that instant. Plain `Option<Option<OffsetDateTime>>`
/// cannot tell absent from null under serde_json, hence this visitor.
fn deserialize_chat_cleared_at<'de, D>(
    deserializer: D,
) -> Result<Option<Option<OffsetDateTime>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct ChatClearedAtVisitor;

    impl<'de> serde::de::Visitor<'de> for ChatClearedAtVisitor {
        type Value = Option<Option<OffsetDateTime>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an RFC3339 timestamp or null")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(None))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Some(None))
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            let raw = String::deserialize(deserializer)?;
            let parsed =
                OffsetDateTime::parse(&raw, &time::format_description::well_known::Rfc3339)
                    .map_err(serde::de::Error::custom)?;
            Ok(Some(Some(parsed)))
        }
    }

    deserializer.deserialize_option(ChatClearedAtVisitor)
}

/// `POST /api/messages` body: upstream `messageInput.strict()`
/// (`audio-messages.ts`) field for field, plus the legacy Rust-only
/// `attachments: [{id}]` alias. The alias stays because
/// `phase4_runtime` (outside this slice's owned files) still sends
/// it; web payloads use `attachmentIds`. Unknown keys are a 400.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SubmitRequest {
    #[serde(default)]
    text: String,
    #[serde(default)]
    display_text: Option<String>,
    #[serde(default)]
    attachment_ids: Vec<Uuid>,
    #[serde(default)]
    attachments: Option<Value>,
    #[serde(default)]
    reply_to_message_id: Option<Uuid>,
    #[serde(default)]
    question_answer: Option<Value>,
    #[serde(default)]
    card_choice: Option<bool>,
    #[serde(default)]
    approval_answer: Option<ApprovalAnswerInput>,
    #[serde(default)]
    reply_quote: Option<String>,
    #[serde(default)]
    seen_message_id: Option<Uuid>,
    #[serde(default)]
    client_message_id: Option<Uuid>,
    #[serde(default)]
    thread_id: Option<Uuid>,
    #[serde(default, deserialize_with = "deserialize_chat_cleared_at")]
    chat_cleared_at: Option<Option<OffsetDateTime>>,
    #[serde(default)]
    verification_request_id: Option<Uuid>,
    #[serde(default)]
    bot_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ApprovalAnswerInput {
    approval_id: Uuid,
    approved: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct SubmitResponse {
    message_id: Uuid,
    turn_id: Uuid,
    thread_id: Uuid,
    /// Masked receipt text (upstream `messageText`): present only
    /// on the verification-accept path, never the submitted code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_text: Option<String>,
    /// Upstream `verificationStatus`
    /// (`pending|submitted|unavailable`): accept path only;
    /// a cancelled receipt folds to `unavailable` on the wire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verification_status: Option<String>,
}

// ---------------------------------------------------------------------------
// Verification accept (upstream chat-verification.ts `accept`), text
// route leg. A security code typed (or dictated onto this route) in
// answer to a waiting payment request is never stored, logged, or
// submitted as an ordinary message: it is matched to exactly one
// pending payment under the thread lock, stored only as masked
// placeholder text plus an HMAC fingerprint, and handed to
// `Payments::submit_code` outside the reserve transaction. Fail
// closed: an absent key store is a 503, never a plaintext fallthrough.
// ---------------------------------------------------------------------------

const VERIF_MASKED_TEXT: &str = "Security code sent securely.";
const VERIF_PENDING_TEXT: &str = "Security code received securely.";
const VERIF_CANCELLED_TEXT: &str = "Security code cancelled before sending.";
const VERIF_UNAVAILABLE_TEXT: &str = "Verification is temporarily unavailable. Try again.";
const VERIF_CODE_ONLY_TEXT: &str = "Send just the card's security code.";
const VERIF_NO_LONGER_AVAILABLE_TEXT: &str = "This verification request is no longer available.";
const VERIF_REQUEST_GONE_TEXT: &str =
    "This payment request is no longer available. Continue the task to request a new one.";

fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let hashed = Sha256::digest(key);
        block[..32].copy_from_slice(&hashed);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(message);
    let inner_hash = Sha256::digest(&inner);
    let mut outer: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).to_vec()
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn constant_time_eq(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..left.len() {
        diff |= left[i] ^ right[i];
    }
    diff == 0
}

/// Upstream fingerprint: HMAC over a derived key of the JSON tuple
/// `[ownerId, channel, clientMessageId, code]`, hex-encoded. Only
/// the fingerprint is ever persisted.
async fn verification_fingerprint(
    state: &AppState,
    client_message_key: &str,
    code: &str,
) -> Result<String, ApiError> {
    let Some(keys) = &state.vault_keys else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            VERIF_UNAVAILABLE_TEXT,
        ));
    };
    let key = keys
        .get_key()
        .await
        .map_err(|_| ApiError::new(StatusCode::SERVICE_UNAVAILABLE, VERIF_UNAVAILABLE_TEXT))?;
    let derived = hmac_sha256(&key, b"nod:chat-verification:fingerprint:v1");
    let payload = serde_json::to_string(&[
        state.owner_id.clone(),
        "web".to_string(),
        client_message_key.to_string(),
        code.to_string(),
    ])
    .map_err(|e| ApiError::internal("verification_fingerprint", e))?;
    Ok(hex_lower(&hmac_sha256(&derived, payload.as_bytes())))
}

#[derive(Debug, Clone, PartialEq)]
enum VerifGate {
    Ordinary,
    Code(String),
    /// Code-bearing text (wrapped, multilingual, or labeled) with
    /// no extractable bare code: held (409) while a payment waits,
    /// never submitted as ordinary chat in that state.
    Held,
}

fn code_like(text: &str) -> bool {
    let lower = text.to_lowercase();
    let has_keyword = [
        "security code",
        "code",
        "codigo",
        "código",
        "pin",
        "otp",
        "passcode",
        "verification",
        "cvv",
        "cvc",
    ]
    .iter()
    .any(|keyword| lower.contains(keyword));
    has_keyword
        && text
            .split(|c: char| !c.is_ascii_digit())
            .any(|run| (3..=8).contains(&run.len()))
}

fn verif_gate(text: &str) -> VerifGate {
    let labeled = payments::security_code_in(text);
    match payments::classify_verification_reply(text) {
        payments::VerificationReply::Code(code) => VerifGate::Code(labeled.unwrap_or(code)),
        payments::VerificationReply::Wrapped => labeled.map_or(VerifGate::Held, VerifGate::Code),
        payments::VerificationReply::Invalid | payments::VerificationReply::Ordinary => {
            match labeled {
                Some(code) => VerifGate::Code(code),
                None if code_like(text) => VerifGate::Held,
                None => VerifGate::Ordinary,
            }
        }
    }
}

/// Waiting-payment derivation (upstream `pending` +
/// `waitingTurnSql`): pending vault payments whose turn waits on
/// credentials in this thread/channel, not superseded by a newer
/// started turn. Caller supplies the LIMIT (2 at accept).
const VERIF_PENDING_SQL: &str = "SELECT p.id, p.turn_id FROM vault_payments p \
     JOIN turns u ON u.id = p.turn_id AND u.owner_id = p.owner_id \
     JOIN threads th ON th.id = p.thread_id AND th.owner_id = p.owner_id \
     WHERE p.owner_id = $1 AND p.status = 'pending' AND p.thread_id = $2 \
       AND th.archived_at IS NULL AND u.channel = 'web' \
       AND u.status = 'waiting' AND u.waiting_reason = 'credentials' \
       AND NOT EXISTS (SELECT 1 FROM turns newer WHERE newer.owner_id = u.owner_id \
         AND newer.session_id = u.session_id AND newer.id <> u.id \
         AND newer.started_at IS NOT NULL AND u.started_at IS NOT NULL \
         AND newer.started_at >= u.started_at) \
       AND ($3::uuid IS NULL OR p.id = $3) \
     ORDER BY u.created_at DESC LIMIT 2";

/// Recent-turn fallback derivation (upstream accept no-request
/// branch): the newest live turn in this thread, supersession-aware.
const VERIF_RECENT_TURN_SQL: &str = "SELECT u.channel FROM turns u \
     JOIN threads th ON th.id = u.thread_id AND th.owner_id = u.owner_id \
     WHERE u.owner_id = $1 AND u.thread_id = $2 AND th.archived_at IS NULL \
       AND u.status IN ('queued','running','waiting') \
       AND (u.created_at > now() - interval '10 minutes' \
            OR u.status IN ('queued','running')) \
       AND NOT EXISTS (SELECT 1 FROM turns newer WHERE newer.owner_id = u.owner_id \
         AND newer.session_id = u.session_id AND newer.id <> u.id \
         AND newer.source = 'user' AND newer.created_at >= u.created_at \
         AND newer.status IN ('queued','running','waiting')) \
     ORDER BY u.created_at DESC LIMIT 1";

#[allow(clippy::too_many_arguments)]
async fn verification_accept(
    state: &AppState,
    pool: &PgPool,
    text: &str,
    client_message_id: Option<Uuid>,
    thread_pin: Option<Uuid>,
    chat_cleared_at: Option<Option<OffsetDateTime>>,
    reply_to_message_id: Option<Uuid>,
    presented_id: Option<Uuid>,
    has_attachments: bool,
) -> Result<Option<SubmitResponse>, ApiError> {
    let Some(payments_service) = &state.payments else {
        // Unwired (no payments service): preserve the documented
        // stub behavior — a presented id 409s, anything else falls
        // through to ordinary submit.
        if presented_id.is_some() {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                VERIF_NO_LONGER_AVAILABLE_TEXT,
            ));
        }
        return Ok(None);
    };
    let gate = verif_gate(text);
    // Upstream accept gate: an explicit request id with anything
    // but an extractable code (or any attachment) holds the text.
    if presented_id.is_some() && (!matches!(gate, VerifGate::Code(_)) || has_attachments) {
        return Err(ApiError::new(StatusCode::CONFLICT, VERIF_CODE_ONLY_TEXT));
    }
    if gate == VerifGate::Ordinary && presented_id.is_none() {
        return Ok(None);
    }
    if matches!(gate, VerifGate::Code(_)) && has_attachments {
        return Err(ApiError::new(StatusCode::CONFLICT, VERIF_CODE_ONLY_TEXT));
    }
    let code = match &gate {
        VerifGate::Code(code) => Some(code.clone()),
        _ => None,
    };
    // Fetch the fingerprint key before taking the thread lock
    // (key verification may need a pool connection). Fail closed.
    let fingerprint = match &code {
        Some(code) => {
            let client_key = client_message_id
                .map(|id| id.to_string())
                .unwrap_or_default();
            Some(verification_fingerprint(state, &client_key, code).await?)
        }
        None => None,
    };
    let active_thread_id = thread::active_thread(pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("verification_thread", e))?;
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("verification_tx", e))?;
    thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("verification_lock", e))?;
    // Thread pin (upstream: conversation reset), exactly as on the
    // approval fast-path below.
    if thread_pin.is_some_and(|pinned| pinned != active_thread_id) {
        tx.rollback().await.ok();
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "This conversation has been reset.",
        ));
    }
    // chatClearedAt pin inside the lock, before any accept lookup.
    if let Some(expected_cleared) = chat_cleared_at {
        let current: (bool,) = sqlx::query_as(
            "SELECT chat_cleared_at IS NOT DISTINCT FROM $2::timestamptz \
             FROM threads WHERE id = $1 AND owner_id = $3",
        )
        .bind(active_thread_id)
        .bind(expected_cleared)
        .bind(&state.owner_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("verification_cleared", e))?;
        if !current.0 {
            tx.rollback().await.ok();
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "This message was cancelled when the chat was cleared.",
            ));
        }
    }
    // Idempotent replay (upstream previous-message dedup): a prior
    // verification submission under this clientMessageId returns
    // its stored receipt; a fingerprint mismatch is a conflict.
    // A prior ordinary message falls through to ordinary replay.
    if let Some(client_id) = client_message_id {
        let previous: Option<(String, Option<Uuid>, String, String, Option<Uuid>)> =
            sqlx::query_as(
                "SELECT s.status, m.turn_id, s.code_fingerprint, s.request_id, \
                 m.reply_to_message_id \
                 FROM messages m \
                 JOIN chat_verification_submissions s ON s.message_id = m.id \
                 WHERE m.id = $1 AND m.owner_id = $2",
            )
            .bind(client_id)
            .bind(&state.owner_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| ApiError::internal("verification_replay", e))?;
        if let Some((status, turn_id, stored_fingerprint, stored_request, stored_reply)) = previous
        {
            let fingerprint_ok = match &fingerprint {
                Some(fingerprint) => constant_time_eq(&stored_fingerprint, fingerprint),
                None => false,
            };
            let request_ok =
                presented_id.is_none_or(|presented| stored_request == presented.to_string());
            if !fingerprint_ok || !request_ok || stored_reply != reply_to_message_id {
                tx.rollback().await.ok();
                return Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "message ID is already in use",
                ));
            }
            tx.rollback().await.ok();
            let wire_status = match status.as_str() {
                "pending" => "pending",
                "submitted" => "submitted",
                _ => "unavailable",
            };
            let stored_text: (String,) = sqlx::query_as("SELECT text FROM messages WHERE id = $1")
                .bind(client_id)
                .fetch_one(pool)
                .await
                .map_err(|e| ApiError::internal("verification_replay_text", e))?;
            return Ok(Some(SubmitResponse {
                message_id: client_id,
                turn_id: turn_id.unwrap_or(active_thread_id),
                thread_id: active_thread_id,
                message_text: Some(stored_text.0),
                verification_status: Some(wire_status.to_string()),
            }));
        }
        let ordinary_previous: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM messages WHERE id = $1 AND owner_id = $2")
                .bind(client_id)
                .bind(&state.owner_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| ApiError::internal("verification_replay", e))?;
        if ordinary_previous.is_some() {
            tx.rollback().await.ok();
            return Ok(None);
        }
    }
    // Reply binding: a bound payment question constrains the
    // target; a dangling reply target never matches.
    let mut bound_request: Option<Uuid> = None;
    if let Some(reply_id) = reply_to_message_id {
        let bound: Option<(String,)> = sqlx::query_as(
            "SELECT q.request_id FROM chat_verification_questions q \
             JOIN messages m ON m.id = q.message_id \
             WHERE q.message_id = $1 AND m.owner_id = $2 AND m.thread_id = $3",
        )
        .bind(reply_id)
        .bind(&state.owner_id)
        .bind(active_thread_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("verification_binding", e))?;
        if let Some((request_id,)) = bound {
            bound_request = Uuid::parse_str(&request_id).ok();
        } else {
            let reply_exists: Option<(Uuid,)> = sqlx::query_as(
                "SELECT id FROM messages WHERE id = $1 AND owner_id = $2 AND thread_id = $3",
            )
            .bind(reply_id)
            .bind(&state.owner_id)
            .bind(active_thread_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| ApiError::internal("verification_reply", e))?;
            if reply_exists.is_none() {
                tx.rollback().await.ok();
                return Err(ApiError::new(StatusCode::CONFLICT, VERIF_REQUEST_GONE_TEXT));
            }
        }
    }
    if let (Some(presented), Some(bound)) = (presented_id, bound_request)
        && presented != bound
    {
        tx.rollback().await.ok();
        return Err(ApiError::new(StatusCode::CONFLICT, VERIF_REQUEST_GONE_TEXT));
    }
    let target_request = presented_id.or(bound_request);
    let pending: Vec<(Uuid, Uuid)> = sqlx::query_as(VERIF_PENDING_SQL)
        .bind(&state.owner_id)
        .bind(active_thread_id)
        .bind(target_request)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| ApiError::internal("verification_pending", e))?;
    if code.is_none() {
        // Held text: a waiting payment holds it (409); with
        // nothing waiting it is ordinary conversation.
        tx.rollback().await.ok();
        return if !pending.is_empty() || target_request.is_some() {
            Err(ApiError::new(StatusCode::CONFLICT, VERIF_CODE_ONLY_TEXT))
        } else {
            Ok(None)
        };
    }
    let code = code.unwrap();
    if pending.is_empty() {
        if target_request.is_some() {
            tx.rollback().await.ok();
            return Err(ApiError::new(StatusCode::CONFLICT, VERIF_REQUEST_GONE_TEXT));
        }
        let recent: Option<(String,)> = sqlx::query_as(VERIF_RECENT_TURN_SQL)
            .bind(&state.owner_id)
            .bind(active_thread_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| ApiError::internal("verification_recent", e))?;
        tx.rollback().await.ok();
        return match recent {
            Some((channel,)) if channel != "web" => Err(ApiError::new(
                StatusCode::CONFLICT,
                "Open the secure payment link in Nod. Nod did not use this code.",
            )),
            Some(_) => Err(ApiError::new(StatusCode::CONFLICT, VERIF_CODE_ONLY_TEXT)),
            None => Ok(None),
        };
    }
    if pending.len() > 1 {
        tx.rollback().await.ok();
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "More than one payment needs a security code. Reply to the payment request you want to complete.",
        ));
    }
    let (payment_id, payment_turn_id) = pending[0];
    let fingerprint = fingerprint.unwrap_or_default();
    let message_id = client_message_id.unwrap_or_else(Uuid::new_v4);
    sqlx::query(
        "INSERT INTO messages(id, owner_id, role, text, display_text, thread_id, \
         turn_id, attachments, reply_to_message_id) \
         VALUES($1, $2, 'user', $3, $4, $5, $6, '[]'::jsonb, $7)",
    )
    .bind(message_id)
    .bind(&state.owner_id)
    .bind(VERIF_PENDING_TEXT)
    .bind(VERIF_PENDING_TEXT)
    .bind(active_thread_id)
    .bind(payment_turn_id)
    .bind(reply_to_message_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| ApiError::internal("verification_insert", e))?;
    sqlx::query(
        "INSERT INTO chat_verification_submissions(message_id, request_id, status, code_fingerprint) \
         VALUES($1, $2, 'pending', $3)",
    )
    .bind(message_id)
    .bind(payment_id.to_string())
    .bind(&fingerprint)
    .execute(&mut *tx)
    .await
    .map_err(|e| ApiError::internal("verification_submission", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("verification_commit", e))?;
    state.events.refresh();
    // Payment entry runs outside the reserve transaction exactly
    // once (Payments claims the pending payment atomically).
    let pre_cancelled = state.shutdown_token.is_cancelled();
    let outcome = if pre_cancelled {
        None
    } else {
        payments_service
            .submit_code(payment_turn_id, &code, payment_id, &|| {
                state.shutdown_token.is_cancelled()
            })
            .await
            .ok()
    };
    let (wire_status, stored_status, final_text) = match outcome {
        Some(outcome) if outcome.status == "submitted" && !outcome.not_entered => {
            ("submitted", "submitted", VERIF_MASKED_TEXT)
        }
        Some(outcome) if outcome.not_entered => ("unavailable", "cancelled", VERIF_CANCELLED_TEXT),
        _ if pre_cancelled => ("unavailable", "cancelled", VERIF_CANCELLED_TEXT),
        _ => ("unavailable", "unavailable", VERIF_MASKED_TEXT),
    };
    sqlx::query("UPDATE chat_verification_submissions SET status = $1 WHERE message_id = $2")
        .bind(stored_status)
        .bind(message_id)
        .execute(pool)
        .await
        .map_err(|e| ApiError::internal("verification_status", e))?;
    sqlx::query("UPDATE messages SET text = $1, display_text = $1 WHERE id = $2")
        .bind(final_text)
        .bind(message_id)
        .execute(pool)
        .await
        .map_err(|e| ApiError::internal("verification_text", e))?;
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Some(SubmitResponse {
        message_id,
        turn_id: payment_turn_id,
        thread_id: active_thread_id,
        message_text: Some(final_text.to_string()),
        verification_status: Some(wire_status.to_string()),
    }))
}

async fn submit_message(
    State(state): State<AppState>,
    body: Result<Json<SubmitRequest>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<SubmitResponse> {
    let Json(body) =
        body.map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid message."))?;
    // Upstream whitespace-only text collapses to empty (`messageInput`
    // transform); other text is stored exactly as sent.
    let text = if body.text.trim().is_empty() {
        String::new()
    } else {
        body.text.clone()
    };
    if body.card_choice == Some(false) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid card choice.",
        ));
    }
    if body
        .reply_quote
        .as_deref()
        .is_some_and(|quote| quote.chars().count() > 4000)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Reply quote is too long.",
        ));
    }
    // Upstream schema bounds (audio-messages.ts messageInput):
    // text at most 100,000 UTF-16 units (pre-transform length),
    // displayText at most 1,000,000.
    if body.text.encode_utf16().count() > 100_000 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "This message is over the 100,000-character limit. Shorten it or attach the content as a file.",
        ));
    }
    if body
        .display_text
        .as_deref()
        .is_some_and(|text| text.encode_utf16().count() > 1_000_000)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Display text is too long.",
        ));
    }
    // Bot chats have no `/clear` (upstream app.ts): clearing resets
    // only the main Nod conversation.
    if body.bot_id.is_some() && text.trim() == "/clear" {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "/clear works in Nod’s chat only.",
        ));
    }
    if text.contains('\0')
        || body
            .display_text
            .as_deref()
            .is_some_and(|text| text.contains('\0'))
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Message text must not contain a null character.",
        ));
    }
    // Web `attachmentIds` (uuid strings) plus the legacy Rust-only
    // `attachments: [{id}]` alias, merged and de-duplicated.
    let mut requested_attachment_ids: Vec<Uuid> = Vec::new();
    for id in &body.attachment_ids {
        if !requested_attachment_ids.contains(id) {
            requested_attachment_ids.push(*id);
        }
    }
    match &body.attachments {
        None | Some(Value::Null) => {}
        Some(Value::Array(items)) => {
            for item in items {
                let Some(raw_id) = item
                    .as_object()
                    .and_then(|obj| obj.get("id"))
                    .and_then(Value::as_str)
                else {
                    return Err(ApiError::new(
                        StatusCode::BAD_REQUEST,
                        "Invalid attachment.",
                    ));
                };
                let id = Uuid::parse_str(raw_id)
                    .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid attachment."))?;
                if !requested_attachment_ids.contains(&id) {
                    requested_attachment_ids.push(id);
                }
            }
        }
        Some(_) => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "Invalid attachments.",
            ));
        }
    }
    if requested_attachment_ids.len() > 20 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Attach at most 20 files per message.",
        ));
    }
    let pool = state.require_pool()?.clone();
    // A `botId` submit must name an active bot (upstream thread
    // intake). Bot session routing lands in slice 6F; the contract
    // and validation live here.
    if let Some(bot_id) = body.bot_id
        && !bots::active_bot(&pool, &state.owner_id, bot_id)
            .await
            .map_err(|e| ApiError::internal("submit_bot", e))?
    {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "This bot was removed.",
        ));
    }
    let has_attachments = !requested_attachment_ids.is_empty();
    // Upstream messageInput refinements (app.ts POST /api/messages):
    // content presence, then the answer-kind mutual exclusions.
    if text.is_empty() && !has_attachments {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid message."));
    }
    if body.question_answer.is_some()
        && (body.reply_to_message_id.is_none() || body.verification_request_id.is_some())
    {
        return Err(ApiError::new(StatusCode::BAD_REQUEST, "Invalid message."));
    }
    if body.approval_answer.is_some()
        && (body.reply_to_message_id.is_none()
            || body.question_answer.is_some()
            || body.verification_request_id.is_some()
            || has_attachments)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Answer the approval with the button you chose.",
        ));
    }
    if body.card_choice == Some(true)
        && (body.reply_to_message_id.is_none()
            || body.question_answer.is_some()
            || body.approval_answer.is_some()
            || body.verification_request_id.is_some()
            || has_attachments)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid card choice.",
        ));
    }
    // Verification acceptance (upstream `verification.accept`):
    // a code matched to exactly one waiting payment answers with
    // the masked receipt; a presented id with no match 409s and
    // never submits as ordinary chat. Skipped for bot chats, for
    // approval answers, and for non-custom question answers
    // (upstream app.ts); a custom (`custom:true`) question answer
    // IS screened. The mutual-exclusion refinements above already
    // 400 any presented id combined with an answer kind.
    let question_is_custom = body
        .question_answer
        .as_ref()
        .is_some_and(|value| value.get("custom") == Some(&Value::Bool(true)));
    let skip_verification_accept = body.bot_id.is_some()
        || body.approval_answer.is_some()
        || (body.question_answer.is_some() && !question_is_custom);
    if skip_verification_accept {
        if body.verification_request_id.is_some() {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                VERIF_NO_LONGER_AVAILABLE_TEXT,
            ));
        }
    } else if let Some(receipt) = verification_accept(
        &state,
        &pool,
        &text,
        body.client_message_id,
        body.thread_id,
        body.chat_cleared_at,
        body.reply_to_message_id,
        body.verification_request_id,
        has_attachments,
    )
    .await?
    {
        return Ok(Json(receipt));
    }

    // Approval-answer precedence (upstream thread.ts): questionAnswer
    // > clicked approvalAnswer > precomputed > plain-chat classifier.
    if let Some(service) = &state.approvals
        && body.question_answer.is_none()
        && body.verification_request_id.is_none()
    {
        let active_thread_id = thread::active_thread(&pool, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("submit_thread", e))?;
        // A pinned `threadId` naming another conversation skips the
        // approval fast-path; the main submit then answers 409.
        let pinned_elsewhere = body
            .thread_id
            .is_some_and(|thread_id| thread_id != active_thread_id);
        let mut input = approvals::ChatAnswerInput {
            text: text.clone(),
            display_text: body.display_text.clone(),
            channel: "web".to_string(),
            thread_id: active_thread_id,
            reply_to_message_id: body.reply_to_message_id,
            seen_message_id: body.seen_message_id,
            bot_id: body.bot_id,
            client_message_id: body.client_message_id,
            source_id: None,
            has_attachments,
            answer: None,
            clicked: false,
        };
        if let Some(clicked) = &body.approval_answer {
            input.answer = Some(approvals::AnswerSelection {
                approval_id: clicked.approval_id,
                approved: Some(clicked.approved),
            });
            input.clicked = true;
        } else if let Some(classified) = service
            .answer_chat(&input)
            .await
            .map_err(|e| ApiError::internal("approval_answer", e))?
        {
            input.answer = Some(classified);
        }
        if input.answer.is_some() && !pinned_elsewhere {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| ApiError::internal("submit_tx", e))?;
            thread::lock_thread(&mut tx, &state.owner_id)
                .await
                .map_err(|e| ApiError::internal("submit_lock", e))?;
            // Upstream messageIntakeSignal: a stale chatClearedAt
            // 409s before approval acceptance, on this fast path
            // exactly as on the main submit path (thread.rs pin).
            if let Some(expected_cleared) = body.chat_cleared_at {
                let current: (bool,) = sqlx::query_as(
                    "SELECT chat_cleared_at IS NOT DISTINCT FROM $2::timestamptz \
                     FROM threads WHERE id = $1 AND owner_id = $3",
                )
                .bind(active_thread_id)
                .bind(expected_cleared)
                .bind(&state.owner_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| ApiError::internal("submit_cleared", e))?;
                if !current.0 {
                    tx.rollback().await.ok();
                    return Err(ApiError::new(
                        StatusCode::CONFLICT,
                        "This message was cancelled when the chat was cleared.",
                    ));
                }
            }
            let accepted = service
                .accept_chat(&mut tx, &input)
                .await
                .map_err(|e| ApiError::internal("approval_accept", e))?;
            match accepted {
                Some(approvals::AcceptOutcome::Confirmed {
                    turn_id,
                    message_id,
                }) => {
                    tx.commit()
                        .await
                        .map_err(|e| ApiError::internal("submit_commit", e))?;
                    state.events.refresh();
                    state.wake.notify_waiters();
                    return Ok(Json(SubmitResponse {
                        message_id,
                        turn_id,
                        thread_id: active_thread_id,
                        message_text: None,
                        verification_status: None,
                    }));
                }
                Some(approvals::AcceptOutcome::Waiting { .. }) | None => {
                    tx.rollback().await.ok();
                    if body.approval_answer.is_some() {
                        return Err(ApiError::with_code(
                            StatusCode::CONFLICT,
                            "This approval is no longer waiting for an answer.",
                            "approval_unavailable",
                        ));
                    }
                }
            }
        }
    }

    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("submit_tx", e))?;
    let mut resolved_attachments = Vec::with_capacity(requested_attachment_ids.len());
    if !requested_attachment_ids.is_empty() {
        thread::lock_thread(&mut tx, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("submit_lock", e))?;
        let active_thread_id = thread::active_thread_tx(&mut tx, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("submit_thread", e))?;
        let rows = sqlx::query(
            "SELECT * FROM artifacts WHERE owner_id = $1 AND id = ANY($2) \
             AND deleting_at IS NULL AND (expires_at IS NULL OR expires_at > now()) \
             AND (thread_id IS NULL OR thread_id = $3) FOR UPDATE",
        )
        .bind(&state.owner_id)
        .bind(&requested_attachment_ids)
        .bind(active_thread_id)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("submit_attachments", e))?;
        if rows.len() != requested_attachment_ids.len() {
            tx.rollback().await.ok();
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "An attachment is unavailable.",
            ));
        }
        for want_id in &requested_attachment_ids {
            let row = rows
                .iter()
                .map(artifacts::ArtifactRow::from_pgrow)
                .find(|row| row.id == *want_id)
                .ok_or_else(|| {
                    ApiError::new(StatusCode::CONFLICT, "An attachment is unavailable.")
                })?;
            resolved_attachments.push(
                serde_json::to_value(artifacts::artifact_view(&row))
                    .map_err(|e| ApiError::internal("submit_attachment_json", e))?,
            );
        }
    }

    let options = thread::SubmitUserMessageOptions {
        client_message_id: body.client_message_id,
        thread_id: body.thread_id,
        chat_cleared_at: body.chat_cleared_at,
        channel: Some("web".to_string()),
        display_text: body.display_text.clone(),
        reply_to_message_id: body.reply_to_message_id,
        reply_quote: body.reply_quote.clone(),
        seen_message_id: body.seen_message_id,
        question_answer: body.question_answer.clone(),
        card_choice: body.card_choice.unwrap_or(false),
        attachments: resolved_attachments,
        bot_id: body.bot_id,
        ..thread::SubmitUserMessageOptions::default()
    };
    let outcome = thread::submit_user_message_on_conn(
        tx.as_mut(),
        &state.owner_id,
        &text,
        &options,
        state.burst_coalesce_ms,
    )
    .await
    .map_err(|error| match error {
        thread::IntakeError::Conflict(message) => ApiError::new(StatusCode::CONFLICT, &message),
        thread::IntakeError::BadRequest(message) => {
            ApiError::new(StatusCode::BAD_REQUEST, &message)
        }
        thread::IntakeError::Db(db_error) => ApiError::internal("submit_user_message", db_error),
    })?;
    if outcome.inserted && !requested_attachment_ids.is_empty() {
        sqlx::query(
            "UPDATE artifacts SET thread_id = $1, expires_at = NULL \
             WHERE owner_id = $2 AND id = ANY($3) AND deleting_at IS NULL \
               AND (thread_id IS NULL OR thread_id = $1)",
        )
        .bind(outcome.thread_id)
        .bind(&state.owner_id)
        .bind(&requested_attachment_ids)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("submit_retain_attachments", e))?;
    }
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("submit_commit", e))?;
    // Ordinary submit closes other sessions' open questions
    // (upstream confirmAction.close on the live path).
    if let Some(service) = &state.approvals {
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| ApiError::internal("close_tx", e))?;
        if let Err(error) = service
            .close_session_questions(&mut tx, outcome.thread_id, outcome.turn_id)
            .await
        {
            tracing::error!(event = "approval_close_failed", error = %error, "close session questions failed");
            tx.rollback().await.ok();
        } else {
            tx.commit()
                .await
                .map_err(|e| ApiError::internal("close_commit", e))?;
        }
    }
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Json(SubmitResponse {
        message_id: outcome.message_id,
        turn_id: outcome.turn_id,
        thread_id: outcome.thread_id,
        message_text: None,
        verification_status: None,
    }))
}

async fn dismiss_message(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
    _: EmptyOrEmptyObject,
) -> Result<Json<Value>, ApiError> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid message id."))?;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("dismiss_tx", e))?;
    thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("dismiss_lock", e))?;
    let thread_id: Option<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM threads WHERE owner_id=$1 AND archived_at IS NULL ORDER BY created_at LIMIT 1",
    )
    .bind(&state.owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_thread", e))?;
    let Some((thread_id,)) = thread_id else {
        return Err(ApiError::with_code(
            StatusCode::NOT_FOUND,
            "Question not found.",
            "question_not_found",
        ));
    };
    let found: Option<(Option<Uuid>, bool)> = sqlx::query_as(
        "SELECT u.session_id, (u.status='waiting' AND u.waiting_reason='question' \
          AND m.id=(SELECT q.id FROM messages q WHERE q.turn_id=u.id AND q.owner_id=u.owner_id AND q.role='assistant' ORDER BY q.created_at DESC,q.id DESC LIMIT 1)) AS pending \
         FROM messages m LEFT JOIN turns u ON u.id=m.turn_id AND u.owner_id=m.owner_id \
         WHERE m.id=$1 AND m.owner_id=$2 AND m.thread_id=$3 AND m.role='assistant' AND m.answer_choices IS NOT NULL",
    )
    .bind(id)
    .bind(&state.owner_id)
    .bind(thread_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_read", e))?;
    let Some((session_id, pending)) = found else {
        return Err(ApiError::with_code(
            StatusCode::NOT_FOUND,
            "Question not found.",
            "question_not_found",
        ));
    };
    let (Some(session_id), true) = (session_id, pending) else {
        return Err(ApiError::with_code(
            StatusCode::CONFLICT,
            "This question is no longer open.",
            "question_unavailable",
        ));
    };
    sqlx::query(
        "UPDATE card_interactions SET status='cancelled',updated_at=now() WHERE message_id=$1 AND owner_id=$2 AND status='open'",
    )
    .bind(id)
    .bind(&state.owner_id)
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_cards", e))?;
    let dismissed_turns: Vec<(Uuid, Option<String>)> = sqlx::query_as(
        "UPDATE turns SET status='cancelled',finished_at=now(),fence_token=fence_token+1 \
         WHERE owner_id=$1 AND session_id=$2 AND status='waiting' \
         RETURNING id, waiting_reason",
    )
    .bind(&state.owner_id)
    .bind(session_id)
    .fetch_all(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_cancel", e))?;
    thread::record_dismissed_turns(tx.as_mut(), &state.owner_id, session_id, &dismissed_turns)
        .await
        .map_err(|e| ApiError::internal("dismiss_record", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("dismiss_commit", e))?;
    state.events.refresh();
    Ok(Json(json!({ "messageId": id, "status": "cancelled" })))
}

async fn dismiss_interaction(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
    _: EmptyOrEmptyObject,
) -> Result<Json<Value>, ApiError> {
    let not_found = || {
        ApiError::with_code(
            StatusCode::NOT_FOUND,
            "Interaction not found.",
            "interaction_not_found",
        )
    };
    let id = Uuid::parse_str(&raw_id).map_err(|_| not_found())?;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("dismiss_tx", e))?;
    thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("dismiss_lock", e))?;
    let status: Option<String> = sqlx::query_scalar(
        "SELECT status FROM card_interactions WHERE id=$1 AND owner_id=$2 FOR UPDATE",
    )
    .bind(id)
    .bind(&state.owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_read", e))?;
    let Some(status) = status else {
        return Err(not_found());
    };
    if status != "cancelled" && status != "open" {
        return Err(ApiError::with_code(
            StatusCode::CONFLICT,
            "This card is no longer open.",
            "interaction_closed",
        ));
    }
    if status == "open" {
        sqlx::query(
            "UPDATE card_interactions SET status='cancelled',updated_at=now() WHERE id=$1 AND owner_id=$2",
        )
        .bind(id)
        .bind(&state.owner_id)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("dismiss_update", e))?;
    }
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("dismiss_commit", e))?;
    state.events.refresh();
    Ok(Json(json!({
        "interactionId": id,
        "status": "cancelled",
        "alreadyCancelled": status == "cancelled",
    })))
}

/// `POST /api/thread/stop` body (upstream app.ts, slice 6E):
/// `{botId?, all?: true}` strict; empty body stops the main chat.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StopRequest {
    #[serde(default)]
    bot_id: Option<Uuid>,
    #[serde(default)]
    all: Option<bool>,
}

async fn stop_chat(
    State(state): State<AppState>,
    body: Result<Option<Json<StopRequest>>, axum::extract::rejection::JsonRejection>,
) -> ApiResult<Value> {
    let scope = body
        .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid request body."))?
        .map(|Json(request)| request)
        .unwrap_or(StopRequest {
            bot_id: None,
            all: None,
        });
    if scope.all == Some(false) {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Invalid request body.",
        ));
    }
    let pool = state.require_pool()?.clone();
    let cancelled = if let Some(bot_id) = scope.bot_id {
        if !bots::active_bot(&pool, &state.owner_id, bot_id)
            .await
            .map_err(|e| ApiError::internal("stop_bot", e))?
        {
            return Err(ApiError::new(
                StatusCode::NOT_FOUND,
                "This bot was removed.",
            ));
        }
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| ApiError::internal("stop_bot_tx", e))?;
        thread::lock_thread(&mut tx, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("stop_bot_lock", e))?;
        let ids: Vec<Uuid> = sqlx::query_scalar(
            "UPDATE turns SET status='cancelled',finished_at=now(),lease_expires_at=NULL,\
             fence_token=fence_token+1 \
             WHERE owner_id=$1 AND bot_id=$2 AND status IN ('queued','running','waiting') \
             RETURNING id",
        )
        .bind(&state.owner_id)
        .bind(bot_id)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("stop_bot_cancel", e))?;
        thread::record_cancelled_turns(tx.as_mut(), &state.owner_id, &ids)
            .await
            .map_err(|e| ApiError::internal("stop_bot_record", e))?;
        tx.commit()
            .await
            .map_err(|e| ApiError::internal("stop_bot_commit", e))?;
        if let Some(registry) = &state.turn_registry {
            for turn_id in &ids {
                registry.cancel(*turn_id);
            }
        }
        ids.len() as u64
    } else if scope.all == Some(true) {
        thread::stop_thread_scoped(
            &pool,
            &state.owner_id,
            None,
            true,
            state.turn_registry.as_deref(),
        )
        .await
        .map_err(|e| ApiError::internal("stop_thread_all", e))?
    } else {
        // DB cancel plus registry abort in the same operation (plan
        // §2.2 item 4): the fence bump fences the executor out, the
        // token cancel stops its in-flight model call. Scoped to
        // the main chat only (upstream `stopThread` default scope).
        thread::stop_thread_with_registry(&pool, &state.owner_id, state.turn_registry.as_deref())
            .await
            .map_err(|e| ApiError::internal("stop_thread", e))?
    };
    state.events.refresh();
    Ok(Json(json!({ "cancelled": cancelled })))
}

/// SSE forwarding stream: immediate `refresh`, then owner-filtered
/// bus events. Lagged receivers skip missed events (clients re-read
/// saved state on refresh, exactly like upstream).
struct EventStream {
    receiver: tokio::sync::mpsc::Receiver<events::ServerEvent>,
    owner_id: String,
    send_immediate: bool,
    /// Resolves when the shared server shutdown token is cancelled
    /// (Plan 03 slice 3A); polled in `poll_next` so cancelling the
    /// token wakes and ends this stream immediately.
    shutdown: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
}

impl tokio_stream::Stream for EventStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        // Shutdown race (Plan 03 slice 3A): poll the token future
        // first so its waker is registered alongside the receiver;
        // a cancel wakes this stream and ends it immediately.
        if self.shutdown.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(None);
        }
        if self.send_immediate {
            self.send_immediate = false;
            return std::task::Poll::Ready(Some(Ok(Event::default().event("refresh").data(""))));
        }
        loop {
            match self.receiver.poll_recv(cx) {
                std::task::Poll::Ready(Some(event)) => {
                    if let Some(name) = event.forward_name(&self.owner_id) {
                        // Delta events carry their bot chat tag
                        // (upstream app.ts `botId` spread).
                        let data = events::delta_data(event.delta_bot_id());
                        return std::task::Poll::Ready(Some(Ok(Event::default()
                            .event(name)
                            .data(data))));
                    }
                    // Dropped by the forwarding filter: keep polling.
                }
                std::task::Poll::Ready(None) => return std::task::Poll::Ready(None),
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }
}

async fn events_stream(
    State(state): State<AppState>,
) -> Sse<axum::response::sse::KeepAliveStream<EventStream>> {
    let shutdown_token = state.shutdown_token.clone();
    Sse::new(EventStream {
        receiver: state.events.subscribe(),
        owner_id: state.owner_id.clone(),
        send_immediate: true,
        shutdown: Box::pin(async move { shutdown_token.cancelled().await }),
    })
    .keep_alive(
        KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text("keepalive"),
    )
}

async fn api_not_found() -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "Route not found." })),
    )
}

pub fn router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/api/configuration", get(configuration))
        .route("/api/access", axum::routing::post(access_exchange))
        .route("/api/privacy", get(privacy))
        .route("/api/session", get(account::session))
        .route(
            "/api/account/model-setup",
            axum::routing::post(account::model_setup),
        )
        .route("/api/account", axum::routing::patch(account::patch_account))
        .route(
            "/api/account/survey-seen",
            axum::routing::post(account::survey_seen),
        )
        .route(
            "/api/account/welcome",
            axum::routing::post(account::welcome),
        )
        .route(
            "/api/preferences",
            get(account::get_preferences).patch(account::patch_preferences),
        )
        .route(
            "/api/onboarding/profile",
            axum::routing::post(account::onboarding_profile),
        )
        .route(
            "/api/onboarding/suggestions",
            axum::routing::post(onboarding_suggestions::suggestions_handler),
        )
        .route("/api/channels", get(channels::channels_handler))
        .route(
            "/api/phone-offer",
            axum::routing::post(account::phone_offer),
        )
        .route(
            "/api/sleep-notice",
            get(account::sleep_notice).post(account::sleep_notice_post),
        )
        .route(
            "/api/sleep-notice/seen",
            axum::routing::post(account::sleep_notice_seen),
        )
        .route("/api/desktop/status", get(desktop_status))
        .route(
            "/api/onboarding/updates-email",
            axum::routing::post(account::updates_email),
        )
        .route(
            "/api/computer-use",
            get(account::computer_use_status).patch(account::computer_use_patch),
        )
        .route(
            "/api/computer-use/permission",
            axum::routing::post(account::computer_use_permission),
        )
        .route(
            "/api/computer-use/keep-out",
            axum::routing::delete(account::computer_use_keep_out_delete),
        )
        .route(
            "/api/local-files/keep-out",
            get(account::local_files_keep_out_get).delete(account::local_files_keep_out_delete),
        )
        .route("/api/state", get(chat_state))
        .route("/api/bots", axum::routing::post(bots::create_bot_handler))
        .route(
            "/api/bots/{id}",
            axum::routing::patch(bots::update_bot_handler).delete(bots::remove_bot_handler),
        )
        .route("/api/bots/{id}/messages", get(bots::bot_messages))
        .route("/api/messages", get(list_messages))
        .route("/api/messages/search", get(search_messages))
        .route("/api/messages/around/{id}", get(around_message))
        .route("/api/prepared/{id}", get(prepared_issue))
        .route(
            "/api/messages/{id}/reaction",
            axum::routing::post(react_to_message),
        )
        .route("/api/messages/{id}/pass", axum::routing::post(pass_message))
        .route(
            "/api/conversation/reset",
            axum::routing::post(reset_conversation),
        )
        .route(
            "/api/conversation/restart-context",
            axum::routing::post(restart_context),
        )
        .route(
            "/api/interactions/{id}/select",
            axum::routing::post(select_interaction),
        )
        .route("/api/uploads", axum::routing::post(artifacts::upload))
        .route("/api/uploads/renew", axum::routing::post(artifacts::renew))
        .route("/api/thread/stop", axum::routing::post(stop_chat))
        .route(
            "/api/artifacts/upload",
            axum::routing::post(artifacts::upload),
        )
        .route(
            "/api/artifacts/renew",
            axum::routing::post(artifacts::renew),
        )
        .route("/api/artifacts", get(artifacts::list))
        .route("/api/artifacts/{id}/versions", get(artifacts::versions))
        .route("/api/artifacts/{id}/metadata", get(artifacts::metadata))
        .route(
            "/api/artifacts/{id}",
            get(artifacts::download).delete(artifacts::remove),
        )
        .route("/api/events", get(events_stream))
        .route(
            "/api/messages/{id}/dismiss",
            axum::routing::post(dismiss_message),
        )
        .route(
            "/api/interactions/{id}/dismiss",
            axum::routing::post(dismiss_interaction),
        )
        .route("/api/trust", get(ledger::trust_handler))
        .route("/api/trust/entries", get(ledger::entries_handler))
        .route("/api/trust/entries/{id}/steps", get(ledger::steps_handler))
        .route("/api/trust/commands/{id}", get(ledger::command_handler))
        .route(
            "/api/trust/limit",
            axum::routing::put(ledger::set_limit_handler),
        )
        .route("/api/trust/export", get(ledger::export_handler))
        .route("/api/usage/work", get(ledger::work_usage_handler))
        .route("/api/{*path}", axum::routing::any(api_not_found))
        .merge(schedules::routes())
        .merge(tasks::routes())
        .merge(schedule_ideas::routes())
        .merge(models::routes())
        .merge(payments::routes())
        .merge(browser_handoff::routes())
        .merge(memory::routes())
        .merge(learned_skills::routes())
        .merge(added_skills::routes())
        .merge(feedback::routes())
        .merge(traces::routes())
        .merge(channel_settings::routes())
        .merge(integrations::routes())
        .merge(speech::routes())
        .merge(
            Router::new()
                .route(
                    "/api/vault",
                    get(vault::list_handler).post(vault::create_handler),
                )
                .route(
                    "/api/vault/import",
                    axum::routing::post(vault::import_handler),
                )
                .route(
                    "/api/vault/{id}",
                    axum::routing::patch(vault::update_handler).delete(vault::delete_handler),
                )
                .route(
                    "/api/vault/{id}/details",
                    axum::routing::post(vault::details_handler),
                )
                .route(
                    "/api/vault/{id}/password",
                    axum::routing::post(vault::password_handler),
                )
                .route(
                    "/api/vault/{id}/card-number",
                    axum::routing::post(vault::card_number_handler),
                )
                .route("/api/vault/activity", get(vault_use::activity_handler))
                .route("/api/vault/{id}/icon", get(vault::icon_handler))
                .route(
                    "/api/link-preview/opened",
                    axum::routing::post(link_previews::opened_handler),
                )
                .route_layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access::require_auth,
        ));
    // Tagged-route rate limit (upstream route config 120/min) sits
    // inside auth on this sub-router: auth outermost, as upstream
    // onRequest runs before per-route limits.
    let submit_route = Router::new()
        .merge(speech::audio_routes())
        .route("/api/messages", axum::routing::post(submit_message))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access::rate_limit_messages,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access::require_auth,
        ));
    let protected = protected
        .merge(submit_route)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            analytics::route_capture_middleware,
        ));
    Router::new()
        .route("/api/health", get(health))
        .merge(integrations::webhook_routes(&state))
        .merge(channels::webhook_routes())
        .merge(if state.integration_browser.is_some() {
            integration_browser::routes()
        } else {
            Router::new()
        })
        .merge(protected)
        .fallback_service(web::web_router(state.web_root.clone()))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, Query, State};

    fn test_profile(name: &str) -> bots::BotProfile {
        bots::BotProfile {
            name: name.to_string(),
            job: String::new(),
            instructions: String::new(),
            greeting: String::new(),
            avatar: None,
            model: Some(models::Selection {
                connection_id: Uuid::new_v4(),
                model_id: "test-model".to_string(),
                effort: "high".to_string(),
            }),
        }
    }

    /// `ApiError` has no `Debug` impl, so test unwraps go through
    /// this panic with the wire message and code instead.
    fn ok<T>(result: Result<T, ApiError>, what: &str) -> T {
        match result {
            Ok(value) => value,
            Err(error) => panic!("{what} failed: {} code={:?}", error.message(), error.code),
        }
    }

    fn pass_presentation(bot_id: Uuid, body: &str) -> Value {
        json!({
            "version": 1,
            "type": "pass",
            "title": "Draft hand-off",
            "sources": [],
            "botId": bot_id,
            "body": body,
        })
    }

    /// Upstream `eb8d0dd5` e2e pass flow, ported to direct handler
    /// calls (the Rust suite has no live-model e2e harness): insert
    /// asserts reject self/unknown targets, one click sends the
    /// body into the target chat exactly once, replays report
    /// `alreadySent`, a waiting target refuses with 409, and
    /// archived source/target bots answer the documented 404s.
    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn pass_card_sends_once_and_refuses_while_target_waits() {
        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("bot-pass-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();

        // The pass route refuses with `model_required` until a chat
        // model is ready (upstream `llmReady`); seed a connected
        // test model the way phase1 does so the effective
        // configuration reports ready.
        let keys = Arc::new(crate::vault::CheckedKeyStore::new(
            Arc::new(crate::vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
            }),
            pool.clone(),
            owner.clone(),
        ));
        let models_service = Arc::new(models::Models::new(
            pool.clone(),
            owner.clone(),
            Some(keys.clone()),
            crate::events::EventBus::new(),
            false,
            "http://127.0.0.1:8080".to_string(),
        ));
        models_service.initialize().await.unwrap();
        let connection_id = Uuid::new_v4();
        let definitions = json!([{
            "choice": {"id":"gpt-test","name":"GPT Test","efforts":["low","medium","high"],"images":true},
            "spec": {"provider":"openai","api":"openai-responses","baseUrl":"https://api.openai.com/v1","cost":{"input":2.5,"output":15,"cacheRead":0.25,"cacheWrite":3}}
        }]);
        sqlx::query(
            "INSERT INTO model_connections(id,owner_id,provider,method,label,status,models,managed) \
             VALUES($1,$2,'openai','api_key','OpenAI','connected',$3,false)",
        )
        .bind(connection_id)
        .bind(&owner)
        .bind(definitions)
        .execute(&pool)
        .await
        .unwrap();
        crate::vault::grant_put(
            &pool,
            &keys,
            &owner,
            &connection_id.to_string(),
            &json!({"type":"api_key","key":"[REDACTED]"}).to_string(),
        )
        .await
        .unwrap();
        models_service.reload().await.unwrap();
        models_service
            .select(&json!({
                "connectionId": connection_id.to_string(),
                "modelId": "gpt-test",
                "effort": "high",
            }))
            .await
            .unwrap();

        let mut state = AppState::new(
            Some(pool.clone()),
            Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.owner_id = owner.clone();
        state.models = Some(models_service);

        let mut conn = pool.acquire().await.unwrap();
        let penny = bots::create_bot(&mut conn, &owner, &test_profile("Penny"))
            .await
            .unwrap();
        let ivy = bots::create_bot(&mut conn, &owner, &test_profile("Ivy"))
            .await
            .unwrap();
        let thread_id = thread::active_thread_on_conn(&mut conn, &owner)
            .await
            .unwrap();

        // Insert-time target asserts on a running Ivy turn.
        let ivy_turn = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,bot_id) \
             VALUES($1,$2,$3,$4,'user','','running',$4)",
        )
        .bind(ivy_turn)
        .bind(&owner)
        .bind(thread_id)
        .bind(ivy)
        .execute(&mut *conn)
        .await
        .unwrap();
        let turn_ref = crate::tasks::TurnRef {
            thread_id,
            turn_id: ivy_turn,
            task_message_id: None,
        };
        let self_pass = thread::insert_assistant_message_full_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "Draft below.",
            None,
            Some(&pass_presentation(ivy, "nope")),
            &[],
            None,
        )
        .await;
        assert!(
            matches!(&self_pass, Err(thread::IntakeError::BadRequest(message)) if message.contains("another bot from bots, not this chat")),
            "{self_pass:?}"
        );
        let unknown_pass = thread::insert_assistant_message_full_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "Draft below.",
            None,
            Some(&pass_presentation(Uuid::new_v4(), "nope")),
            &[],
            None,
        )
        .await;
        assert!(
            matches!(&unknown_pass, Err(thread::IntakeError::BadRequest(message)) if message.contains("That bot does not exist")),
            "{unknown_pass:?}"
        );
        let card = thread::insert_assistant_message_full_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "Draft below.",
            None,
            Some(&pass_presentation(penny, "Synthetic draft to polish")),
            &[],
            None,
        )
        .await
        .unwrap();

        // A main-chat card to Ivy (for the bot_removed check after
        // Ivy is archived) and a non-pass assistant message.
        let main_card = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,presentation) \
             VALUES($1,$2,'assistant','For Ivy',$3,$4)",
        )
        .bind(main_card)
        .bind(&owner)
        .bind(thread_id)
        .bind(pass_presentation(ivy, "Main-chat draft for Ivy"))
        .execute(&mut *conn)
        .await
        .unwrap();
        let plain_card = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,bot_id) \
             VALUES($1,$2,'assistant','No card here',$3,$4)",
        )
        .bind(plain_card)
        .bind(&owner)
        .bind(thread_id)
        .bind(ivy)
        .execute(&mut *conn)
        .await
        .unwrap();
        drop(conn);

        // Non-pass messages are not found by the pass route.
        let plain_err = pass_message(State(state.clone()), Path(plain_card.to_string()))
            .await
            .unwrap_err();
        assert_eq!(plain_err.status, StatusCode::NOT_FOUND);
        assert_eq!(plain_err.code.as_deref(), Some("pass_not_found"));

        // First pass sends the body into Penny's chat.
        let first = ok(
            pass_message(State(state.clone()), Path(card.to_string())).await,
            "pass",
        )
        .0;
        assert_eq!(first["botId"], json!(penny));
        assert_eq!(first["alreadySent"], json!(false));
        let sent_message_id = first["submitted"]["messageId"]
            .as_str()
            .unwrap()
            .to_string();
        let in_penny: Vec<(String,)> = sqlx::query_as(
            "SELECT text FROM messages WHERE owner_id=$1 AND bot_id=$2 AND role='user'",
        )
        .bind(&owner)
        .bind(penny)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(in_penny, vec![("Synthetic draft to polish".to_string(),)]);

        // Replay is idempotent: same submission, no second message.
        let replay = ok(
            pass_message(State(state.clone()), Path(card.to_string())).await,
            "pass replay",
        )
        .0;
        assert_eq!(replay["alreadySent"], json!(true));
        assert_eq!(
            replay["submitted"]["messageId"].as_str().unwrap(),
            sent_message_id
        );
        let in_penny: Vec<(String,)> = sqlx::query_as(
            "SELECT text FROM messages WHERE owner_id=$1 AND bot_id=$2 AND role='user'",
        )
        .bind(&owner)
        .bind(penny)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(in_penny.len(), 1);

        // The card now reports `passed` in its bot chat view.
        let query: bots::BotMessagesQuery = serde_json::from_value(json!({})).unwrap();
        let ivy_messages = ok(
            bots::bot_messages(State(state.clone()), Path(ivy.to_string()), Query(query)).await,
            "bot messages",
        )
        .0;
        let card_view = ivy_messages
            .messages
            .iter()
            .find(|message| message.id == card)
            .expect("card in Ivy chat");
        assert!(card_view.passed, "passed card must report passed=true");
        let passed_wire = serde_json::to_value(card_view).unwrap();
        assert_eq!(passed_wire["passed"], json!(true));

        // While Penny waits on a question, a new pass refuses 409.
        let mut conn = pool.acquire().await.unwrap();
        let second_card = thread::insert_assistant_message_full_on_conn(
            &mut conn,
            &owner,
            &turn_ref,
            "Second draft below.",
            None,
            Some(&pass_presentation(penny, "Second synthetic draft")),
            &[],
            None,
        )
        .await
        .unwrap();
        let waiting_turn = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,status,waiting_reason,bot_id) \
             VALUES($1,$2,$3,$4,'user','','waiting','question',$4)",
        )
        .bind(waiting_turn)
        .bind(&owner)
        .bind(thread_id)
        .bind(penny)
        .execute(&mut *conn)
        .await
        .unwrap();
        drop(conn);
        let waiting_err = pass_message(State(state.clone()), Path(second_card.to_string()))
            .await
            .unwrap_err();
        assert_eq!(waiting_err.status, StatusCode::CONFLICT);
        assert_eq!(waiting_err.code.as_deref(), Some("bot_waiting"));
        assert!(waiting_err.message.contains("Penny is waiting"));
        let in_penny: Vec<(String,)> = sqlx::query_as(
            "SELECT text FROM messages WHERE owner_id=$1 AND bot_id=$2 AND role='user'",
        )
        .bind(&owner)
        .bind(penny)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(in_penny.len(), 1, "refused pass must not deliver");

        // Clear the waiting turn and archive Ivy: her cards then
        // 404 as not found (source bot gone), and the main-chat
        // card to her 404s as bot_removed.
        sqlx::query("UPDATE turns SET status='cancelled' WHERE id=$1")
            .bind(waiting_turn)
            .execute(&pool)
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        bots::remove_bot(&mut conn, &owner, ivy).await.unwrap();
        drop(conn);
        let archived_source = pass_message(State(state.clone()), Path(card.to_string()))
            .await
            .unwrap_err();
        assert_eq!(archived_source.status, StatusCode::NOT_FOUND);
        assert_eq!(archived_source.code.as_deref(), Some("pass_not_found"));
        let removed_target = pass_message(State(state.clone()), Path(main_card.to_string()))
            .await
            .unwrap_err();
        assert_eq!(removed_target.status, StatusCode::NOT_FOUND);
        assert_eq!(removed_target.code.as_deref(), Some("bot_removed"));
    }
}
