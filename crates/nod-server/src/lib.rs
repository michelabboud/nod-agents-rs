//! Nod server: HTTP API, policy and storage (port of `src/server`).
//!
//! Phase 0 shipped health/configuration. Phase 1a adds local access
//! control, chat state/messages, transactional intake, the bounded
//! claim worker and the SSE event stream. Unknown `/api/*` paths stay
//! a JSON 404 and unknown non-API paths serve the web client shell, as
//! upstream. Route order matters (specific before parameterized),
//! mirroring upstream registration order.

pub mod access;
pub mod account;
pub mod analytics;
pub mod approvals;
pub mod artifacts;
pub mod browser_handoff;
pub mod channel_settings;
pub mod channel_transports;
pub mod channels;
pub mod composition;
pub mod cron;
pub mod curator;
pub mod db;
pub mod events;
pub mod feedback;
pub mod history;
pub mod integration_connection;
pub mod integration_identity;
pub mod integrations;
pub mod jobs;
pub mod learned_skills;
pub mod ledger;
pub mod link_previews;
pub mod memory;
pub mod memory_learning;
pub mod memory_lint;
pub mod memory_ops;
pub mod memory_recall;
pub mod memory_tree;
pub mod models;
pub mod objects;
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
use sqlx::PgPool;
use time::OffsetDateTime;
use tokio::sync::Notify;
use tower_http::services::{ServeDir, ServeFile};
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
    pub memory: Option<Arc<memory::MemoryService>>,
    pub learned_skills: Option<Arc<crate::learned_skills::LearnedSkills>>,
    pub schedules: Option<Arc<schedules::Schedules>>,
    pub speech: Option<Arc<speech::SpeechService>>,
    pub tasks: Option<Arc<tasks::Tasks>>,
    pub schedule_ideas: Option<Arc<schedule_ideas::ScheduleIdeas>>,
    pub task_classification: Option<Arc<task_classification::TaskClassification>>,
    pub models: Option<Arc<models::Models>>,
    pub analytics: Option<Arc<analytics::AnalyticsService>>,
    pub traces: Option<Arc<traces::ModelTraces>>,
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
            wake: Arc::new(Notify::new()),
            privacy_notice: None,
            rate_limiter: Arc::new(access::RateLimiter::new()),
            rate_limit_enabled: true,
            data_root: PathBuf::from(".local"),
            vault_keys: None,
            approvals: None,
            payments: None,
            browser: None,
            memory: None,
            learned_skills: None,
            schedules: None,
            speech: None,
            tasks: None,
            schedule_ideas: None,
            task_classification: None,
            models: None,
            analytics: None,
            traces: None,
            link_previews: None,
            feedback: None,
            channel_settings: None,
            integrations: None,
            turn_registry: None,
            browser_frame_acks: Default::default(),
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
    pub(crate) extra: Option<serde_json::Value>,
}

impl ApiError {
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

async fn configuration(State(state): State<AppState>) -> Json<Configuration> {
    Json(state.configuration.clone())
}

#[derive(Debug, Deserialize)]
struct AccessRequest {
    key: String,
}

async fn access_exchange(
    State(state): State<AppState>,
    Json(body): Json<AccessRequest>,
) -> Response {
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
}

async fn chat_state(State(state): State<AppState>) -> ApiResult<StateResponse> {
    let pool = state.require_pool()?;
    let (thread_id, messages) = thread::state_messages(pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("state_messages", e))?;
    Ok(Json(StateResponse {
        thread_id,
        messages,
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

async fn list_messages(
    State(state): State<AppState>,
    Query(query): Query<MessagesQuery>,
) -> ApiResult<MessagesResponse> {
    let pool = state.require_pool()?;
    let before = match &query.before {
        None => None,
        Some(raw) => Some(
            OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339)
                .map_err(|_| ApiError::new(StatusCode::BAD_REQUEST, "Invalid before cursor."))?,
        ),
    };
    let (thread_id, messages, has_more) = thread::list_messages(pool, &state.owner_id, before)
        .await
        .map_err(|e| ApiError::internal("list_messages", e))?;
    Ok(Json(MessagesResponse {
        thread_id,
        messages,
        has_more,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubmitRequest {
    text: String,
    #[serde(default)]
    client_message_id: Option<Uuid>,
    #[serde(default)]
    source_id: Option<String>,
    #[serde(default)]
    reply_to_message_id: Option<Uuid>,
    #[serde(default)]
    display_text: Option<String>,
    #[serde(default)]
    approval_answer: Option<ApprovalAnswerInput>,
    #[serde(default)]
    question_answer: Option<Value>,
    #[serde(default)]
    attachments: Option<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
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
}

async fn submit_message(
    State(state): State<AppState>,
    Json(body): Json<SubmitRequest>,
) -> ApiResult<SubmitResponse> {
    if body.text.contains('\0') {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Message text must not contain a null character.",
        ));
    }
    let pool = state.require_pool()?.clone();
    let has_attachments = body
        .attachments
        .as_ref()
        .and_then(|v| v.as_array())
        .is_some_and(|items| !items.is_empty());
    if body.approval_answer.is_some()
        && (body.question_answer.is_some()
            || body.reply_to_message_id.is_none()
            || body.text.trim().is_empty()
            || has_attachments)
    {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Answer the approval with the button you chose.",
        ));
    }

    // Approval-answer precedence (upstream thread.ts): questionAnswer
    // > clicked approvalAnswer > precomputed > plain-chat classifier.
    if let Some(service) = &state.approvals
        && body.question_answer.is_none()
    {
        let active_thread_id = thread::active_thread(&pool, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("submit_thread", e))?;
        let mut input = approvals::ChatAnswerInput {
            text: body.text.clone(),
            display_text: body.display_text.clone(),
            channel: "web".to_string(),
            thread_id: active_thread_id,
            reply_to_message_id: body.reply_to_message_id,
            seen_message_id: None,
            client_message_id: body.client_message_id,
            source_id: body.source_id.clone(),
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
        if input.answer.is_some() {
            let mut tx = pool
                .begin()
                .await
                .map_err(|e| ApiError::internal("submit_tx", e))?;
            thread::lock_thread(&mut tx, &state.owner_id)
                .await
                .map_err(|e| ApiError::internal("submit_lock", e))?;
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

    let outcome = thread::submit_user_message(
        &pool,
        &state.owner_id,
        &body.text,
        body.client_message_id,
        body.source_id.as_deref(),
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
    }))
}

async fn dismiss_message(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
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
    sqlx::query(
        "UPDATE turns SET status='cancelled',finished_at=now() WHERE owner_id=$1 AND session_id=$2 AND status='waiting'",
    )
    .bind(&state.owner_id)
    .bind(session_id)
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_cancel", e))?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("dismiss_commit", e))?;
    state.events.refresh();
    Ok(Json(json!({ "messageId": id, "status": "cancelled" })))
}

async fn dismiss_interaction(
    State(state): State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
) -> Result<Json<Value>, ApiError> {
    let id = raw_id;
    let pool = state.require_pool()?.clone();
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("dismiss_tx", e))?;
    thread::lock_thread(&mut tx, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("dismiss_lock", e))?;
    let row: Option<(String, String, bool)> = sqlx::query_as(
        "SELECT status,message_id::text,(status='cancelled') FROM card_interactions WHERE id=$1 AND owner_id=$2",
    )
    .bind(&id)
    .bind(&state.owner_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("dismiss_read", e))?;
    let Some((status, _message_id, already_cancelled)) = row else {
        return Err(ApiError::with_code(
            StatusCode::NOT_FOUND,
            "Interaction not found.",
            "interaction_not_found",
        ));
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
        .bind(&id)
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
        "status": if already_cancelled { "cancelled".to_string() } else { status },
        "alreadyCancelled": already_cancelled,
    })))
}

async fn stop_chat(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?;
    // DB cancel plus registry abort in the same operation (plan
    // §2.2 item 4): the fence bump fences the executor out, the
    // token cancel stops its in-flight model call.
    let cancelled =
        thread::stop_thread_with_registry(pool, &state.owner_id, state.turn_registry.as_deref())
            .await
            .map_err(|e| ApiError::internal("stop_thread", e))?;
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
}

impl tokio_stream::Stream for EventStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.send_immediate {
            self.send_immediate = false;
            return std::task::Poll::Ready(Some(Ok(Event::default().event("refresh").data(""))));
        }
        loop {
            match self.receiver.poll_recv(cx) {
                std::task::Poll::Ready(Some(event)) => {
                    if let Some(name) = event.forward_name(&self.owner_id) {
                        return std::task::Poll::Ready(Some(Ok(Event::default()
                            .event(name)
                            .data(""))));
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
    Sse::new(EventStream {
        receiver: state.events.subscribe(),
        owner_id: state.owner_id.clone(),
        send_immediate: true,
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
    let index = state.web_root.join("index.html");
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
            "/api/phone-offer",
            axum::routing::post(account::phone_offer),
        )
        .route("/api/sleep-notice", get(account::sleep_notice))
        .route(
            "/api/sleep-notice/seen",
            axum::routing::post(account::sleep_notice_seen),
        )
        .route("/api/state", get(chat_state))
        .route("/api/messages", get(list_messages))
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
        .route("/api/{*path}", get(api_not_found).post(api_not_found))
        .merge(schedules::routes())
        .merge(tasks::routes())
        .merge(schedule_ideas::routes())
        .merge(models::routes())
        .merge(payments::routes())
        .merge(browser_handoff::routes())
        .merge(memory::routes())
        .merge(learned_skills::routes())
        .merge(feedback::routes())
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
        .merge(protected)
        .fallback_service(ServeDir::new(state.web_root.clone()).fallback(ServeFile::new(index)))
        .with_state(state)
}
