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
pub mod artifacts;
pub mod composition;
pub mod db;
pub mod events;
pub mod ledger;
pub mod objects;
pub mod thread;
pub mod vault;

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

pub struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: &str) -> Self {
        Self {
            status,
            message: message.to_string(),
        }
    }
    fn internal(context: &str, error: impl std::fmt::Display) -> Self {
        tracing::error!(event = "request_failed", context, error = %error, "request failed");
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "Request failed.")
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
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
    state.events.refresh();
    state.wake.notify_waiters();
    Ok(Json(SubmitResponse {
        message_id: outcome.message_id,
        turn_id: outcome.turn_id,
        thread_id: outcome.thread_id,
    }))
}

async fn stop_chat(State(state): State<AppState>) -> ApiResult<Value> {
    let pool = state.require_pool()?;
    let cancelled = thread::stop_thread(pool, &state.owner_id)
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
        .route("/api/trust", get(ledger::trust_handler))
        .route("/api/trust/entries", get(ledger::entries_handler))
        .route("/api/trust/entries/{id}/steps", get(ledger::steps_handler))
        .route("/api/trust/commands/{id}", get(ledger::command_handler))
        .route(
            "/api/trust/limit",
            axum::routing::put(ledger::set_limit_handler),
        )
        .route("/api/{*path}", get(api_not_found).post(api_not_found))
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
        .route("/api/messages", axum::routing::post(submit_message))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access::rate_limit_messages,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            access::require_auth,
        ));
    let protected = protected.merge(submit_route);
    Router::new()
        .route("/api/health", get(health))
        .merge(protected)
        .fallback_service(ServeDir::new(state.web_root.clone()).fallback(ServeFile::new(index)))
        .with_state(state)
}
