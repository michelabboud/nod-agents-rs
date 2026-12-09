//! Nod server: HTTP API, policy and storage (port of `src/server`).
//!
//! Phase 0 ships the health/configuration slice with exact upstream
//! contracts. Later phases add routes in the order of
//! `docs/05-migration-plan.md`; unknown `/api/*` paths stay a JSON 404
//! and unknown non-API paths serve the web client shell, as upstream.

pub mod composition;

use std::path::PathBuf;

use axum::{Json, Router, http::StatusCode, routing::get};
use nod_shared::{Configuration, HealthResponse};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower_http::services::{ServeDir, ServeFile};

pub use composition::{Config, ConfigError};

#[derive(Clone)]
pub struct AppState {
    pub pool: Option<PgPool>,
    pub configuration: Configuration,
    pub web_root: PathBuf,
}

impl AppState {
    pub fn new(pool: Option<PgPool>, configuration: Configuration, web_root: PathBuf) -> Self {
        Self {
            pool,
            configuration,
            web_root,
        }
    }
}

type ApiResult = (StatusCode, Json<Value>);

fn error_body(error: &str) -> Json<Value> {
    Json(json!({ "ok": false, "error": error }))
}

/// `GET /api/health`: runs `SELECT 1` exactly like upstream and returns
/// `{ ok: true }`. Without a configured/reachable database the failure
/// is visible in the response (503, bounded redacted cause) and logged
/// with the full cause server-side.
async fn health(axum::extract::State(state): axum::extract::State<AppState>) -> ApiResult {
    let Some(pool) = &state.pool else {
        tracing::error!(
            event = "database_health_check_failed",
            reason = "database not configured",
            "database health check failed"
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            error_body("database not configured: set DATABASE_URL (see docker-compose.yaml)"),
        );
    };
    match sqlx::query("SELECT 1").execute(pool).await {
        Ok(_) => (StatusCode::OK, Json(json!(HealthResponse { ok: true }))),
        Err(error) => {
            tracing::error!(
                event = "database_health_check_failed",
                error = %error,
                "database health check failed"
            );
            (
                StatusCode::SERVICE_UNAVAILABLE,
                error_body("database unavailable"),
            )
        }
    }
}

async fn configuration(
    axum::extract::State(state): axum::extract::State<AppState>,
) -> Json<Configuration> {
    Json(state.configuration.clone())
}

async fn api_not_found() -> ApiResult {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "Route not found." })),
    )
}

pub fn router(state: AppState) -> Router {
    let index = state.web_root.join("index.html");
    Router::new()
        .route("/api/health", get(health))
        .route("/api/configuration", get(configuration))
        .route("/api/{*path}", get(api_not_found).post(api_not_found))
        .fallback_service(ServeDir::new(state.web_root.clone()).fallback(ServeFile::new(index)))
        .with_state(state)
}
