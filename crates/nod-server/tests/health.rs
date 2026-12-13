//! Phase 0 contract tests against the upstream HTTP shapes.
//!
//! Expected values come from the TypeScript implementation
//! (`src/server/app.ts` health/configuration handlers and its 404 path),
//! not from this Rust code, so the oracle stays independent.

use std::path::PathBuf;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use nod_server::{AppState, router};
use serde_json::Value;
use tower::ServiceExt;

fn app_without_database() -> axum::Router {
    router(AppState::new(
        None,
        nod_shared::Configuration::default(),
        PathBuf::from("dist/web"),
    ))
}

async fn get(app: axum::Router, uri: &str) -> (StatusCode, Value) {
    let response = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, value)
}

#[tokio::test]
async fn health_without_database_is_visible_503_not_fake_ok() {
    let (status, body) = get(app_without_database(), "/api/health").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["ok"], false);
    assert!(
        body["error"].as_str().unwrap().contains("DATABASE_URL"),
        "error must name the missing configuration: {body}"
    );
}

#[tokio::test]
async fn configuration_matches_upstream_unconfigured_default() {
    let (status, body) = get(app_without_database(), "/api/configuration").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["provider"], "unconfigured");
    assert_eq!(body["model"], "Unconfigured");
    assert_eq!(body["llmReady"], false);
    assert_eq!(body["integrationsReady"], false);
}

#[tokio::test]
async fn configuration_requires_live_model_access_even_with_a_ready_boot_snapshot() {
    let configured = nod_shared::Configuration {
        provider: "openai".into(),
        model: "previous-model".into(),
        llm_ready: true,
        integrations_ready: true,
        ..Default::default()
    };
    let app = router(AppState::new(None, configured, PathBuf::from("dist/web")));
    let (status, body) = get(app, "/api/configuration").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["llmReady"], false);
    assert_eq!(body["provider"], "unconfigured");
    assert_eq!(body["integrationsReady"], true);
}

#[tokio::test]
async fn unknown_api_route_is_json_404() {
    let (status, body) = get(app_without_database(), "/api/does-not-exist").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "Route not found.");
}
