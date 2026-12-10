//! Phase 5 slice 1 Part B: HTTP tests for production web
//! serving (Tier 1 style, `oneshot` against `router()`).
//!
//! Expected behaviour comes from upstream
//! (`src/server/index.ts` production branch: `@fastify/static`
//! over `NOD_WEB_ROOT`/`dist/web`, no wildcard route, SPA
//! fallback to `index.html` for non-`/api/` misses, JSON 404
//! `{error: "Route not found."}` for `/api/` misses), not
//! from this port's router internals. Fixtures are a tempdir
//! web root with a real `index.html` and one hashed asset —
//! never the absent `dist/web` build.

use std::path::{Path, PathBuf};

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use nod_server::{AppState, router};
use serde_json::Value;
use tower::ServiceExt;

const SHELL_MARKER: &str = "nod-test-shell";
const ASSET_MARKER: &str = "nod-test-asset";

/// A fixture web root: `index.html` shell plus one hashed
/// build asset under `assets/`, mirroring the Vite output
/// layout (`dist/web/index.html`, `dist/web/assets/*`).
fn fixture_web_root() -> PathBuf {
    let root = std::env::temp_dir().join(format!("nod-p5-http-{}", uuid::Uuid::new_v4()));
    let assets = root.join("assets");
    std::fs::create_dir_all(&assets).unwrap();
    std::fs::write(
        root.join("index.html"),
        format!("<!doctype html><html><body>{SHELL_MARKER}</body></html>"),
    )
    .unwrap();
    std::fs::write(assets.join("app-abc123.js"), ASSET_MARKER).unwrap();
    root
}

fn app(web_root: PathBuf) -> axum::Router {
    router(AppState::new(
        None,
        nod_shared::Configuration::default(),
        web_root,
    ))
}

async fn send(app: axum::Router, method: Method, uri: &str) -> (StatusCode, HeaderMap, String) {
    let response = app
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        headers,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

fn content_type(headers: &HeaderMap) -> String {
    headers
        .get(axum::http::header::CONTENT_TYPE)
        .map(|value| value.to_str().unwrap_or_default().to_string())
        .unwrap_or_default()
}

fn cleanup(root: &Path) {
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn root_serves_index_html() {
    let root = fixture_web_root();
    let (status, headers, body) = send(app(root.clone()), Method::GET, "/").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type(&headers).contains("text/html"),
        "root must serve the HTML shell, got {}",
        content_type(&headers)
    );
    assert!(body.contains(SHELL_MARKER), "unexpected shell body: {body}");
    cleanup(&root);
}

#[tokio::test]
async fn spa_deep_link_falls_back_to_index() {
    let root = fixture_web_root();
    for uri in ["/tasks", "/settings/memory", "/onboarding"] {
        let (status, headers, body) = send(app(root.clone()), Method::GET, uri).await;
        assert_eq!(status, StatusCode::OK, "{uri} must serve the SPA shell");
        assert!(
            content_type(&headers).contains("text/html"),
            "{uri} must serve HTML, got {}",
            content_type(&headers)
        );
        assert!(
            body.contains(SHELL_MARKER),
            "{uri} must fall back to index.html: {body}"
        );
    }
    cleanup(&root);
}

#[tokio::test]
async fn hashed_asset_served_as_file_not_shell() {
    let root = fixture_web_root();
    let (status, headers, body) =
        send(app(root.clone()), Method::GET, "/assets/app-abc123.js").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        content_type(&headers).contains("javascript"),
        "hashed asset must keep its JS content type, got {}",
        content_type(&headers)
    );
    assert_eq!(body, ASSET_MARKER);
    cleanup(&root);
}

#[tokio::test]
async fn api_json_unaffected_by_static_fallback() {
    let root = fixture_web_root();
    // Known API route: still the JSON health shape (503 with
    // no database configured), never the HTML shell.
    let (status, headers, body) = send(app(root.clone()), Method::GET, "/api/health").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        content_type(&headers).contains("application/json"),
        "/api/health must stay JSON, got {}",
        content_type(&headers)
    );
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["ok"], false);
    // Unknown API route: the upstream JSON 404, never HTML.
    let (status, _headers, body) =
        send(app(root.clone()), Method::GET, "/api/does-not-exist").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["error"], "Route not found.");
    cleanup(&root);
}

#[tokio::test]
async fn unknown_api_non_get_methods_are_json_404_not_shell() {
    // Upstream's not-found handler is method-agnostic: an
    // unknown `/api/*` path answers the JSON 404 for every
    // method. A GET/POST-only catch-all would leak these to
    // the SPA fallback (200 HTML) instead.
    let root = fixture_web_root();
    for method in [Method::PUT, Method::PATCH, Method::DELETE] {
        let (status, headers, body) =
            send(app(root.clone()), method.clone(), "/api/does-not-exist").await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{method} /api/does-not-exist"
        );
        assert!(
            content_type(&headers).contains("application/json"),
            "{method} /api miss must stay JSON, got {}",
            content_type(&headers)
        );
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["error"], "Route not found.");
    }
    cleanup(&root);
}

#[tokio::test]
async fn missing_web_root_still_serves_api() {
    // No client build present (the `main.rs` startup check
    // warns and keeps serving): the API must be unaffected.
    let missing =
        std::env::temp_dir().join(format!("nod-p5-http-missing-{}", uuid::Uuid::new_v4()));
    let (status, headers, body) = send(app(missing), Method::GET, "/api/health").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(content_type(&headers).contains("application/json"));
    let value: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(value["ok"], false);
    assert!(
        value["error"].as_str().unwrap().contains("DATABASE_URL"),
        "error must name the missing configuration: {value}"
    );
}
