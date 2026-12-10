//! Production web serving: filesystem static assets plus the SPA
//! fallback (port of upstream `src/server/index.ts:92-103`).
//!
//! Upstream registers `@fastify/static` over the Vite output root
//! (`NOD_WEB_ROOT`, default `dist/web`) with `wildcard: false`, then a
//! not-found handler that returns JSON 404 for `/api/*` and
//! `index.html` for everything else. Its `onRequest` access hook puts
//! `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`,
//! `Referrer-Policy: no-referrer` and
//! `Content-Security-Policy: frame-ancestors 'none'` on *every*
//! response, static files included (`src/server/access.ts:94-99`); there
//! is no immutable-asset caching upstream.
//!
//! This module mirrors that shape on [`ServeDir`]: real files are
//! served by tower-http (content type, ETag, range and conditional
//! requests included) and misses fall back to `index.html` through
//! [`ServeFile`]. Two deliberate deviations from upstream, both from
//! the Phase 5 slice-1 plan:
//!
//! - A miss whose path looks like a file (`/assets/old-hash.js`,
//!   `/favicon.ico`) returns a plain 404 instead of the HTML shell, so
//!   stale-asset bugs surface as failed loads rather than MIME errors.
//!   Extension-less document paths still get the shell.
//! - When the web root is absent the server keeps running API-only:
//!   [`web_router`] logs a warning naming the resolved `index.html`
//!   path once at construction, and document requests 404 in plain
//!   text instead of failing inside the fallback. Failing hard in
//!   desktop mode is the bootstrap's decision, not this module's.
//!
//! The fallback is never auth-gated, as upstream: the shell is public
//! on allowed hosts and every data read still requires `/api` auth.

use std::path::{Path, PathBuf};

use axum::{
    Json, Router,
    extract::Request,
    http::{Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde_json::json;
use tower_http::services::{ServeDir, ServeFile};

use crate::access::with_security_headers;

/// The SPA document inside `web_root`.
pub fn index_path(web_root: &Path) -> PathBuf {
    web_root.join("index.html")
}

/// Whether `web_root` holds a servable shell. Pure filesystem check so
/// the bootstrap (and tests) can branch on it without a request.
pub fn web_root_ready(web_root: &Path) -> bool {
    index_path(web_root).is_file()
}

/// Log the API-only degraded mode once, naming the absolute path that
/// was expected and the environment variable that overrides it. Called
/// by [`web_router`]; the desktop bootstrap may call it too so the
/// warning lands next to its other startup checks.
pub fn warn_if_web_root_missing(web_root: &Path) {
    let index = index_path(web_root);
    if !index.is_file() {
        tracing::warn!(
            index = %index.display(),
            "web assets not found; serving the API only. Build the web \
             client and point NOD_WEB_ROOT at its output directory \
             (default dist/web, relative to the working directory)"
        );
    }
}

/// `/api` itself or anything under it. Mirrors the upstream prefix
/// test (`request.url.startsWith('/api/')`) plus the bare path, which
/// upstream auth also treats as API (`src/server/access.ts:150`).
pub fn is_api_path(path: &str) -> bool {
    path == "/api" || path.starts_with("/api/")
}

/// Whether the last path segment carries a short alphanumeric
/// extension (`.js`, `.woff2`, `.svg`, ...). Such paths name files, so
/// a miss is a missing asset, not a client-side route. Segment-leading
/// dots (`.well-known`) and trailing dots do not count.
pub fn looks_like_file(path: &str) -> bool {
    let segment = path.trim_end_matches('/').rsplit('/').next().unwrap_or("");
    match segment.rfind('.') {
        None | Some(0) => false,
        Some(dot) => {
            let ext = &segment[dot + 1..];
            !ext.is_empty() && ext.len() <= 10 && ext.bytes().all(|b| b.is_ascii_alphanumeric())
        }
    }
}

/// Percent-decode `%XX` sequences; malformed sequences pass through
/// unchanged. Lossy UTF-8: a decoded non-UTF-8 byte becomes U+FFFD,
/// which simply will not match a real file name.
fn percent_decode(input: &str) -> String {
    fn hex(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push(hi * 16 + lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Resolve a request path inside `web_root`, segment by segment after
/// percent-decoding. Returns `None` on any `..` segment (encoded or
/// not, `/` or `\` separated), so the result is lexically contained in
/// the root even before [`ServeDir`] re-checks it on the way out.
pub fn resolve_within_root(web_root: &Path, uri_path: &str) -> Option<PathBuf> {
    let decoded = percent_decode(uri_path);
    if decoded.contains('\0') {
        return None;
    }
    let mut resolved = web_root.to_path_buf();
    for segment in decoded.split(['/', '\\']) {
        if segment.is_empty() || segment == "." {
            continue;
        }
        if segment == ".." {
            return None;
        }
        resolved.push(segment);
    }
    Some(resolved)
}

fn api_not_found_response() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "Route not found." })),
    )
        .into_response()
}

fn not_found_response() -> Response {
    (StatusCode::NOT_FOUND, "Not Found").into_response()
}

fn web_missing_response() -> Response {
    (
        StatusCode::NOT_FOUND,
        "Web assets not found. Point NOD_WEB_ROOT at the built web client.",
    )
        .into_response()
}

/// Static router for use as the outer router's fallback service: real
/// files from `web_root`, the `index.html` shell for document misses,
/// JSON 404 for `/api/*`, plain 404 for missing files and traversal
/// attempts. Every response leaving this router carries the upstream
/// security/cache headers via [`with_security_headers`] (fill-only, so
/// a response that sets its own `Cache-Control` keeps it).
pub fn web_router(web_root: PathBuf) -> Router {
    warn_if_web_root_missing(&web_root);
    let index = index_path(&web_root);
    let files = ServeDir::new(web_root.clone()).fallback(ServeFile::new(index));
    Router::new()
        .fallback_service(files)
        .layer(middleware::from_fn({
            let web_root = web_root.clone();
            move |request: Request, next: Next| {
                let web_root = web_root.clone();
                async move {
                    let path = request.uri().path().to_owned();

                    // Defense in depth: the API router owns `/api/*`
                    // (the catch-all there now covers every method), but
                    // anything API-shaped that still reaches the fallback
                    // must never receive the shell.
                    if is_api_path(&path) {
                        return with_security_headers(api_not_found_response());
                    }
                    // Only document loads and asset fetches reach here in
                    // production (GET/HEAD). Other methods on unknown
                    // paths are a plain 404, never the shell.
                    if request.method() != Method::GET && request.method() != Method::HEAD {
                        return with_security_headers(not_found_response());
                    }
                    let Some(candidate) = resolve_within_root(&web_root, &path) else {
                        return with_security_headers(not_found_response());
                    };
                    let exists = candidate.is_file() || candidate.is_dir();
                    if !exists && !web_root_ready(&web_root) {
                        return with_security_headers(web_missing_response());
                    }
                    if !exists && looks_like_file(&path) {
                        return with_security_headers(not_found_response());
                    }
                    with_security_headers(next.run(request).await)
                }
            }
        }))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::Router;
    use axum::body::Body;
    use axum::http::{HeaderMap, Method, Request, StatusCode};
    use tower::ServiceExt;

    use super::*;

    /// Tempdir fixture (no `tempfile` dependency in this workspace):
    /// `<base>/web/` is the web root, `<base>/secret.txt` sits outside
    /// it so traversal attempts have something to steal.
    struct Cleanup(PathBuf);

    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn fixture() -> (Cleanup, PathBuf) {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let base = std::env::temp_dir().join(format!(
            "nod-web-test-{}-{}-{}",
            std::process::id(),
            nanos,
            COUNTER.fetch_add(1, Ordering::SeqCst)
        ));
        let root = base.join("web");
        fs::create_dir_all(root.join("assets")).expect("fixture assets dir");
        fs::write(
            root.join("index.html"),
            "<!doctype html><title>nod shell</title>",
        )
        .expect("fixture index");
        fs::write(root.join("assets/app-abc123.js"), "console.log('nod');\n")
            .expect("fixture asset");
        fs::write(
            root.join("favicon.svg"),
            "<svg xmlns='http://www.w3.org/2000/svg'/>",
        )
        .expect("fixture favicon");
        fs::write(base.join("secret.txt"), "top-secret").expect("fixture secret");
        (Cleanup(base), root)
    }

    /// Production nesting: the web router as the outer fallback.
    fn app(root: PathBuf) -> Router {
        Router::new().fallback_service(web_router(root))
    }

    async fn request(
        router: Router,
        method: Method,
        uri: &str,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let response = router
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .expect("request body"),
            )
            .await
            .expect("router response");
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body")
            .to_vec();
        (status, headers, bytes)
    }

    fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
        headers.get(name).and_then(|value| value.to_str().ok())
    }

    fn assert_upstream_headers(headers: &HeaderMap) {
        assert_eq!(header(headers, "cache-control"), Some("no-store"));
        assert_eq!(header(headers, "x-content-type-options"), Some("nosniff"));
        assert_eq!(header(headers, "referrer-policy"), Some("no-referrer"));
        assert_eq!(
            header(headers, "content-security-policy"),
            Some("frame-ancestors 'none'")
        );
    }

    #[tokio::test]
    async fn serves_real_asset_with_upstream_headers() {
        let (_cleanup, root) = fixture();
        let (status, headers, body) =
            request(app(root), Method::GET, "/assets/app-abc123.js").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"console.log('nod');\n".to_vec());
        let content_type = header(&headers, "content-type").unwrap_or_default();
        assert!(
            content_type.contains("javascript"),
            "asset content-type: {content_type}"
        );
        assert_upstream_headers(&headers);
    }

    #[tokio::test]
    async fn spa_fallback_serves_shell_for_deep_links() {
        let (_cleanup, root) = fixture();
        for uri in ["/", "/settings/models", "/tasks", "/payments/some-id"] {
            let (status, headers, body) = request(app(root.clone()), Method::GET, uri).await;
            assert_eq!(status, StatusCode::OK, "{uri}");
            let content_type = header(&headers, "content-type").unwrap_or_default();
            assert!(
                content_type.contains("text/html"),
                "{uri} content-type: {content_type}"
            );
            assert!(
                body.windows(9).any(|w| w == b"nod shell"),
                "{uri} should serve the shell, got {} bytes",
                body.len()
            );
            assert_upstream_headers(&headers);
        }
    }

    #[tokio::test]
    async fn missing_asset_404s_instead_of_returning_shell() {
        let (_cleanup, root) = fixture();
        let (status, headers, body) =
            request(app(root), Method::GET, "/assets/app-stale999.js").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let content_type = header(&headers, "content-type").unwrap_or_default();
        assert!(
            !content_type.contains("text/html"),
            "missing asset must not return HTML, got: {content_type}"
        );
        assert!(body.windows(9).all(|w| w != b"nod shell"));
        assert_upstream_headers(&headers);
    }

    #[tokio::test]
    async fn api_paths_are_json_404_for_all_methods() {
        let (_cleanup, root) = fixture();
        // Bare `/api` is API-shaped too (upstream auth treats it so).
        let (status, headers, body) = request(app(root.clone()), Method::GET, "/api").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            String::from_utf8_lossy(&body),
            "{\"error\":\"Route not found.\"}"
        );
        assert_upstream_headers(&headers);
        for method in [
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
        ] {
            let (status, headers, body) =
                request(app(root.clone()), method.clone(), "/api/definitely-unknown").await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method}");
            assert_eq!(
                String::from_utf8_lossy(&body),
                "{\"error\":\"Route not found.\"}",
                "{method}"
            );
            let content_type = header(&headers, "content-type").unwrap_or_default();
            assert!(
                content_type.contains("application/json"),
                "{method} content-type: {content_type}"
            );
        }
    }

    #[tokio::test]
    async fn traversal_attempts_are_rejected() {
        let (_cleanup, root) = fixture();
        for uri in [
            "/../secret.txt",
            "/%2e%2e/secret.txt",
            "/assets/../../secret.txt",
            "/assets/%2e%2e%2f%2e%2e%2fsecret.txt",
            "/..%5csecret.txt",
        ] {
            let (status, _headers, body) = request(app(root.clone()), Method::GET, uri).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            assert!(
                body.windows(10).all(|w| w != b"top-secret"),
                "{uri} leaked the file outside the web root"
            );
        }
    }

    #[tokio::test]
    async fn missing_web_root_falls_back_to_api_only_404() {
        let (cleanup, root) = fixture();
        let missing = cleanup.0.join("no-web-root");
        assert!(!web_root_ready(&missing));
        assert!(web_root_ready(&root));
        for uri in ["/settings", "/assets/app-abc123.js"] {
            let (status, headers, body) = request(app(missing.clone()), Method::GET, uri).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
            let content_type = header(&headers, "content-type").unwrap_or_default();
            assert!(
                !content_type.contains("text/html"),
                "{uri} must not serve HTML without assets, got: {content_type}"
            );
            assert!(
                body.windows(12).any(|w| w == b"NOD_WEB_ROOT"),
                "{uri} should name the fix, got: {}",
                String::from_utf8_lossy(&body)
            );
        }
    }

    #[tokio::test]
    async fn non_get_document_requests_do_not_get_shell() {
        let (_cleanup, root) = fixture();
        let (status, _headers, body) = request(app(root), Method::POST, "/tasks").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.windows(9).all(|w| w != b"nod shell"));
    }

    #[tokio::test]
    async fn head_serves_headers_without_body() {
        let (_cleanup, root) = fixture();
        let (status, headers, body) =
            request(app(root), Method::HEAD, "/assets/app-abc123.js").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.is_empty(), "HEAD body must be empty");
        assert_upstream_headers(&headers);
    }

    #[test]
    fn path_classification_helpers() {
        assert!(is_api_path("/api"));
        assert!(is_api_path("/api/health"));
        assert!(!is_api_path("/apiary"));
        assert!(!is_api_path("/tasks"));

        assert!(looks_like_file("/assets/app-abc123.js"));
        assert!(looks_like_file("/favicon.ico"));
        assert!(looks_like_file("/fonts/Geist-Variable.woff2"));
        assert!(!looks_like_file("/settings/models"));
        assert!(!looks_like_file("/payments/49f1c2"));
        assert!(!looks_like_file("/.well-known"));
        assert!(!looks_like_file("/"));
    }

    #[test]
    fn resolve_within_root_keeps_paths_contained() {
        let root = PathBuf::from("/web-root");
        assert_eq!(
            resolve_within_root(&root, "/assets/app.js"),
            Some(PathBuf::from("/web-root/assets/app.js"))
        );
        assert_eq!(
            resolve_within_root(&root, "/"),
            Some(PathBuf::from("/web-root"))
        );
        assert_eq!(resolve_within_root(&root, "/../secret"), None);
        assert_eq!(resolve_within_root(&root, "/%2e%2e/secret"), None);
        assert_eq!(resolve_within_root(&root, "/a/..%2fsecret"), None);
        assert_eq!(resolve_within_root(&root, "/a\\..\\secret"), None);
    }
}
