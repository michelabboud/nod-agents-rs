//! Local access control (port of `src/server/access.ts` core rules).
//!
//! Three credential sources, exactly one selected per deployment by the
//! composition root: desktop per-launch token (header injected by the
//! shell), `NOD_AUTH_TOKEN` bearer (self-hosted), or the file access key
//! exchanged for an HttpOnly cookie (`POST /api/access`). Loopback is
//! never treated as identity. Exemptions are a literal table — see
//! [`is_exempt`] — including the three literal webhook paths.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;
use thiserror::Error;

use crate::AppState;
use crate::composition::valid_token_shape;

#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    pub desktop: bool,
    pub desktop_token: Option<String>,
    pub auth_token: Option<String>,
    pub access_key: Option<String>,
    pub port: u16,
    /// Allowed `Host` header values (upstream `hosts` set).
    pub hosts: Vec<String>,
    /// Normalized configured public origin (`scheme://authority`) from
    /// `NOD_PUBLIC_URL`, when set.
    pub public_origin: Option<String>,
    /// Set when the public URL is HTTPS (cookie `Secure` attribute).
    pub secure_cookie: bool,
}

impl AuthConfig {
    pub fn any_configured(&self) -> bool {
        self.desktop_token.is_some() || self.auth_token.is_some() || self.access_key.is_some()
    }

    pub fn cookie_name(&self) -> String {
        format!("nod-access-{}", self.port)
    }

    fn denied_message(&self) -> &'static str {
        // Exact upstream messages (access.ts:148-161).
        if self.desktop {
            "Open Nod in the desktop app."
        } else if self.auth_token.is_some() {
            "Enter your server authentication token."
        } else {
            "Open Nod from the link in your terminal."
        }
    }
}

#[derive(Debug, Error)]
pub enum AccessError {
    #[error("could not read or create the access key at {path}: {source}")]
    Io { path: String, source: io::Error },
    #[error("the access key at {path} is invalid: {reason}")]
    InvalidKeyFile { path: String, reason: String },
}

/// Constant-time byte equality for credential comparison.
pub fn timing_safe_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The fixed exemption table. Webhook paths are literal on purpose:
/// upstream matches exactly these three provider paths, which works
/// only because the Composio provider id is literally `composio`.
pub fn is_exempt(method: &str, path: &str) -> bool {
    match (method, path) {
        ("POST", "/api/access") => true,
        ("GET", "/api/privacy") => true,
        // Health stays reachable for readiness probes (desktop poll,
        // self-host healthcheck). It only reports DB reachability.
        ("GET", "/api/health") => true,
        ("POST", "/api/webhooks/composio")
        | ("POST", "/api/webhooks/telegram")
        | ("POST", "/api/webhooks/whatsapp")
        | ("GET", "/api/webhooks/whatsapp") => true,
        _ => false,
    }
}

fn is_loopback_host(host: &str) -> bool {
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    let name = name.trim_matches(['[', ']']);
    name == "localhost" || name == "127.0.0.1" || name == "::1"
}

/// Build the upstream `hosts` allow-list (access.ts:32-57).
pub fn allowed_hosts(port: u16, desktop: bool, public_url: Option<&str>) -> Vec<String> {
    if desktop {
        return vec![format!("127.0.0.1:{port}")];
    }
    if let Some(origin) = public_url.and_then(normalize_origin)
        && let Some(authority) = origin.split("://").nth(1)
    {
        if is_loopback_host(authority) {
            return vec![
                format!("localhost:{port}"),
                format!("127.0.0.1:{port}"),
                format!("[::1]:{port}"),
            ];
        }
        return vec![authority.to_string()];
    }
    vec![
        format!("localhost:{port}"),
        format!("127.0.0.1:{port}"),
        format!("[::1]:{port}"),
    ]
}

/// Normalize a configured URL to its origin (`scheme://authority`),
/// mirroring `new URL(url).origin` for the shapes Nod accepts.
pub fn normalize_origin(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let authority = rest.split('/').next()?.split('?').next()?;
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    Some(format!("{scheme}://{authority}"))
}

/// Host allow-list membership (upstream: missing Host passes, present
/// Host must be in the configured set exactly).
pub fn host_allowed(host_header: Option<&str>, hosts: &[String]) -> bool {
    match host_header {
        None => true,
        Some(host) => hosts.iter().any(|allowed| allowed == host),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum OriginVerdict {
    Allow,
    Invalid,
    Denied,
}

/// Origin check (access.ts:110-125): no Origin header passes (native
/// clients); unparseable is Invalid; a configured non-loopback public
/// origin requires an exact match; otherwise loopback requires plain
/// http, origin equal to the requested origin, and an allowed Host.
pub fn origin_verdict(
    origin_header: Option<&str>,
    host_header: Option<&str>,
    auth: &AuthConfig,
) -> OriginVerdict {
    let Some(origin) = origin_header else {
        return OriginVerdict::Allow;
    };
    let Some(normalized) = normalize_origin(origin) else {
        return OriginVerdict::Invalid;
    };
    if let Some(public) = &auth.public_origin {
        let authority = public.split("://").nth(1).unwrap_or(public.as_str());
        if !is_loopback_host(authority) {
            return if normalized == *public {
                OriginVerdict::Allow
            } else {
                OriginVerdict::Denied
            };
        }
    }
    let Some((scheme, _)) = normalized.split_once("://") else {
        return OriginVerdict::Denied;
    };
    if scheme != "http" {
        return OriginVerdict::Denied;
    }
    let Some(host) = host_header else {
        return OriginVerdict::Denied;
    };
    if normalized != format!("http://{host}") || !host_allowed(Some(host), &auth.hosts) {
        return OriginVerdict::Denied;
    }
    if auth.desktop && normalized != format!("http://127.0.0.1:{}", auth.port) {
        return OriginVerdict::Denied;
    }
    OriginVerdict::Allow
}

/// App OAuth callbacks: GET with a single 43-char `state` (access.ts:127-147).
///
/// Covers `/api/models/oauth/callback` at upstream parity (plan §6):
/// the gate is shape-only and never looks up the model-OAuth attempt
/// registry. Attempt liveness is decided by the handler in
/// `models.rs`; a dead or unknown 43-char state passes this gate and
/// receives the handler's masked HTML 400, indistinguishable from a
/// live attempt's failure page. Generated attempt states are 43-char
/// base64url by construction, so no widening is needed.
pub fn is_app_callback(method: &str, path: &str, query: Option<&str>) -> bool {
    if method != "GET" {
        return false;
    }
    if path != "/api/apps/callback" && path != "/api/models/oauth/callback" {
        return false;
    }
    let Some(query) = query else { return false };
    let states: Vec<&str> = query
        .split('&')
        .filter_map(|pair| pair.strip_prefix("state="))
        .collect();
    states.len() == 1 && states[0].len() == 43 && valid_token_shape(states[0])
}

/// Connection bridge entry: `/api/apps/connect/{43-char token}`.
pub fn is_connection_bridge(method: &str, path: &str) -> bool {
    (method == "GET" || method == "POST")
        && path
            .strip_prefix("/api/apps/connect/")
            .is_some_and(|token| {
                token.len() == 43
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            })
}

/// Top-level page navigations (access.ts:74-93 page set + payments).
pub fn is_page_navigation(method: &str, path: &str, headers: &axum::http::HeaderMap) -> bool {
    if method != "GET" {
        return false;
    }
    let fetch_mode = headers.get("sec-fetch-mode").and_then(|v| v.to_str().ok());
    let fetch_dest = headers.get("sec-fetch-dest").and_then(|v| v.to_str().ok());
    if fetch_mode != Some("navigate") || fetch_dest != Some("document") {
        return false;
    }
    const PAGES: &[&str] = &[
        "/",
        "/tasks",
        "/memory",
        "/usage",
        "/vault",
        "/artifacts",
        "/trust",
        "/apps",
        "/onboarding",
        "/connected.html",
        "/channels",
        "/settings",
        "/settings/models",
        "/settings/apps",
        "/settings/memory",
        "/browser",
        "/privacy",
        "/privacy/",
    ];
    if PAGES.contains(&path) {
        return true;
    }
    // /payments/{43-char token}/
    if let Some(rest) = path
        .strip_prefix("/payments/")
        .and_then(|r| r.strip_suffix('/'))
    {
        return rest.len() == 43
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    }
    false
}

pub(crate) fn with_security_headers(mut response: Response) -> Response {
    // Upstream sets these on every request (access.ts:94-99) in an
    // onRequest hook, so a handler that sets the same header later
    // wins (Fastify reply.header replaces). Mirror that: only fill
    // headers the handler did not set itself.
    let headers = response.headers_mut();
    headers
        .entry("x-content-type-options")
        .or_insert_with(|| "nosniff".parse().expect("static header"));
    headers
        .entry("referrer-policy")
        .or_insert_with(|| "no-referrer".parse().expect("static header"));
    headers
        .entry("cache-control")
        .or_insert_with(|| "no-store".parse().expect("static header"));
    headers
        .entry("content-security-policy")
        .or_insert_with(|| "frame-ancestors 'none'".parse().expect("static header"));
    response
}

fn error_response(status: StatusCode, message: &str) -> Response {
    with_security_headers((status, axum::Json(json!({ "error": message }))).into_response())
}

/// Per-owner fixed-window limiter (upstream route config: 120/minute
/// on `POST /api/messages` and the audio route; key = owner id).
#[derive(Default)]
pub struct RateLimiter {
    hits: Mutex<HashMap<String, VecDeque<Instant>>>,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a hit; `Err(retry_after_secs)` when the window is full.
    pub fn allow(&self, key: &str, now: Instant, max: u32, window: Duration) -> Result<(), u64> {
        let mut hits = self.hits.lock().expect("rate limiter lock");
        let queue = hits.entry(key.to_string()).or_default();
        while let Some(oldest) = queue.front() {
            if now.duration_since(*oldest) >= window {
                queue.pop_front();
            } else {
                break;
            }
        }
        if queue.len() >= max as usize {
            let retry_after = queue
                .front()
                .map(|oldest| {
                    (*oldest + window)
                        .saturating_duration_since(now)
                        .as_secs()
                        .max(1)
                })
                .unwrap_or(1);
            return Err(retry_after);
        }
        queue.push_back(now);
        Ok(())
    }
}

/// Route middleware for `POST /api/messages` (and later the audio
/// route): 120 requests/minute per owner, upstream 429 shape.
pub async fn rate_limit_messages(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if !state.rate_limit_enabled {
        return with_security_headers(next.run(request).await);
    }
    match state.rate_limiter.allow(
        &state.owner_id,
        Instant::now(),
        120,
        Duration::from_secs(60),
    ) {
        Ok(()) => with_security_headers(next.run(request).await),
        Err(retry_after) => with_security_headers(
            (
                StatusCode::TOO_MANY_REQUESTS,
                axum::Json(json!({
                    "statusCode": 429,
                    "error": "Too Many Requests",
                    "message": format!("Rate limit exceeded, retry in {retry_after} seconds"),
                })),
            )
                .into_response(),
        ),
    }
}

fn presented(auth: &AuthConfig, headers: &axum::http::HeaderMap) -> bool {
    if !auth.any_configured() {
        // Phase 0 degraded mode: no credential source selected yet
        // (tests, first boot without a data root). Phase 1 wiring in
        // `main` always selects one outside tests.
        return true;
    }
    if let (Some(want), Some(got)) = (
        &auth.desktop_token,
        headers
            .get("x-nod-desktop-token")
            .and_then(|v| v.to_str().ok()),
    ) && timing_safe_eq(want, got)
    {
        return true;
    }
    if let (Some(want), Some(raw)) = (
        &auth.auth_token,
        headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok()),
    ) && let Some((scheme, token)) = raw.split_once(' ')
        && scheme.eq_ignore_ascii_case("bearer")
        && !token.is_empty()
        && !token.contains(char::is_whitespace)
        && timing_safe_eq(want, token)
    {
        return true;
    }
    if let (Some(want), Some(cookie)) = (
        &auth.access_key,
        headers.get(header::COOKIE).and_then(|v| v.to_str().ok()),
    ) {
        let prefix = format!("{}=", auth.cookie_name());
        for pair in cookie.split(';') {
            if let Some(value) = pair.trim().strip_prefix(&prefix)
                && timing_safe_eq(want, value)
            {
                return true;
            }
        }
    }
    false
}

/// Axum middleware replicating upstream `registerLocalAccess` hook
/// order (access.ts:94-173): security headers, Host check, webhook
/// bypass, Origin check, auth gate (with callback/bridge/open
/// exemptions), cross-site check.
pub async fn require_auth(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let (method, path, query) = (
        request.method().as_str().to_string(),
        request.uri().path().to_string(),
        request.uri().query().map(str::to_string),
    );
    // Owned header copies taken up front: a closure borrowing the
    // request across the `next.run` await would make this future !Send.
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let origin = request
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let sec_fetch_site = request
        .headers()
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let sec_fetch_mode = request
        .headers()
        .get("sec-fetch-mode")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let sec_fetch_dest = request
        .headers()
        .get("sec-fetch-dest")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    if !state.auth.hosts.is_empty() && !host_allowed(host.as_deref(), &state.auth.hosts) {
        return error_response(StatusCode::FORBIDDEN, "This host is not permitted.");
    }

    // Verified webhooks bypass Origin/auth/cross-site (non-desktop),
    // but were still host-checked above (access.ts:100-109).
    let webhook = matches!(
        (method.as_str(), path.as_str()),
        ("POST", "/api/webhooks/composio")
            | ("POST", "/api/webhooks/telegram")
            | ("POST", "/api/webhooks/whatsapp")
            | ("GET", "/api/webhooks/whatsapp")
    ) && !state.auth.desktop;
    if webhook {
        return with_security_headers(next.run(request).await);
    }

    match origin_verdict(origin.as_deref(), host.as_deref(), &state.auth) {
        OriginVerdict::Allow => {}
        OriginVerdict::Invalid => {
            return error_response(StatusCode::FORBIDDEN, "Invalid origin.");
        }
        OriginVerdict::Denied => {
            return error_response(StatusCode::FORBIDDEN, "This origin is not permitted.");
        }
    }

    let app_callback = is_app_callback(&method, &path, query.as_deref());
    let connection_bridge = is_connection_bridge(&method, &path);
    let open = app_callback || connection_bridge || is_exempt(&method, &path);
    if !open && !presented(&state.auth, request.headers()) {
        return error_response(StatusCode::UNAUTHORIZED, state.auth.denied_message());
    }

    let cross_site = sec_fetch_site.as_deref() == Some("cross-site");
    if cross_site {
        let bridge_navigation = connection_bridge
            && method == "GET"
            && sec_fetch_mode.as_deref() == Some("navigate")
            && sec_fetch_dest.as_deref() == Some("document");
        let page_navigation = is_page_navigation(&method, &path, request.headers());
        if !(app_callback || page_navigation || bridge_navigation) {
            return error_response(
                StatusCode::FORBIDDEN,
                "Cross-site requests are not permitted.",
            );
        }
    }

    with_security_headers(next.run(request).await)
}

/// Load or create the file access key at `{data_root}/access-key`
/// (43-char base64url, file mode 0600 in a 0700 directory), mirroring
/// upstream `localKey`.
pub fn ensure_access_key(data_root: &Path) -> Result<String, AccessError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::create_dir_all(data_root).map_err(|source| AccessError::Io {
            path: data_root.display().to_string(),
            source,
        })?;
        let _ = fs::set_permissions(data_root, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    fs::create_dir_all(data_root).map_err(|source| AccessError::Io {
        path: data_root.display().to_string(),
        source,
    })?;

    let path = data_root.join("access-key");
    match fs::read_to_string(&path) {
        Ok(existing) => {
            let key = existing.trim().to_string();
            if key.len() == 43 && valid_token_shape(&key) {
                return Ok(key);
            }
            return Err(AccessError::InvalidKeyFile {
                path: path.display().to_string(),
                reason: "expected 43 characters of [A-Za-z0-9_-]".to_string(),
            });
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(AccessError::Io {
                path: path.display().to_string(),
                source,
            });
        }
    }

    let key = random_access_key();
    fs::write(&path, format!("{key}\n")).map_err(|source| AccessError::Io {
        path: path.display().to_string(),
        source,
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

fn random_access_key() -> String {
    #[cfg(unix)]
    {
        use std::io::Read;
        let mut bytes = [0u8; 32];
        if let Ok(mut file) = fs::File::open("/dev/urandom")
            && file.read_exact(&mut bytes).is_ok()
        {
            return base64url(&bytes);
        }
    }
    // Non-Unix fallback: two UUIDv4 values carry 32 random bytes.
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
    base64url(&bytes)
}

/// Unpadded base64url encoding (32 bytes -> 43 chars).
fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            u32::from(chunk[0]) << 16,
            u32::from(*chunk.get(1).unwrap_or(&0)) << 8,
            u32::from(*chunk.get(2).unwrap_or(&0)),
        ];
        let combined = b[0] | b[1] | b[2];
        out.push(ALPHABET[(combined >> 18) as usize & 63] as char);
        out.push(ALPHABET[(combined >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[(combined >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[combined as usize & 63] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exemptions_are_the_literal_table() {
        assert!(is_exempt("POST", "/api/access"));
        assert!(is_exempt("GET", "/api/privacy"));
        assert!(is_exempt("POST", "/api/webhooks/telegram"));
        assert!(is_exempt("GET", "/api/webhooks/whatsapp"));
        assert!(!is_exempt("POST", "/api/webhooks/slack"));
        assert!(!is_exempt("GET", "/api/webhooks/telegram"));
        assert!(!is_exempt("POST", "/api/messages"));
    }

    #[test]
    fn host_allowlist_is_membership_in_the_computed_set() {
        let loopback = allowed_hosts(4310, false, None);
        assert!(host_allowed(Some("127.0.0.1:4310"), &loopback));
        assert!(host_allowed(Some("localhost:4310"), &loopback));
        assert!(host_allowed(None, &loopback));
        assert!(!host_allowed(Some("example.com"), &loopback));
        assert!(!host_allowed(Some("localhost"), &loopback));

        let public = allowed_hosts(4310, false, Some("https://nod.example.com"));
        assert_eq!(public, vec!["nod.example.com".to_string()]);
        assert!(host_allowed(Some("nod.example.com"), &public));
        assert!(!host_allowed(Some("nod.example.com:443"), &public));
        assert!(!host_allowed(Some("evil.example.com"), &public));

        let desktop = allowed_hosts(4310, true, None);
        assert_eq!(desktop, vec!["127.0.0.1:4310".to_string()]);
    }

    #[test]
    fn origin_verdict_matches_upstream_rules() {
        let auth = AuthConfig {
            port: 4310,
            hosts: allowed_hosts(4310, false, None),
            ..Default::default()
        };
        // No Origin header (native client) passes.
        assert_eq!(
            origin_verdict(None, Some("127.0.0.1:4310"), &auth),
            OriginVerdict::Allow
        );
        // Same-origin loopback passes.
        assert_eq!(
            origin_verdict(Some("http://127.0.0.1:4310"), Some("127.0.0.1:4310"), &auth),
            OriginVerdict::Allow
        );
        // Cross-origin denied; https on loopback denied; garbage invalid.
        assert_eq!(
            origin_verdict(Some("http://evil.example"), Some("127.0.0.1:4310"), &auth),
            OriginVerdict::Denied
        );
        assert_eq!(
            origin_verdict(
                Some("https://127.0.0.1:4310"),
                Some("127.0.0.1:4310"),
                &auth
            ),
            OriginVerdict::Denied
        );
        assert_eq!(
            origin_verdict(Some("not a url"), Some("127.0.0.1:4310"), &auth),
            OriginVerdict::Invalid
        );

        let public_auth = AuthConfig {
            port: 4310,
            hosts: vec!["nod.example.com".to_string()],
            public_origin: Some("https://nod.example.com".to_string()),
            ..Default::default()
        };
        assert_eq!(
            origin_verdict(
                Some("https://nod.example.com"),
                Some("nod.example.com"),
                &public_auth
            ),
            OriginVerdict::Allow
        );
        assert_eq!(
            origin_verdict(
                Some("https://evil.example.com"),
                Some("nod.example.com"),
                &public_auth
            ),
            OriginVerdict::Denied
        );
    }

    #[test]
    fn callback_and_bridge_shapes_are_pinned() {
        let state = "a".repeat(43);
        assert!(is_app_callback(
            "GET",
            "/api/apps/callback",
            Some(&format!("state={state}"))
        ));
        assert!(!is_app_callback(
            "GET",
            "/api/apps/callback",
            Some(&format!("state={state}&state={state}"))
        ));
        assert!(!is_app_callback(
            "GET",
            "/api/apps/callback",
            Some("state=short")
        ));
        assert!(is_connection_bridge(
            "POST",
            &format!("/api/apps/connect/{state}")
        ));
        assert!(!is_connection_bridge(
            "POST",
            &format!("/api/apps/connect/{state}/extra")
        ));
    }

    /// Plan §6/T15 parity form: the model-OAuth callback exemption is
    /// shape-only (`GET` + exactly one 43-char `state`). A live attempt
    /// token has that shape by construction, so it passes; an expired
    /// or unknown token with the same shape also passes the gate and
    /// is decided by the handler (masked HTML 400) — it does not fall
    /// through to auth. Only shape failures fall through to auth.
    #[test]
    fn model_oauth_callback_exemption_is_get_single_43_char_state_only() {
        let path = "/api/models/oauth/callback";
        let state = "a".repeat(43);

        // Live-attempt shape (and any 43-char state) passes, alone or
        // alongside the usual `code` callback parameter.
        assert!(is_app_callback(
            "GET",
            path,
            Some(&format!("state={state}"))
        ));
        assert!(is_app_callback(
            "GET",
            path,
            Some(&format!("code=abc&state={state}"))
        ));
        assert!(is_app_callback(
            "GET",
            path,
            Some(&format!("state={state}&code=abc"))
        ));

        // Non-GET is never exempt.
        for method in ["POST", "PUT", "DELETE", "HEAD", "PATCH"] {
            assert!(
                !is_app_callback(method, path, Some(&format!("state={state}"))),
                "{method} must not be exempt"
            );
        }

        // Multiple `state` params are never exempt, even if each is
        // a well-formed 43-char token.
        assert!(!is_app_callback(
            "GET",
            path,
            Some(&format!("state={state}&state={state}"))
        ));
        assert!(!is_app_callback(
            "GET",
            path,
            Some(&format!("code=x&state={state}&state={}", "b".repeat(43)))
        ));

        // Wrong length, invalid characters, and missing state fall
        // through to auth.
        assert!(!is_app_callback(
            "GET",
            path,
            Some(&format!("state={}", "a".repeat(42)))
        ));
        assert!(!is_app_callback(
            "GET",
            path,
            Some(&format!("state={}", "a".repeat(44)))
        ));
        assert!(!is_app_callback(
            "GET",
            path,
            Some(&format!("state=+{}", "a".repeat(42)))
        ));
        assert!(!is_app_callback("GET", path, Some("code=abc")));
        assert!(!is_app_callback("GET", path, Some("")));
        assert!(!is_app_callback("GET", path, None));

        // Other model-OAuth routes are not callback-exempt.
        assert!(!is_app_callback(
            "GET",
            "/api/models/oauth/complete",
            Some(&format!("state={state}"))
        ));
        assert!(!is_app_callback(
            "GET",
            "/api/models/oauth/callback/extra",
            Some(&format!("state={state}"))
        ));
    }

    #[test]
    fn rate_limiter_allows_window_then_denies_with_retry_after() {
        let limiter = RateLimiter::new();
        let start = Instant::now();
        for _ in 0..3 {
            assert!(
                limiter
                    .allow("owner", start, 3, Duration::from_secs(60))
                    .is_ok()
            );
        }
        let denied = limiter.allow("owner", start, 3, Duration::from_secs(60));
        assert_eq!(denied, Err(60));
        // Other owners have their own window.
        assert!(
            limiter
                .allow("other", start, 3, Duration::from_secs(60))
                .is_ok()
        );
        // After the window slides, hits expire.
        let later = start + Duration::from_secs(61);
        assert!(
            limiter
                .allow("owner", later, 3, Duration::from_secs(60))
                .is_ok()
        );
    }

    #[test]
    fn generated_keys_have_the_upstream_shape() {
        let key = random_access_key();
        assert_eq!(key.len(), 43);
        assert!(valid_token_shape(&key));
        assert_ne!(random_access_key(), random_access_key());
    }

    #[test]
    fn timing_safe_eq_requires_exact_match() {
        assert!(timing_safe_eq("abc", "abc"));
        assert!(!timing_safe_eq("abc", "abd"));
        assert!(!timing_safe_eq("abc", "abcd"));
    }
}
