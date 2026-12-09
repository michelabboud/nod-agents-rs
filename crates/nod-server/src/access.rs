//! Local access control (port of `src/server/access.ts` core rules).
//!
//! Three credential sources, exactly one selected per deployment by the
//! composition root: desktop per-launch token (header injected by the
//! shell), `NOD_AUTH_TOKEN` bearer (self-hosted), or the file access key
//! exchanged for an HttpOnly cookie (`POST /api/access`). Loopback is
//! never treated as identity. Exemptions are a literal table — see
//! [`is_exempt`] — including the three literal webhook paths.

use std::fs;
use std::io;
use std::path::Path;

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
    /// Host part of `NOD_PUBLIC_URL` when configured (public deploys).
    pub public_host: Option<String>,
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
        if self.desktop {
            "Desktop sign-in required."
        } else if self.auth_token.is_some() {
            "Sign-in required."
        } else {
            "This link is no longer valid."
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

/// Host allow-list: loopback always; otherwise only the configured
/// public host (self-hosted behind a proxy still sends its public Host).
pub fn host_allowed(host_header: Option<&str>, public_host: Option<&str>) -> bool {
    let Some(host) = host_header else {
        return true; // HTTP/1.0-style request without Host: nothing to pin
    };
    if is_loopback_host(host) {
        return true;
    }
    match public_host {
        Some(public) => host == public || host.starts_with(&format!("{public}:")),
        None => false,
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
    if let (Some(want), Some(got)) = (
        &auth.auth_token,
        headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer ")),
    ) && timing_safe_eq(want, got)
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

/// Axum middleware enforcing host allow-list + owner credential on
/// every protected `/api` route.
pub async fn require_auth(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let (method, path) = (
        request.method().as_str().to_string(),
        request.uri().path().to_string(),
    );
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if !host_allowed(host.as_deref(), state.auth.public_host.as_deref()) {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({ "error": "Host is not allowed." })),
        )
            .into_response();
    }
    if is_exempt(&method, &path) || presented(&state.auth, request.headers()) {
        return next.run(request).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        axum::Json(json!({ "error": state.auth.denied_message() })),
    )
        .into_response()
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
    fn host_allowlist_accepts_loopback_and_configured_public_only() {
        assert!(host_allowed(Some("127.0.0.1:4310"), None));
        assert!(host_allowed(Some("localhost"), None));
        assert!(!host_allowed(Some("example.com"), None));
        assert!(host_allowed(
            Some("nod.example.com"),
            Some("nod.example.com")
        ));
        assert!(host_allowed(
            Some("nod.example.com:443"),
            Some("nod.example.com")
        ));
        assert!(!host_allowed(
            Some("evil.example.com"),
            Some("nod.example.com")
        ));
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
