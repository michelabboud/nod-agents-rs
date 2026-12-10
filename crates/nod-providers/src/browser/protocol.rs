//! Container-browser wire protocol (newline-JSON over the bridge
//! stdio / worker socket), ported from upstream
//! `src/providers/container-browser/protocol.ts`.
//!
//! Host -> worker frames: `multiplex`, `request`, `cancel`,
//! `input`, `data`. Worker -> host lines: responses, download
//! `chunk` frames, live `view` frames, and handoff `input`
//! results. This module owns frame shapes, the size caps
//! (16 MiB request / 17 MiB response / 4 MiB chunk), id
//! derivation, URL gating, and host-side secret masking. It does
//! not own transport lifecycle (see `client`).

use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

use nod_ports::computer::{
    BROWSER_CHUNK_BYTES, BROWSER_REQUEST_BYTES, BROWSER_RESPONSE_BYTES, BrowserError,
    BrowserErrorCode,
};

/// Worker namespace for a data root:
/// `sk-<sha256(abs(dataRoot)) hex[0:24]>` (upstream
/// `container-browser/index.ts:17-19` pattern `^sk-[a-f0-9]{24}$`).
pub fn namespace_for(data_root: &Path) -> String {
    format!(
        "sk-{}",
        short_hash(&absolutize(data_root).to_string_lossy())
    )
}

/// Per-thread daemon session id: `sk-<sha256(threadId) hex[0:24]>`
/// (upstream `browserSessionId`).
pub fn session_id_for(thread_id: &str) -> String {
    format!("sk-{}", short_hash(thread_id))
}

/// Owner browser profile directory under a data root (the profile
/// itself lives container-side; the host derives the same path
/// for worker configuration parity).
pub fn owner_profile_path(data_root: &Path) -> PathBuf {
    data_root.join("runtime").join("profiles").join("owner")
}

fn short_hash(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    digest[..12]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn absolutize(path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    }
}

/// Container name allowlist: `nod-browser` with an optional
/// `-<suffix>` or `_<suffix>` (upstream `container-browser/index.ts:29-31`).
pub fn valid_container_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("nod-browser") else {
        return false;
    };
    rest.is_empty()
        || (rest.strip_prefix(['-', '_']).is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        }))
}

/// Thread id shape: `^[a-zA-Z0-9_-]{1,100}$` (protocol validation).
pub fn valid_thread_id(thread_id: &str) -> bool {
    !thread_id.is_empty()
        && thread_id.len() <= 100
        && thread_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The browser URL gate (upstream `browserUrl`): `http:`/`https:`
/// only, no embedded credentials, host required. Port pinning is
/// the stricter preview path (`public_url`) and does not apply to
/// browser navigation.
pub fn validate_browser_url(raw: &str) -> Result<Url, BrowserError> {
    let url = Url::parse(raw).map_err(|err| {
        BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!("invalid browser url: {err}"),
        )
    })?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!("browser url scheme must be http or https: {}", url.scheme()),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            "browser url must not embed credentials",
        ));
    }
    if url.host_str().is_none() {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            "browser url must have a host",
        ));
    }
    Ok(url)
}

/// Validate a credential/card origin and return its serialized
/// origin (`scheme://host[:port]`). Same gate as
/// `validate_browser_url`; any path/query/fragment is dropped by
/// origin serialization.
pub fn validate_origin(raw: &str) -> Result<String, BrowserError> {
    let url = validate_browser_url(raw)?;
    Ok(url.origin().ascii_serialization())
}

// ---- Host -> worker frames -------------------------------------------------

/// `{"type":"multiplex"}` — first frame on a persistent bridge.
pub fn multiplex_value() -> Value {
    json!({ "type": "multiplex" })
}

/// One `request` frame. `params` is built by the client from port
/// types; the worker owns per-method validation.
pub fn request_value(
    id: &str,
    namespace: &str,
    thread_id: Option<&str>,
    method: &str,
    params: Value,
) -> Value {
    let mut frame = json!({
        "type": "request",
        "id": id,
        "namespace": namespace,
        "method": method,
        "params": params,
    });
    if let Some(thread_id) = thread_id {
        frame["threadId"] = Value::String(thread_id.to_string());
    }
    frame
}

/// `cancel` frame for an in-flight request id.
pub fn cancel_value(id: &str, namespace: &str) -> Value {
    json!({ "type": "cancel", "id": id, "namespace": namespace })
}

/// One upload `data` frame (`chunk` is base64, at most
/// `BROWSER_CHUNK_BYTES` decoded upstream).
pub fn data_value(id: &str, namespace: &str, chunk_b64: &str) -> Value {
    json!({
        "type": "data",
        "id": id,
        "namespace": namespace,
        "chunk": chunk_b64,
    })
}

/// Serialize one outbound frame, enforcing the 16 MiB request cap
/// before anything is written to the transport.
pub fn encode_frame(frame: &Value) -> Result<String, BrowserError> {
    let line = serde_json::to_string(frame).map_err(|err| {
        BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!("browser request serialization failed: {err}"),
        )
    })?;
    if line.len() > BROWSER_REQUEST_BYTES {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::ActionFailed,
            format!(
                "browser request is {} bytes, over the {BROWSER_REQUEST_BYTES} byte cap",
                line.len()
            ),
        ));
    }
    Ok(line)
}

// ---- Worker -> host frames -------------------------------------------------

/// Response metadata every worker response may carry (upstream
/// `browserResponse.metadata`): a status string plus the cached
/// screen state the host keeps per thread.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResponseMetadata {
    pub status: String,
    pub screen: Option<ScreenWire>,
}

/// Wire screen entry inside response metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScreenWire {
    pub thread_id: String,
    pub state: String,
    pub captured_at: Option<String>,
}

/// One parsed worker->host line.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedFrame {
    Response {
        id: String,
        ok: bool,
        result: Value,
        error: Option<String>,
        detail: Option<String>,
        metadata: Option<ResponseMetadata>,
    },
    /// Download bytes chunk (base64) for an in-flight download.
    Chunk { id: String, chunk_b64: String },
    /// One live-view frame (base64 image).
    View {
        id: String,
        image_b64: String,
        origin: Option<String>,
    },
    /// Handoff input acknowledgement from the worker.
    InputResult {
        id: String,
        input_id: String,
        ok: bool,
        text: Option<String>,
        error: Option<String>,
    },
}

fn frame_id(object: &serde_json::Map<String, Value>) -> Result<String, BrowserError> {
    object
        .get("id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            BrowserError::with_detail(BrowserErrorCode::Unavailable, "browser frame without an id")
        })
}

/// Parse one worker line. Oversize lines (>17 MiB) and malformed
/// JSON are transport failures: the caller fences mutating calls.
pub fn parse_line(line: &str) -> Result<ParsedFrame, BrowserError> {
    if line.len() > BROWSER_RESPONSE_BYTES {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::Unavailable,
            format!(
                "browser response line is {} bytes, over the {BROWSER_RESPONSE_BYTES} byte cap",
                line.len()
            ),
        ));
    }
    let value: Value = serde_json::from_str(line).map_err(|err| {
        BrowserError::with_detail(
            BrowserErrorCode::Unavailable,
            format!("malformed browser frame: {err}"),
        )
    })?;
    let Some(object) = value.as_object() else {
        return Err(BrowserError::with_detail(
            BrowserErrorCode::Unavailable,
            "browser frame is not an object",
        ));
    };
    let id = frame_id(object)?;
    if let Some(chunk) = object.get("chunk").and_then(Value::as_str) {
        return Ok(ParsedFrame::Chunk {
            id,
            chunk_b64: chunk.to_string(),
        });
    }
    if let Some(frame) = object.get("frame") {
        let image_b64 = frame
            .get("image")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                BrowserError::with_detail(
                    BrowserErrorCode::Unavailable,
                    "browser view frame without an image",
                )
            })?
            .to_string();
        let origin = frame
            .get("origin")
            .or_else(|| object.get("origin"))
            .and_then(Value::as_str)
            .map(str::to_string);
        return Ok(ParsedFrame::View {
            id,
            image_b64,
            origin,
        });
    }
    if let Some(input_id) = object.get("inputId").and_then(Value::as_str) {
        return Ok(ParsedFrame::InputResult {
            id,
            input_id: input_id.to_string(),
            ok: object.get("ok").and_then(Value::as_bool).unwrap_or(false),
            text: object
                .get("text")
                .and_then(Value::as_str)
                .map(str::to_string),
            error: object
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_string),
        });
    }
    if let Some(ok) = object.get("ok").and_then(Value::as_bool) {
        return Ok(ParsedFrame::Response {
            id,
            ok,
            result: object.get("result").cloned().unwrap_or(Value::Null),
            error: object
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_string),
            detail: object
                .get("detail")
                .and_then(Value::as_str)
                .map(str::to_string),
            metadata: object.get("metadata").and_then(parse_metadata),
        });
    }
    Err(BrowserError::with_detail(
        BrowserErrorCode::Unavailable,
        "unrecognized browser frame shape",
    ))
}

fn parse_metadata(value: &Value) -> Option<ResponseMetadata> {
    let screen = value.get("screen").and_then(|screen| {
        Some(ScreenWire {
            thread_id: screen.get("threadId")?.as_str()?.to_string(),
            state: screen.get("state")?.as_str()?.to_string(),
            captured_at: screen
                .get("capturedAt")
                .and_then(Value::as_str)
                .map(str::to_string),
        })
    });
    Some(ResponseMetadata {
        status: value
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        screen,
    })
}

/// Decoded chunk size guard used by the client when reassembling
/// downloads: a single chunk over the transfer cap is a protocol
/// violation (the 17 MiB line cap already bounds the base64).
pub fn chunk_within_cap(decoded_len: usize) -> bool {
    decoded_len <= BROWSER_CHUNK_BYTES
}

// ---- Host-side secret masking ----------------------------------------------

/// Query/hash parameter names whose values are always redacted
/// (upstream `redactBrowserUrl` token-ish set).
const SENSITIVE_PARAMS: &[&str] = &[
    "token",
    "access_token",
    "refresh_token",
    "id_token",
    "auth",
    "authorization",
    "session",
    "sessionid",
    "session_id",
    "sig",
    "signature",
    "key",
    "secret",
    "password",
    "passwd",
    "pwd",
    "otp",
    "pin",
    "cvv",
    "card",
    "ssn",
];

fn is_sensitive_param(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    SENSITIVE_PARAMS.contains(&lower.as_str()) || lower.ends_with("_token")
}

/// Redact literal secret occurrences (plus JSON-escaped,
/// percent-encoded, and grouped-digit variants) from returned
/// text. Upstream masking happens in-container over CDP; this
/// host-side pass is the defense-in-depth floor for everything
/// the model or logs later see.
pub fn redact_text(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if secret.is_empty() {
            continue;
        }
        for variant in secret_variants(secret) {
            if !variant.is_empty() {
                out = out.replace(&variant, "[redacted]");
            }
        }
    }
    out
}

fn secret_variants(secret: &str) -> Vec<String> {
    let mut variants = vec![secret.to_string()];
    // JSON string form without the quotes (escaped text in page JSON).
    if let Ok(encoded) = serde_json::to_string(secret) {
        variants.push(encoded.trim_matches('"').to_string());
    }
    variants.push(percent_encode(secret, false));
    variants.push(percent_encode(secret, true));
    // Grouped digits for card numbers typed with spaces/dashes.
    let digits: String = secret.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.len() >= 12 && digits.len() == secret.chars().filter(|c| !c.is_whitespace()).count() {
        for separator in [' ', '-'] {
            let grouped: Vec<String> = digits
                .as_bytes()
                .chunks(4)
                .map(|chunk| String::from_utf8_lossy(chunk).into_owned())
                .collect();
            variants.push(grouped.join(&separator.to_string()));
        }
        variants.push(digits);
    }
    variants.sort();
    variants.dedup();
    variants
}

fn percent_encode(value: &str, form: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            b' ' if form => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Redact a returned URL: strip userinfo, replace sensitive
/// query/hash values, then apply literal secret redaction.
/// Unparseable input still gets the literal pass.
pub fn redact_url(raw: &str, secrets: &[String]) -> String {
    let Ok(mut url) = Url::parse(raw) else {
        return redact_text(raw, secrets);
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    let pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(name, value)| {
            if is_sensitive_param(&name) {
                (name.into_owned(), "[redacted]".to_string())
            } else {
                (name.into_owned(), value.into_owned())
            }
        })
        .collect();
    if !pairs.is_empty() {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (name, value) in &pairs {
            serializer.append_pair(name, value);
        }
        url.set_query(Some(&serializer.finish()));
    }
    if let Some(fragment) = url.fragment().map(str::to_string) {
        url.set_fragment(Some(&redact_fragment(&fragment)));
    }
    redact_text(url.as_str(), secrets)
}

fn redact_fragment(fragment: &str) -> String {
    fragment
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((name, _)) if is_sensitive_param(name) => format!("{name}=[redacted]"),
            _ => pair.to_string(),
        })
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_url_gate() {
        assert!(validate_browser_url("https://example.com/a?x=1").is_ok());
        assert!(validate_browser_url("http://example.com").is_ok());
        for bad in [
            "ftp://example.com",
            "file:///etc/passwd",
            "https://user:pass@example.com/",
            "https://user@example.com/",
            "not a url",
            "https://",
            "about:blank",
        ] {
            assert!(validate_browser_url(bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn origin_serialization() {
        assert_eq!(
            validate_origin("https://Example.com:8443/login?x=1").unwrap(),
            "https://example.com:8443"
        );
        assert_eq!(
            validate_origin("https://example.com/login").unwrap(),
            "https://example.com"
        );
    }

    #[test]
    fn id_derivation_shapes() {
        let ns = namespace_for(Path::new("/tmp/nod-data"));
        assert_eq!(ns.len(), 27);
        assert!(ns.starts_with("sk-"));
        assert!(
            ns[3..]
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_eq!(ns, namespace_for(Path::new("/tmp/nod-data")));
        assert_ne!(ns, namespace_for(Path::new("/tmp/other-data")));
        // Relative and absolutized spellings agree.
        let relative = Path::new("nod-data-relative");
        let absolute = std::env::current_dir().unwrap().join(relative);
        assert_eq!(namespace_for(relative), namespace_for(&absolute));

        let session = session_id_for("thread-1");
        assert_eq!(session.len(), 27);
        assert!(session.starts_with("sk-"));
        assert_ne!(session, session_id_for("thread-2"));
        assert_eq!(
            owner_profile_path(Path::new("/data")),
            Path::new("/data/runtime/profiles/owner")
        );
    }

    #[test]
    fn container_and_thread_names() {
        for good in ["nod-browser", "nod-browser-1", "nod-browser_a-b"] {
            assert!(valid_container_name(good), "rejected {good}");
        }
        for bad in [
            "",
            "browser",
            "nod-browser-",
            "nod-browser-x y",
            "evil-nod-browser",
        ] {
            assert!(!valid_container_name(bad), "accepted {bad}");
        }
        assert!(valid_thread_id("abc_123-XYZ"));
        assert!(valid_thread_id(&"a".repeat(100)));
        assert!(!valid_thread_id(""));
        assert!(!valid_thread_id(&"a".repeat(101)));
        assert!(!valid_thread_id("has space"));
        assert!(!valid_thread_id("a/b"));
    }

    #[test]
    fn frame_parse_shapes() {
        let ok = parse_line(
            r#"{"id":"1","ok":true,"result":{"text":"hi"},"metadata":{"status":"live","screen":{"threadId":"t1","state":"live","capturedAt":"2026-01-01"}}}"#,
        )
        .unwrap();
        match ok {
            ParsedFrame::Response {
                id,
                ok: true,
                result,
                metadata: Some(meta),
                ..
            } => {
                assert_eq!(id, "1");
                assert_eq!(result["text"], "hi");
                assert_eq!(meta.screen.unwrap().thread_id, "t1");
            }
            other => panic!("unexpected {other:?}"),
        }
        let err = parse_line(r#"{"id":"2","ok":false,"error":"locked"}"#).unwrap();
        assert!(matches!(err, ParsedFrame::Response { ok: false, .. }));
        let chunk = parse_line(r#"{"id":"3","chunk":"aGk="}"#).unwrap();
        assert!(matches!(chunk, ParsedFrame::Chunk { .. }));
        let view =
            parse_line(r#"{"id":"4","frame":{"image":"aGk=","origin":"https://x.test"}}"#).unwrap();
        match view {
            ParsedFrame::View {
                image_b64, origin, ..
            } => {
                assert_eq!(image_b64, "aGk=");
                assert_eq!(origin.as_deref(), Some("https://x.test"));
            }
            other => panic!("unexpected {other:?}"),
        }
        let input = parse_line(r#"{"id":"5","inputId":"i1","ok":true,"text":"copied"}"#).unwrap();
        assert!(matches!(input, ParsedFrame::InputResult { .. }));
        assert!(parse_line("not json").is_err());
        assert!(parse_line(r#"{"noId":true}"#).is_err());
        assert!(parse_line(r#"{"id":"6","mystery":1}"#).is_err());
    }

    #[test]
    fn frame_caps_enforced() {
        let huge = "x".repeat(BROWSER_RESPONSE_BYTES + 1);
        assert!(parse_line(&huge).is_err());
        let frame = json!({"type":"request","params":{"blob": "x".repeat(BROWSER_REQUEST_BYTES)}});
        assert!(encode_frame(&frame).is_err());
        let small = json!({"type":"request","id":"1"});
        assert!(encode_frame(&small).is_ok());
        assert!(chunk_within_cap(BROWSER_CHUNK_BYTES));
        assert!(!chunk_within_cap(BROWSER_CHUNK_BYTES + 1));
    }

    #[test]
    fn masking_text_and_url() {
        let secrets = vec!["hunter2!".to_string(), "4111111111111111".to_string()];
        assert_eq!(
            redact_text("pw is hunter2! ok", &secrets),
            "pw is [redacted] ok"
        );
        // Percent-encoded variant.
        assert_eq!(redact_text("pw=hunter2%21", &secrets), "pw=[redacted]");
        // Grouped card digits.
        assert_eq!(
            redact_text("card 4111 1111 1111 1111 end", &secrets),
            "card [redacted] end"
        );
        let url = redact_url(
            "https://user:pass@example.com/login?token=abc&next=/home#session=zzz&view=full",
            &secrets,
        );
        assert!(!url.contains("user:pass"), "{url}");
        assert!(!url.contains("abc"), "{url}");
        assert!(!url.contains("zzz"), "{url}");
        assert!(
            url.contains("next=%2Fhome") || url.contains("next=/home"),
            "{url}"
        );
        assert!(url.contains("view=full"), "{url}");
        // Unparseable input still gets the literal pass.
        assert_eq!(redact_url("hunter2!", &secrets), "[redacted]");
    }
}
