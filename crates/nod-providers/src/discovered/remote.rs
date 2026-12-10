//! Port of `createDiscoveredTransport` + `withRemoteMcp` +
//! `connectRemoteMcp` (remote.ts:241-515) over rmcp.
//!
//! Parity notes (rmcp has no upstream-fetch injection point):
//! - The reqwest client is pinned to the validated address for the
//!   endpoint host and follows only same-origin redirects (at most 5),
//!   mirroring upstream's `redirect: 'error'` wrapper semantics for the
//!   endpoint host. A redirect to a *different path on the same origin*
//!   is followed; cross-origin redirects stop the chain and surface as
//!   the 3xx response — upstream rejects those with an error instead.
//! - Per-operation timeout is a fixed 600s (upstream resets it on
//!   progress notifications; rmcp exposes no per-request timeout hook,
//!   so a slow-but-progressing call is bounded at 600s).
//! - Connect timeout is 60s, idle close 60s, as upstream.

use std::{
    collections::HashMap,
    future::Future,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use rmcp::{
    RoleClient, ServiceExt,
    model::{
        CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation,
        PaginatedRequestParams,
    },
    service::{ClientInitializeError, RunningService},
    transport::{
        StreamableHttpClientTransport,
        streamable_http_client::{
            HttpStatusError, StreamableHttpClientTransportConfig, StreamableHttpError,
        },
    },
};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;
use url::Url;

use nod_ports::{
    DiscoveredCatalog, DiscoveredHttpResponse, DiscoveredTool, DiscoveredTransport,
    DiscoveredTransportError,
};

use crate::composio_files::app_file;
use crate::discovered::{
    fetch::{SafeRemoteFetch, pinned_client, public_endpoint},
    legacy_sse::connect_legacy_sse,
    normalize::{compact, failure_text, mcp_files, without_schema_patterns},
};
use crate::public_web::AddressResolver;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(600);
const IDLE_CLOSE: Duration = Duration::from_secs(60);

type EndpointValidator = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send>> + Send + Sync,
>;

type ClientService = RunningService<RoleClient, ClientConfig>;

#[derive(Clone)]
struct ConnectError {
    message: String,
    status: Option<u16>,
}

struct PoolEntry {
    ready: OnceCell<Result<Arc<ClientService>, ConnectError>>,
    active: Mutex<usize>,
    closed: AtomicBool,
    idle: Mutex<Option<tokio::task::AbortHandle>>,
}

impl PoolEntry {
    fn new() -> Self {
        Self {
            ready: OnceCell::new(),
            active: Mutex::new(0),
            closed: AtomicBool::new(false),
            idle: Mutex::new(None),
        }
    }

    fn cancel_idle(&self) {
        if let Some(handle) = self.idle.lock().expect("idle lock").take() {
            handle.abort();
        }
    }
}

type Pool = Arc<Mutex<HashMap<String, Arc<PoolEntry>>>>;

/// The discovered remote transport (`createDiscoveredTransport`).
#[derive(Clone)]
pub struct RemoteTransport {
    fetch: Arc<SafeRemoteFetch>,
    validate_endpoint: EndpointValidator,
    pool: Pool,
}

impl RemoteTransport {
    /// Default transport: public pinned fetch + public-endpoint guard.
    pub fn new(fetch: Arc<SafeRemoteFetch>) -> Self {
        let resolver: Arc<dyn AddressResolver> = Arc::new(crate::public_web::SystemResolver);
        Self::with_validator(
            fetch,
            Arc::new(move |value: String| {
                let resolver = resolver.clone();
                Box::pin(async move { public_endpoint(&value, resolver.as_ref()).await })
            }),
        )
    }

    pub fn with_validator(
        fetch: Arc<SafeRemoteFetch>,
        validate_endpoint: EndpointValidator,
    ) -> Self {
        Self {
            fetch,
            validate_endpoint,
            pool: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn pool_key(endpoint: &str, headers: &Map<String, Value>) -> String {
        let mut entries: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| {
                let text = value
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
                (name.clone(), text)
            })
            .collect();
        entries.sort();
        let payload = serde_json::json!([endpoint, entries]);
        let digest = Sha256::digest(serde_json::to_string(&payload).expect("json").as_bytes());
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    }

    fn release(pool: &Pool, key: &str, entry: &Arc<PoolEntry>) {
        {
            let mut map = pool.lock().expect("pool lock");
            if map
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, entry))
            {
                map.remove(key);
            }
        }
        entry.cancel_idle();
        if entry.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Some(Ok(service)) = entry.ready.get() {
            service.cancellation_token().cancel();
        }
    }

    async fn with_service<T, F, Fut>(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        cancel: Option<CancellationToken>,
        operation: F,
    ) -> Result<T, DiscoveredTransportError>
    where
        F: FnOnce(Arc<ClientService>) -> Fut,
        Fut: Future<Output = Result<T, String>> + Send,
    {
        if let Some(token) = &cancel
            && token.is_cancelled()
        {
            return Err(DiscoveredTransportError::new("This operation was aborted."));
        }
        let key = Self::pool_key(endpoint, headers);
        let entry = {
            let mut map = self.pool.lock().expect("pool lock");
            map.entry(key.clone())
                .or_insert_with(|| Arc::new(PoolEntry::new()))
                .clone()
        };
        *entry.active.lock().expect("active lock") += 1;
        entry.cancel_idle();

        let mut service: Option<Arc<ClientService>> = None;
        let outcome: Result<T, DiscoveredTransportError> = async {
            let ready = entry.ready.get_or_init(|| {
                let transport = self.clone();
                let endpoint = endpoint.to_string();
                let headers = headers.clone();
                let entry = entry.clone();
                let key = key.clone();
                async move { transport.connect(&endpoint, &headers, entry, &key).await }
            });
            let connected = match &cancel {
                Some(token) => tokio::select! {
                    result = ready => result.clone(),
                    _ = token.cancelled() => {
                        return Err(DiscoveredTransportError::new("This operation was aborted."));
                    }
                },
                None => ready.await.clone(),
            };
            let connected = connected.map_err(|error| DiscoveredTransportError {
                message: error.message,
                status: error.status,
                reason: None,
            })?;
            service = Some(connected.clone());
            let op = operation(connected);
            if let Some(token) = &cancel {
                tokio::select! {
                    result = tokio::time::timeout(REQUEST_TIMEOUT, op) => {
                        match result {
                            Ok(Ok(value)) => Ok(value),
                            Ok(Err(message)) => Err(DiscoveredTransportError::new(message)),
                            Err(_) => Err(DiscoveredTransportError::new(
                                "The remote MCP operation timed out.",
                            )),
                        }
                    }
                    _ = token.cancelled() => {
                        Err(DiscoveredTransportError::new("This operation was aborted."))
                    }
                }
            } else {
                match tokio::time::timeout(REQUEST_TIMEOUT, op).await {
                    Ok(Ok(value)) => Ok(value),
                    Ok(Err(message)) => Err(DiscoveredTransportError::new(message)),
                    Err(_) => Err(DiscoveredTransportError::new(
                        "The remote MCP operation timed out.",
                    )),
                }
            }
        }
        .await;

        if let Err(error) = &outcome {
            let aborted = cancel.as_ref().is_some_and(|t| t.is_cancelled())
                || error.message == "This operation was aborted.";
            let per_call = aborted || service.is_some();
            let active = *entry.active.lock().expect("active lock");
            if active > 1 && per_call {
                let mut map = self.pool.lock().expect("pool lock");
                if map
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &entry))
                {
                    map.remove(&key);
                }
            } else {
                Self::release(&self.pool, &key, &entry);
            }
            let _ = error;
        }
        let remaining = {
            let mut active = entry.active.lock().expect("active lock");
            *active -= 1;
            *active
        };
        if remaining == 0 {
            let in_pool = {
                let map = self.pool.lock().expect("pool lock");
                map.get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &entry))
            };
            if in_pool {
                let pool = self.pool.clone();
                let key = key.clone();
                let entry_for_task = entry.clone();
                let handle = tokio::spawn(async move {
                    tokio::time::sleep(IDLE_CLOSE).await;
                    Self::release(&pool, &key, &entry_for_task);
                })
                .abort_handle();
                *entry.idle.lock().expect("idle lock") = Some(handle);
            } else {
                Self::release(&self.pool, &key, &entry);
            }
        }
        outcome
    }

    async fn connect(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        entry: Arc<PoolEntry>,
        key: &str,
    ) -> Result<Arc<ClientService>, ConnectError> {
        let header_pairs = string_headers(headers);
        let (url, address) = (self.fetch.validator())(endpoint.to_string())
            .await
            .map_err(|message| ConnectError {
                message,
                status: None,
            })?;
        let client = mcp_client(&url, &address);
        let mut custom = HashMap::new();
        for (name, value) in &header_pairs {
            let header_name = name.parse::<http::HeaderName>().map_err(|_| ConnectError {
                message: format!("The header '{name}' is invalid."),
                status: None,
            })?;
            let header_value = http::HeaderValue::from_str(value).map_err(|_| ConnectError {
                message: format!("The header '{name}' is invalid."),
                status: None,
            })?;
            custom.insert(header_name, header_value);
        }
        let config = StreamableHttpClientTransportConfig::with_uri(url.as_str().to_string())
            .custom_headers(custom);
        let transport = StreamableHttpClientTransport::with_client(client, config);
        let handler = client_config();
        match tokio::time::timeout(CONNECT_TIMEOUT, handler.serve(transport)).await {
            Ok(Ok(running)) => Ok(Arc::new(running)),
            Ok(Err(error)) => {
                let status = http_status_of(&error);
                let fallback =
                    status.is_some_and(|s| (400..500).contains(&s) && s != 401 && s != 403);
                if !fallback {
                    return Err(ConnectError {
                        message: error.to_string(),
                        status,
                    });
                }
                let original = ConnectError {
                    message: error.to_string(),
                    status,
                };
                let pool = self.pool.clone();
                let key = key.to_string();
                let dropped_entry = entry.clone();
                let on_error: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                    Self::release(&pool, &key, &dropped_entry);
                });
                match self
                    .connect_legacy(url.clone(), &address, header_pairs.clone(), on_error)
                    .await
                {
                    Ok(running) => Ok(running),
                    Err(_) => Err(original),
                }
            }
            Err(_) => Err(ConnectError {
                message: "The remote MCP connection timed out.".into(),
                status: None,
            }),
        }
    }

    async fn connect_legacy(
        &self,
        url: Url,
        address: &str,
        headers: Vec<(String, String)>,
        on_error: Arc<dyn Fn() + Send + Sync>,
    ) -> Result<Arc<ClientService>, ConnectError> {
        let client = mcp_client(&url, address);
        let endpoint = url.to_string();
        let transport = connect_legacy_sse(client, &endpoint, &headers, on_error)
            .await
            .map_err(|message| ConnectError {
                message,
                status: None,
            })?;
        let handler = client_config();
        match tokio::time::timeout(CONNECT_TIMEOUT, handler.serve(transport)).await {
            Ok(Ok(running)) => Ok(Arc::new(running)),
            Ok(Err(error)) => Err(ConnectError {
                message: error.to_string(),
                status: http_status_of(&error),
            }),
            Err(_) => Err(ConnectError {
                message: "The remote MCP connection timed out.".into(),
                status: None,
            }),
        }
    }
}

fn client_config() -> ClientConfig {
    ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("nod", "0.1.0"),
    )
}

fn string_headers(headers: &Map<String, Value>) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let text = value
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| serde_json::to_string(value).unwrap_or_default());
            (name.clone(), text)
        })
        .collect()
}

/// Pinned reqwest client for MCP traffic: same-origin redirects only
/// (at most five), mirroring upstream's `redirect: 'error'` fetch
/// wrapper on the endpoint origin.
fn mcp_client(url: &Url, address: &str) -> reqwest::Client {
    let policy = reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() >= 5 {
            attempt.stop()
        } else {
            let first = &attempt.previous()[0];
            let next = attempt.url();
            if next.scheme() == first.scheme()
                && next.host_str() == first.host_str()
                && next.port_or_known_default() == first.port_or_known_default()
            {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }
    });
    let mut builder = reqwest::Client::builder()
        .redirect(policy)
        .no_proxy()
        .user_agent("nod/0.1.0");
    if let Some(host) = url.host_str()
        && host.trim_matches(['[', ']']).parse::<IpAddr>().is_err()
        && let Ok(ip) = address.parse::<IpAddr>()
    {
        let port = url.port_or_known_default().unwrap_or(443);
        builder = builder.resolve_to_addrs(host, &[SocketAddr::new(ip, port)]);
    }
    builder
        .build()
        .unwrap_or_else(|_| pinned_client(url, address).expect("pinned client"))
}

/// Extracts the HTTP status from a failed initialize handshake, for the
/// SSE-fallback rule (numeric 4xx except 401/403).
fn http_status_of(error: &ClientInitializeError) -> Option<u16> {
    let ClientInitializeError::TransportError { error, .. } = error else {
        return None;
    };
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error.error.as_ref());
    while let Some(err) = current {
        if let Some(streamable) = err.downcast_ref::<StreamableHttpError<reqwest::Error>>() {
            let status = match streamable {
                StreamableHttpError::HttpStatus(status) => Some(status.status),
                StreamableHttpError::Client(reqwest_error) => {
                    reqwest_error.status().map(|s| s.as_u16())
                }
                StreamableHttpError::AuthRequired(_) => Some(401),
                StreamableHttpError::InsufficientScope(_) => Some(403),
                // rmcp's reqwest client reports non-429/5xx HTTP failures
                // (the exact statuses the SSE fallback keys on) only as
                // this string variant: "HTTP {status}: {body}". Parse the
                // leading status code back out.
                StreamableHttpError::UnexpectedServerResponse(text) => text
                    .strip_prefix("HTTP ")
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|code| code.parse::<u16>().ok())
                    .filter(|code| (100..600).contains(code)),
                _ => None,
            };
            if status.is_some() {
                return status;
            }
        }
        if let Some(status_error) = err.downcast_ref::<HttpStatusError>() {
            return Some(status_error.status);
        }
        if let Some(reqwest_error) = err.downcast_ref::<reqwest::Error>()
            && let Some(status) = reqwest_error.status()
        {
            return Some(status.as_u16());
        }
        current = err.source();
    }
    None
}

fn truncate_utf16(text: &str, units: usize) -> String {
    if text.encode_utf16().count() <= units {
        return text.to_string();
    }
    let kept: Vec<u16> = text.encode_utf16().take(units).collect();
    String::from_utf16_lossy(&kept)
}

/// Upstream `textType` heuristic (remote.ts:19-20), without regex:
/// empty, any `text/…`, `+json`/`/json`, `+xml`/`/xml`, or the two
/// `application/` script/form types.
fn is_text_type(content_type: &str) -> bool {
    let lower = content_type.to_ascii_lowercase();
    let base = lower.split(';').next().unwrap_or("").trim();
    if base.is_empty() || base.starts_with("text/") {
        return true;
    }
    let boundary = |needle: &str| -> bool {
        let mut from = 0;
        while let Some(pos) = base[from..].find(needle) {
            let at = from + pos + needle.len();
            let next = base[at..].chars().next();
            if next.is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_')) {
                return true;
            }
            from = at;
        }
        false
    };
    boundary("/json")
        || boundary("+json")
        || boundary("/xml")
        || boundary("+xml")
        || base == "application/x-www-form-urlencoded"
        || base == "application/javascript"
}

/// `filename\*?=(?:UTF-8'')?"?([^";]+)` from the disposition header.
fn disposition_filename(disposition: &str) -> Option<String> {
    let lower = disposition.to_ascii_lowercase();
    let start = lower.find("filename")? + "filename".len();
    let mut rest = &disposition[start..];
    if let Some(stripped) = rest.strip_prefix('*') {
        rest = stripped;
    }
    rest = rest.strip_prefix('=')?;
    if let Some(stripped) = rest
        .get(..7)
        .filter(|prefix| prefix.eq_ignore_ascii_case("UTF-8''"))
        .map(|_| &rest[7..])
    {
        rest = stripped;
    }
    if let Some(stripped) = rest.strip_prefix('"') {
        rest = stripped;
    }
    let end = rest.find(['"', ';']).unwrap_or(rest.len());
    Some(rest[..end].to_string())
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(byte) = std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
        {
            out.push(byte);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[async_trait]
impl DiscoveredTransport for RemoteTransport {
    async fn validate_endpoint(&self, endpoint: &str) -> Result<String, DiscoveredTransportError> {
        (self.validate_endpoint)(endpoint.to_string())
            .await
            .map_err(DiscoveredTransportError::new)
    }

    async fn http(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        method: &str,
        body: Option<Value>,
        cancel: Option<CancellationToken>,
    ) -> Result<DiscoveredHttpResponse, DiscoveredTransportError> {
        let mut request_headers = string_headers(headers);
        request_headers.push(("Accept".into(), "application/json, */*;q=0.1".into()));
        if body.is_some() {
            request_headers.push(("Content-Type".into(), "application/json".into()));
        }
        let body_bytes = body
            .as_ref()
            .map(|value| {
                serde_json::to_vec(value).map_err(|e| DiscoveredTransportError::new(e.to_string()))
            })
            .transpose()?;
        let response = self
            .fetch
            .fetch(
                endpoint,
                method,
                &request_headers,
                body_bytes,
                cancel,
                false,
            )
            .await
            .map_err(DiscoveredTransportError::new)?;
        let content = String::from_utf8_lossy(&response.body).into_owned();
        if !response.ok() {
            return Err(DiscoveredTransportError::with_status(
                format!(
                    "The remote API request failed ({}): {}",
                    response.status,
                    truncate_utf16(&content, 4000)
                ),
                response.status,
            ));
        }
        let parsed = serde_json::from_slice::<Value>(&response.body).ok();
        let content_type = response.header("content-type").unwrap_or_default();
        let disposition = response.header("content-disposition").unwrap_or_default();
        let binary = !response.body.is_empty()
            && (!is_text_type(content_type)
                || disposition
                    .trim_start()
                    .to_ascii_lowercase()
                    .starts_with("attachment")
                || (parsed.is_none() && content.encode_utf16().count() > 18_000));
        if binary {
            let name = disposition_filename(disposition)
                .or_else(|| Url::parse(endpoint).ok().map(|url| url.path().to_string()))
                .map(|n| percent_decode(&n));
            let file = app_file(name.as_deref(), Some(content_type), response.body.clone())
                .map_err(DiscoveredTransportError::new)?;
            return Ok(DiscoveredHttpResponse::File {
                status: response.status,
                file,
            });
        }
        Ok(DiscoveredHttpResponse::Body {
            status: response.status,
            body: parsed.unwrap_or(Value::String(content)),
        })
    }

    async fn list_tools(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        cancel: Option<CancellationToken>,
    ) -> Result<DiscoveredCatalog, DiscoveredTransportError> {
        self.with_service(endpoint, headers, cancel, |service| async move {
            let mut tools: Vec<DiscoveredTool> = Vec::new();
            let mut cursor: Option<String> = None;
            for _ in 0..20 {
                let params = PaginatedRequestParams::default().with_cursor(cursor.clone());
                let listed = service
                    .list_tools(Some(params))
                    .await
                    .map_err(|e| e.to_string())?;
                for tool in listed.tools {
                    tools.push(DiscoveredTool {
                        name: tool.name.into_owned(),
                        description: tool.description.map(|d| d.into_owned()),
                        input_schema: without_schema_patterns(
                            &serde_json::to_value(&*tool.input_schema)
                                .unwrap_or(Value::Object(Map::new())),
                        ),
                        annotations: tool
                            .annotations
                            .as_ref()
                            .and_then(|a| serde_json::to_value(a).ok()),
                    });
                }
                cursor = listed.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            let instructions = service
                .peer_info()
                .and_then(|info| info.instructions.clone());
            Ok(DiscoveredCatalog {
                tools,
                instructions,
            })
        })
        .await
    }

    async fn call_tool(
        &self,
        endpoint: &str,
        headers: &Map<String, Value>,
        name: &str,
        input: &Map<String, Value>,
        cancel: Option<CancellationToken>,
    ) -> Result<Value, DiscoveredTransportError> {
        let name = name.to_string();
        let arguments = Value::Object(input.clone());
        self.with_service(endpoint, headers, cancel, |service| async move {
            let map = match serde_json::from_value::<serde_json::Map<String, Value>>(arguments) {
                Ok(map) => map,
                Err(error) => return Err(error.to_string()),
            };
            let params = CallToolRequestParams::new(name).with_arguments(map);
            let result = service.call_tool(params).await.map_err(|e| e.to_string())?;
            if result.is_error == Some(true) {
                let content = serde_json::to_value(&result.content).unwrap_or(Value::Null);
                return Err(format!(
                    "The remote MCP tool failed: {}",
                    failure_text(&content)
                ));
            }
            let value = serde_json::to_value(&result).map_err(|e| e.to_string())?;
            Ok(mcp_files(&compact(&value)))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_type_heuristic() {
        assert!(is_text_type(""));
        assert!(is_text_type("text/plain; charset=utf-8"));
        assert!(is_text_type("application/json"));
        assert!(is_text_type("application/vnd.x+json; charset=utf-8"));
        assert!(is_text_type("application/atom+xml"));
        assert!(is_text_type("application/javascript"));
        assert!(is_text_type("application/x-www-form-urlencoded"));
        assert!(!is_text_type("application/octet-stream"));
        assert!(!is_text_type("image/png"));
        assert!(!is_text_type("application/jsonx"));
    }

    #[test]
    fn disposition_filename_extraction() {
        assert_eq!(
            disposition_filename("attachment; filename=\"report.pdf\"").as_deref(),
            Some("report.pdf")
        );
        assert_eq!(
            disposition_filename("attachment; filename*=UTF-8''my%20file.txt; size=3").as_deref(),
            Some("my%20file.txt")
        );
        assert_eq!(disposition_filename("inline"), None);
    }

    #[test]
    fn pool_key_changes_with_headers() {
        let a = serde_json::json!({"Authorization": "Bearer one"});
        let b = serde_json::json!({"Authorization": "Bearer two"});
        let a_map = a.as_object().unwrap();
        let b_map = b.as_object().unwrap();
        assert_ne!(
            RemoteTransport::pool_key("https://x.test/mcp", a_map),
            RemoteTransport::pool_key("https://x.test/mcp", b_map)
        );
        assert_eq!(
            RemoteTransport::pool_key("https://x.test/mcp", a_map),
            RemoteTransport::pool_key("https://x.test/mcp", a_map)
        );
    }
}
