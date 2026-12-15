//! Port of the fetch half of `providers/discovered/remote.ts`:
//! `safeRemoteFetch`, `publicHttps`, `ownerAddress`, `ownerFetch`.
//!
//! Every request is validated first and then sent to the validated IP
//! (DNS pinning), never to whatever the hostname resolves to at send
//! time. Plain HTTP is refused unless the owner fetch is in use. The
//! overall deadline is one hour with a ten-minute idle reset per chunk;
//! a request/response pair that is an SSE stream has no deadline.

use std::{
    future::Future,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use tokio_util::sync::CancellationToken;
use url::Url;

use crate::public_web::{AddressResolver, is_public_address, public_url};

/// Upstream `fileBytes` (shared/files.ts).
pub const FILE_BYTES: usize = 90 * 1024 * 1024;
/// Upstream response cap: base64-expansion of FILE_BYTES plus 1 MiB.
pub const RESPONSE_BYTES: usize = FILE_BYTES.div_ceil(3) * 4 + 1024 * 1024;

const DEADLINE: Duration = Duration::from_secs(3600);
const IDLE: Duration = Duration::from_secs(600);
pub const USER_AGENT: &str = "nod/0.1.0";

/// Validates a target URL string and returns the URL plus the pinned
/// address to connect to.
pub type ValidateFuture =
    Pin<Box<dyn Future<Output = Result<(Url, String), String>> + Send + 'static>>;
/// The validator shape upstream injects (`publicUrl`, `ownerAddress`).
pub type ValidateFn = Arc<dyn Fn(String) -> ValidateFuture + Send + Sync>;

/// A fully-read response from the pinned fetch.
#[derive(Debug, Clone)]
pub struct PinnedResponse {
    pub status: u16,
    /// Header name (lowercased) to value; repeats joined with ", ".
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl PinnedResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

fn idle_message(left: Duration) -> &'static str {
    if left > IDLE {
        "The remote server sent nothing for 10 minutes."
    } else {
        "The remote request did not finish within an hour."
    }
}

async fn cancelled(cancel: &Option<CancellationToken>) -> Result<(), String> {
    if let Some(token) = cancel {
        token.cancelled().await;
        return Err("This operation was aborted.".to_string());
    }
    std::future::pending::<()>().await;
    Ok(())
}

/// The `safeRemoteFetch` equivalent: validate, pin, fetch with redirect
/// handling and size/deadline guards.
#[derive(Clone)]
pub struct SafeRemoteFetch {
    validate: ValidateFn,
    plain_http: bool,
}

impl SafeRemoteFetch {
    /// Default transport fetch: public HTTPS only.
    pub fn public(resolver: Arc<dyn AddressResolver>) -> Self {
        Self {
            validate: public_validate(resolver),
            plain_http: false,
        }
    }

    /// Owner fetch: the saved origin (or its loopback equivalent), with
    /// plain HTTP allowed off-loopback only toward private addresses.
    pub fn owner(origin: &str, elsewhere: Option<ValidateFn>) -> Self {
        Self {
            validate: owner_address(origin, elsewhere),
            plain_http: true,
        }
    }

    pub fn validator(&self) -> &ValidateFn {
        &self.validate
    }

    async fn validate(
        &self,
        value: &str,
        cancel: &Option<CancellationToken>,
    ) -> Result<(Url, String), String> {
        let future = (self.validate)(value.to_string());
        if let Some(token) = cancel {
            tokio::select! {
                result = future => result,
                _ = token.cancelled() => Err("This operation was aborted.".to_string()),
            }
        } else {
            future.await
        }
    }

    /// Fetch `value` with the upstream redirect rules: at most 5 hops,
    /// re-validated per hop; cross-origin hops strip all headers except
    /// accept/content-type/user-agent, and are refused outright when
    /// `redirect_error` is set (the MCP transport wrapper).
    #[allow(clippy::too_many_arguments)]
    pub async fn fetch(
        &self,
        value: &str,
        method: &str,
        headers: &[(String, String)],
        body: Option<Vec<u8>>,
        cancel: Option<CancellationToken>,
        redirect_error: bool,
    ) -> Result<PinnedResponse, String> {
        let mut headers: Vec<(String, String)> = headers.to_vec();
        if !headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("user-agent"))
        {
            headers.push(("user-agent".into(), USER_AGENT.into()));
        }
        let mut method = method.to_string();
        let mut body = body;
        let mut target = value.to_string();
        let mut redirects = 5u32;
        let deadline_start = Instant::now();
        let mut sse_stream = false;
        loop {
            let (url, address) = self.validate(&target, &cancel).await?;
            if url.scheme() == "http" && !self.plain_http {
                return Err("The connection must use HTTPS.".to_string());
            }
            if let Some(bytes) = &body
                && bytes.len() > FILE_BYTES
            {
                return Err("The request is too large.".to_string());
            }
            let response = self
                .send_once(
                    &url,
                    &address,
                    &method,
                    &headers,
                    body.as_deref(),
                    &cancel,
                    deadline_start,
                    &mut sse_stream,
                )
                .await?;
            if !(300..400).contains(&response.status) {
                return Ok(response);
            }
            let location = response.header("location").map(str::to_string);
            let Some(location) = location else {
                return Err(
                    "The connection redirected too many times or without a location.".to_string(),
                );
            };
            if redirects == 0 {
                return Err(
                    "The connection redirected too many times or without a location.".to_string(),
                );
            }
            redirects -= 1;
            let next = url
                .join(&location)
                .map_err(|_| "The connection redirected to an invalid address.".to_string())?;
            if redirect_error && !same_origin(&next, &url) {
                return Err(
                    "The server redirected the request to another address, which this \
                     connection does not allow. The original request was already sent \
                     to the first server, so its outcome is unknown; check its \
                     result before retrying."
                        .to_string(),
                );
            }
            if !same_origin(&next, &url)
                && (!matches!(method.as_str(), "GET" | "HEAD") || body.is_some())
            {
                return Err(
                    "The server redirected a request with a body or a changing method \
                     to another address, which this connection does not allow. The \
                     original request was already sent to the first server, so its \
                     outcome is unknown; check its result before retrying."
                        .to_string(),
                );
            }
            if !same_origin(&next, &url) {
                headers.retain(|(name, _)| {
                    matches!(
                        name.to_ascii_lowercase().as_str(),
                        "accept" | "content-type" | "user-agent"
                    )
                });
            }
            let to_get = (response.status == 303 && !matches!(method.as_str(), "GET" | "HEAD"))
                || (matches!(response.status, 301 | 302) && method == "POST");
            if to_get {
                method = "GET".into();
                body = None;
            }
            target = next.to_string();
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_once(
        &self,
        url: &Url,
        address: &str,
        method: &str,
        headers: &[(String, String)],
        body: Option<&[u8]>,
        cancel: &Option<CancellationToken>,
        started: Instant,
        sse_stream: &mut bool,
    ) -> Result<PinnedResponse, String> {
        let client = pinned_client(url, address)?;
        let mut request = client.request(
            reqwest::Method::from_bytes(method.as_bytes())
                .map_err(|_| "The request method is invalid.".to_string())?,
            url.clone(),
        );
        for (name, value) in headers {
            request = request.header(name.as_str(), value.as_str());
        }
        if let Some(bytes) = body {
            request = request.body(bytes.to_vec());
        }
        let wants_sse = headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("accept")
                && value.to_ascii_lowercase().contains("text/event-stream")
        });
        let mut response = tokio::select! {
            result = request.send() => result.map_err(|e| e.to_string())?,
            _ = cancelled(cancel) => return Err("This operation was aborted.".to_string()),
        };
        let status = response.status().as_u16();
        let is_sse = wants_sse
            && response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("text/event-stream"));
        if is_sse {
            *sse_stream = true;
        }
        let mut response_headers: Vec<(String, String)> = Vec::new();
        for (name, value) in response.headers().iter() {
            let text = value.to_str().unwrap_or_default().to_string();
            if let Some((_, existing)) = response_headers
                .iter_mut()
                .find(|(key, _)| key.eq_ignore_ascii_case(name.as_str()))
            {
                existing.push_str(", ");
                existing.push_str(&text);
            } else {
                response_headers.push((name.as_str().to_lowercase(), text));
            }
        }
        let mut bytes: Vec<u8> = Vec::new();
        loop {
            let chunk = if *sse_stream {
                tokio::select! {
                    chunk = response.chunk() => chunk.map_err(|e| e.to_string())?,
                    _ = cancelled(cancel) => return Err("This operation was aborted.".to_string()),
                }
            } else {
                let left = DEADLINE
                    .checked_sub(started.elapsed())
                    .unwrap_or(Duration::ZERO);
                let wait = left.min(IDLE);
                tokio::select! {
                    result = tokio::time::timeout(wait, response.chunk()) => {
                        match result {
                            Ok(Ok(chunk)) => chunk,
                            Ok(Err(error)) => return Err(error.to_string()),
                            Err(_) => return Err(idle_message(left).to_string()),
                        }
                    },
                    _ = cancelled(cancel) => return Err("This operation was aborted.".to_string()),
                }
            };
            match chunk {
                Some(chunk) => {
                    bytes.extend_from_slice(&chunk);
                    if bytes.len() > RESPONSE_BYTES {
                        return Err("The connection response is too large.".to_string());
                    }
                }
                None => break,
            }
        }
        Ok(PinnedResponse {
            status,
            headers: response_headers,
            body: bytes,
        })
    }
}

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// Builds a reqwest client pinned to `address` for `url`'s host, with
/// redirects disabled (handled by us, hop by hop).
pub(crate) fn pinned_client(url: &Url, address: &str) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy();
    if let Some(host) = url.host_str()
        && host.trim_matches(['[', ']']).parse::<IpAddr>().is_err()
        && let Ok(ip) = address.parse::<IpAddr>()
    {
        let port = url.port_or_known_default().unwrap_or(443);
        builder = builder.resolve_to_addrs(host, &[SocketAddr::new(ip, port)]);
    }
    builder.build().map_err(|e| e.to_string())
}

pub fn public_validate(resolver: Arc<dyn AddressResolver>) -> ValidateFn {
    Arc::new(move |value: String| {
        let resolver = resolver.clone();
        Box::pin(async move { public_url(&value, resolver.as_ref()).await })
    })
}

/// `publicHttps`: the public-URL guard plus an HTTPS requirement.
pub async fn public_https(
    value: &str,
    resolver: &dyn AddressResolver,
) -> Result<(Url, String), String> {
    let checked = public_url(value, resolver).await?;
    if checked.0.scheme() != "https" {
        return Err("Use HTTPS for a public address.".to_string());
    }
    Ok(checked)
}

/// `publicEndpoint`: public HTTPS with no query or fragment.
pub async fn public_endpoint(
    value: &str,
    resolver: &dyn AddressResolver,
) -> Result<String, String> {
    let (url, _) = public_url(value, resolver).await?;
    if url.scheme() != "https" || url.fragment().is_some() || url.query().is_some() {
        return Err("Use a public HTTPS service address without a query or fragment.".to_string());
    }
    Ok(url.to_string())
}

pub fn loopback_host(host: &str) -> bool {
    let host = host.trim_matches(['[', ']']);
    host == "localhost"
        || host == "::1"
        || host
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_ipv4() && ip.to_string().starts_with("127."))
}

/// `ownerAddress`: pin to the saved origin (loopback equivalents of a
/// loopback origin count as the same origin), reject credentials, and
/// refuse plain HTTP toward any public resolved address.
pub fn owner_address(origin: &str, elsewhere: Option<ValidateFn>) -> ValidateFn {
    let bound = Url::parse(origin).expect("owner origin must be a valid URL");
    let bound_host = bound.host_str().unwrap_or_default().to_string();
    Arc::new(move |value: String| {
        let bound = bound.clone();
        let bound_host = bound_host.clone();
        let elsewhere = elsewhere.clone();
        Box::pin(async move {
            let url = Url::parse(&value).map_err(|_| "A valid URL is required.".to_string())?;
            let host = url.host_str().unwrap_or_default().to_string();
            let same = same_origin(&url, &bound)
                || (loopback_host(&host)
                    && loopback_host(&bound_host)
                    && url.scheme() == bound.scheme()
                    && url.port_or_known_default() == bound.port_or_known_default());
            if !same {
                if let Some(fallback) = elsewhere {
                    return fallback(value).await;
                }
                return Err("The connection must stay on its saved address.".to_string());
            }
            if !url.username().is_empty() || url.password().is_some() {
                return Err("Remove the sign-in from the address.".to_string());
            }
            let addresses = resolve_all(&host, url.port_or_known_default().unwrap_or(443)).await?;
            if addresses.is_empty() {
                return Err("The address could not be resolved.".to_string());
            }
            if url.scheme() != "https" && addresses.iter().any(|a| is_public_address(a)) {
                return Err("Use HTTPS for a public address.".to_string());
            }
            let first = addresses
                .iter()
                .find(|a| a.parse::<IpAddr>().is_ok_and(|ip| ip.is_ipv4()))
                .or_else(|| addresses.first())
                .expect("non-empty");
            Ok((url, first.clone()))
        })
    })
}

async fn resolve_all(host: &str, port: u16) -> Result<Vec<String>, String> {
    let host = host.trim_matches(['[', ']']);
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![ip.to_string()]);
    }
    let mut resolved = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| e.to_string())?
        .map(|addr| addr.ip().to_string())
        .collect::<Vec<_>>();
    // IPv4 first (upstream `order: 'ipv4first'`).
    resolved.sort_by_key(|a| !a.parse::<IpAddr>().is_ok_and(|ip| ip.is_ipv4()));
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hosts() {
        assert!(loopback_host("localhost"));
        assert!(loopback_host("::1"));
        assert!(loopback_host("[::1]"));
        assert!(loopback_host("127.0.0.9"));
        assert!(!loopback_host("127.example.com"));
        assert!(!loopback_host("192.168.0.1"));
    }

    #[test]
    fn idle_message_threshold() {
        assert_eq!(
            idle_message(Duration::from_secs(3600)),
            "The remote server sent nothing for 10 minutes."
        );
        assert_eq!(
            idle_message(Duration::from_secs(300)),
            "The remote request did not finish within an hour."
        );
    }

    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    fn loopback_fetch() -> SafeRemoteFetch {
        SafeRemoteFetch {
            validate: Arc::new(|value: String| {
                Box::pin(async move {
                    Url::parse(&value)
                        .map(|url| (url, "127.0.0.1".to_string()))
                        .map_err(|_| "invalid test url".to_string())
                })
            }),
            plain_http: true,
        }
    }

    fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
        haystack
            .windows(needle.len())
            .position(|window| window == needle)
    }

    async fn read_http_request(stream: &mut TcpStream) -> String {
        let mut buf: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            if let Some(header_end) = find_subslice(&buf, b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                let content_length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.trim().eq_ignore_ascii_case("content-length") {
                            value.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                if buf.len() >= header_end + 4 + content_length {
                    break;
                }
            }
            match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk)).await {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
            }
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    async fn canned_server(
        responses: Vec<String>,
    ) -> (u16, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test server");
        let port = listener.local_addr().expect("local addr").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let handle = tokio::spawn(async move {
            let mut responses = responses.into_iter();
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some(response) = responses.next() else {
                    break;
                };
                let request = read_http_request(&mut stream).await;
                recorded.lock().expect("requests lock").push(request);
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        (port, requests, handle)
    }

    fn redirect_response(status: u16, port: u16) -> String {
        format!(
            "HTTP/1.1 {status} Redirect\r\nlocation: http://127.0.0.1:{port}/target\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
        )
    }

    fn ok_response() -> String {
        "HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok".to_string()
    }

    #[tokio::test]
    async fn cross_origin_redirect_with_body_is_refused() {
        for status in [307u16, 308] {
            let (target_port, target_requests, target_handle) =
                canned_server(vec![ok_response()]).await;
            let (origin_port, origin_requests, origin_handle) =
                canned_server(vec![redirect_response(status, target_port)]).await;
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                loopback_fetch().fetch(
                    &format!("http://127.0.0.1:{origin_port}/submit"),
                    "POST",
                    &[("authorization".to_string(), "Bearer secret".to_string())],
                    Some(b"payload".to_vec()),
                    None,
                    false,
                ),
            )
            .await
            .expect("fetch timed out");
            let error = result.expect_err("cross-origin redirect with a body must be refused");
            assert!(
                error.contains("redirected a request with a body"),
                "{error}"
            );
            assert_eq!(origin_requests.lock().expect("lock").len(), 1);
            assert!(
                target_requests.lock().expect("lock").is_empty(),
                "refused redirect must not reach the second origin"
            );
            origin_handle.abort();
            target_handle.abort();
        }
    }

    #[tokio::test]
    async fn same_origin_redirect_with_body_succeeds() {
        let redirect = "HTTP/1.1 307 Temporary Redirect\r\nlocation: /target\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string();
        let (port, requests, handle) = canned_server(vec![redirect, ok_response()]).await;
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            loopback_fetch().fetch(
                &format!("http://127.0.0.1:{port}/submit"),
                "POST",
                &[("authorization".to_string(), "Bearer secret".to_string())],
                Some(b"payload".to_vec()),
                None,
                false,
            ),
        )
        .await
        .expect("fetch timed out")
        .expect("same-origin redirect with a body succeeds");
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok");
        let recorded = requests.lock().expect("lock").clone();
        assert_eq!(recorded.len(), 2);
        assert!(recorded[1].starts_with("POST "), "{}", recorded[1]);
        assert!(recorded[1].ends_with("payload"), "{}", recorded[1]);
        handle.abort();
    }

    #[tokio::test]
    async fn cross_origin_get_redirect_strips_credentials() {
        let (target_port, target_requests, target_handle) =
            canned_server(vec![ok_response()]).await;
        let (origin_port, _origin_requests, origin_handle) =
            canned_server(vec![redirect_response(302, target_port)]).await;
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            loopback_fetch().fetch(
                &format!("http://127.0.0.1:{origin_port}/start"),
                "GET",
                &[
                    ("authorization".to_string(), "Bearer secret".to_string()),
                    ("cookie".to_string(), "session=secret".to_string()),
                    ("accept".to_string(), "application/json".to_string()),
                ],
                None,
                None,
                false,
            ),
        )
        .await
        .expect("fetch timed out")
        .expect("cross-origin GET redirect succeeds");
        assert_eq!(response.status, 200);
        let recorded = target_requests.lock().expect("lock").clone();
        assert_eq!(recorded.len(), 1);
        let lowered = recorded[0].to_ascii_lowercase();
        assert!(lowered.starts_with("get "), "{}", recorded[0]);
        assert!(!lowered.contains("authorization"), "{}", recorded[0]);
        assert!(!lowered.contains("cookie"), "{}", recorded[0]);
        assert!(
            lowered.contains("accept: application/json"),
            "{}",
            recorded[0]
        );
        origin_handle.abort();
        target_handle.abort();
    }
}
