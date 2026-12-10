//! Integration tests for `RemoteTransport` (`RemoteDiscoveredOAuth`'s
//! transport side) against minimal raw-HTTP stub MCP servers.
//!
//! The stubs speak just enough wire protocol for rmcp's streamable-HTTP
//! and legacy-SSE clients: streamable POSTs answered locally, the
//! legacy shape forwarded over a held `GET` event stream. Expected
//! values come from the upstream remote.ts behavior summary, not from
//! the client under test.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use nod_ports::{DiscoveredHttpResponse, DiscoveredTransport};
use nod_providers::discovered::{RemoteTransport, SafeRemoteFetch};
use serde_json::{Map, Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

// ---------------------------------------------------------------------
// Stub payloads (shared by the streamable and legacy shapes)
// ---------------------------------------------------------------------

fn tool_echo() -> Value {
    json!({
        "name": "echo",
        "description": "Echo",
        "inputSchema": {
            "type": "object",
            "properties": {"text": {"type": "string", "pattern": "^x"}}
        }
    })
}

fn tool_shout() -> Value {
    json!({
        "name": "shout",
        "inputSchema": {"type": "object", "properties": {}}
    })
}

/// Full JSON-RPC response for one request, or `None` for a
/// notification (no `id`), which the stubs answer 202.
fn rpc_response(req: &Value, paginate: bool, initialize_count: &AtomicUsize) -> Option<Value> {
    let method = req.get("method")?.as_str()?;
    let id = req.get("id")?.clone();
    if method == "initialize" {
        initialize_count.fetch_add(1, Ordering::SeqCst);
    }
    let result = match method {
        "initialize" => json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "stub", "version": "1"},
            "instructions": "stub instructions"
        }),
        "tools/list" => {
            let cursor = req.pointer("/params/cursor").and_then(Value::as_str);
            if paginate {
                if cursor == Some("p2") {
                    json!({"tools": [tool_shout()]})
                } else {
                    json!({"tools": [tool_echo()], "nextCursor": "p2"})
                }
            } else {
                json!({"tools": [tool_echo(), tool_shout()]})
            }
        }
        "tools/call" => {
            let name = req
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or("");
            match name {
                "echo" => json!({
                    "content": [{"type": "text", "text": "hi"}],
                    "structuredContent": {"v": "hi"}
                }),
                "bad" => json!({
                    "content": [{"type": "text", "text": "boom"}],
                    "isError": true
                }),
                other => json!({
                    "content": [{"type": "text", "text": format!("unknown tool {other}")}],
                    "isError": true
                }),
            }
        }
        "ping" => json!({}),
        _ => {
            return Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": "method not found"}
            }));
        }
    };
    Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
}

// ---------------------------------------------------------------------
// Raw-HTTP stub server
// ---------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Streamable,
    LegacySse,
    Unauthorized,
}

struct ServerState {
    mode: Mode,
    initialize_count: Arc<AtomicUsize>,
    sse_get_count: Arc<AtomicUsize>,
    /// Legacy SSE: POST handlers enqueue JSON-RPC response strings;
    /// the single held GET stream owns the receiver.
    sse_tx: mpsc::UnboundedSender<String>,
    sse_rx: Mutex<Option<mpsc::UnboundedReceiver<String>>>,
}

struct StubServer {
    origin: String,
    initialize_count: Arc<AtomicUsize>,
    sse_get_count: Arc<AtomicUsize>,
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Read one request: headers up to `\r\n\r\n`, then exactly
/// `content-length` body bytes.
async fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let mut lines = head.lines();
            let first = lines.next().unwrap_or_default();
            let mut parts = first.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let path = parts.next().unwrap_or_default().to_string();
            let content_length: usize = lines
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse().ok())
                .unwrap_or(0);
            let body_start = pos + 4;
            if buf.len() >= body_start + content_length {
                let body = buf[body_start..body_start + content_length].to_vec();
                return Some(Request { method, path, body });
            }
        }
        match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
}

async fn respond(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(String, String)],
    body: &[u8],
) {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\nconnection: close\r\n",
        body.len()
    );
    for (name, value) in extra_headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(body).await;
    let _ = stream.flush().await;
}

async fn respond_json(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(String, String)],
    value: &Value,
) {
    let body = serde_json::to_vec(value).unwrap_or_default();
    let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
    headers.extend(extra_headers.iter().cloned());
    respond(stream, status, reason, &headers, &body).await;
}

/// Hold the legacy SSE stream open: endpoint event first, then every
/// queued message as an `event: message` frame.
async fn serve_sse(stream: &mut TcpStream, state: &ServerState) {
    let taken = state.sse_rx.lock().expect("sse rx lock").take();
    let mut rx = match taken {
        Some(rx) => rx,
        None => {
            respond(stream, 500, "Internal Server Error", &[], b"stream taken").await;
            return;
        }
    };
    // Chunked transfer-encoding, like real SSE servers: a
    // close-delimited HTTP/1.1 body is not streamed incrementally by
    // hyper, so the client would never see the endpoint event.
    let head = "HTTP/1.1 200 OK\r\n\
                content-type: text/event-stream\r\n\
                cache-control: no-cache\r\n\
                transfer-encoding: chunked\r\n\r\n";
    if stream.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let _ = stream.flush().await;
    async fn send_chunk(stream: &mut TcpStream, chunk: &str) -> bool {
        let framed = format!("{:x}\r\n{chunk}\r\n", chunk.len());
        stream.write_all(framed.as_bytes()).await.is_ok() && stream.flush().await.is_ok()
    }
    if !send_chunk(stream, "event: endpoint\ndata: /messages?session=1\n\n").await {
        return;
    }
    while let Some(message) = rx.recv().await {
        let frame = format!("event: message\ndata: {message}\n\n");
        if !send_chunk(stream, &frame).await {
            return;
        }
    }
}

async fn handle_connection(mut stream: TcpStream, state: Arc<ServerState>) {
    let Some(req) = read_request(&mut stream).await else {
        return;
    };
    let path = req.path.split('?').next().unwrap_or("").to_string();
    match state.mode {
        Mode::Streamable => match (req.method.as_str(), path.as_str()) {
            ("GET", "/data") => {
                respond_json(
                    &mut stream,
                    200,
                    "OK",
                    &[],
                    &json!({"ok": true, "value": 42}),
                )
                .await;
            }
            ("GET", "/mcp") => {
                respond(&mut stream, 405, "Method Not Allowed", &[], b"").await;
            }
            ("POST", "/mcp") => {
                let rpc: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                match rpc_response(&rpc, true, &state.initialize_count) {
                    None => respond(&mut stream, 202, "Accepted", &[], b"").await,
                    Some(response) => {
                        let mut extra = Vec::new();
                        if rpc.get("method").and_then(Value::as_str) == Some("initialize") {
                            extra.push(("mcp-session-id".to_string(), "s1".to_string()));
                        }
                        respond_json(&mut stream, 200, "OK", &extra, &response).await;
                    }
                }
            }
            _ => respond(&mut stream, 404, "Not Found", &[], b"not found").await,
        },
        Mode::LegacySse => match (req.method.as_str(), path.as_str()) {
            ("GET", "/sse") | ("GET", "/mcp") => {
                state.sse_get_count.fetch_add(1, Ordering::SeqCst);
                serve_sse(&mut stream, &state).await;
            }
            ("POST", "/messages") => {
                let rpc: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
                if let Some(response) = rpc_response(&rpc, false, &state.initialize_count) {
                    let _ = state.sse_tx.send(response.to_string());
                }
                respond(&mut stream, 202, "Accepted", &[], b"").await;
            }
            _ => respond(&mut stream, 404, "Not Found", &[], b"not found").await,
        },
        Mode::Unauthorized => {
            if req.method == "GET" && (path == "/sse" || path == "/mcp") {
                state.sse_get_count.fetch_add(1, Ordering::SeqCst);
            }
            respond(
                &mut stream,
                401,
                "Unauthorized",
                &[("www-authenticate".to_string(), "Bearer".to_string())],
                b"unauthorized",
            )
            .await;
        }
    }
}

async fn start_stub(mode: Mode) -> StubServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind stub");
    let port = listener.local_addr().expect("stub addr").port();
    let (sse_tx, sse_rx) = mpsc::unbounded_channel::<String>();
    let state = Arc::new(ServerState {
        mode,
        initialize_count: Arc::new(AtomicUsize::new(0)),
        sse_get_count: Arc::new(AtomicUsize::new(0)),
        sse_tx,
        sse_rx: Mutex::new(Some(sse_rx)),
    });
    let server = StubServer {
        origin: format!("http://127.0.0.1:{port}"),
        initialize_count: state.initialize_count.clone(),
        sse_get_count: state.sse_get_count.clone(),
    };
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = state.clone();
            tokio::spawn(handle_connection(stream, state));
        }
    });
    server
}

// ---------------------------------------------------------------------
// Client helpers
// ---------------------------------------------------------------------

fn make_transport(origin: &str) -> RemoteTransport {
    RemoteTransport::with_validator(
        Arc::new(SafeRemoteFetch::owner(origin, None)),
        Arc::new(|value: String| {
            Box::pin(async move {
                let result: Result<String, String> = Ok(value);
                result
            })
        }),
    )
}

fn auth_headers(token: &str) -> Map<String, Value> {
    let mut headers = Map::new();
    headers.insert(
        "Authorization".to_string(),
        Value::String(format!("Bearer {token}")),
    );
    headers
}

fn mcp_endpoint(origin: &str) -> String {
    format!("{origin}/mcp")
}

fn tool_names(catalog: &nod_ports::DiscoveredCatalog) -> Vec<&str> {
    catalog
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect()
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[tokio::test]
async fn streamable_list_and_call() {
    let server = start_stub(Mode::Streamable).await;
    let transport = make_transport(&server.origin);
    let endpoint = mcp_endpoint(&server.origin);

    let catalog = transport
        .list_tools(&endpoint, &Map::new(), None)
        .await
        .expect("list_tools over streamable HTTP");
    assert_eq!(
        tool_names(&catalog),
        ["echo", "shout"],
        "pages concatenated"
    );
    assert_eq!(catalog.instructions.as_deref(), Some("stub instructions"));
    let echo = &catalog.tools[0];
    let text_schema = echo
        .input_schema
        .pointer("/properties/text")
        .expect("echo text schema");
    assert_eq!(text_schema["type"], json!("string"));
    assert!(
        text_schema.get("pattern").is_none(),
        "pattern stripped from inputSchema, got {text_schema}"
    );

    let mut input = Map::new();
    input.insert("text".to_string(), json!("x"));
    let result = transport
        .call_tool(&endpoint, &Map::new(), "echo", &input, None)
        .await
        .expect("echo call succeeds");
    assert!(
        result.get("structuredContent").is_none(),
        "structuredContent must not be duplicated, got {result}"
    );
    let content = result["content"].as_array().expect("content blocks");
    let last = content.last().expect("last content block");
    // Wrapped case (remote.ts `compact`): structuredContent {"v": "hi"}
    // has a single string value that a text block already carries, so
    // structuredContent is dropped and the "hi" text block stays as-is.
    assert_eq!(last["text"], json!("hi"));

    let err = transport
        .call_tool(&endpoint, &Map::new(), "bad", &input, None)
        .await
        .expect_err("isError result must surface as an error");
    assert!(
        err.message.contains("The remote MCP tool failed: boom"),
        "unexpected error message: {}",
        err.message
    );
}

#[tokio::test]
async fn pool_reuses_client() {
    let server = start_stub(Mode::Streamable).await;
    let transport = make_transport(&server.origin);
    let endpoint = mcp_endpoint(&server.origin);
    let headers = auth_headers("alpha");

    transport
        .list_tools(&endpoint, &headers, None)
        .await
        .expect("first list_tools");
    transport
        .list_tools(&endpoint, &headers, None)
        .await
        .expect("second list_tools reuses the pooled client");
    assert_eq!(
        server.initialize_count.load(Ordering::SeqCst),
        1,
        "same endpoint+headers must initialize once"
    );

    let other = auth_headers("beta");
    let catalog = transport
        .list_tools(&endpoint, &other, None)
        .await
        .expect("list_tools with a different Authorization header");
    assert_eq!(tool_names(&catalog), ["echo", "shout"]);
    assert_eq!(
        server.initialize_count.load(Ordering::SeqCst),
        2,
        "different headers must spawn a new pooled client"
    );
}

#[tokio::test]
async fn sse_fallback_on_404() {
    let server = start_stub(Mode::LegacySse).await;
    let transport = make_transport(&server.origin);
    // The legacy endpoint is the SSE URL: streamable POSTs there 404,
    // which is exactly the numeric-4xx fallback trigger.
    let endpoint = format!("{}/sse", server.origin);

    let catalog = tokio::time::timeout(
        Duration::from_secs(20),
        transport.list_tools(&endpoint, &Map::new(), None),
    )
    .await
    .expect("legacy SSE negotiation must not hang")
    .expect("list_tools succeeds via legacy SSE fallback");
    assert_eq!(tool_names(&catalog), ["echo", "shout"]);
    assert_eq!(catalog.instructions.as_deref(), Some("stub instructions"));
}

#[tokio::test]
async fn no_fallback_on_401() {
    let server = start_stub(Mode::Unauthorized).await;
    let transport = make_transport(&server.origin);
    let endpoint = mcp_endpoint(&server.origin);

    let err = transport
        .list_tools(&endpoint, &Map::new(), None)
        .await
        .expect_err("401 on initialize must fail without SSE fallback");
    assert!(!err.message.is_empty());
    assert_eq!(
        server.sse_get_count.load(Ordering::SeqCst),
        0,
        "no GET stream attempt may follow a 401"
    );
}

#[tokio::test]
async fn http_helper() {
    let server = start_stub(Mode::Streamable).await;
    let transport = make_transport(&server.origin);

    let response = transport
        .http(
            &format!("{}/data", server.origin),
            &Map::new(),
            "GET",
            None,
            None,
        )
        .await
        .expect("GET /data succeeds");
    match response {
        DiscoveredHttpResponse::Body { status, body } => {
            assert_eq!(status, 200);
            assert_eq!(body, json!({"ok": true, "value": 42}));
        }
        DiscoveredHttpResponse::File { .. } => panic!("JSON body must not become a file"),
    }

    let err = transport
        .http(
            &format!("{}/missing", server.origin),
            &Map::new(),
            "GET",
            None,
            None,
        )
        .await
        .expect_err("GET /missing must fail");
    assert_eq!(err.status, Some(404));
    assert!(
        err.message.contains("The remote API request failed (404):"),
        "unexpected error message: {}",
        err.message
    );
}
