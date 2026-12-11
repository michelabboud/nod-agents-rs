//! Legacy HTTP+SSE MCP transport (the pre-2025-03-26 protocol shape).
//!
//! rmcp 3.13 ships no legacy SSE client transport, so this implements
//! the wire shape upstream's `SSEClientTransport` speaks over rmcp's
//! `SinkStreamTransport`: a GET event stream whose first `endpoint`
//! event names the POST URL, with `message` events carrying JSON-RPC.
//! A terminal stream failure invokes the dropped callback exactly once
//! (upstream evicts the pooled client on `SseError`).

use std::sync::{Arc, Mutex};

use futures::StreamExt;
use rmcp::{
    RoleClient,
    model::ServerJsonRpcMessage,
    service::{RxJsonRpcMessage, TxJsonRpcMessage},
    transport::sink_stream::SinkStreamTransport,
};
use tokio::sync::Notify;
use url::Url;

#[derive(Debug)]
pub struct LegacySseError(String);

impl std::fmt::Display for LegacySseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LegacySseError {}

type EndpointSlot = Arc<Mutex<Option<Url>>>;

/// Boxed sink for the transport. `futures` 0.3 has no `SinkExt::boxed`
/// or `BoxSink`, so this spells the pinned trait object out; it is
/// `Unpin` (as `Pin<Box<_>>` always is) and `'static` when the sink is.
type BoxSink<'a> = std::pin::Pin<
    Box<dyn futures::Sink<TxJsonRpcMessage<RoleClient>, Error = LegacySseError> + Send + 'a>,
>;

// The response is pumped by a background task (see
// `connect_legacy_sse`), not by polling the returned stream: rmcp's
// initialize handshake awaits the first `send` before it ever polls
// `receive`, and `send` waits for the endpoint event — polling-driven
// reading would deadlock the negotiation.

/// One SSE event: name plus joined data lines.
fn next_event(buffer: &str) -> Option<(String, String, usize)> {
    // Events are separated by a blank line (\n\n or \r\n\r\n).
    let search_from = 0;
    if let Some(rel) = buffer[search_from..].find("\n\n") {
        let end = search_from + rel;
        let raw = &buffer[..end];
        let consumed = end + 2;
        // Tolerate a \r\n\r\n separator: the whole-block parse below
        // strips trailing \r per line.
        let mut name = String::new();
        let mut data = String::new();
        for line in raw.lines() {
            let line = line.strip_suffix('\r').unwrap_or(line);
            if let Some(value) = line.strip_prefix("event:") {
                name = value.trim().to_string();
            } else if let Some(value) = line.strip_prefix("data:") {
                if !data.is_empty() {
                    data.push('\n');
                }
                data.push_str(value.strip_prefix(' ').unwrap_or(value));
            }
        }
        if !data.is_empty() || !name.is_empty() {
            return Some((name, data, consumed));
        }
        // Blank/comment-only block: skip it.
        let rest = &buffer[consumed..];
        if let Some((n, d, used)) = next_event(rest) {
            return Some((n, d, consumed + used));
        }
        return None;
    }
    None
}

/// Resolves the `endpoint` SSE event (review F2): the named POST
/// URL must keep the stream's origin. Legacy MCP session endpoints
/// live on the same server as the event stream; a cross-origin
/// endpoint would receive the caller's credentials on every POST,
/// so anything that changes scheme, host, or port fails closed.
fn resolve_session_endpoint(stream_url: &Url, data: &str) -> Result<Url, String> {
    let parsed = stream_url
        .join(data)
        .map_err(|error| format!("The legacy SSE endpoint event was not a URL: {error}"))?;
    fn effective_port(url: &Url) -> Option<u16> {
        url.port().or_else(|| match url.scheme() {
            "http" | "ws" => Some(80),
            "https" | "wss" => Some(443),
            _ => None,
        })
    }
    if parsed.scheme() != stream_url.scheme()
        || parsed.host_str() != stream_url.host_str()
        || effective_port(&parsed) != effective_port(stream_url)
    {
        return Err(format!(
            "The legacy SSE endpoint event left the stream origin ({})",
            parsed.origin().ascii_serialization()
        ));
    }
    Ok(parsed)
}

/// Connects the legacy SSE transport against `endpoint` (already
/// validated/pinned by the caller via `client`).
pub async fn connect_legacy_sse(
    client: reqwest::Client,
    endpoint: &str,
    headers: &[(String, String)],
    on_error: Arc<dyn Fn() + Send + Sync>,
) -> Result<
    SinkStreamTransport<
        BoxSink<'static>,
        futures::stream::BoxStream<'static, RxJsonRpcMessage<RoleClient>>,
    >,
    String,
> {
    let url = Url::parse(endpoint).map_err(|e| e.to_string())?;
    let mut request = client
        .get(url.clone())
        .header("Accept", "text/event-stream");
    for (name, value) in headers {
        request = request.header(name.as_str(), value.as_str());
    }
    let response = request.send().await.map_err(|e| e.to_string())?;
    if !response.status().is_success() {
        return Err(format!(
            "The legacy SSE stream failed ({})",
            response.status()
        ));
    }
    let slot: EndpointSlot = Arc::new(Mutex::new(None));
    let notify = Arc::new(Notify::new());
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<ServerJsonRpcMessage>();
    // Final URL after any redirects: the origin the session
    // endpoint must stay on (review F2).
    let stream_url = response.url().clone();
    {
        let slot = slot.clone();
        let notify = notify.clone();
        tokio::spawn(async move {
            let mut response = response;
            let mut buffer = String::new();
            loop {
                if let Some((name, data, consumed)) = next_event(&buffer) {
                    buffer.drain(..consumed);
                    if name == "endpoint" {
                        match resolve_session_endpoint(&stream_url, &data) {
                            Ok(parsed) => {
                                *slot.lock().expect("slot lock") = Some(parsed);
                                notify.notify_waiters();
                            }
                            Err(_) => {
                                on_error();
                                return;
                            }
                        }
                        continue;
                    }
                    if name.is_empty() || name == "message" {
                        match serde_json::from_str::<ServerJsonRpcMessage>(&data) {
                            // Consumer gone: shut down quietly.
                            Ok(message) => {
                                if tx.send(message).is_err() {
                                    return;
                                }
                            }
                            Err(_) => {
                                on_error();
                                return;
                            }
                        }
                    }
                    // Other event names are ignored, as upstream does.
                    continue;
                }
                match response.chunk().await {
                    Ok(Some(chunk)) => {
                        buffer.push_str(&String::from_utf8_lossy(&chunk));
                        // \r\n\r\n also terminates an event; normalize.
                        buffer = buffer.replace("\r\n", "\n");
                    }
                    Ok(None) | Err(_) => {
                        on_error();
                        return;
                    }
                }
            }
        });
    }
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|message| (message, rx))
    });

    let sink_state = SinkState {
        client,
        slot,
        notify,
        headers: headers.to_vec(),
    };
    let sink: BoxSink<'static> = Box::pin(futures::sink::unfold(
        sink_state,
        |mut state, message| async move { state.send(message).await.map(|()| state) },
    ));

    Ok(SinkStreamTransport::new(sink, stream.boxed()))
}

struct SinkState {
    client: reqwest::Client,
    slot: EndpointSlot,
    notify: Arc<Notify>,
    headers: Vec<(String, String)>,
}

impl SinkState {
    async fn send(&mut self, message: TxJsonRpcMessage<RoleClient>) -> Result<(), LegacySseError> {
        let target = loop {
            if let Some(url) = self.slot.lock().expect("slot lock").clone() {
                break url;
            }
            self.notify.notified().await;
        };
        let body = serde_json::to_string(&message).map_err(|e| LegacySseError(e.to_string()))?;
        let mut request = self
            .client
            .post(target)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");
        for (name, value) in &self.headers {
            request = request.header(name.as_str(), value.as_str());
        }
        let response = request
            .body(body)
            .send()
            .await
            .map_err(|e| LegacySseError(e.to_string()))?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(LegacySseError(format!(
                "The legacy SSE post failed ({})",
                response.status()
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::resolve_session_endpoint;
    use url::Url;

    fn stream() -> Url {
        Url::parse("https://mcp.example.com:8443/sse?token=abc").unwrap()
    }

    #[test]
    fn session_endpoint_keeps_relative_and_same_origin() {
        let base = stream();
        let relative = resolve_session_endpoint(&base, "/messages?session=1").unwrap();
        assert_eq!(
            relative.as_str(),
            "https://mcp.example.com:8443/messages?session=1"
        );
        let absolute =
            resolve_session_endpoint(&base, "https://mcp.example.com:8443/messages").unwrap();
        assert_eq!(absolute.host_str(), Some("mcp.example.com"));
    }

    #[test]
    fn session_endpoint_rejects_cross_origin() {
        let base = stream();
        for bad in [
            "https://evil.example.com/messages",
            "//evil.example.com/messages",
            "http://mcp.example.com:8443/messages",
            "https://mcp.example.com/messages",
            "https://mcp.example.com:9443/messages",
        ] {
            assert!(
                resolve_session_endpoint(&base, bad).is_err(),
                "must reject {bad}"
            );
        }
    }
}
