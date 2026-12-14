//! Claude CLI inference relay (plan G6, port of upstream
//! `providers/pi/claude-cli.ts` `createClaudeCodeFetch` +
//! `startRelay`): when the credential is a Claude subscription
//! (`claude_cli`), upstream Pi's anthropic-messages request is
//! intercepted, replayed into a spawned `claude -p` process over
//! stream-json, and the CLI's own Anthropic API call is looped
//! back through a single-admission local relay that stabilizes
//! the body and rewrites `mcp__nod__*` tool names back to bare
//! names for the caller.
//!
//! Rust adaptation (faithful to plan §G6): the `Agent` trait is
//! non-streaming, so [`claude_relay_complete`] reassembles the
//! relay's SSE into one anthropic `message` value and returns
//! it. The relay still streams chunked SSE to the spawned CLI;
//! only the caller side is buffered. Child cleanup kills and reaps the
//! CLI leader (`kill_on_drop` + explicit kill); upstream's
//! process-group tree kill has no equivalent here and is noted
//! as an adaptation. Zero new dependencies: the relay is a
//! hand-rolled single-route HTTP/1.1 server over tokio `net`.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
};
use tokio_util::sync::CancellationToken;

use crate::llm::ProviderError;
use crate::model_oauth::{
    CLAUDE_INSTALL_HINT, apply_claude_child_env, resolve_claude_cli, tokio_invocation_command,
};

/// Wire tool-name prefix for MCP relay tools (upstream
/// `toolPrefix`).
pub const TOOL_PREFIX: &str = "mcp__nod__";

/// Shared native-error capture: `(native code, message)`.
type NativeError = Arc<Mutex<Option<(Option<String>, String)>>>;

/// Native stream-json error code -> HTTP status (upstream
/// `nativeErrorStatus`, claude-cli.ts:43-50).
fn native_error_status(code: &str) -> Option<u16> {
    match code {
        "authentication_failed" => Some(401),
        "rate_limit" => Some(429),
        "billing_error" => Some(402),
        "overloaded" => Some(529),
        "server_error" => Some(503),
        "model_not_found" => Some(404),
        _ => None,
    }
}

/// Wire tool name for a host tool (upstream :990-993): unchanged
/// at ≤50 chars, else first 41 chars + `_` + sha256 hex[0:8].
/// Names count characters (JS counts UTF-16 units; tool names
/// are ASCII in practice).
pub fn wire_tool_name(name: &str) -> String {
    if name.chars().count() > 50 {
        let head: String = name.chars().take(41).collect();
        let digest = Sha256::digest(name.as_bytes());
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        format!("{head}_{}", &hex[..8])
    } else {
        name.to_string()
    }
}

/// Native CLI model id (plan G6): appends `[1m]` at ≥1M context
/// (upstream `models.ts:1467-1470`).
pub fn claude_native_model(id: &str, context_window: Option<u64>) -> String {
    match context_window {
        Some(window) if window >= 1_000_000 => format!("{id}[1m]"),
        _ => id.to_string(),
    }
}

/// Recursively removes `cache_control` from a content block
/// (upstream `stripCache`).
pub fn strip_cache_control(block: &Value) -> Value {
    let Value::Object(map) = block else {
        return block.clone();
    };
    let mut out = Map::new();
    for (key, value) in map {
        if key == "cache_control" {
            continue;
        }
        if key == "content"
            && let Some(items) = value.as_array()
        {
            out.insert(
                key.clone(),
                Value::Array(items.iter().map(strip_cache_control).collect()),
            );
            continue;
        }
        out.insert(key.clone(), value.clone());
    }
    Value::Object(out)
}

fn plain_text_block(block: &Value) -> bool {
    block.get("type").and_then(Value::as_str) == Some("text")
        && block.as_object().is_some_and(|map| {
            map.keys()
                .all(|key| matches!(key.as_str(), "type" | "text" | "cache_control"))
        })
}

fn same_block(left: &Value, right: &Value) -> bool {
    strip_cache_control(left) == strip_cache_control(right)
}

/// Plain text of a message with string content or a single
/// plain-text block (upstream `blockText`); `None` otherwise.
fn block_text(message: &Value) -> Option<String> {
    match message.get("content") {
        Some(Value::String(text)) => Some(text.clone()),
        Some(Value::Array(items)) if items.len() == 1 && plain_text_block(&items[0]) => items[0]
            .get("text")
            .and_then(Value::as_str)
            .map(str::to_string),
        _ => None,
    }
}

/// Hand-rolled equivalent of upstream `dateLine`:
/// `^(<system-reminder>\n)?Today's date is \d{4}-\d{2}-\d{2}\.
/// (\n</system-reminder>)?$` (no regex dependency carried).
fn is_date_line(text: &str) -> bool {
    let body = text.strip_prefix("<system-reminder>\n").unwrap_or(text);
    let body = body.strip_suffix("\n</system-reminder>").unwrap_or(body);
    let Some(rest) = body.strip_prefix("Today's date is ") else {
        return false;
    };
    let Some(date) = rest.strip_suffix('.') else {
        return false;
    };
    date.len() == 10
        && date.bytes().enumerate().all(|(index, byte)| {
            if index == 4 || index == 7 {
                byte == b'-'
            } else {
                byte.is_ascii_digit()
            }
        })
}

fn last_block_mut(message: &mut Value) -> Option<&mut Value> {
    message.get_mut("content")?.as_array_mut()?.last_mut()
}

fn move_mark(from: &[Value], to: Option<&mut Value>) {
    let mark = from
        .iter()
        .find_map(|block| block.get("cache_control").cloned());
    if let (Some(mark), Some(to)) = (mark, to)
        && to.get("cache_control").is_none()
        && let Some(object) = to.as_object_mut()
    {
        object.insert("cache_control".to_string(), mark);
    }
}

/// Body stabilization (upstream `stabilize`, claude-cli.ts:545):
/// folds a trailing date-line system message into the first
/// system message (moving its cache mark), restores host
/// `tool_result` blocks the CLI may have augmented, and splices
/// out a leading plain-text run that duplicates a host user
/// frame. Unparseable or unchanged bodies pass through verbatim.
pub fn stabilize_anthropic_body(raw: &str, host: &[Vec<Value>]) -> String {
    let Ok(mut parsed) = serde_json::from_str::<Value>(raw) else {
        return raw.to_string();
    };
    let has_messages = parsed
        .get("messages")
        .and_then(Value::as_array)
        .is_some_and(|messages| !messages.is_empty());
    if !has_messages {
        return raw.to_string();
    }
    let mut changed = false;
    // Drop `clear_thinking` context edits when plan thinking is off
    // (upstream f9afda41): the CLI rejects them without thinking.
    let thinking_type = parsed
        .get("thinking")
        .and_then(|thinking| thinking.get("type"))
        .and_then(Value::as_str);
    if thinking_type != Some("enabled") && thinking_type != Some("adaptive") {
        let edits: Option<Vec<Value>> = parsed
            .get("context_management")
            .and_then(|management| management.get("edits"))
            .and_then(Value::as_array)
            .cloned();
        if let Some(edits) = edits {
            let original_len = edits.len();
            let kept: Vec<Value> = edits
                .into_iter()
                .filter(|edit| {
                    !edit
                        .get("type")
                        .and_then(Value::as_str)
                        .is_some_and(|kind| kind.starts_with("clear_thinking"))
                })
                .collect();
            if kept.len() != original_len {
                changed = true;
                if kept.is_empty() {
                    if let Some(object) = parsed.as_object_mut() {
                        object.remove("context_management");
                    }
                } else if let Some(management) = parsed
                    .get_mut("context_management")
                    .and_then(Value::as_object_mut)
                {
                    management.insert("edits".to_string(), Value::Array(kept));
                }
            }
        }
    }
    let Some(messages) = parsed.get_mut("messages").and_then(Value::as_array_mut) else {
        return raw.to_string();
    };
    // Trailing date-line system fold.
    let is_system = |m: &Value| m.get("role").and_then(Value::as_str) == Some("system");
    let has_first_system = messages.iter().any(is_system);
    let trailing_date = {
        let last = messages.last().expect("non-empty checked");
        if is_system(last) && has_first_system && messages.len() > 1 {
            block_text(last).filter(|text| is_date_line(text))
        } else {
            None
        }
    };
    if let Some(trailing) = trailing_date {
        let last_is_first = messages
            .iter()
            .position(is_system)
            .map(|at| at + 1 == messages.len())
            .unwrap_or(false);
        if !last_is_first {
            let trailing_text = trailing.clone();
            if let Some(first) = messages.iter_mut().find(|m| is_system(m)) {
                match first.get_mut("content") {
                    Some(Value::String(text)) => {
                        text.push_str("\n\n");
                        text.push_str(&trailing_text);
                    }
                    _ => {
                        if let Some(target) = last_block_mut(first)
                            && let Some(Value::String(text)) = target.get_mut("text")
                        {
                            text.push_str("\n\n");
                            text.push_str(&trailing_text);
                        }
                    }
                }
            }
            let last_content: Vec<Value> = messages
                .last()
                .and_then(|m| m.get("content"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let previous_index = messages.len() - 2;
            move_mark(&last_content, last_block_mut(&mut messages[previous_index]));
            messages.pop();
            changed = true;
        }
    }
    // Host tool_result restore map.
    let mut results: HashMap<String, Value> = HashMap::new();
    for content in host {
        for block in content {
            if block.get("type").and_then(Value::as_str) == Some("tool_result")
                && let Some(id) = block.get("tool_use_id").and_then(Value::as_str)
            {
                results.insert(id.to_string(), block.clone());
            }
        }
    }
    for message in messages.iter_mut() {
        if message.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(content) = message.get_mut("content").and_then(Value::as_array_mut) else {
            continue;
        };
        for native in content.iter_mut() {
            if native.get("type").and_then(Value::as_str) != Some("tool_result") {
                continue;
            }
            let Some(wanted) = native
                .get("tool_use_id")
                .and_then(Value::as_str)
                .and_then(|id| results.get(id).cloned())
            else {
                continue;
            };
            match (
                wanted.get("content").cloned(),
                native.get("content").cloned(),
            ) {
                (Some(Value::String(wanted_text)), Some(Value::String(native_text)))
                    if native_text.starts_with(&wanted_text) =>
                {
                    native["content"] = Value::String(wanted_text);
                    changed = true;
                }
                (Some(Value::Array(host_blocks)), Some(Value::Array(native_blocks)))
                    if native_blocks.len() >= host_blocks.len() =>
                {
                    let mut restorable = true;
                    for (at, host_block) in host_blocks.iter().enumerate() {
                        let native_block = &native_blocks[at];
                        let prefix_plain = plain_text_block(native_block)
                            && plain_text_block(host_block)
                            && match (
                                native_block.get("text").and_then(Value::as_str),
                                host_block.get("text").and_then(Value::as_str),
                            ) {
                                (Some(left), Some(right)) => left.starts_with(right),
                                _ => false,
                            };
                        if !prefix_plain && !same_block(native_block, host_block) {
                            restorable = false;
                            break;
                        }
                    }
                    if restorable
                        && native_blocks[host_blocks.len()..]
                            .iter()
                            .all(plain_text_block)
                    {
                        let restored: Vec<Value> = host_blocks
                            .iter()
                            .enumerate()
                            .map(|(at, host_block)| {
                                if plain_text_block(host_block)
                                    && plain_text_block(&native_blocks[at])
                                {
                                    host_block.clone()
                                } else {
                                    native_blocks[at].clone()
                                }
                            })
                            .collect();
                        native["content"] = Value::Array(restored);
                        changed = true;
                    }
                }
                _ => {}
            }
        }
        // Leading plain-text splice with cache-mark move.
        for candidate in host {
            if candidate.is_empty() || candidate.len() > content.len() {
                continue;
            }
            let target: Vec<Value> = candidate.iter().map(strip_cache_control).collect();
            let mut starts: Vec<usize> = Vec::new();
            for start in 0..=content.len() - target.len() {
                if target
                    .iter()
                    .enumerate()
                    .all(|(offset, block)| same_block(&content[start + offset], block))
                {
                    starts.push(start);
                }
            }
            if starts.len() == 1
                && starts[0] > 0
                && content[..starts[0]].iter().all(plain_text_block)
            {
                let removed: Vec<Value> = content.drain(..starts[0]).collect();
                let first = content.first_mut();
                move_mark(&removed, first);
                changed = true;
                break;
            }
        }
    }
    if changed {
        parsed.to_string()
    } else {
        raw.to_string()
    }
}

/// Deterministic session id (upstream `sessionUuid`): sha256 of
/// the JSON `[system, firstFrame]` pair, version/variant nibbles
/// forced, formatted as a v4 UUID.
pub fn session_uuid_for(system: &str, first_frame_message: Option<&Value>) -> String {
    let payload = json!([system, first_frame_message.cloned().unwrap_or(Value::Null)]).to_string();
    let digest = Sha256::digest(payload.as_bytes());
    let mut bytes: Vec<u8> = digest[..16].to_vec();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Inert MCP server script written per turn when the request
/// carries tools (upstream `inertMcp`): answers initialize /
/// tools/list and denies every tools/call — Nod executes its
/// own tools, the CLI must never run them.
pub const INERT_MCP_SCRIPT: &str = r##"const fs = require('node:fs');
const tools = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
let buffer = '';
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let index;
  while ((index = buffer.indexOf('\\n')) >= 0) {
    const line = buffer.slice(0, index);
    buffer = buffer.slice(index + 1);
    if (!line.trim()) continue;
    const row = JSON.parse(line);
    let result = {};
    if (row.method === 'initialize') result = { protocolVersion: '2024-11-05', capabilities: { tools: {} }, serverInfo: { name: 'nod-inert', version: '1' } };
    else if (row.method === 'tools/list') result = { tools };
    else if (row.method === 'tools/call') result = { isError: true, content: [{ type: 'text', text: 'Denied: Nod executes its own tools.' }] };
    if ('id' in row) process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: row.id, result }) + '\\n');
  }
});
"##;

/// Rewrites one SSE line for the caller copy (upstream relay
/// `rewrite`): `content_block_start` tool_use names that match a
/// wire name become the bare host name; every other line passes
/// verbatim.
pub fn rewrite_sse_line(line: &str, names: &HashMap<String, String>) -> String {
    let Some(data) = line.strip_prefix("data:") else {
        return line.to_string();
    };
    let Ok(mut event) = serde_json::from_str::<Value>(data.trim()) else {
        return line.to_string();
    };
    if event.get("type").and_then(Value::as_str) == Some("content_block_start")
        && let Some(block) = event.get_mut("content_block")
        && block.get("type").and_then(Value::as_str) == Some("tool_use")
        && let Some(name) = block
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_string)
        && let Some(bare) = names.get(&name)
    {
        block["name"] = Value::String(bare.clone());
        return format!("data: {event}");
    }
    line.to_string()
}

/// Reassembles one anthropic `message` value from SSE text
/// (plan G6 Rust adaptation): `message_start` seeds the envelope
/// and usage, `content_block_start/delta/stop` rebuild text and
/// tool_use blocks (`input_json_delta` accumulates into the
/// tool input object), and `message_delta` carries the final
/// stop reason and output usage.
pub fn anthropic_message_from_sse(sse: &str) -> Value {
    let mut base: Option<Value> = None;
    let mut blocks: Vec<(u64, Value)> = Vec::new();
    let mut partials: HashMap<u64, String> = HashMap::new();
    for line in sse.lines() {
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let Ok(event) = serde_json::from_str::<Value>(data.trim()) else {
            continue;
        };
        match event.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                if let Some(message) = event.get("message").cloned() {
                    base = Some(message);
                }
            }
            Some("content_block_start") => {
                let index = event.get("index").and_then(Value::as_u64).unwrap_or(0);
                let block = event
                    .get("content_block")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                if block.get("type").and_then(Value::as_str) == Some("tool_use")
                    && block.get("input").is_none()
                {
                    partials.insert(index, String::new());
                }
                blocks.push((index, block));
            }
            Some("content_block_delta") => {
                let index = event.get("index").and_then(Value::as_u64).unwrap_or(0);
                let Some(delta) = event.get("delta") else {
                    continue;
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        if let Some(text) = delta.get("text").and_then(Value::as_str)
                            && let Some((_, block)) = blocks.iter_mut().find(|(at, _)| *at == index)
                        {
                            let current = block.get("text").and_then(Value::as_str).unwrap_or("");
                            block["text"] = Value::String(format!("{current}{text}"));
                        }
                    }
                    Some("input_json_delta") => {
                        if let Some(partial) = delta.get("partial_json").and_then(Value::as_str) {
                            partials.entry(index).or_default().push_str(partial);
                        }
                    }
                    _ => {}
                }
            }
            Some("message_delta") => {
                if let Some(base) = base.as_mut() {
                    if let Some(stop_reason) = event.pointer("/delta/stop_reason").cloned() {
                        base["stop_reason"] = stop_reason;
                    }
                    if let Some(output_tokens) = event.pointer("/usage/output_tokens").cloned() {
                        if base.get("usage").is_none() {
                            base["usage"] = json!({});
                        }
                        base["usage"]["output_tokens"] = output_tokens;
                    }
                }
            }
            _ => {}
        }
    }
    let mut message = base.unwrap_or_else(|| {
        json!({
            "id": "",
            "type": "message",
            "role": "assistant",
            "model": "",
            "content": [],
            "stop_reason": null,
            "usage": {},
        })
    });
    blocks.sort_by_key(|(index, _)| *index);
    let content: Vec<Value> = blocks
        .into_iter()
        .map(|(index, mut block)| {
            if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                let parsed_input = partials
                    .get(&index)
                    .and_then(|raw| {
                        if raw.trim().is_empty() {
                            None
                        } else {
                            serde_json::from_str::<Value>(raw).ok()
                        }
                    })
                    .unwrap_or_else(|| json!({}));
                block["input"] = parsed_input;
            }
            block
        })
        .collect();
    message["content"] = Value::Array(content);
    message
}

/// Settled relay outcome delivered to the caller side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayOutcome {
    /// Upstream 200; body is the Pi copy of the SSE stream with
    /// tool names already rewritten to bare host names.
    Messages(String),
    /// Upstream non-200 (or a synthesized failure response).
    Settled { status: u16, body: String },
}

struct RelayState {
    upstream: String,
    host: Vec<Vec<Value>>,
    names: HashMap<String, String>,
    http: reqwest::Client,
    used: Mutex<bool>,
    auth_retry: Mutex<bool>,
    last_status: Mutex<u16>,
    last_error: Mutex<String>,
    native_requested: AtomicBool,
    sender: Mutex<Option<oneshot::Sender<Result<RelayOutcome, String>>>>,
}

impl RelayState {
    fn settle(&self, outcome: Result<RelayOutcome, String>) {
        let sender = self.sender.lock().ok().and_then(|mut guard| guard.take());
        if let Some(sender) = sender {
            let _ = sender.send(outcome);
        }
    }

    fn outcome(&self) -> Option<(u16, String)> {
        let status = *self.last_status.lock().ok()?;
        if status == 0 {
            return None;
        }
        Some((status, self.last_error.lock().ok()?.clone()))
    }
}

/// Handle to a running loopback relay (upstream `Relay`).
pub struct RelayHandle {
    /// `http://127.0.0.1:{port}/nod-{16Bhex}` base for the CLI.
    pub url: String,
    state: Arc<RelayState>,
    receiver: Option<oneshot::Receiver<Result<RelayOutcome, String>>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl RelayHandle {
    /// Last upstream status/body once a non-200 was seen.
    pub fn outcome(&self) -> Option<(u16, String)> {
        self.state.outcome()
    }

    /// Whether the CLI has made its (single) API request.
    pub fn native_requested(&self) -> bool {
        self.state.native_requested.load(Ordering::SeqCst)
    }

    /// Waits for the relay to settle its admitted request.
    pub async fn admitted_outcome(&mut self) -> Result<RelayOutcome, String> {
        match self.receiver.as_mut() {
            Some(receiver) => receiver.await.map_err(|_| "relay closed".to_string())?,
            None => Err("relay outcome already consumed".to_string()),
        }
    }

    /// Aborts the listener and drops the outcome receiver.
    pub fn close(&mut self) {
        self.receiver.take();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("getrandom must not fail on supported platforms");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

fn http_error_body(error_type: &str, message: &str) -> String {
    json!({
        "type": "error",
        "error": { "type": error_type, "message": message },
    })
    .to_string()
}

async fn write_http_response(
    socket: &mut TcpStream,
    status: u16,
    reason: &str,
    headers: &[(String, String)],
    body: &[u8],
) {
    let mut head = format!("HTTP/1.1 {status} {reason}\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!(
        "content-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    ));
    let _ = socket.write_all(head.as_bytes()).await;
    let _ = socket.write_all(body).await;
    let _ = socket.shutdown().await;
}

const FORWARD_SKIP: [&str; 7] = [
    "host",
    "connection",
    "content-length",
    "transfer-encoding",
    "accept-encoding",
    "proxy-authorization",
    "proxy-connection",
];

const REPLY_SKIP: [&str; 6] = [
    "connection",
    "transfer-encoding",
    "server",
    "date",
    "content-length",
    "content-encoding",
];

async fn handle_relay_connection(mut socket: TcpStream, state: Arc<RelayState>, prefix: String) {
    // Read request head (cap 1 MiB), then exactly content-length body.
    let mut buffer: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        if buffer.len() > 1_048_576 {
            return;
        }
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    };
    let head_text = String::from_utf8_lossy(&buffer[..head_end]).to_string();
    let mut lines = head_text.lines();
    let request_line = lines.next().unwrap_or_default().to_string();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_lowercase(), value.trim().to_string()));
        }
    }
    let content_length: usize = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse().ok())
        .unwrap_or(0);
    let mut body: Vec<u8> = buffer[head_end..].to_vec();
    while body.len() < content_length {
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    body.truncate(content_length);
    let path = target.split('?').next().unwrap_or("");
    let query = match target.split_once('?') {
        Some((_, rest)) => format!("?{rest}"),
        None => String::new(),
    };
    if method != "POST" || path != format!("{prefix}/v1/messages") {
        let body = http_error_body("not_found_error", "Unknown route");
        write_http_response(
            &mut socket,
            404,
            "Not Found",
            &[("content-type".to_string(), "application/json".to_string())],
            body.as_bytes(),
        )
        .await;
        return;
    }
    let raw = String::from_utf8_lossy(&body).to_string();
    let (used, auth_retry_done, last_status, last_error) = {
        (
            *state.used.lock().unwrap_or_else(|e| e.into_inner()),
            *state.auth_retry.lock().unwrap_or_else(|e| e.into_inner()),
            *state.last_status.lock().unwrap_or_else(|e| e.into_inner()),
            state
                .last_error
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        )
    };
    let retry_allowed = used
        && !auth_retry_done
        && last_status == 401
        && last_error.contains("authentication_error");
    if used && !retry_allowed {
        let body = http_error_body("invalid_request_error", "NOD_CLAUDE_ADMISSION_CONSUMED");
        write_http_response(
            &mut socket,
            400,
            "Bad Request",
            &[("content-type".to_string(), "application/json".to_string())],
            body.as_bytes(),
        )
        .await;
        return;
    }
    if retry_allowed {
        *state.auth_retry.lock().unwrap_or_else(|e| e.into_inner()) = true;
    }
    *state.used.lock().unwrap_or_else(|e| e.into_inner()) = true;
    state.native_requested.store(true, Ordering::SeqCst);
    let payload = stabilize_anthropic_body(&raw, &state.host);
    let mut builder = state
        .http
        .post(format!("{}/v1/messages{query}", state.upstream))
        .header("accept-encoding", "identity")
        .body(payload);
    for (name, value) in &headers {
        if FORWARD_SKIP.contains(&name.as_str()) {
            continue;
        }
        builder = builder.header(name.as_str(), value.as_str());
    }
    let mut response = match builder.send().await {
        Ok(response) => response,
        Err(error) => {
            state.settle(Err(format!("Claude upstream request failed: {error}")));
            let body = http_error_body("api_error", "Claude upstream request failed");
            write_http_response(
                &mut socket,
                502,
                "Bad Gateway",
                &[("content-type".to_string(), "application/json".to_string())],
                body.as_bytes(),
            )
            .await;
            return;
        }
    };
    let status = response.status().as_u16();
    *state.last_status.lock().unwrap_or_else(|e| e.into_inner()) = status;
    let reply_headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .filter(|(name, _)| !REPLY_SKIP.contains(&name.as_str()))
        .map(|(name, value)| {
            (
                name.to_string(),
                value.to_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    if status != 200 {
        let reason = response.status().canonical_reason().unwrap_or("");
        let text = response.text().await.unwrap_or_default();
        let recorded: String = text.chars().take(65_536).collect();
        *state.last_error.lock().unwrap_or_else(|e| e.into_inner()) = recorded.clone();
        write_http_response(&mut socket, status, reason, &reply_headers, text.as_bytes()).await;
        let auth_retry_done = *state.auth_retry.lock().unwrap_or_else(|e| e.into_inner());
        if !(status == 401 && !auth_retry_done && recorded.contains("authentication_error")) {
            state.settle(Ok(RelayOutcome::Settled { status, body: text }));
        }
        return;
    }
    // 200: stream chunked SSE to the CLI; keep the rewritten copy.
    let mut head = "HTTP/1.1 200 OK\r\n".to_string();
    for (name, value) in &reply_headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("transfer-encoding: chunked\r\nconnection: close\r\n\r\n");
    if socket.write_all(head.as_bytes()).await.is_err() {
        state.settle(Err("Claude relay client disconnected".to_string()));
        return;
    }
    let mut pi_text = String::new();
    let mut pending = String::new();
    let mut stream_error: Option<String> = None;
    loop {
        match response.chunk().await {
            Ok(Some(bytes)) => {
                if socket
                    .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
                    .await
                    .is_err()
                    || socket.write_all(&bytes).await.is_err()
                    || socket.write_all(b"\r\n").await.is_err()
                {
                    stream_error = Some("Claude relay client disconnected".to_string());
                    break;
                }
                pending.push_str(&String::from_utf8_lossy(&bytes));
                while let Some(at) = pending.find('\n') {
                    let line: String = pending.drain(..=at).collect();
                    let line = line.trim_end_matches(['\r', '\n']);
                    pi_text.push_str(&rewrite_sse_line(line, &state.names));
                    pi_text.push('\n');
                }
            }
            Ok(None) => break,
            Err(error) => {
                stream_error = Some(error.to_string());
                break;
            }
        }
    }
    if !pending.is_empty() {
        pi_text.push_str(&rewrite_sse_line(&pending, &state.names));
    }
    let _ = socket.write_all(b"0\r\n\r\n").await;
    let _ = socket.shutdown().await;
    match stream_error {
        Some(message) => state.settle(Err(message)),
        None => state.settle(Ok(RelayOutcome::Messages(pi_text))),
    }
}

/// Starts the loopback relay (upstream `startRelay`): binds
/// `127.0.0.1:0` with a `/nod-{16Bhex}` prefix and serves the
/// single `POST {prefix}/v1/messages` route sequentially until
/// [`RelayHandle::close`].
pub async fn start_relay(
    upstream: &str,
    host: Vec<Vec<Value>>,
    names: HashMap<String, String>,
) -> std::io::Result<RelayHandle> {
    let prefix = format!("/nod-{}", random_hex(16));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (sender, receiver) = oneshot::channel();
    let state = Arc::new(RelayState {
        upstream: upstream.trim_end_matches('/').to_string(),
        host,
        names,
        http: reqwest::Client::builder()
            .timeout(Duration::from_secs(300))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_default(),
        used: Mutex::new(false),
        auth_retry: Mutex::new(false),
        last_status: Mutex::new(0),
        last_error: Mutex::new(String::new()),
        native_requested: AtomicBool::new(false),
        sender: Mutex::new(Some(sender)),
    });
    let url = format!("http://{address}{prefix}");
    let task_state = state.clone();
    let task_prefix = prefix.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            handle_relay_connection(socket, task_state.clone(), task_prefix.clone()).await;
        }
    });
    Ok(RelayHandle {
        url,
        state,
        receiver: Some(receiver),
        task: Some(task),
    })
}

/// Global turn-slot queue (upstream `acquireTurn`, limit 3):
/// abort-aware semaphore; cancelling while queued drops the
/// wait without consuming a slot.
pub struct ClaudeTurnQueue {
    semaphore: Arc<Semaphore>,
}

impl ClaudeTurnQueue {
    pub fn new(limit: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(limit.max(1))),
        }
    }

    pub async fn acquire(
        &self,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, ProviderError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ProviderError::Network {
                message: "Request was aborted".to_string(),
            }),
            permit = self.semaphore.clone().acquire_owned() => {
                permit.map_err(|_| ProviderError::Network {
                    message: "Claude turn queue closed".to_string(),
                })
            }
        }
    }
}

fn global_turn_queue() -> &'static ClaudeTurnQueue {
    static QUEUE: OnceLock<ClaudeTurnQueue> = OnceLock::new();
    QUEUE.get_or_init(|| ClaudeTurnQueue::new(3))
}

/// Options for one relay round-trip (upstream
/// `createClaudeCodeFetch` options). `command` overrides the
/// resolved CLI (test seam: fake `claude` scripts); `upstream`
/// defaults to `https://api.anthropic.com` and must be HTTPS or
/// a loopback fixture.
#[derive(Debug, Clone)]
pub struct ClaudeRelayOptions {
    pub config_dir: Option<String>,
    pub command: Option<PathBuf>,
    pub upstream: String,
    pub concurrency: usize,
    pub start_timeout: Duration,
    /// Definition context window; ≥1M appends `[1m]` to the
    /// native model id ([`claude_native_model`]).
    pub context_window: Option<u64>,
}

impl Default for ClaudeRelayOptions {
    fn default() -> Self {
        Self {
            config_dir: None,
            command: None,
            upstream: "https://api.anthropic.com".to_string(),
            concurrency: 3,
            start_timeout: Duration::from_secs(90),
            context_window: None,
        }
    }
}

fn aborted_error() -> ProviderError {
    ProviderError::Network {
        message: "Request was aborted".to_string(),
    }
}

fn error_message_from_body(body: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<Value>(body)
        && let Some(message) = parsed.pointer("/error/message").and_then(Value::as_str)
        && !message.is_empty()
    {
        return message.chars().take(500).collect();
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "the provider returned no detail".to_string()
    } else {
        trimmed.chars().take(500).collect()
    }
}

fn find_event(
    events: &Arc<Mutex<Vec<Value>>>,
    predicate: &dyn Fn(&Value) -> bool,
) -> Option<Value> {
    events
        .lock()
        .ok()?
        .iter()
        .find(|row| predicate(row))
        .cloned()
}

fn tail_text(tail: &Arc<Mutex<Vec<String>>>, max_chars: usize) -> String {
    let joined = tail
        .lock()
        .map(|chunks| chunks.join(""))
        .unwrap_or_default();
    let trimmed = joined.trim();
    let skip = trimmed.chars().count().saturating_sub(max_chars);
    trimmed.chars().skip(skip).collect()
}

fn relay_failure_error(
    relay: &RelayHandle,
    native_error: &NativeError,
    stderr_tail: &Arc<Mutex<Vec<String>>>,
) -> ProviderError {
    if let Some((status, body)) = relay.outcome()
        && !body.is_empty()
    {
        return ProviderError::Http {
            status,
            detail: error_message_from_body(&body),
        };
    }
    let captured = native_error.lock().ok().and_then(|guard| guard.clone());
    let (code, text) = captured.unwrap_or((None, String::new()));
    let status = code.as_deref().and_then(native_error_status).unwrap_or(500);
    let mut detail = text.trim().to_string();
    if detail.is_empty() {
        detail = tail_text(stderr_tail, 400);
    }
    if detail.is_empty() {
        detail = "Claude Code exited before sending the request.".to_string();
    }
    ProviderError::Http { status, detail }
}

/// Node runtime for the inert MCP script. Upstream uses its own
/// `process.execPath` (Electron-as-node); the Rust port resolves
/// `NOD_NODE_PATH`, else `node` on PATH (adaptation).
fn inert_mcp_command() -> String {
    std::env::var("NOD_NODE_PATH")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "node".to_string())
}

struct RelayCleanup {
    child: Option<tokio::process::Child>,
    relay: Option<RelayHandle>,
    dir: Option<PathBuf>,
}

impl RelayCleanup {
    async fn cleanup(&mut self) {
        if let Some(task) = self.start_cleanup()
            && let Err(error) = task.await
        {
            eprintln!("could not await Claude relay cleanup: {error}");
        }
    }

    fn start_cleanup(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        if let Some(mut relay) = self.relay.take() {
            relay.close();
        }
        let dir = self.dir.take()?;
        let mut child = self.child.take();
        // Stop the child even when blocking workers are busy.
        let kill_failed = if let Some(child) = child.as_mut()
            && let Err(error) = child.start_kill()
        {
            eprintln!("could not stop Claude relay child: {error}");
            true
        } else {
            false
        };
        let mut cleanup = PendingRelayCleanup {
            child,
            dir: Some(dir),
            kill_failed,
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => Some(runtime.spawn_blocking(move || cleanup.wait_and_remove(None))),
            Err(_) => None,
        }
    }
}

impl Drop for RelayCleanup {
    fn drop(&mut self) {
        // Dropping the join handle detaches cleanup when the turn is cancelled.
        drop(self.start_cleanup());
    }
}

struct PendingRelayCleanup {
    child: Option<tokio::process::Child>,
    dir: Option<PathBuf>,
    kill_failed: bool,
}

const RELAY_FALLBACK_REAP_TIMEOUT: Duration = Duration::from_secs(2);

impl PendingRelayCleanup {
    fn wait_and_remove(&mut self, deadline: Option<Instant>) {
        let Some(dir) = self.dir.take() else {
            return;
        };
        // try_wait can reap the child even after its original runtime shuts down.
        const REAP_INTERVAL: Duration = Duration::from_millis(10);
        if let Some(mut child) = self.child.take() {
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) if self.kill_failed => return,
                    Ok(None) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(error) => {
                        eprintln!("could not reap Claude relay child: {error}");
                        return;
                    }
                }
                let wait = deadline.map_or(REAP_INTERVAL, |deadline| {
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(REAP_INTERVAL)
                });
                if wait.is_zero() {
                    eprintln!("could not reap Claude relay child: cleanup timed out");
                    return;
                }
                std::thread::sleep(wait);
            }
        }
        if let Err(error) = std::fs::remove_dir_all(dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("could not remove Claude relay temporary directory: {error}");
        }
    }
}

impl Drop for PendingRelayCleanup {
    fn drop(&mut self) {
        // Shutdown can discard queued cleanup, so finish before returning.
        self.wait_and_remove(Some(Instant::now() + RELAY_FALLBACK_REAP_TIMEOUT));
    }
}

fn create_relay_directory(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;

        // The directory holds the system prompt.
        std::fs::DirBuilder::new().mode(0o700).create(dir)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(dir)
    }
}

/// Runs one anthropic-messages request through the Claude CLI
/// relay (plan G6) and returns the reassembled anthropic
/// `message` value. `body` is an anthropic-messages request
/// object (as built by `anthropic_tools_body`); on upstream
/// non-200, start-timeout, or native CLI failure this returns
/// the mapped `ProviderError` (504 start timeout, native-code
/// status map, or the relay outcome status/body).
pub async fn claude_relay_complete(
    body: &Value,
    cancel: &CancellationToken,
    options: &ClaudeRelayOptions,
) -> Result<Value, ProviderError> {
    let upstream_url = url::Url::parse(&options.upstream).map_err(|_| ProviderError::Decode {
        message: "Claude upstream must be HTTPS or a loopback test fixture.".to_string(),
    })?;
    let loopback = matches!(
        upstream_url.host_str(),
        Some("127.0.0.1" | "localhost" | "::1")
    );
    if upstream_url.scheme() != "https" && !(upstream_url.scheme() == "http" && loopback) {
        return Err(ProviderError::Decode {
            message: "Claude upstream must be HTTPS or a loopback test fixture.".to_string(),
        });
    }
    let command = match &options.command {
        Some(command) => command.clone(),
        None => resolve_claude_cli().ok_or_else(|| ProviderError::Decode {
            message: CLAUDE_INSTALL_HINT.to_string(),
        })?,
    };
    let local_queue;
    let queue = if options.concurrency == 3 {
        global_turn_queue()
    } else {
        local_queue = ClaudeTurnQueue::new(options.concurrency);
        &local_queue
    };
    let _permit = queue.acquire(cancel).await?;
    let dir = std::env::temp_dir().join(format!("nod-claude-turn-{}", random_hex(8)));
    create_relay_directory(&dir).map_err(|error| ProviderError::Network {
        message: format!("Claude relay temp dir failed: {error}"),
    })?;
    let mut guard = RelayCleanup {
        child: None,
        relay: None,
        dir: Some(dir.clone()),
    };
    let result = relay_round_trip(body, cancel, options, &command, &dir, &mut guard).await;
    guard.cleanup().await;
    result
}

async fn relay_round_trip(
    body: &Value,
    cancel: &CancellationToken,
    options: &ClaudeRelayOptions,
    command: &Path,
    dir: &Path,
    guard: &mut RelayCleanup,
) -> Result<Value, ProviderError> {
    let system: String = match body.get("system") {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(blocks)) => blocks
            .iter()
            .map(|block| block.get("text").and_then(Value::as_str).unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n\n"),
        _ => String::new(),
    };
    let tools: Vec<Value> = body
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut names: HashMap<String, String> = HashMap::new();
    let mut wire: HashMap<String, String> = HashMap::new();
    for tool in &tools {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        let wire_name = format!("{}{}", TOOL_PREFIX, wire_tool_name(name));
        names.insert(wire_name.clone(), name.to_string());
        wire.insert(name.to_string(), wire_name);
    }
    // Replay frames: system dropped, user merged consecutively,
    // assistant tool_use renamed to wire names, cache stripped.
    let mut frames: Vec<Value> = Vec::new();
    for message in body
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
    {
        let role = message.get("role").and_then(Value::as_str).unwrap_or("");
        match role {
            "system" => {}
            "user" => {
                let content: Vec<Value> = match message.get("content") {
                    Some(Value::String(text)) => {
                        vec![json!({ "type": "text", "text": text })]
                    }
                    Some(Value::Array(items)) => items.iter().map(strip_cache_control).collect(),
                    _ => Vec::new(),
                };
                let merge = frames
                    .last()
                    .and_then(Value::as_object)
                    .is_some_and(|frame| frame.get("type").and_then(Value::as_str) == Some("user"));
                if merge {
                    if let Some(last) = frames.last_mut()
                        && let Some(target) = last
                            .pointer_mut("/message/content")
                            .and_then(Value::as_array_mut)
                    {
                        target.extend(content);
                    }
                } else {
                    frames.push(json!({
                        "type": "user",
                        "message": { "role": "user", "content": content },
                    }));
                }
            }
            "assistant" => {
                let content: Vec<Value> = message
                    .get("content")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .map(|block| {
                                let mut stripped = strip_cache_control(block);
                                if stripped.get("type").and_then(Value::as_str) == Some("tool_use")
                                    && let Some(name) = stripped
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .map(str::to_string)
                                    && let Some(wire_name) = wire.get(&name)
                                {
                                    stripped["name"] = Value::String(wire_name.clone());
                                }
                                stripped
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                if !content.is_empty() {
                    frames.push(json!({
                        "type": "assistant",
                        "message": { "role": "assistant", "content": content },
                    }));
                }
            }
            _ => {}
        }
    }
    let final_ok = frames.last().is_some_and(|frame| {
        frame.get("type").and_then(Value::as_str) == Some("user")
            && frame
                .pointer("/message/content")
                .and_then(Value::as_array)
                .is_some_and(|content| !content.is_empty())
    });
    if !final_ok {
        return Err(ProviderError::Decode {
            message: "Claude Code replay needs a final user message.".to_string(),
        });
    }
    let mut extra = Map::new();
    if let Some(max_tokens) = body.get("max_tokens").filter(|v| v.is_number()) {
        extra.insert("max_tokens".to_string(), max_tokens.clone());
    }
    if let Some(thinking) = body.get("thinking").filter(|v| !v.is_null()) {
        extra.insert("thinking".to_string(), thinking.clone());
    }
    if let Some(output_config) = body.get("output_config").filter(|v| !v.is_null()) {
        extra.insert("output_config".to_string(), output_config.clone());
    }
    if !tools.is_empty() {
        let extra_tools: Vec<Value> = tools
            .iter()
            .map(|tool| {
                let name = tool.get("name").and_then(Value::as_str).unwrap_or("");
                json!({
                    "name": wire.get(name).cloned().unwrap_or_else(|| name.to_string()),
                    "description": tool.get("description").cloned().unwrap_or_else(|| json!("")),
                    "input_schema": tool.get("input_schema").cloned().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                    "eager_input_streaming": true,
                })
            })
            .collect();
        extra.insert("tools".to_string(), Value::Array(extra_tools));
    }
    let effort = body
        .pointer("/output_config/effort")
        .and_then(Value::as_str)
        .map(str::to_string);
    let write_file = |name: &str, content: &str| -> Result<(), ProviderError> {
        std::fs::write(dir.join(name), content).map_err(|error| ProviderError::Network {
            message: format!("Claude relay temp file failed: {error}"),
        })
    };
    write_file("system.md", &system)?;
    write_file(
        "settings.json",
        &json!({ "env": { "CLAUDE_CODE_EXTRA_BODY": Value::Object(extra.clone()).to_string() } })
            .to_string(),
    )?;
    let mut mcp_config = json!({ "mcpServers": {} });
    if !tools.is_empty() {
        let manifest: Vec<Value> = tools
            .iter()
            .map(|tool| {
                let name = tool.get("name").and_then(Value::as_str).unwrap_or("");
                let wire_name = wire.get(name).cloned().unwrap_or_else(|| name.to_string());
                json!({
                    "name": wire_name.strip_prefix(TOOL_PREFIX).unwrap_or(&wire_name),
                    "description": tool.get("description").cloned().unwrap_or_else(|| json!("")),
                    "inputSchema": tool.get("input_schema").cloned().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
                })
            })
            .collect();
        write_file("tools.json", &Value::Array(manifest).to_string())?;
        write_file("inert-mcp.cjs", INERT_MCP_SCRIPT)?;
        mcp_config = json!({
            "mcpServers": {
                "nod": {
                    "command": inert_mcp_command(),
                    "args": [
                        dir.join("inert-mcp.cjs").to_string_lossy(),
                        dir.join("tools.json").to_string_lossy(),
                    ],
                    "env": { "ELECTRON_RUN_AS_NODE": "1" },
                }
            }
        });
    }
    let host: Vec<Vec<Value>> = frames
        .iter()
        .filter(|frame| frame.get("type").and_then(Value::as_str) == Some("user"))
        .filter_map(|frame| {
            frame
                .pointer("/message/content")
                .and_then(Value::as_array)
                .cloned()
        })
        .collect();
    let relay = start_relay(&options.upstream, host, names)
        .await
        .map_err(|error| ProviderError::Network {
            message: format!("Claude relay failed to start: {error}"),
        })?;
    let relay_url = relay.url.clone();
    guard.relay = Some(relay);
    let native_model = claude_native_model(
        body.get("model")
            .and_then(Value::as_str)
            .unwrap_or("sonnet"),
        options.context_window,
    );
    let first_message = frames.first().and_then(|frame| frame.get("message"));
    let mut args: Vec<String> = vec![
        "-p".into(),
        "--model".into(),
        native_model,
        "--input-format".into(),
        "stream-json".into(),
        "--output-format".into(),
        "stream-json".into(),
        "--verbose".into(),
        "--include-partial-messages".into(),
        "--tools".into(),
        "".into(),
        "--system-prompt-file".into(),
        dir.join("system.md").to_string_lossy().into_owned(),
        "--settings".into(),
        dir.join("settings.json").to_string_lossy().into_owned(),
        "--setting-sources".into(),
        "".into(),
        "--strict-mcp-config".into(),
        "--mcp-config".into(),
        mcp_config.to_string(),
        "--disable-slash-commands".into(),
        "--max-turns".into(),
        "1".into(),
        "--permission-mode".into(),
        "dontAsk".into(),
        "--no-session-persistence".into(),
        "--session-id".into(),
        session_uuid_for(&system, first_message),
    ];
    if let Some(effort) = effort.as_deref()
        && matches!(effort, "low" | "medium" | "high" | "xhigh" | "max")
    {
        args.push("--effort".to_string());
        args.push(effort.to_string());
    }
    // Give the CLI an empty project directory with the same lifetime as the relay.
    let cwd = dir.join("cwd");
    std::fs::create_dir(&cwd).map_err(|error| ProviderError::Network {
        message: format!("Claude relay working directory failed: {error}"),
    })?;
    let mut cmd = tokio_invocation_command(command);
    cmd.args(&args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    apply_claude_child_env(&mut cmd, options.config_dir.as_deref());
    cmd.env("ANTHROPIC_BASE_URL", &relay_url);
    if let Some(max_tokens) = extra.get("max_tokens") {
        cmd.env("CLAUDE_CODE_MAX_OUTPUT_TOKENS", max_tokens.to_string());
    }
    let mut child = cmd.spawn().map_err(|error| ProviderError::Decode {
        message: format!("{CLAUDE_INSTALL_HINT} ({error})"),
    })?;
    let mut stdin = child.stdin.take().expect("stdin piped");
    let mut stdout = child.stdout.take().expect("stdout piped");
    let mut stderr = child.stderr.take().expect("stderr piped");
    guard.child = Some(child);
    let events: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let native_error: NativeError = Arc::new(Mutex::new(None));
    let closed = Arc::new(AtomicBool::new(false));
    let stderr_tail: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    {
        let events = events.clone();
        let native_error = native_error.clone();
        let closed = closed.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(&mut stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if !line.starts_with('{') {
                    continue;
                }
                let Ok(row) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if row.get("type").and_then(Value::as_str) == Some("assistant") {
                    let code = row
                        .get("error")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| {
                            row.pointer("/message/error")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        });
                    let has_error =
                        row.get("error").is_some() || row.pointer("/message/error").is_some();
                    if has_error {
                        let text = row
                            .pointer("/message/content")
                            .and_then(Value::as_array)
                            .map(|blocks| {
                                blocks
                                    .iter()
                                    .filter(|b| {
                                        b.get("type").and_then(Value::as_str) == Some("text")
                                    })
                                    .filter_map(|b| b.get("text").and_then(Value::as_str))
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            })
                            .unwrap_or_default();
                        let text = if text.is_empty() {
                            code.clone().unwrap_or_default()
                        } else {
                            text
                        };
                        if let Ok(mut slot) = native_error.lock() {
                            *slot = Some((code, text));
                        }
                    }
                }
                if let Ok(mut seen) = events.lock() {
                    seen.push(row);
                }
            }
            closed.store(true, Ordering::SeqCst);
        });
    }
    {
        let stderr_tail = stderr_tail.clone();
        tokio::spawn(async move {
            let mut chunk = [0u8; 4096];
            loop {
                match stderr.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if let Ok(mut tail) = stderr_tail.lock() {
                            tail.push(String::from_utf8_lossy(&chunk[..n]).to_string());
                            while tail.len() > 40 {
                                tail.remove(0);
                            }
                        }
                    }
                }
            }
        });
    }
    let relay_ref = guard.relay.as_ref().expect("relay started");
    // Replay history frames with ack, then the final user frame.
    for index in 0..frames.len() {
        if cancel.is_cancelled() {
            return Err(aborted_error());
        }
        let frame = &frames[index];
        let is_user = frame.get("type").and_then(Value::as_str) == Some("user");
        let is_last = index + 1 == frames.len();
        let wire_frame: Value = if is_user && !is_last {
            let mut copy = frame.clone();
            if let Some(object) = copy.as_object_mut() {
                object.insert("shouldQuery".to_string(), Value::Bool(false));
            }
            copy
        } else if is_user {
            let mut copy = frame.clone();
            if let Some(object) = copy.as_object_mut() {
                object.insert("text_not_typed".to_string(), Value::Bool(true));
            }
            copy
        } else {
            frame.clone()
        };
        let line = format!("{wire_frame}\n");
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|error| ProviderError::Network {
                message: format!("Claude relay stdin write failed: {error}"),
            })?;
        let _ = stdin.flush().await;
        if is_user && !is_last {
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                if cancel.is_cancelled() {
                    return Err(aborted_error());
                }
                if find_event(&events, &|row| {
                    row.get("type").and_then(Value::as_str) == Some("result")
                        && row.get("num_turns").and_then(Value::as_u64) == Some(0)
                })
                .is_some()
                {
                    break;
                }
                let native_failed = native_error.lock().is_ok_and(|slot| slot.is_some())
                    && !relay_ref.native_requested();
                if closed.load(Ordering::SeqCst) || native_failed || Instant::now() > deadline {
                    let detail = native_error
                        .lock()
                        .ok()
                        .and_then(|slot| slot.clone())
                        .map(|(_, text)| text)
                        .filter(|text| !text.is_empty())
                        .unwrap_or_else(|| tail_text(&stderr_tail, 300));
                    let message = if detail.is_empty() {
                        "Claude Code did not acknowledge replayed history".to_string()
                    } else {
                        format!("Claude Code did not acknowledge replayed history: {detail}")
                    };
                    return Err(ProviderError::Decode { message });
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if let Ok(mut seen) = events.lock() {
                seen.clear();
            }
        }
    }
    let _ = stdin.shutdown().await;
    drop(stdin);
    // Race the relay admission against the start deadline and
    // child exit (upstream failureWatch).
    let deadline = Instant::now() + options.start_timeout;
    loop {
        if cancel.is_cancelled() {
            return Err(aborted_error());
        }
        if relay_ref.native_requested() {
            break;
        }
        if Instant::now() > deadline {
            return Err(ProviderError::Http {
                status: 504,
                detail: format!(
                    "Claude Code did not send a request within {}s.",
                    options.start_timeout.as_secs()
                ),
            });
        }
        if closed.load(Ordering::SeqCst) {
            return Err(relay_failure_error(relay_ref, &native_error, &stderr_tail));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(aborted_error()),
        outcome = guard.relay.as_mut().expect("relay started").admitted_outcome() => outcome,
    };
    match outcome {
        Err(message) => Err(ProviderError::Network { message }),
        Ok(RelayOutcome::Messages(sse)) => Ok(anthropic_message_from_sse(&sse)),
        Ok(RelayOutcome::Settled { status, body }) => Err(ProviderError::Http {
            status,
            detail: error_message_from_body(&body),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "nod-relay-test-{}-{}",
                std::process::id(),
                random_hex(8)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!("could not remove Claude relay test directory: {error}");
            }
        }
    }

    #[test]
    fn wire_tool_name_truncates_with_hash() {
        assert_eq!(wire_tool_name("get_weather"), "get_weather");
        let long = "a".repeat(60);
        let wired = wire_tool_name(&long);
        assert_eq!(wired.chars().count(), 50);
        assert!(wired.starts_with(&"a".repeat(41)));
        assert_eq!(wired, wire_tool_name(&long));
        let other = wire_tool_name(&"a".repeat(59).replace("a", "b"));
        assert_ne!(wired, other);
        assert_eq!(
            claude_native_model("claude-x", Some(1_000_000)),
            "claude-x[1m]"
        );
        assert_eq!(claude_native_model("claude-x", Some(999_999)), "claude-x");
        assert_eq!(claude_native_model("claude-x", None), "claude-x");
    }

    #[test]
    fn session_uuid_is_deterministic_v4() {
        let first = json!({ "role": "user", "content": [] });
        let a = session_uuid_for("sys", Some(&first));
        let b = session_uuid_for("sys", Some(&first));
        assert_eq!(a, b);
        assert_eq!(a.len(), 36);
        assert_eq!(&a[14..15], "4");
        assert!(matches!(&a[19..20], "8" | "9" | "a" | "b"));
        assert_ne!(a, session_uuid_for("other", Some(&first)));
    }

    #[test]
    fn strip_cache_and_rewrite_rules() {
        let block = json!({
            "type": "tool_result", "tool_use_id": "t1", "cache_control": { "type": "ephemeral" },
            "content": [{ "type": "text", "text": "x", "cache_control": {} }],
        });
        let stripped = strip_cache_control(&block);
        assert!(stripped.get("cache_control").is_none());
        assert!(stripped.pointer("/content/0/cache_control").is_none());
        let mut names = HashMap::new();
        names.insert(
            "mcp__nod__get_weather".to_string(),
            "get_weather".to_string(),
        );
        let line = "data: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"tool_use\",\"name\":\"mcp__nod__get_weather\"}}";
        let rewritten = rewrite_sse_line(line, &names);
        assert!(
            rewritten.contains("\"name\":\"get_weather\""),
            "{rewritten}"
        );
        assert_eq!(rewrite_sse_line("event: ping", &names), "event: ping");
    }

    #[test]
    fn sse_reassembly_builds_tool_use_message() {
        let sse = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-x\",\"content\":[],\"stop_reason\":null,\"usage\":{\"input_tokens\":10,\"output_tokens\":1}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"get_weather\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\\\"Ro\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"me\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":7}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let message = anthropic_message_from_sse(sse);
        assert_eq!(message["id"], "msg_1");
        assert_eq!(message["stop_reason"], "tool_use");
        assert_eq!(message["usage"]["input_tokens"], 10);
        assert_eq!(message["usage"]["output_tokens"], 7);
        assert_eq!(message["content"][0]["name"], "get_weather");
        assert_eq!(message["content"][0]["input"], json!({ "city": "Rome" }));
    }

    #[test]
    fn stabilize_date_fold_and_tool_result_restore() {
        let raw = json!({
            "messages": [
                { "role": "system", "content": [{ "type": "text", "text": "base" }] },
                { "role": "user", "content": [{ "type": "text", "text": "hi" }] },
                { "role": "system", "content": [{ "type": "text", "text": "Today's date is 2026-12-10." }] },
            ],
        })
        .to_string();
        let out: Value = serde_json::from_str(&stabilize_anthropic_body(&raw, &[])).unwrap();
        let messages = out["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(
            messages[0]["content"][0]["text"],
            "base\n\nToday's date is 2026-12-10."
        );
        let raw2 = json!({
            "messages": [
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "t1", "content": "host-result plus native trailer" },
                ] },
            ],
        })
        .to_string();
        let host = vec![vec![json!({
            "type": "tool_result", "tool_use_id": "t1", "content": "host-result",
        })]];
        let out2: Value = serde_json::from_str(&stabilize_anthropic_body(&raw2, &host)).unwrap();
        assert_eq!(
            out2.pointer("/messages/0/content/0/content"),
            Some(&json!("host-result"))
        );
        // Unparseable and unchanged bodies pass through verbatim.
        assert_eq!(stabilize_anthropic_body("not json", &[]), "not json");
        let plain = json!({ "messages": [{ "role": "user", "content": "hi" }] }).to_string();
        assert_eq!(stabilize_anthropic_body(&plain, &[]), plain);
    }

    #[test]
    fn stabilize_drops_clear_thinking_edits_when_thinking_off() {
        let edits = json!([
            { "type": "clear_thinking_20251015", "keep": "all" },
            { "type": "clear_tool_uses_20250919" },
        ]);
        let body = |extra: Value| {
            let mut value = json!({
                "messages": [{ "role": "user", "content": "hi" }],
                "context_management": { "edits": edits },
            });
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            value.to_string()
        };
        // No thinking: clear_thinking dropped, the other edit kept.
        let out: Value =
            serde_json::from_str(&stabilize_anthropic_body(&body(json!({})), &[])).unwrap();
        assert_eq!(
            out.pointer("/context_management/edits"),
            Some(&json!([{ "type": "clear_tool_uses_20250919" }]))
        );
        // Enabled and adaptive thinking keep every edit verbatim.
        for thinking in [json!({ "type": "enabled" }), json!({ "type": "adaptive" })] {
            let raw = body(json!({ "thinking": thinking }));
            assert_eq!(stabilize_anthropic_body(&raw, &[]), raw);
        }
        // Only clear_thinking edits: context_management goes entirely.
        let only = json!({
            "messages": [{ "role": "user", "content": "hi" }],
            "context_management": { "edits": [{ "type": "clear_thinking_20251015" }] },
        })
        .to_string();
        let out: Value = serde_json::from_str(&stabilize_anthropic_body(&only, &[])).unwrap();
        assert!(out.get("context_management").is_none(), "{out}");
    }

    async fn serve_http_responses(
        responses: Vec<Vec<u8>>,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut seen: Vec<String> = Vec::new();
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                for _ in 0..64 {
                    match tokio::time::timeout(Duration::from_millis(300), socket.read(&mut chunk))
                        .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                        Ok(Ok(n)) => {
                            buffer.extend_from_slice(&chunk[..n]);
                            let text = String::from_utf8_lossy(&buffer);
                            if let Some(head_end) = text.find("\r\n\r\n") {
                                let want = text
                                    .lines()
                                    .find_map(|line| {
                                        let (name, value) = line.split_once(':')?;
                                        if name.trim().eq_ignore_ascii_case("content-length") {
                                            value.trim().parse::<usize>().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                if buffer.len() >= head_end + 4 + want {
                                    break;
                                }
                            }
                        }
                    }
                }
                seen.push(String::from_utf8_lossy(&buffer).to_string());
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
            seen
        });
        (format!("http://{address}"), handle)
    }

    fn sse_bytes(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    const TOOL_SSE: &str = concat!(
        "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-x\",\"content\":[],\"stop_reason\":null,\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"mcp__nod__get_weather\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"city\\\":\\\"Rome\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":4}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );

    #[tokio::test]
    async fn relay_admission_once_with_single_401_retry() {
        let auth_error = "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: 72\r\nConnection: close\r\n\r\n{\"type\":\"error\",\"error\":{\"type\":\"authentication_error\",\"message\":\"bad\"}}";
        let (upstream, upstream_handle) =
            serve_http_responses(vec![auth_error.as_bytes().to_vec(), sse_bytes(TOOL_SSE)]).await;
        let mut names = HashMap::new();
        names.insert(
            "mcp__nod__get_weather".to_string(),
            "get_weather".to_string(),
        );
        let mut relay = start_relay(&upstream, vec![], names).await.unwrap();
        let client = reqwest::Client::new();
        let url = format!("{}/v1/messages", relay.url);
        let first = client
            .post(&url)
            .header("x-api-key", "test")
            .body("{\"messages\":[]}")
            .send()
            .await
            .unwrap();
        assert_eq!(first.status().as_u16(), 401);
        let _ = first.text().await;
        // Exactly one retry after a 401 authentication_error.
        let second = client
            .post(&url)
            .header("x-api-key", "test")
            .body("{\"messages\":[]}")
            .send()
            .await
            .unwrap();
        assert_eq!(second.status().as_u16(), 200);
        let sse = second.text().await.unwrap();
        assert!(sse.contains("data: {\"type\":\"message_start\""), "{sse}");
        let outcome = relay.admitted_outcome().await.unwrap();
        match outcome {
            RelayOutcome::Messages(pi_sse) => {
                assert!(pi_sse.contains("\"name\":\"get_weather\""), "{pi_sse}");
                assert!(!pi_sse.contains("mcp__nod__"), "{pi_sse}");
            }
            other => panic!("expected Messages outcome, got {other:?}"),
        }
        // Admission consumed: a third request is refused by the relay.
        let third = client
            .post(&url)
            .header("x-api-key", "test")
            .body("{\"messages\":[]}")
            .send()
            .await
            .unwrap();
        assert_eq!(third.status().as_u16(), 400);
        let third_body = third.text().await.unwrap();
        assert!(
            third_body.contains("NOD_CLAUDE_ADMISSION_CONSUMED"),
            "{third_body}"
        );
        relay.close();
        let seen = upstream_handle.await.unwrap();
        assert_eq!(seen.len(), 2, "{seen:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn relay_round_trip_over_fake_claude() {
        use std::os::unix::fs::PermissionsExt;
        let (upstream, upstream_handle) = serve_http_responses(vec![sse_bytes(TOOL_SSE)]).await;
        let fixture = TestDirectory::new();
        let dir = &fixture.0;
        let capture = dir.join("capture.json");
        let script_path = dir.join("claude");
        let script = format!(
            "#!/usr/bin/env python3\nimport sys, json, os, urllib.request\ncapture = {capture:?}\nwhile True:\n    line = sys.stdin.readline()\n    if not line:\n        break\n    row = json.loads(line)\n    if row.get('text_not_typed'):\n        data = json.dumps({{'messages': []}}).encode()\n        req = urllib.request.Request(os.environ['ANTHROPIC_BASE_URL'] + '/v1/messages', data=data, headers={{'content-type': 'application/json'}}, method='POST')\n        with urllib.request.urlopen(req, timeout=10) as resp:\n            resp.read()\n        with open(capture, 'w') as fh:\n            json.dump({{'argv': sys.argv, 'base': os.environ.get('ANTHROPIC_BASE_URL'), 'cwd': os.getcwd()}}, fh)\n        print(json.dumps({{'type': 'stream_event', 'event': {{'type': 'message_stop'}}}}), flush=True)\n        print(json.dumps({{'type': 'result', 'num_turns': 1}}), flush=True)\n        break\n    print(json.dumps({{'type': 'result', 'num_turns': 0}}), flush=True)\n",
            capture = capture.to_string_lossy().to_string()
        );
        std::fs::write(&script_path, script).unwrap();
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let body = json!({
            "model": "claude-sonnet",
            "system": "sys",
            "max_tokens": 1024,
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": "earlier" }] },
                { "role": "assistant", "content": [{ "type": "text", "text": "ok" }] },
                { "role": "user", "content": [{ "type": "text", "text": "weather?" }] },
            ],
            "tools": [{
                "name": "get_weather", "description": "d",
                "input_schema": { "type": "object", "properties": {} },
            }],
        });
        let options = ClaudeRelayOptions {
            command: Some(script_path),
            upstream,
            start_timeout: Duration::from_secs(20),
            ..ClaudeRelayOptions::default()
        };
        let cancel = CancellationToken::new();
        let message = tokio::time::timeout(
            Duration::from_secs(30),
            claude_relay_complete(&body, &cancel, &options),
        )
        .await
        .expect("relay round trip timed out in test")
        .unwrap();
        assert_eq!(message["stop_reason"], "tool_use");
        assert_eq!(message["content"][0]["name"], "get_weather");
        assert_eq!(message["content"][0]["input"], json!({ "city": "Rome" }));
        let captured: Value =
            serde_json::from_str(&std::fs::read_to_string(&capture).unwrap()).unwrap();
        let argv: Vec<String> = captured["argv"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap_or_default().to_string())
            .collect();
        assert!(argv.contains(&"--max-turns".to_string()), "{argv:?}");
        assert!(argv.contains(&"1".to_string()), "{argv:?}");
        assert!(argv.contains(&"--session-id".to_string()), "{argv:?}");
        assert!(
            argv.contains(&"--include-partial-messages".to_string()),
            "{argv:?}"
        );
        let base = captured["base"].as_str().unwrap();
        assert!(base.starts_with("http://127.0.0.1:"), "{base}");
        assert!(base.contains("/nod-"), "{base}");
        let seen = upstream_handle.await.unwrap();
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(seen[0].contains("/v1/messages"), "{}", seen[0]);
        let cwd = Path::new(captured["cwd"].as_str().unwrap());
        let settings = argv.iter().position(|arg| arg == "--settings").unwrap() + 1;
        assert_eq!(
            cwd.parent().and_then(Path::file_name),
            Path::new(&argv[settings])
                .parent()
                .and_then(Path::file_name),
        );
        assert!(
            !cwd.try_exists().unwrap(),
            "Claude working directory still exists"
        );
    }

    #[cfg(target_os = "linux")]
    async fn expect_relay_directory_removed(process: &Path, dir: &Path) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while dir.try_exists().unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(!process.try_exists().unwrap(), "child was not reaped");
        })
        .await
        .expect("cancelled turn's directory was not removed");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancelling_turn_reaps_child_and_removes_temp_dir() {
        use std::os::unix::fs::PermissionsExt;

        let fixture = TestDirectory::new();
        let script = fixture.0.join("claude");
        let started = fixture.0.join("started");
        std::fs::write(
            &script,
            r#"#!/bin/sh
printf '%s\n%s\n' "$$" "$PWD" > "${0%/*}/started"
exec /bin/sleep 120
"#,
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let options = ClaudeRelayOptions {
            command: Some(script),
            upstream: "http://127.0.0.1:9".to_string(),
            start_timeout: Duration::from_secs(30),
            ..ClaudeRelayOptions::default()
        };
        let body = json!({
            "model": "claude-sonnet",
            "messages": [{"role": "user", "content": "hello"}]
        });
        let cancel = CancellationToken::new();
        let mut turn = Box::pin(claude_relay_complete(&body, &cancel, &options));
        let (process, dir) = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    result = &mut turn => panic!("turn completed before cancellation: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                }
                match std::fs::read_to_string(&started) {
                    Ok(marker) => {
                        if let Some((pid, cwd)) =
                            marker.strip_suffix('\n').and_then(|s| s.split_once('\n'))
                        {
                            let pid: u32 = pid.parse().unwrap();
                            let process = PathBuf::from(format!("/proc/{pid}"));
                            let dir = Path::new(cwd).parent().unwrap().to_path_buf();
                            break (process, TestDirectory(dir));
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => panic!("could not read fake Claude marker: {error}"),
                }
            }
        })
        .await
        .expect("fake Claude did not start");
        let stat = std::fs::read_to_string(process.join("stat")).unwrap();
        let (_, status) = stat.rsplit_once(") ").unwrap();
        assert!(!status.starts_with('Z'), "fake Claude already exited");
        assert!(dir.0.try_exists().unwrap());

        drop(turn);
        expect_relay_directory_removed(&process, &dir.0).await;
    }

    #[cfg(target_os = "linux")]
    fn sleeping_child(dir: &Path) -> tokio::process::Child {
        tokio::process::Command::new("/bin/sleep")
            .arg("120")
            .current_dir(dir)
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn relay_cleanup_drop_leaves_removal_to_the_blocking_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let fixture = TestDirectory::new();
            let child = sleeping_child(&fixture.0);
            let process = PathBuf::from(format!("/proc/{}", child.id().unwrap()));
            let cleanup = RelayCleanup {
                child: Some(child),
                relay: None,
                dir: Some(fixture.0.clone()),
            };
            let (release, wait_for_release) = std::sync::mpsc::channel::<()>();
            let (worker_ready, wait_for_worker) = oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                if worker_ready.send(()).is_ok() {
                    let _ = wait_for_release.recv();
                }
            });
            wait_for_worker.await.unwrap();

            drop(cleanup);
            assert!(
                fixture.0.try_exists().unwrap(),
                "cancelling removed the directory before the cleanup worker could reap the child"
            );
            release.send(()).unwrap();
            blocker.await.unwrap();

            expect_relay_directory_removed(&process, &fixture.0).await;
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn runtime_shutdown_removes_the_prompt_when_queued_cleanup_is_cancelled() {
        let fixture = TestDirectory::new();
        let prompt = fixture.0.join("system.md");
        std::fs::write(&prompt, "test system prompt").unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let (process, task) = runtime.block_on(async {
            let (release, wait_for_release) = oneshot::channel::<()>();
            let (worker_ready, wait_for_worker) = oneshot::channel();
            tokio::task::spawn_blocking(move || {
                if worker_ready.send(()).is_ok() {
                    // The runtime drops the sender when it shuts down.
                    wait_for_release
                        .blocking_recv()
                        .expect_err("shutdown drops the release sender");
                }
            });
            wait_for_worker.await.unwrap();

            let child = sleeping_child(&fixture.0);
            let process = PathBuf::from(format!("/proc/{}", child.id().unwrap()));
            let mut cleanup = RelayCleanup {
                child: Some(child),
                relay: None,
                dir: Some(fixture.0.clone()),
            };
            let task = cleanup.start_cleanup().unwrap();
            // Tokio may run queued work during shutdown. Guarantee it discards
            // this closure while the only blocking worker is still occupied.
            task.abort();
            tokio::spawn(async move {
                let _release = release;
                std::future::pending::<()>().await;
            });
            assert!(!task.is_finished());
            assert!(prompt.try_exists().unwrap());
            (process, task)
        });

        drop(runtime);

        assert!(
            !prompt.try_exists().unwrap(),
            "system prompt survived shutdown"
        );
        assert!(
            !fixture.0.try_exists().unwrap(),
            "turn directory survived shutdown"
        );
        assert!(!process.try_exists().unwrap(), "child was not reaped");
        let mut task = std::pin::pin!(task);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(task.as_mut().poll(&mut cx),
            std::task::Poll::Ready(Err(error)) if error.is_cancelled()));
    }

    #[cfg(unix)]
    #[test]
    fn relay_turn_directory_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;

        let fixture = TestDirectory::new();
        let dir = fixture.0.join("turn");
        create_relay_directory(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn relay_cleanup_without_a_runtime_reaps_child_and_removes_temp_dir() {
        let fixture = TestDirectory::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let child = runtime.block_on(async { sleeping_child(&fixture.0) });
        let process = PathBuf::from(format!("/proc/{}", child.id().unwrap()));
        let cleanup = RelayCleanup {
            child: Some(child),
            relay: None,
            dir: Some(fixture.0.clone()),
        };
        drop(runtime);
        assert!(process.try_exists().unwrap());

        drop(cleanup);

        assert!(!process.try_exists().unwrap(), "child was not reaped");
        assert!(
            !fixture.0.try_exists().unwrap(),
            "temporary directory survived"
        );
    }

    #[tokio::test]
    async fn relay_rejects_nonfinal_user_body_before_spawn() {
        let options = ClaudeRelayOptions {
            command: Some(PathBuf::from("/bin/true")),
            upstream: "http://127.0.0.1:9".to_string(),
            ..ClaudeRelayOptions::default()
        };
        let body = json!({
            "model": "claude-sonnet",
            "messages": [
                { "role": "assistant", "content": [{ "type": "text", "text": "hi" }] },
            ],
        });
        let err = claude_relay_complete(&body, &CancellationToken::new(), &options)
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("final user message"), "{err:?}");
    }
}
