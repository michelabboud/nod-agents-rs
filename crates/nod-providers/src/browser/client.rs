//! Bridge client: the `Computer` port over the container
//! protocol (upstream `providers/container-browser/index.ts` +
//! `client.ts`, and the in-container worker's `agent-browser`
//! daemon behind it). Rust never speaks CDP directly (plan OUT);
//! Chromium, the daemon, the SSRF proxy, and CDP watchers stay
//! inside the `nod-browser` container, and this client speaks
//! newline-JSON to the bridge over `docker exec` stdio.
//!
//! Recorded layer decisions (plan: all three layers or a decision
//! per layer): (1) destination IP-pinning proxy — retained
//! container-side in the worker for this slice, host client adds
//! the URL gate in `protocol`; (2) `browserUrl` checks — host-side
//! here (`validate_browser_url`, no embedded credentials);
//! (3) kernel/container egress — deferred to the container assets
//! decision, unchanged by this client.
//!
//! Semantics carried over from upstream `client.ts`: serialized
//! request/response correlation by id (the persistent multiplex
//! bridge is used one call at a time in this core; concurrent
//! demultiplexing and the one-shot fallback are follow-ups),
//! cancel frames on timeout/cancellation, uncertainty fencing
//! after mutating transport failures (only `act(open)` recovers,
//! via a scoped `clear`), and read-only exemption
//! (`screenshot`, `current_page`, `typed_login`, read-only act
//! kinds) from fence-on-cancel.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use nod_ports::computer::{
    BROWSER_CHUNK_BYTES, BROWSER_FILE_BYTES, BROWSER_IMAGE_BYTES, BrowserAction, BrowserActionKind,
    BrowserControl, BrowserError, BrowserErrorCode, BrowserObservation, BrowserPage, BrowserResult,
    BrowserUploadInput, BrowserViewFrame, CardDestinations, CardEntry, CardFields, Computer,
    CredentialInput, CredentialSubmission, DownloadedFile, HandoffInput, ScreenState, ScreenStatus,
    TypedLogin,
};

use crate::browser::downloads::finalize_download;
use crate::browser::protocol::{
    ParsedFrame, ResponseMetadata, chunk_within_cap, data_value, encode_frame, namespace_for,
    parse_line, redact_text, redact_url, request_value, session_id_for, valid_container_name,
    valid_thread_id, validate_browser_url, validate_origin,
};

/// One newline-JSON transport to the bridge/worker (or a test
/// fake). Implementations deliver whole lines without the trailing
/// newline; `recv_line` returns `None` at EOF.
#[async_trait]
pub trait BrowserTransport: Send + Sync {
    async fn send_line(&self, line: &str) -> BrowserResult<()>;
    async fn recv_line(&self) -> BrowserResult<Option<String>>;
    async fn close(&self) {}
}

/// Transport that fails every operation: the fail-closed floor
/// when no browser container is configured.
#[derive(Debug)]
pub struct FailClosedTransport {
    reason: String,
}

impl FailClosedTransport {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

#[async_trait]
impl BrowserTransport for FailClosedTransport {
    async fn send_line(&self, _line: &str) -> BrowserResult<()> {
        Err(BrowserError::unavailable(self.reason.clone()))
    }

    async fn recv_line(&self) -> BrowserResult<Option<String>> {
        Err(BrowserError::unavailable(self.reason.clone()))
    }
}

/// Persistent `docker exec` bridge transport (single bridge
/// process, multiplex handshake first). One-shot bridges and the
/// multiplex->one-shot fallback latch are a follow-up; the
/// serialized client keeps one request in flight either way.
pub struct DockerExecTransport {
    stdin: Mutex<Option<ChildStdin>>,
    stdout: Mutex<BufReader<ChildStdout>>,
    child: Mutex<Option<Child>>,
}

impl DockerExecTransport {
    /// Spawn `docker exec -i --user node <container> node
    /// /app/bridge.mjs [--multiplex]` and, for multiplex, complete
    /// the ready handshake (5 s bound, upstream `client.ts`).
    pub async fn spawn(container: &str, multiplex: bool) -> BrowserResult<Self> {
        if !valid_container_name(container) {
            return Err(BrowserError::unavailable(format!(
                "invalid browser container name: {container}"
            )));
        }
        let mut command = Command::new("docker");
        command.args([
            "exec",
            "-i",
            "--user",
            "node",
            container,
            "node",
            "/app/bridge.mjs",
        ]);
        if multiplex {
            command.arg("--multiplex");
        }
        command
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|err| {
            BrowserError::unavailable(format!("cannot start the browser bridge: {err}"))
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| BrowserError::unavailable("browser bridge stdin was not piped"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| BrowserError::unavailable("browser bridge stdout was not piped"))?;
        let transport = Self {
            stdin: Mutex::new(Some(stdin)),
            stdout: Mutex::new(BufReader::new(stdout)),
            child: Mutex::new(Some(child)),
        };
        if multiplex {
            transport
                .send_line(&encode_frame(&crate::browser::protocol::multiplex_value())?)
                .await?;
            let ready = tokio::time::timeout(Duration::from_secs(5), transport.recv_line())
                .await
                .map_err(|_| {
                    BrowserError::unavailable("browser bridge did not become ready in 5s")
                })??;
            match ready {
                Some(line) if line.contains("ready") => {}
                _ => {
                    return Err(BrowserError::unavailable(
                        "browser bridge did not signal ready",
                    ));
                }
            }
        }
        Ok(transport)
    }
}

#[async_trait]
impl BrowserTransport for DockerExecTransport {
    async fn send_line(&self, line: &str) -> BrowserResult<()> {
        let mut stdin = self.stdin.lock().await;
        let Some(stdin) = stdin.as_mut() else {
            return Err(BrowserError::unavailable("browser bridge is closed"));
        };
        let write = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.write_all(b"\n").await?;
            stdin.flush().await
        };
        write.await.map_err(|err| {
            BrowserError::unavailable(format!("cannot write to the browser bridge: {err}"))
        })
    }

    async fn recv_line(&self) -> BrowserResult<Option<String>> {
        let mut stdout = self.stdout.lock().await;
        loop {
            let mut line = String::new();
            let read = stdout.read_line(&mut line).await.map_err(|err| {
                BrowserError::unavailable(format!("cannot read from the browser bridge: {err}"))
            })?;
            if read == 0 {
                return Ok(None);
            }
            let trimmed = line.trim_end_matches(['\n', '\r']).to_string();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed));
            }
        }
    }

    async fn close(&self) {
        let _ = self.stdin.lock().await.take();
        if let Some(mut child) = self.child.lock().await.take() {
            let _ = child.start_kill();
        }
    }
}

/// Host-side browser configuration. `container: None` (or a
/// missing config entirely) disables the client fail-closed:
/// every operation returns `Unavailable` and nothing is spawned.
#[derive(Debug, Clone)]
pub struct ContainerConfig {
    /// Validated `nod-browser[-suffix]` container name.
    pub container: Option<String>,
    /// Data root used for worker namespace derivation.
    pub data_root: PathBuf,
    /// Persistent multiplex bridge (vs one-shot per request).
    pub multiplex: bool,
    /// Per-request deadline (upstream one-shot default 60 s;
    /// `wait` acts extend it to `max(60s, waitMs + 30s)`).
    pub request_timeout: Duration,
    /// Live-view collection bound.
    pub view_timeout: Duration,
    /// Host guard rail for live sessions; the worker owns real
    /// eviction. `usize::MAX` mirrors the upstream default.
    pub max_live_sessions: usize,
    /// Frames collected by one `view` call before it returns.
    pub max_view_frames: usize,
}

impl ContainerConfig {
    pub fn new(data_root: impl Into<PathBuf>) -> Self {
        Self {
            container: None,
            data_root: data_root.into(),
            multiplex: true,
            request_timeout: Duration::from_secs(60),
            view_timeout: Duration::from_secs(30),
            max_live_sessions: usize::MAX,
            max_view_frames: 600,
        }
    }

    pub fn validate(&self) -> BrowserResult<()> {
        if let Some(container) = &self.container
            && !valid_container_name(container)
        {
            return Err(BrowserError::unavailable(format!(
                "invalid browser container name: {container}"
            )));
        }
        Ok(())
    }
}

impl Default for ContainerConfig {
    fn default() -> Self {
        Self::new(".local")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lifecycle {
    Active,
    Closed,
    Discarded,
}

#[derive(Debug, Clone)]
struct SessionState {
    session_id: String,
    lifecycle: Lifecycle,
    busy: bool,
    held: bool,
    last_used: std::time::Instant,
}

/// The container-protocol `Computer`. Thread-safe; calls are
/// serialized onto the transport (see module docs).
pub struct ContainerBridgeClient {
    transport: Arc<dyn BrowserTransport>,
    config: ContainerConfig,
    namespace: String,
    io: Mutex<()>,
    sessions: std::sync::Mutex<HashMap<String, SessionState>>,
    fenced: std::sync::Mutex<HashSet<String>>,
    uncertain_all: std::sync::atomic::AtomicBool,
    screen_cache: std::sync::Mutex<HashMap<String, ScreenStatus>>,
    secrets: std::sync::Mutex<HashMap<String, Vec<String>>>,
}

const MAX_SCREEN_CACHE: usize = 256;
const MAX_SECRETS_PER_THREAD: usize = 32;
const MAX_STRAY_FRAMES: usize = 1024;

impl ContainerBridgeClient {
    /// Build over an injected transport (tests, fake workers).
    pub fn new(
        transport: Arc<dyn BrowserTransport>,
        config: ContainerConfig,
    ) -> BrowserResult<Self> {
        config.validate()?;
        Ok(Self::raw(transport, config))
    }

    fn raw(transport: Arc<dyn BrowserTransport>, config: ContainerConfig) -> Self {
        let namespace = namespace_for(&config.data_root);
        Self {
            transport,
            config,
            namespace,
            io: Mutex::new(()),
            sessions: std::sync::Mutex::new(HashMap::new()),
            fenced: std::sync::Mutex::new(HashSet::new()),
            uncertain_all: std::sync::atomic::AtomicBool::new(false),
            screen_cache: std::sync::Mutex::new(HashMap::new()),
            secrets: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Fail-closed client: no spawn, every call `Unavailable`.
    pub fn unavailable(reason: impl Into<String>, data_root: impl Into<PathBuf>) -> Self {
        let mut config = ContainerConfig::new(data_root);
        config.container = None;
        Self::raw(Arc::new(FailClosedTransport::new(reason)), config)
    }

    /// Production constructor. `None` config, or a config without
    /// a container name, yields the fail-closed client; a named
    /// container spawns the persistent bridge transport.
    pub async fn from_container_config(config: Option<ContainerConfig>) -> BrowserResult<Self> {
        let Some(config) = config else {
            return Ok(Self::unavailable(
                "browser container is not configured",
                ".local",
            ));
        };
        config.validate()?;
        let Some(container) = config.container.clone() else {
            return Ok(Self::unavailable(
                "browser container is not configured",
                config.data_root.clone(),
            ));
        };
        let transport = DockerExecTransport::spawn(&container, config.multiplex).await?;
        Self::new(Arc::new(transport), config)
    }

    /// Worker namespace this client routes to (`sk-<24 hex>`).
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    fn check_thread(&self, thread_id: &str) -> BrowserResult<()> {
        if valid_thread_id(thread_id) {
            Ok(())
        } else {
            Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("invalid browser thread id: {thread_id:?}"),
            ))
        }
    }

    /// Register/touch a thread session. Discarded threads stay
    /// fenced (`NotOpen`). New sessions beyond the live cap evict
    /// the least-recently-used idle, unheld session (marked closed
    /// host-side; the worker owns real eviction) or fail
    /// `SessionsBusy`.
    fn ensure_session(&self, thread_id: &str) -> BrowserResult<String> {
        self.check_thread(thread_id)?;
        let mut sessions = self.sessions.lock().expect("browser sessions lock");
        if let Some(session) = sessions.get_mut(thread_id) {
            if session.lifecycle == Lifecycle::Discarded {
                return Err(BrowserError::with_detail(
                    BrowserErrorCode::NotOpen,
                    "browser session was discarded",
                ));
            }
            session.last_used = std::time::Instant::now();
            return Ok(session.session_id.clone());
        }
        let live = sessions
            .values()
            .filter(|s| s.lifecycle == Lifecycle::Active)
            .count();
        if live >= self.config.max_live_sessions {
            let victim = sessions
                .iter()
                .filter(|(_, s)| s.lifecycle == Lifecycle::Active && !s.busy && !s.held)
                .min_by_key(|(_, s)| s.last_used)
                .map(|(id, _)| id.clone());
            match victim {
                Some(victim) => {
                    if let Some(evicted) = sessions.get_mut(&victim) {
                        evicted.lifecycle = Lifecycle::Closed;
                    }
                }
                None => {
                    return Err(BrowserError::with_detail(
                        BrowserErrorCode::SessionsBusy,
                        "all live browser sessions are busy or held",
                    ));
                }
            }
        }
        let session_id = session_id_for(thread_id);
        sessions.insert(
            thread_id.to_string(),
            SessionState {
                session_id: session_id.clone(),
                lifecycle: Lifecycle::Active,
                busy: false,
                held: false,
                last_used: std::time::Instant::now(),
            },
        );
        Ok(session_id)
    }

    fn set_busy(&self, thread_id: &str, busy: bool) {
        if let Some(session) = self
            .sessions
            .lock()
            .expect("browser sessions lock")
            .get_mut(thread_id)
        {
            session.busy = busy;
            session.last_used = std::time::Instant::now();
        }
    }

    fn check_fence(&self, thread_id: &str) -> BrowserResult<()> {
        let fenced = self.fenced.lock().expect("browser fence lock");
        if self.uncertain_all.load(std::sync::atomic::Ordering::SeqCst)
            || fenced.contains(thread_id)
        {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::Restarted,
                "browser session was fenced after a transport failure; open the page to recover",
            ));
        }
        Ok(())
    }

    fn is_fenced(&self, thread_id: &str) -> bool {
        self.uncertain_all.load(std::sync::atomic::Ordering::SeqCst)
            || self
                .fenced
                .lock()
                .expect("browser fence lock")
                .contains(thread_id)
    }

    fn fence_for(&self, thread_id: Option<&str>) {
        match thread_id {
            Some(thread_id) => {
                self.fenced
                    .lock()
                    .expect("browser fence lock")
                    .insert(thread_id.to_string());
            }
            None => {
                self.uncertain_all
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    fn transport_failed(&self, thread_id: Option<&str>, mutating: bool) {
        if mutating {
            self.fence_for(thread_id);
        }
    }

    fn secrets_for(&self, thread_id: &str) -> Vec<String> {
        self.secrets
            .lock()
            .expect("browser secrets lock")
            .get(thread_id)
            .cloned()
            .unwrap_or_default()
    }

    fn record_secret(&self, thread_id: &str, value: Option<&str>) {
        let Some(value) = value.filter(|v| !v.is_empty()) else {
            return;
        };
        let mut secrets = self.secrets.lock().expect("browser secrets lock");
        let entry = secrets.entry(thread_id.to_string()).or_default();
        if !entry.iter().any(|existing| existing == value) {
            entry.push(value.to_string());
            if entry.len() > MAX_SECRETS_PER_THREAD {
                entry.remove(0);
            }
        }
    }

    fn mask_text_for(&self, thread_id: &str, text: &str) -> String {
        redact_text(text, &self.secrets_for(thread_id))
    }

    fn mask_url_for(&self, thread_id: &str, url: &str) -> String {
        redact_url(url, &self.secrets_for(thread_id))
    }

    fn mask_detail(&self, thread_id: Option<&str>, detail: Option<String>) -> Option<String> {
        let thread_id = thread_id?;
        detail.map(|d| self.mask_text_for(thread_id, &d))
    }

    fn note_metadata(&self, metadata: &Option<ResponseMetadata>) {
        let Some(screen) = metadata.as_ref().and_then(|m| m.screen.as_ref()) else {
            return;
        };
        let state = match screen.state.as_str() {
            "live" => ScreenState::Live,
            "last_known" => ScreenState::LastKnown,
            _ => ScreenState::Unavailable,
        };
        let mut cache = self.screen_cache.lock().expect("browser screen lock");
        if cache.len() >= MAX_SCREEN_CACHE
            && !cache.contains_key(&screen.thread_id)
            && let Some(oldest) = cache.keys().next().cloned()
        {
            cache.remove(&oldest);
        }
        cache.insert(
            screen.thread_id.clone(),
            ScreenStatus {
                state,
                captured_at: screen.captured_at.clone(),
            },
        );
    }
}

/// Result of one serialized exchange: the response value plus any
/// download chunks or view frames collected along the way.
struct ExchangeOutcome {
    result: Value,
    chunks: Vec<u8>,
    views: Vec<BrowserViewFrame>,
}

impl ContainerBridgeClient {
    /// Drop `null` entries recursively: port optionals must be
    /// absent on the wire (the worker validates strictly).
    fn stripped(value: &Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.iter()
                    .filter(|(_, v)| !v.is_null())
                    .map(|(k, v)| (k.clone(), Self::stripped(v)))
                    .collect(),
            ),
            Value::Array(items) => Value::Array(items.iter().map(Self::stripped).collect()),
            other => other.clone(),
        }
    }

    fn decode_capped(text: &str, cap: usize, what: &str) -> BrowserResult<Vec<u8>> {
        let bytes = B64.decode(text).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                format!("{what} is not valid base64: {err}"),
            )
        })?;
        if bytes.len() > cap {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("{what} is {} bytes, over the {cap} byte cap", bytes.len()),
            ));
        }
        Ok(bytes)
    }

    fn map_wire_error(
        &self,
        thread_id: Option<&str>,
        error: Option<String>,
        detail: Option<String>,
    ) -> BrowserError {
        let raw = error.unwrap_or_default();
        let detail = self.mask_detail(thread_id, detail);
        match raw.as_str() {
            "cancelled" => BrowserError::with_detail(
                BrowserErrorCode::Cancelled,
                detail.unwrap_or_else(|| "browser operation was cancelled".to_string()),
            ),
            "locked" => BrowserError::locked(
                detail.unwrap_or_else(|| "credential entry is in progress".to_string()),
            ),
            "unavailable" => BrowserError::unavailable(
                detail.unwrap_or_else(|| "browser is unavailable".to_string()),
            ),
            _ => match BrowserErrorCode::from_wire_str(&raw) {
                Some(code) => BrowserError {
                    detail,
                    ..BrowserError::new(code)
                },
                None => {
                    BrowserError::with_detail(BrowserErrorCode::ActionFailed, detail.unwrap_or(raw))
                }
            },
        }
    }

    async fn send_cancel(&self, id: &str) {
        if let Ok(line) = encode_frame(&crate::browser::protocol::cancel_value(id, &self.namespace))
        {
            let _ = self.transport.send_line(&line).await;
        }
    }

    /// One serialized request/response exchange. Sends the
    /// request plus any extra frames (upload data), then reads
    /// frames until the matching response (or, for view
    /// collection, the response / frame cap / deadline / cancel).
    /// With `view_sink` set, view frames are forwarded live to
    /// the sink instead of collected, and the exchange runs
    /// until `signal` cancels (the caller's deadline is replaced
    /// by a far-future one; the handoff endpoint owns pacing).
    /// Transport failures fence mutating calls; the cancel frame
    /// is best-effort on timeout and cancellation.
    #[allow(clippy::too_many_arguments)]
    async fn exchange(
        &self,
        id: &str,
        method: &str,
        thread_id: Option<&str>,
        params: Value,
        extra_lines: Vec<String>,
        timeout: Duration,
        mutating: bool,
        collect_view: bool,
        signal: &CancellationToken,
        view_sink: Option<nod_ports::BrowserViewSink>,
    ) -> BrowserResult<ExchangeOutcome> {
        let _io = self.io.lock().await;
        let frame = request_value(
            id,
            &self.namespace,
            thread_id,
            method,
            Self::stripped(&params),
        );
        let line = encode_frame(&frame)?;
        for outgoing in std::iter::once(line).chain(extra_lines) {
            if let Err(err) = self.transport.send_line(&outgoing).await {
                self.transport_failed(thread_id, mutating);
                return Err(err);
            }
        }
        let deadline = tokio::time::Instant::now()
            + if view_sink.is_some() {
                // Streaming view: bounded only by the caller's
                // cancellation token (handoff close / disconnect).
                Duration::from_secs(24 * 60 * 60)
            } else {
                timeout
            };
        let mut chunks: Vec<u8> = Vec::new();
        let mut views: Vec<BrowserViewFrame> = Vec::new();
        let mut stray: usize = 0;
        loop {
            let received = tokio::select! {
                biased;
                _ = signal.cancelled() => None,
                result = tokio::time::timeout_at(deadline, self.transport.recv_line()) => {
                    result.ok()
                }
            };
            let Some(received) = received else {
                // Cancelled or past deadline: tell the worker,
                // then fence mutating work (its outcome is now
                // uncertain). View collection returns what it has.
                self.send_cancel(id).await;
                self.transport_failed(thread_id, mutating);
                if collect_view && !views.is_empty() {
                    return Ok(ExchangeOutcome {
                        result: Value::Null,
                        chunks,
                        views,
                    });
                }
                if signal.is_cancelled() {
                    return Err(BrowserError::with_detail(
                        BrowserErrorCode::Cancelled,
                        "browser operation was cancelled",
                    ));
                }
                return Err(BrowserError::unavailable(format!(
                    "browser request timed out after {}ms",
                    timeout.as_millis()
                )));
            };
            let Some(line) = received? else {
                self.transport_failed(thread_id, mutating);
                return Err(BrowserError::unavailable(
                    "browser transport closed mid-request",
                ));
            };
            let parsed = match parse_line(&line) {
                Ok(parsed) => parsed,
                Err(err) => {
                    self.transport_failed(thread_id, mutating);
                    return Err(err);
                }
            };
            match parsed {
                ParsedFrame::Response {
                    id: rid,
                    ok,
                    result,
                    error,
                    detail,
                    metadata,
                } => {
                    if rid != id {
                        stray += 1;
                        if stray > MAX_STRAY_FRAMES {
                            self.transport_failed(thread_id, mutating);
                            return Err(BrowserError::unavailable(
                                "browser transport sent too many stray frames",
                            ));
                        }
                        continue;
                    }
                    self.note_metadata(&metadata);
                    if ok {
                        return Ok(ExchangeOutcome {
                            result,
                            chunks,
                            views,
                        });
                    }
                    return Err(self.map_wire_error(thread_id, error, detail));
                }
                ParsedFrame::Chunk { id: cid, chunk_b64 } => {
                    if cid != id {
                        continue;
                    }
                    let decoded = match B64.decode(&chunk_b64) {
                        Ok(decoded) => decoded,
                        Err(err) => {
                            self.transport_failed(thread_id, mutating);
                            return Err(BrowserError::unavailable(format!(
                                "download chunk is not valid base64: {err}"
                            )));
                        }
                    };
                    if !chunk_within_cap(decoded.len())
                        || chunks.len() + decoded.len() > BROWSER_FILE_BYTES
                    {
                        self.transport_failed(thread_id, mutating);
                        return Err(BrowserError::unavailable(
                            "download exceeded the chunk or file size cap",
                        ));
                    }
                    chunks.extend_from_slice(&decoded);
                }
                ParsedFrame::View {
                    id: vid,
                    image_b64,
                    origin,
                } => {
                    if vid != id {
                        continue;
                    }
                    let image = Self::decode_capped(&image_b64, BROWSER_IMAGE_BYTES, "view frame")?;
                    let frame = BrowserViewFrame { image, origin };
                    if let Some(sink) = &view_sink {
                        sink(frame);
                        continue;
                    }
                    views.push(frame);
                    if collect_view && views.len() >= self.config.max_view_frames {
                        self.send_cancel(id).await;
                        return Ok(ExchangeOutcome {
                            result: Value::Null,
                            chunks,
                            views,
                        });
                    }
                }
                ParsedFrame::InputResult {
                    id: iid,
                    ok,
                    text,
                    error,
                    ..
                } => {
                    if iid != id {
                        continue;
                    }
                    if ok {
                        return Ok(ExchangeOutcome {
                            result: text.map_or(Value::Null, Value::String),
                            chunks,
                            views,
                        });
                    }
                    return Err(self.map_wire_error(
                        thread_id,
                        error,
                        Some("handoff input was rejected".to_string()),
                    ));
                }
            }
        }
    }

    /// Convenience exchange returning only the response value.
    async fn call(
        &self,
        method: &str,
        thread_id: Option<&str>,
        params: Value,
        timeout: Duration,
        mutating: bool,
        signal: &CancellationToken,
    ) -> BrowserResult<Value> {
        Ok(self
            .exchange(
                &Uuid::new_v4().to_string(),
                method,
                thread_id,
                params,
                Vec::new(),
                timeout,
                mutating,
                false,
                signal,
                None,
            )
            .await?
            .result)
    }

    /// Fence recovery for `act(open)`: clear the fence, then a
    /// best-effort scoped `clear` so the worker starts clean.
    async fn recover(&self, thread_id: &str, signal: &CancellationToken) {
        self.fenced
            .lock()
            .expect("browser fence lock")
            .remove(thread_id);
        self.uncertain_all
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = self
            .call(
                "clear",
                Some(thread_id),
                json!({}),
                Duration::from_secs(5),
                true,
                signal,
            )
            .await;
    }
}

impl ContainerBridgeClient {
    /// Host-side action validation before dispatch (upstream
    /// protocol ranges + per-kind requirements). Worker-side
    /// validation remains authoritative for page semantics.
    fn validate_action(&self, action: &BrowserAction) -> BrowserResult<()> {
        let invalid = |detail: &str| {
            BrowserError::with_detail(BrowserErrorCode::ActionFailed, detail.to_string())
        };
        use BrowserActionKind::*;
        let frac_ok = |v: Option<f64>| v.is_none_or(|x| x.is_finite() && (0.0..=1.0).contains(&x));
        if !frac_ok(action.x) || !frac_ok(action.y) {
            return Err(invalid("x and y must be fractions in 0..=1"));
        }
        if let Some(points) = &action.points
            && (points.len() < 2
                || !points
                    .iter()
                    .all(|p| frac_ok(Some(p.x)) && frac_ok(Some(p.y))))
        {
            return Err(invalid(
                "drag points must be at least two fractions in 0..=1",
            ));
        }
        if action.duration_ms.is_some_and(|ms| ms > 120_000)
            || action.wait_ms.is_some_and(|ms| ms > 120_000)
        {
            return Err(invalid("durationMs and waitMs must be at most 120000"));
        }
        if action.tab_id.as_ref().is_some_and(|t| t.len() > 200) {
            return Err(invalid("tabId is too long"));
        }
        if action.expect_url.as_ref().is_some_and(|u| u.len() > 8192) {
            return Err(invalid("expectUrl is too long"));
        }
        let has_selector = action.selector.is_some() || action.target_selector.is_some();
        let has_coords = action.x.is_some() && action.y.is_some();
        match action.action {
            Open => {
                if let Some(url) = &action.url {
                    validate_browser_url(url)?;
                }
            }
            Click | Hover | Check | Uncheck => {
                if !has_selector && !has_coords {
                    return Err(invalid("action needs a selector or x/y coordinates"));
                }
            }
            Fill | Select => {
                if action.selector.is_none() || action.text.is_none() {
                    return Err(invalid("fill/select need a selector and text"));
                }
            }
            Type => {
                if action.text.is_none() {
                    return Err(invalid("type needs text"));
                }
            }
            Press => {
                if action.key.is_none() {
                    return Err(invalid("press needs a key"));
                }
            }
            Drag => {
                let has_pair = action.selector.is_some() && action.target_selector.is_some();
                if !has_pair && action.points.is_none() && !has_coords {
                    return Err(invalid(
                        "drag needs a selector pair, points, or x/y coordinates",
                    ));
                }
            }
            Scroll => {
                if action.direction.is_none() && action.selector.is_none() {
                    return Err(invalid("scroll needs a direction or a selector"));
                }
            }
            TabSwitch => {
                if action.tab_id.is_none() {
                    return Err(invalid("tab_switch needs a tabId"));
                }
            }
            Evaluate => {
                if action.script.is_none() {
                    return Err(invalid("evaluate needs a script"));
                }
            }
            Wait => {
                let conditions = [
                    action.text.is_some(),
                    action.url.is_some(),
                    action.load.is_some(),
                ]
                .into_iter()
                .filter(|present| *present)
                .count();
                if conditions != 1 {
                    return Err(BrowserError::with_detail(
                        BrowserErrorCode::WaitConditionRequired,
                        "wait needs exactly one of text, url, or load",
                    ));
                }
            }
            Snapshot | TabList | Back | Forward | Reload | AcceptDialog | DismissDialog => {}
        }
        Ok(())
    }

    fn decode_observation(
        &self,
        thread_id: &str,
        value: Value,
    ) -> BrowserResult<BrowserObservation> {
        let mut observation: BrowserObservation = serde_json::from_value(value).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                format!("browser observation did not decode: {err}"),
            )
        })?;
        observation.text = self.mask_text_for(thread_id, &observation.text);
        observation.url = self.mask_url_for(thread_id, &observation.url);
        Ok(observation)
    }

    /// `currentPage` without the trait-method fence ceremony
    /// callers already performed (expectation pre-checks reuse it).
    async fn page_now(
        &self,
        thread_id: &str,
        step: Option<&BrowserAction>,
        signal: &CancellationToken,
    ) -> BrowserResult<BrowserPage> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let params = match step {
            Some(step) => json!({ "step": serde_json::to_value(step).map_err(|err| {
                BrowserError::with_detail(
                    BrowserErrorCode::ActionFailed,
                    format!("browser step did not serialize: {err}"),
                )
            })? }),
            None => json!({}),
        };
        let value = self
            .call(
                "currentPage",
                Some(thread_id),
                params,
                self.config.request_timeout,
                false,
                signal,
            )
            .await?;
        let mut page: BrowserPage = serde_json::from_value(value).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                format!("browser page did not decode: {err}"),
            )
        })?;
        // Host schema caps (upstream client): at most 3 controls
        // shown, role <= 100 chars, name <= 300 chars.
        fn cap_controls(controls: &mut Vec<BrowserControl>) {
            controls.truncate(3);
            for control in controls.iter_mut() {
                control.role = control.role.chars().take(100).collect();
                control.name = control.name.chars().take(300).collect();
            }
        }
        cap_controls(&mut page.controls);
        if let Some(drop_target) = &mut page.drop_target {
            cap_controls(drop_target);
        }
        Ok(page)
    }

    /// Worker checkpoint probe (upstream worker `quiesce`): true
    /// when the namespace can be disposed for a checkpoint. Not
    /// part of the `Computer` port; the worker lifecycle layer
    /// calls it directly.
    pub async fn quiesce(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<bool> {
        self.check_thread(thread_id)?;
        {
            let sessions = self.sessions.lock().expect("browser sessions lock");
            if !sessions.contains_key(thread_id) {
                return Ok(false);
            }
        }
        let value = self
            .call(
                "quiesce",
                Some(thread_id),
                json!({}),
                self.config.request_timeout,
                false,
                &signal,
            )
            .await?;
        Ok(value.as_bool().unwrap_or(false))
    }

    fn validate_selector_list(&self, what: &str, selector: Option<&str>) -> BrowserResult<()> {
        match selector {
            None => Ok(()),
            Some(selector)
                if !selector.trim().is_empty()
                    && selector.chars().count() <= 500
                    && !selector.contains('\0') =>
            {
                Ok(())
            }
            Some(_) => Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("{what} selector is empty, over 500 chars, or contains NUL"),
            )),
        }
    }
}

#[async_trait]
impl Computer for ContainerBridgeClient {
    async fn act(
        &self,
        thread_id: &str,
        action: &BrowserAction,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserObservation> {
        self.validate_action(action)?;
        self.ensure_session(thread_id)?;
        if action.action == BrowserActionKind::Open {
            if self.is_fenced(thread_id) {
                self.recover(thread_id, &signal).await;
            }
        } else {
            self.check_fence(thread_id)?;
        }
        if action.has_expectations() {
            let page = self.page_now(thread_id, Some(action), &signal).await?;
            action
                .expectations()
                .check(&page.origin, &page.url, page.target.as_deref())?;
        }
        let timeout = if action.action == BrowserActionKind::Wait {
            // Daemon deadline formula: max(60s, command + 30s).
            let waited = Duration::from_millis(action.wait_ms.unwrap_or(0) + 30_000);
            waited.max(self.config.request_timeout)
        } else {
            self.config.request_timeout
        };
        let action_value = serde_json::to_value(action).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("browser action did not serialize: {err}"),
            )
        })?;
        self.set_busy(thread_id, true);
        let result = self.call(
            "act",
            Some(thread_id),
            json!({ "action": action_value }),
            timeout,
            !action.is_read_only_kind(),
            &signal,
        );
        let result = result.await;
        self.set_busy(thread_id, false);
        self.decode_observation(thread_id, result?)
    }

    async fn download(
        &self,
        thread_id: &str,
        input: &nod_ports::computer::BrowserDownloadInput,
        signal: CancellationToken,
    ) -> BrowserResult<DownloadedFile> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        if let Some(url) = &input.url {
            validate_browser_url(url)?;
        }
        if input.expectations().any() {
            let page = self.page_now(thread_id, None, &signal).await?;
            let expect = input.expectations();
            expect.check(&page.origin, &page.url, page.target.as_deref())?;
        }
        let params = serde_json::to_value(input).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("download input did not serialize: {err}"),
            )
        })?;
        self.set_busy(thread_id, true);
        let download_id = Uuid::new_v4().to_string();
        let result = self.exchange(
            &download_id,
            "download",
            Some(thread_id),
            params,
            Vec::new(),
            self.config.request_timeout + Duration::from_secs(30),
            true,
            false,
            &signal,
            None,
        );
        let outcome = result.await;
        self.set_busy(thread_id, false);
        let outcome = outcome?;
        let declared_size = outcome.result.get("size").and_then(Value::as_u64);
        if let Some(declared) = declared_size
            && declared != outcome.chunks.len() as u64
        {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!(
                    "downloaded {} bytes but the worker reported {declared}",
                    outcome.chunks.len()
                ),
            ));
        }
        let name = outcome
            .result
            .get("name")
            .and_then(Value::as_str)
            .or(input.name.as_deref())
            .unwrap_or("download");
        let mime = outcome
            .result
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("application/octet-stream");
        finalize_download(name, mime, outcome.chunks)
    }

    async fn upload(
        &self,
        thread_id: &str,
        input: &BrowserUploadInput,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserObservation> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        if input.selector.trim().is_empty() {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                "upload needs a selector",
            ));
        }
        if input.bytes.is_empty() || input.bytes.len() > BROWSER_FILE_BYTES {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!(
                    "upload is {} bytes, outside the 1..={BROWSER_FILE_BYTES} range",
                    input.bytes.len()
                ),
            ));
        }
        if input.expectations().any() {
            let page = self.page_now(thread_id, None, &signal).await?;
            let expect = input.expectations();
            expect.check(&page.origin, &page.url, page.target.as_deref())?;
        }
        let id = Uuid::new_v4().to_string();
        let mut extra_lines = Vec::new();
        for chunk in input.bytes.chunks(BROWSER_CHUNK_BYTES) {
            let frame = data_value(&id, &self.namespace, &B64.encode(chunk));
            extra_lines.push(encode_frame(&frame)?);
        }
        let params = json!({
            "selector": input.selector,
            "name": input.name,
            "size": input.bytes.len(),
            "expectOrigin": input.expect_origin,
            "expectUrl": input.expect_url,
            "expectTarget": input.expect_target,
        });
        self.set_busy(thread_id, true);
        let result = self.exchange(
            &id,
            "upload",
            Some(thread_id),
            params,
            extra_lines,
            self.config.request_timeout + Duration::from_secs(30),
            true,
            false,
            &signal,
            None,
        );
        let result = result.await;
        self.set_busy(thread_id, false);
        self.decode_observation(thread_id, result?.result)
    }

    async fn screenshot(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Option<Vec<u8>>> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let value = self
            .call(
                "screenshot",
                Some(thread_id),
                json!({}),
                self.config.request_timeout,
                false,
                &signal,
            )
            .await?;
        match value {
            Value::Null => Ok(None),
            Value::String(encoded) => Ok(Some(Self::decode_capped(
                &encoded,
                BROWSER_IMAGE_BYTES,
                "screenshot",
            )?)),
            _ => Err(BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                "screenshot result was not base64 text",
            )),
        }
    }

    async fn control(
        &self,
        thread_id: &str,
        input: &HandoffInput,
        signal: CancellationToken,
    ) -> BrowserResult<Option<String>> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let invalid = |detail: &str| {
            BrowserError::with_detail(BrowserErrorCode::ActionFailed, detail.to_string())
        };
        match input {
            HandoffInput::Mouse { x, y, .. } => {
                if !x.is_finite()
                    || !y.is_finite()
                    || !(0.0..=1.0).contains(x)
                    || !(0.0..=1.0).contains(y)
                {
                    return Err(invalid(
                        "handoff mouse coordinates must be fractions in 0..=1",
                    ));
                }
            }
            HandoffInput::Text { text } => {
                if text.is_empty() {
                    return Err(invalid("handoff text must not be empty"));
                }
            }
            HandoffInput::Key { key } => {
                if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '+') {
                    return Err(invalid("handoff key must match ^[A-Za-z0-9+]+$"));
                }
            }
            HandoffInput::Wheel { .. } | HandoffInput::Copy => {}
        }
        let params = json!({ "input": serde_json::to_value(input).map_err(|err| {
            invalid(&format!("handoff input did not serialize: {err}"))
        })? });
        self.set_busy(thread_id, true);
        let result = self.call(
            "control",
            Some(thread_id),
            params,
            self.config.request_timeout,
            true,
            &signal,
        );
        let result = result.await;
        self.set_busy(thread_id, false);
        match result? {
            Value::Null => Ok(None),
            Value::String(text) => Ok(Some(self.mask_text_for(thread_id, &text))),
            _ => Err(BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                "control result was not text",
            )),
        }
    }

    async fn view(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Vec<BrowserViewFrame>> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let outcome = self
            .exchange(
                &Uuid::new_v4().to_string(),
                "view",
                Some(thread_id),
                json!({}),
                Vec::new(),
                self.config.view_timeout,
                false,
                true,
                &signal,
                None,
            )
            .await?;
        Ok(outcome.views)
    }

    async fn view_stream(
        &self,
        thread_id: &str,
        signal: CancellationToken,
        sink: nod_ports::BrowserViewSink,
    ) -> BrowserResult<()> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.exchange(
            &Uuid::new_v4().to_string(),
            "view",
            Some(thread_id),
            json!({}),
            Vec::new(),
            self.config.view_timeout,
            false,
            false,
            &signal,
            Some(sink),
        )
        .await?;
        Ok(())
    }

    async fn typed_login(
        &self,
        thread_id: &str,
        since_ms: u64,
        signal: CancellationToken,
    ) -> BrowserResult<Option<TypedLogin>> {
        self.check_thread(thread_id)?;
        let value = self
            .call(
                "typedLogin",
                Some(thread_id),
                json!({ "since": since_ms }),
                self.config.request_timeout,
                false,
                &signal,
            )
            .await?;
        match value {
            Value::Null => Ok(None),
            other => Ok(Some(serde_json::from_value(other).map_err(|err| {
                BrowserError::with_detail(
                    BrowserErrorCode::ObservationFailed,
                    format!("typed login did not decode: {err}"),
                )
            })?)),
        }
    }

    async fn screen_status(&self, thread_id: &str) -> ScreenStatus {
        self.screen_cache
            .lock()
            .expect("browser screen lock")
            .get(thread_id)
            .cloned()
            .unwrap_or_default()
    }

    async fn inject_credentials(
        &self,
        input: &CredentialInput,
        signal: CancellationToken,
    ) -> BrowserResult<CredentialSubmission> {
        let thread_id = input.thread_id.as_str();
        self.check_thread(thread_id)?;
        let origin = validate_origin(&input.origin)?;
        self.validate_selector_list("username", input.username_selector.as_deref())?;
        match &input.password_selector {
            Some(nod_ports::computer::CredentialSelector::Single(s)) => {
                self.validate_selector_list("password", Some(s))?
            }
            Some(nod_ports::computer::CredentialSelector::Multiple(list)) => {
                if list.is_empty() {
                    return Err(BrowserError::with_detail(
                        BrowserErrorCode::ActionFailed,
                        "password selector list must not be empty",
                    ));
                }
                for selector in list {
                    self.validate_selector_list("password", Some(selector))?;
                }
            }
            None => {}
        }
        self.validate_selector_list("submit", input.submit_selector.as_deref())?;
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        // Record masking material before the call so even error
        // details from this entry are redacted.
        self.record_secret(thread_id, input.username.as_deref());
        self.record_secret(thread_id, input.password.as_deref());
        self.record_secret(thread_id, input.code.as_deref());
        let mut params = serde_json::to_value(input).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("credential input did not serialize: {err}"),
            )
        })?;
        params["origin"] = Value::String(origin);
        self.set_busy(thread_id, true);
        let result = self.call(
            "injectCredentials",
            Some(thread_id),
            params,
            self.config.request_timeout,
            true,
            &signal,
        );
        let result = result.await;
        self.set_busy(thread_id, false);
        match result? {
            Value::Null => Ok(CredentialSubmission {
                status: nod_ports::computer::SubmissionStatus::Submitted,
            }),
            value => serde_json::from_value(value).map_err(|err| {
                BrowserError::with_detail(
                    BrowserErrorCode::ObservationFailed,
                    format!("credential submission did not decode: {err}"),
                )
            }),
        }
    }

    async fn fill_card(&self, input: &CardEntry, signal: CancellationToken) -> BrowserResult<()> {
        let thread_id = input.thread_id.as_str();
        self.check_thread(thread_id)?;
        if input.fields.number.trim().is_empty() {
            return Err(BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                "card entry needs a number field selector",
            ));
        }
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.record_secret(thread_id, Some(input.card.card_number.as_str()));
        self.record_secret(thread_id, input.card.security_code.as_deref());
        let params = serde_json::to_value(input).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("card entry did not serialize: {err}"),
            )
        })?;
        self.set_busy(thread_id, true);
        let result = self
            .call(
                "fillCard",
                Some(thread_id),
                params,
                self.config.request_timeout,
                true,
                &signal,
            )
            .await;
        self.set_busy(thread_id, false);
        result?;
        Ok(())
    }

    async fn card_destinations(
        &self,
        thread_id: &str,
        fields: &CardFields,
        signal: CancellationToken,
    ) -> BrowserResult<CardDestinations> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let params = serde_json::to_value(fields).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ActionFailed,
                format!("card fields did not serialize: {err}"),
            )
        })?;
        let value = self
            .call(
                "cardDestinations",
                Some(thread_id),
                params,
                self.config.request_timeout,
                false,
                &signal,
            )
            .await?;
        serde_json::from_value(value).map_err(|err| {
            BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                format!("card destinations did not decode: {err}"),
            )
        })
    }

    async fn checkout_image(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Vec<u8>> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        let value = self
            .call(
                "checkoutImage",
                Some(thread_id),
                json!({}),
                self.config.request_timeout,
                false,
                &signal,
            )
            .await?;
        match value {
            Value::String(encoded) => {
                Self::decode_capped(&encoded, BROWSER_IMAGE_BYTES, "checkout image")
            }
            _ => Err(BrowserError::with_detail(
                BrowserErrorCode::ObservationFailed,
                "checkout image result was not base64 text",
            )),
        }
    }

    async fn current_page(
        &self,
        thread_id: &str,
        step: Option<&BrowserAction>,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserPage> {
        self.page_now(thread_id, step, &signal).await
    }

    async fn hold(
        &self,
        thread_id: &str,
        held: bool,
        signal: CancellationToken,
    ) -> BrowserResult<()> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.call(
            "hold",
            Some(thread_id),
            json!({ "held": held }),
            self.config.request_timeout,
            true,
            &signal,
        )
        .await?;
        if let Some(session) = self
            .sessions
            .lock()
            .expect("browser sessions lock")
            .get_mut(thread_id)
        {
            session.held = held;
        }
        Ok(())
    }

    async fn close(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.call(
            "close",
            Some(thread_id),
            json!({}),
            self.config.request_timeout,
            true,
            &signal,
        )
        .await?;
        if let Some(session) = self
            .sessions
            .lock()
            .expect("browser sessions lock")
            .get_mut(thread_id)
        {
            session.lifecycle = Lifecycle::Closed;
            session.busy = false;
        }
        Ok(())
    }

    async fn clear(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()> {
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.call(
            "clear",
            Some(thread_id),
            json!({}),
            self.config.request_timeout,
            true,
            &signal,
        )
        .await?;
        self.sessions
            .lock()
            .expect("browser sessions lock")
            .remove(thread_id);
        self.screen_cache
            .lock()
            .expect("browser screen lock")
            .remove(thread_id);
        self.secrets
            .lock()
            .expect("browser secrets lock")
            .remove(thread_id);
        Ok(())
    }

    async fn discard(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()> {
        self.check_thread(thread_id)?;
        {
            let sessions = self.sessions.lock().expect("browser sessions lock");
            if let Some(session) = sessions.get(thread_id)
                && session.lifecycle == Lifecycle::Discarded
            {
                return Ok(());
            }
        }
        self.ensure_session(thread_id)?;
        self.check_fence(thread_id)?;
        self.call(
            "discard",
            Some(thread_id),
            json!({}),
            self.config.request_timeout,
            true,
            &signal,
        )
        .await?;
        if let Some(session) = self
            .sessions
            .lock()
            .expect("browser sessions lock")
            .get_mut(thread_id)
        {
            session.lifecycle = Lifecycle::Discarded;
            session.busy = false;
            session.held = false;
        }
        self.screen_cache
            .lock()
            .expect("browser screen lock")
            .remove(thread_id);
        self.secrets
            .lock()
            .expect("browser secrets lock")
            .remove(thread_id);
        Ok(())
    }

    async fn dispose(&self, signal: CancellationToken) -> BrowserResult<()> {
        self.call(
            "dispose",
            None,
            json!({}),
            self.config.request_timeout,
            true,
            &signal,
        )
        .await?;
        self.sessions.lock().expect("browser sessions lock").clear();
        self.fenced.lock().expect("browser fence lock").clear();
        self.uncertain_all
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.screen_cache
            .lock()
            .expect("browser screen lock")
            .clear();
        self.secrets.lock().expect("browser secrets lock").clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use nod_ports::computer::{BrowserDownloadInput, CredentialSelector, HandoffInput as Input};
    use std::collections::VecDeque;

    /// Scripted in-memory worker: records sent lines, answers
    /// from queued templates (`{id}` is replaced with the last
    /// request id), and can hang the next receive once.
    struct FakeTransport {
        sent: std::sync::Mutex<Vec<String>>,
        queue: std::sync::Mutex<VecDeque<String>>,
        last_id: std::sync::Mutex<String>,
        hang_next_recv: std::sync::atomic::AtomicBool,
    }

    impl FakeTransport {
        fn new(lines: Vec<String>) -> Arc<Self> {
            Arc::new(Self {
                sent: std::sync::Mutex::new(Vec::new()),
                queue: std::sync::Mutex::new(lines.into()),
                last_id: std::sync::Mutex::new(String::new()),
                hang_next_recv: std::sync::atomic::AtomicBool::new(false),
            })
        }

        fn push(&self, line: String) {
            self.queue.lock().unwrap().push_back(line);
        }

        fn hang_next(&self) {
            self.hang_next_recv
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn sent_json(&self) -> Vec<Value> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        }
    }

    #[async_trait]
    impl BrowserTransport for FakeTransport {
        async fn send_line(&self, line: &str) -> BrowserResult<()> {
            if let Ok(value) = serde_json::from_str::<Value>(line)
                && let Some(id) = value.get("id").and_then(Value::as_str)
            {
                *self.last_id.lock().unwrap() = id.to_string();
            }
            self.sent.lock().unwrap().push(line.to_string());
            Ok(())
        }

        async fn recv_line(&self) -> BrowserResult<Option<String>> {
            if self
                .hang_next_recv
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                tokio::time::sleep(Duration::from_secs(30)).await;
                return Ok(None);
            }
            let template = self.queue.lock().unwrap().pop_front();
            Ok(template.map(|line| line.replace("{id}", &self.last_id.lock().unwrap())))
        }
    }

    fn token() -> CancellationToken {
        CancellationToken::new()
    }

    fn test_client(fake: Arc<FakeTransport>, timeout_ms: u64) -> ContainerBridgeClient {
        let mut config = ContainerConfig::new("/tmp/nod-browser-test-data");
        config.request_timeout = Duration::from_millis(timeout_ms);
        config.view_timeout = Duration::from_millis(timeout_ms.max(50));
        ContainerBridgeClient::new(fake, config).unwrap()
    }

    fn ok(result: Value) -> String {
        format!(r#"{{"id":"{{id}}","ok":true,"result":{result}}}"#)
    }

    fn obs(text: &str, url: &str) -> String {
        ok(json!({ "text": text, "url": url }))
    }

    fn err_line(error: &str, detail: Option<&str>) -> String {
        match detail {
            Some(detail) => {
                format!(r#"{{"id":"{{id}}","ok":false,"error":"{error}","detail":"{detail}"}}"#)
            }
            None => format!(r#"{{"id":"{{id}}","ok":false,"error":"{error}"}}"#),
        }
    }

    fn act(kind: BrowserActionKind) -> BrowserAction {
        BrowserAction::new(kind)
    }

    #[tokio::test]
    async fn act_open_and_click_roundtrip() {
        let fake = FakeTransport::new(vec![
            obs("Example Domain", "https://example.com"),
            obs("clicked", "https://example.com/after"),
        ]);
        let client = test_client(fake.clone(), 500);
        let opened = client
            .act(
                "t1",
                &BrowserAction {
                    url: Some("https://example.com".into()),
                    ..act(BrowserActionKind::Open)
                },
                token(),
            )
            .await
            .unwrap();
        assert_eq!(opened.text, "Example Domain");
        let clicked = client
            .act(
                "t1",
                &BrowserAction {
                    selector: Some("#go".into()),
                    ..act(BrowserActionKind::Click)
                },
                token(),
            )
            .await
            .unwrap();
        assert_eq!(clicked.url, "https://example.com/after");

        let sent = fake.sent_json();
        assert_eq!(sent.len(), 2, "unfenced open sends no recovery clear");
        assert_eq!(sent[0]["type"], "request");
        assert_eq!(sent[0]["method"], "act");
        assert!(sent[0]["namespace"].as_str().unwrap().starts_with("sk-"));
        assert_eq!(sent[0]["threadId"], "t1");
        assert_eq!(sent[0]["params"]["action"]["action"], "open");
        assert_eq!(sent[0]["params"]["action"]["url"], "https://example.com");
        // Absent optionals are stripped, never sent as null.
        assert!(sent[0]["params"]["action"].get("selector").is_none());
        assert_eq!(sent[1]["params"]["action"]["selector"], "#go");
        assert!(sent[1]["params"]["action"].get("url").is_none());
    }

    #[tokio::test]
    async fn act_validation_errors_send_nothing() {
        let fake = FakeTransport::new(vec![]);
        let client = test_client(fake.clone(), 500);
        let wait = client
            .act(
                "t1",
                &BrowserAction {
                    text: Some("ready".into()),
                    url: Some("https://example.com".into()),
                    ..act(BrowserActionKind::Wait)
                },
                token(),
            )
            .await
            .unwrap_err();
        assert_eq!(wait.code, BrowserErrorCode::WaitConditionRequired);
        let click = client
            .act("t1", &act(BrowserActionKind::Click), token())
            .await
            .unwrap_err();
        assert_eq!(click.code, BrowserErrorCode::ActionFailed);
        let open = client
            .act(
                "t1",
                &BrowserAction {
                    url: Some("ftp://example.com".into()),
                    ..act(BrowserActionKind::Open)
                },
                token(),
            )
            .await
            .unwrap_err();
        assert_eq!(open.code, BrowserErrorCode::ActionFailed);
        let evaluate = client
            .act("t1", &act(BrowserActionKind::Evaluate), token())
            .await
            .unwrap_err();
        assert_eq!(evaluate.code, BrowserErrorCode::ActionFailed);
        assert!(fake.sent_json().is_empty());
    }

    #[tokio::test]
    async fn wait_unmet_passes_through() {
        let fake = FakeTransport::new(vec![ok(
            json!({ "text": "", "url": "https://example.com", "unmet": true }),
        )]);
        let client = test_client(fake, 500);
        let observation = client
            .act(
                "t1",
                &BrowserAction {
                    text: Some("ready".into()),
                    wait_ms: Some(10),
                    ..act(BrowserActionKind::Wait)
                },
                token(),
            )
            .await
            .unwrap();
        assert!(observation.unmet);
    }

    #[tokio::test]
    async fn screenshot_decode_and_cap() {
        let png = B64.encode(b"PNGDATA");
        let fake = FakeTransport::new(vec![ok(Value::String(png))]);
        let client = test_client(fake.clone(), 500);
        let shot = client.screenshot("t1", token()).await.unwrap();
        assert_eq!(shot, Some(b"PNGDATA".to_vec()));

        let oversize = B64.encode(vec![0u8; BROWSER_IMAGE_BYTES + 1]);
        let fake2 = FakeTransport::new(vec![ok(Value::String(oversize))]);
        let client2 = test_client(fake2, 500);
        let err = client2.screenshot("t1", token()).await.unwrap_err();
        assert_eq!(err.code, BrowserErrorCode::ActionFailed);
    }

    #[tokio::test]
    async fn download_chunks_pdf_sniff_and_name() {
        let chunk1 = format!(
            r#"{{"id":"{{id}}","chunk":"{}"}}"#,
            B64.encode(b"%PDF-1.7 ")
        );
        let chunk2 = format!(r#"{{"id":"{{id}}","chunk":"{}"}}"#, B64.encode(b"body"));
        let fake = FakeTransport::new(vec![
            chunk1,
            chunk2,
            ok(json!({
                "size": 13,
                "name": "../../report.pdf",
                "mimeType": "text/plain",
            })),
        ]);
        let client = test_client(fake, 500);
        let file = client
            .download("t1", &BrowserDownloadInput::default(), token())
            .await
            .unwrap();
        assert_eq!(file.bytes, b"%PDF-1.7 body");
        assert_eq!(file.mime_type, "application/pdf");
        assert_eq!(file.name, "report.pdf");
    }

    #[tokio::test]
    async fn upload_sends_request_then_data_frames() {
        let fake = FakeTransport::new(vec![obs("uploaded", "https://example.com/up")]);
        let client = test_client(fake.clone(), 500);
        let input = BrowserUploadInput {
            selector: "input[type=file]".into(),
            name: "hello.txt".into(),
            bytes: b"hello upload".to_vec(),
            expect_origin: None,
            expect_url: None,
            expect_target: None,
        };
        let observation = client.upload("t1", &input, token()).await.unwrap();
        assert_eq!(observation.text, "uploaded");
        let sent = fake.sent_json();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0]["method"], "upload");
        assert_eq!(sent[0]["params"]["size"], 12);
        assert_eq!(sent[1]["type"], "data");
        let chunk = sent[1]["chunk"].as_str().unwrap();
        assert_eq!(B64.decode(chunk).unwrap(), b"hello upload");
        assert_eq!(sent[1]["id"], sent[0]["id"]);
    }

    #[tokio::test]
    async fn mutating_timeout_fences_then_open_recovers() {
        let fake = FakeTransport::new(vec![]);
        fake.hang_next();
        let client = test_client(fake.clone(), 50);
        let click = client
            .act(
                "t1",
                &BrowserAction {
                    selector: Some("#go".into()),
                    ..act(BrowserActionKind::Click)
                },
                token(),
            )
            .await
            .unwrap_err();
        assert_eq!(click.code, BrowserErrorCode::Unavailable);
        // Request + best-effort cancel frame went out.
        assert_eq!(fake.sent_json().len(), 2);
        let snapshot = client
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap_err();
        assert_eq!(snapshot.code, BrowserErrorCode::Restarted);
        assert_eq!(fake.sent_json().len(), 2, "fenced calls send nothing");

        fake.push(ok(json!({})));
        fake.push(obs("recovered", "https://example.com"));
        let opened = client
            .act(
                "t1",
                &BrowserAction {
                    url: Some("https://example.com".into()),
                    ..act(BrowserActionKind::Open)
                },
                token(),
            )
            .await
            .unwrap();
        assert_eq!(opened.text, "recovered");
        let sent = fake.sent_json();
        assert_eq!(sent[2]["method"], "clear");
        assert_eq!(sent[3]["method"], "act");
    }

    #[tokio::test]
    async fn read_only_timeout_does_not_fence() {
        let fake = FakeTransport::new(vec![]);
        fake.hang_next();
        let client = test_client(fake.clone(), 50);
        let shot = client.screenshot("t1", token()).await.unwrap_err();
        assert_eq!(shot.code, BrowserErrorCode::Unavailable);
        fake.push(obs("still here", "https://example.com"));
        let observation = client
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap();
        assert_eq!(observation.text, "still here");
    }

    #[tokio::test]
    async fn fail_closed_clients() {
        let client = ContainerBridgeClient::unavailable("not configured", "/tmp/nod-x");
        for err in [
            client
                .act("t1", &act(BrowserActionKind::Snapshot), token())
                .await
                .unwrap_err(),
            client.screenshot("t1", token()).await.unwrap_err(),
            client.dispose(token()).await.unwrap_err(),
        ] {
            assert_eq!(err.code, BrowserErrorCode::Unavailable);
        }
        let none_client = ContainerBridgeClient::from_container_config(None)
            .await
            .unwrap();
        assert_eq!(
            none_client
                .screenshot("t1", token())
                .await
                .unwrap_err()
                .code,
            BrowserErrorCode::Unavailable
        );
        let mut config = ContainerConfig::new("/tmp/nod-x");
        config.container = None;
        let disabled = ContainerBridgeClient::from_container_config(Some(config))
            .await
            .unwrap();
        assert_eq!(
            disabled.screenshot("t1", token()).await.unwrap_err().code,
            BrowserErrorCode::Unavailable
        );
        let mut bad = ContainerConfig::new("/tmp/nod-x");
        bad.container = Some("evil-container".into());
        assert_eq!(
            ContainerBridgeClient::from_container_config(Some(bad))
                .await
                .err()
                .expect("invalid container config is rejected")
                .code,
            BrowserErrorCode::Unavailable
        );
    }

    #[tokio::test]
    async fn wire_error_mapping_and_lock() {
        let fake = FakeTransport::new(vec![err_line(
            "browser_click_intercepted",
            Some("covered by overlay"),
        )]);
        let client = test_client(fake, 500);
        let err = client
            .act(
                "t1",
                &BrowserAction {
                    selector: Some("#go".into()),
                    ..act(BrowserActionKind::Click)
                },
                token(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, BrowserErrorCode::ClickIntercepted);
        assert!(err.detail.unwrap().contains("covered"));

        let fake2 = FakeTransport::new(vec![err_line("locked", None)]);
        let client2 = test_client(fake2, 500);
        let locked = client2.screenshot("t1", token()).await.unwrap_err();
        assert!(locked.is_locked());
        assert_eq!(locked.status_code, Some(423));

        let fake3 = FakeTransport::new(vec![err_line("weird_new_code", Some("odd detail"))]);
        let client3 = test_client(fake3, 500);
        let unknown = client3
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap_err();
        assert_eq!(unknown.code, BrowserErrorCode::ActionFailed);
        assert_eq!(unknown.detail.as_deref(), Some("odd detail"));
    }

    #[tokio::test]
    async fn expectations_checked_before_dispatch() {
        let page = || {
            ok(json!({
                "origin": "https://example.com",
                "url": "https://example.com/a",
                "target": "t1",
                "controls": [],
            }))
        };
        let fake = FakeTransport::new(vec![page()]);
        let client = test_client(fake.clone(), 500);
        let err = client
            .act(
                "t1",
                &BrowserAction {
                    selector: Some("#go".into()),
                    expect_url: Some("https://example.com/b".into()),
                    ..act(BrowserActionKind::Click)
                },
                token(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, BrowserErrorCode::TargetChanged);
        assert!(err.not_run);
        let sent = fake.sent_json();
        assert_eq!(sent.len(), 1, "only the binding read may be sent");
        assert_eq!(sent[0]["method"], "currentPage");

        fake.push(page());
        fake.push(obs("clicked", "https://example.com/a"));
        let clicked = client
            .act(
                "t1",
                &BrowserAction {
                    selector: Some("#go".into()),
                    expect_url: Some("https://example.com/a".into()),
                    ..act(BrowserActionKind::Click)
                },
                token(),
            )
            .await
            .unwrap();
        assert_eq!(clicked.text, "clicked");
    }

    #[tokio::test]
    async fn observations_mask_injected_secrets() {
        let fake = FakeTransport::new(vec![ok(json!({ "status": "submitted" }))]);
        let client = test_client(fake.clone(), 500);
        let submission = client
            .inject_credentials(
                &CredentialInput {
                    thread_id: "t1".into(),
                    origin: "https://example.com/login".into(),
                    password: Some("hunter2!".into()),
                    password_selector: Some(CredentialSelector::Single("#pw".into())),
                    ..CredentialInput::default()
                },
                token(),
            )
            .await
            .unwrap();
        assert_eq!(
            submission.status,
            nod_ports::computer::SubmissionStatus::Submitted
        );
        // The validated origin replaced the submitted one.
        let sent = fake.sent_json();
        assert_eq!(sent[0]["params"]["origin"], "https://example.com");

        fake.push(obs(
            "typed hunter2! into the form",
            "https://example.com/login?token=abc123&next=/home",
        ));
        let observation = client
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap();
        assert!(
            !observation.text.contains("hunter2!"),
            "{}",
            observation.text
        );
        assert!(observation.text.contains("[redacted]"));
        assert!(!observation.url.contains("abc123"), "{}", observation.url);
    }

    #[tokio::test]
    async fn discard_fences_future_use() {
        let fake = FakeTransport::new(vec![ok(json!({}))]);
        let client = test_client(fake.clone(), 500);
        client.discard("t1", token()).await.unwrap();
        let err = client
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap_err();
        assert_eq!(err.code, BrowserErrorCode::NotOpen);
        assert_eq!(fake.sent_json().len(), 1);
        // Discard is idempotent.
        client.discard("t1", token()).await.unwrap();
        assert_eq!(fake.sent_json().len(), 1);
    }

    #[tokio::test]
    async fn view_collects_frames() {
        let frame = |bytes: &[u8]| {
            format!(
                r#"{{"id":"{{id}}","frame":{{"image":"{}"}}}}"#,
                B64.encode(bytes)
            )
        };
        let fake = FakeTransport::new(vec![frame(b"frame1"), frame(b"frame2"), ok(json!({}))]);
        let client = test_client(fake, 500);
        let frames = client.view("t1", token()).await.unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].image, b"frame1");
        assert_eq!(frames[1].image, b"frame2");
    }

    #[tokio::test]
    async fn clear_removes_screen_cache() {
        let with_screen = r#"{"id":"{id}","ok":true,"result":{"text":"x","url":"https://example.com"},"metadata":{"status":"live","screen":{"threadId":"t1","state":"live","capturedAt":"2026-01-01T00:00:00Z"}}}"#
            .to_string();
        let fake = FakeTransport::new(vec![with_screen]);
        let client = test_client(fake.clone(), 500);
        client
            .act("t1", &act(BrowserActionKind::Snapshot), token())
            .await
            .unwrap();
        let status = client.screen_status("t1").await;
        assert_eq!(status.state, ScreenState::Live);
        assert_eq!(status.captured_at.as_deref(), Some("2026-01-01T00:00:00Z"));
        fake.push(ok(json!({})));
        client.clear("t1", token()).await.unwrap();
        assert_eq!(
            client.screen_status("t1").await.state,
            ScreenState::Unavailable
        );
    }

    #[tokio::test]
    async fn control_copy_returns_masked_text() {
        let fake = FakeTransport::new(vec![ok(Value::String("copied hunter2! text".into()))]);
        let client = test_client(fake, 500);
        client.record_secret("t1", Some("hunter2!"));
        let copied = client.control("t1", &Input::Copy, token()).await.unwrap();
        assert_eq!(copied.as_deref(), Some("copied [redacted] text"));
    }
}
