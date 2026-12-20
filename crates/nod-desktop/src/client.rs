//! Async HTTP client for the Nod server API (desktop slice 1).
//!
//! Shapes mirror the Rust server exactly (verified in `nod-server`):
//! - One server-resolved active thread per owner. There is no threads
//!   list/create; `GET /api/state` opens the active thread and
//!   `GET /api/messages?before=<RFC3339>` pages older history.
//! - `POST /api/messages` sends only `{text, clientMessageId}` for an
//!   ordinary message; the approval-button variant adds
//!   `replyToMessageId` + `approvalAnswer`.
//! - SSE (`GET /api/events`) carries event names only, no payloads.
//!   [`NodClient::open_events`] opens the stream (desktop D1b); the
//!   UI layer refetches state on any chunk and keeps the 5s poll as
//!   fallback. Chunk reads use `Response::chunk`, so no `stream`
//!   feature or extra dependency is needed.
//!
//! Auth: exactly one credential per request, selected by server mode.
//! Local desktop mode sends `x-nod-desktop-token`; remote mode sends
//! `Authorization: Bearer <token>`. No `Origin`/`Sec-Fetch-*` headers
//! are ever sent (absent Origin passes the server's origin check).

use nod_shared::Configuration;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Credential presented to the server on every authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Auth {
    /// Local mode: the per-launch token the shell generated for the
    /// server it spawned. Sent as `x-nod-desktop-token`.
    DesktopToken(String),
    /// Remote/self-host mode: saved token, sent as a Bearer credential.
    Bearer(String),
}

impl Auth {
    fn header(&self) -> Result<(&'static str, String), ClientError> {
        match self {
            Auth::DesktopToken(token) => Ok(("x-nod-desktop-token", token.clone())),
            Auth::Bearer(token) => Ok(("Authorization", format!("Bearer {token}"))),
        }
    }
}

/// Role of a chat message, as serialised by the server. Unknown values
/// from a newer server decode as `Unknown` instead of failing the page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageRole {
    User,
    Assistant,
    #[serde(other)]
    Unknown,
}

impl MessageRole {
    pub fn is_user(self) -> bool {
        self == MessageRole::User
    }
}

/// Lifecycle state of an approval card attached to a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalState {
    Pending,
    Working,
    Done,
    Declined,
    Expired,
    Uncertain,
    #[serde(other)]
    Unknown,
}

impl ApprovalState {
    pub fn is_pending(self) -> bool {
        self == ApprovalState::Pending
    }
}

/// One labelled row of an approval card (mirrors the server's `fields`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalField {
    pub label: String,
    pub value: String,
}

/// Approval card attached to a confirmation message (`approval_view`
/// in nod-server). Only these fields are serialised by the server;
/// everything else is absent, never null.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalView {
    pub id: Uuid,
    pub state: ApprovalState,
    pub title: String,
    #[serde(default)]
    pub app: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub decline: Option<String>,
    #[serde(default)]
    pub fields: Option<Vec<ApprovalField>>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub body_cut: Option<bool>,
    #[serde(default)]
    pub card_question: Option<String>,
    #[serde(default)]
    pub failure: Option<String>,
}

/// One file attachment on a message (desktop D12). Every field
/// is optional and tolerated when absent: the server stores
/// attachments as message JSON (`{id}` references into
/// `/api/artifacts/{id}`) and older servers omit the array
/// entirely, so unknown/missing shapes decode as "no usable
/// file" instead of failing the whole page. The UI renders
/// Save/Open only when `id` is present.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // `url` mirrors the server shape; actions key off `id`.
pub struct AttachmentView {
    #[serde(default)]
    pub id: Option<Uuid>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub mime_type: Option<String>,
    #[serde(default)]
    pub size: Option<i64>,
    #[serde(default)]
    pub url: Option<String>,
}

/// The only render model in slice 1 (`thread.rs` `MessageView`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageView {
    pub id: Uuid,
    pub role: MessageRole,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<serde_json::Value>,
    pub turn_id: Option<Uuid>,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<ApprovalView>,
    /// Artifact attachments (desktop D12). Absent on servers
    /// that do not serialize the column: defaults to empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<AttachmentView>,
}

/// `GET /api/health` body. A booting or DB-less server answers 503
/// with `ok: false`; that is a successful decode, not a transport error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Health {
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
}

/// `GET /api/session` body, trimmed to what the shell gates on.
/// The server wraps the account in `settings` (upstream
/// `SessionResponse`); unknown/extra fields are ignored by serde,
/// so this stays valid if the server adds fields. `theme` is one
/// of `system|light|dark`; `onboarding_completed == false` routes
/// to setup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    #[serde(default)]
    pub settings: SessionSettings,
    #[serde(default)]
    pub capabilities: SessionCapabilities,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    #[serde(default)]
    pub feedback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SessionSettings {
    #[serde(default = "default_theme")]
    pub theme: String,
    #[serde(default)]
    pub onboarding_completed: bool,
}

fn default_theme() -> String {
    "system".to_string()
}

/// `GET /api/state` body: the active thread plus its latest messages,
/// chronological (oldest first), and whether older messages exist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StateResponse {
    pub thread_id: Uuid,
    pub messages: Vec<MessageView>,
    #[serde(default)]
    pub has_more: bool,
}

/// `GET /api/messages?before=…` body: one older page plus `has_more`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessagesPage {
    pub thread_id: Uuid,
    pub messages: Vec<MessageView>,
    pub has_more: bool,
}

/// `POST /api/messages` success body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitOutcome {
    pub message_id: Uuid,
    pub turn_id: Uuid,
    pub thread_id: Uuid,
}

/// Approval-button answer (`lib.rs` `ApprovalAnswerInput`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalAnswer {
    pub approval_id: Uuid,
    pub approved: bool,
}

/// Request body for an ordinary send. Slice 1 sends only `text` +
/// `clientMessageId`; the server accepts the upstream optional
/// fields (`threadId`, `attachmentIds`, …) on this path, but this
/// client does not model them yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct SubmitRequest {
    text: String,
    client_message_id: Uuid,
}

/// Request body for an approval-button send: display text plus the
/// replied-to confirmation message and the chosen answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalSubmitRequest {
    text: String,
    reply_to_message_id: Uuid,
    approval_answer: ApprovalAnswer,
}

/// Server error body (`{"error": …, "code": …?}`). The 429 rate-limit
/// body uses `message` instead of `error`, so both are accepted.
#[derive(Debug, Deserialize)]
struct ApiErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    code: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid client configuration: {0}")]
    InvalidConfig(String),
    #[error("request to Nod server failed: {0}")]
    Transport(String),
    /// The server answered non-2xx. `message` is its `error` string
    /// when the body parsed, otherwise a truncated raw-body snippet.
    /// `code` carries the optional machine code (e.g.
    /// `approval_unavailable` on 409).
    #[error("Nod server rejected the request (HTTP {status}): {message}")]
    Http {
        status: u16,
        message: String,
        code: Option<String>,
    },
    #[error("could not decode Nod server response: {0}")]
    Decode(String),
}

impl ClientError {
    /// True only for 401: bad/absent credential in the current mode.
    pub fn is_unauthorized(&self) -> bool {
        matches!(self, ClientError::Http { status: 401, .. })
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            ClientError::Http { status, .. } => Some(*status),
            _ => None,
        }
    }
}

/// HTTP client for one Nod server base URL + credential pair.
/// Cheap to clone intent: wrap in `Arc` for sharing across UI tasks.
#[derive(Debug, Clone)]
pub struct NodClient {
    http: reqwest::Client,
    base_url: String,
    auth: Auth,
}

impl NodClient {
    /// Builds a client. `base_url` must be an absolute http(s) URL
    /// (e.g. `http://127.0.0.1:4321` for local mode); a trailing slash
    /// is trimmed. The token must be non-empty.
    pub fn new(base_url: &str, auth: Auth) -> Result<Self, ClientError> {
        let base_url = base_url.trim_end_matches('/').to_string();
        let parsed = reqwest::Url::parse(&base_url)
            .map_err(|e| ClientError::InvalidConfig(format!("bad base URL {base_url:?}: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(ClientError::InvalidConfig(format!(
                "base URL scheme must be http or https, got {:?}",
                parsed.scheme()
            )));
        }
        let token = match &auth {
            Auth::DesktopToken(token) | Auth::Bearer(token) => token.trim(),
        };
        if token.is_empty() {
            return Err(ClientError::InvalidConfig(
                "auth token must not be empty".to_string(),
            ));
        }
        let auth = match auth {
            Auth::DesktopToken(_) => Auth::DesktopToken(token.to_string()),
            Auth::Bearer(_) => Auth::Bearer(token.to_string()),
        };
        // Validate header encodability up front so requests cannot
        // fail mid-flight on a token with illegal characters.
        let _ = auth.header().and_then(|(_, value)| {
            reqwest::header::HeaderValue::from_str(&value)
                .map_err(|e| ClientError::InvalidConfig(format!("bad auth token: {e}")))
        })?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|e| ClientError::InvalidConfig(format!("HTTP client build failed: {e}")))?;
        Ok(Self {
            http,
            base_url,
            auth,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    fn authed(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, ClientError> {
        let (name, value) = self.auth.header()?;
        let value = reqwest::header::HeaderValue::from_str(&value)
            .map_err(|e| ClientError::InvalidConfig(format!("bad auth token: {e}")))?;
        Ok(request.header(name, value))
    }

    async fn send_checked(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, ClientError> {
        let request = self.authed(request)?;
        let response = request
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        if response.status().is_success() {
            return Ok(response);
        }
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        let parsed = serde_json::from_str::<ApiErrorBody>(&body).ok();
        let (message, code) = match parsed {
            Some(body) => (
                body.error
                    .or(body.message)
                    .unwrap_or_else(|| format!("HTTP {status}")),
                body.code,
            ),
            None => {
                let snippet: String = body.chars().take(200).collect();
                (format!("HTTP {status}: {snippet}"), None)
            }
        };
        Err(ClientError::Http {
            status,
            message,
            code,
        })
    }

    async fn get_json<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.get_json_url(self.url(path)).await
    }

    async fn get_json_url<T: serde::de::DeserializeOwned>(
        &self,
        url: impl reqwest::IntoUrl,
    ) -> Result<T, ClientError> {
        let response = self.send_checked(self.http.get(url)).await?;
        response
            .json::<T>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Boot probe (unauthenticated on the server, but sending the
    /// header is harmless). While the local engine boots this yields
    /// either a transport error (not listening yet) or
    /// `Health { ok: false, .. }`; poll until `ok` is true.
    pub async fn fetch_health(&self) -> Result<Health, ClientError> {
        let response = self
            .http
            .get(self.url("/api/health"))
            .send()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?;
        response
            .json::<Health>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Session probe / gate. 401 here means bad or absent token.
    pub async fn fetch_session(&self) -> Result<Session, ClientError> {
        self.get_json("/api/session").await
    }

    /// Model-readiness banner data. `llm_ready == false` means no
    /// usable model is configured; sends still save and reply with an
    /// explanatory failure line server-side.
    pub async fn fetch_configuration(&self) -> Result<Configuration, ClientError> {
        self.get_json("/api/configuration").await
    }

    /// Opens the (single, server-resolved) active thread: its latest
    /// messages, chronological.
    pub async fn fetch_state(&self) -> Result<StateResponse, ClientError> {
        self.get_json("/api/state").await
    }

    /// Pages older history using the oldest visible message's `<createdAt>|<id>`.
    pub async fn fetch_older_messages(&self, before: &str) -> Result<MessagesPage, ClientError> {
        let mut url = reqwest::Url::parse(&self.url("/api/messages"))
            .map_err(|e| ClientError::InvalidConfig(e.to_string()))?;
        url.query_pairs_mut().append_pair("before", before);
        self.get_json_url(url).await
    }

    /// Sends one ordinary chat message. `client_message_id` makes the
    /// send idempotent: reuse the same id on retry so the server
    /// replays the original outcome instead of duplicating the message.
    pub async fn send_message(
        &self,
        text: &str,
        client_message_id: Uuid,
    ) -> Result<SubmitOutcome, ClientError> {
        let body = SubmitRequest {
            text: text.to_string(),
            client_message_id,
        };
        let response = self
            .send_checked(self.http.post(self.url("/api/messages")).json(&body))
            .await?;
        response
            .json::<SubmitOutcome>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Approval-button send (1.1 data path): `text` is the display
    /// text for the button chosen. A stale approval answers 409 with
    /// code `approval_unavailable`.
    pub async fn send_approval_answer(
        &self,
        reply_to_message_id: Uuid,
        text: &str,
        answer: ApprovalAnswer,
    ) -> Result<SubmitOutcome, ClientError> {
        let body = ApprovalSubmitRequest {
            text: text.to_string(),
            reply_to_message_id,
            approval_answer: answer,
        };
        let response = self
            .send_checked(self.http.post(self.url("/api/messages")).json(&body))
            .await?;
        response
            .json::<SubmitOutcome>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Opens the SSE event stream (`GET /api/events`) and returns
    /// the live response without reading its body (desktop D1b).
    /// The stream carries event names only, so callers refetch state
    /// on any non-empty chunk (`Response::chunk().await`) and treat
    /// stream end or error as "reconnect later" — the UI keeps its
    /// 5s poll as fallback. A non-2xx answer (e.g. 401) maps to
    /// [`ClientError::Http`] via the shared checked-send path.
    pub async fn open_events(&self) -> Result<reqwest::Response, ClientError> {
        self.send_checked(self.http.get(self.url("/api/events")))
            .await
    }

    /// Downloads one artifact's bytes (desktop D12):
    /// `GET /api/artifacts/{id}` with the configured credential.
    /// This is the GPUI-native equivalent of upstream's
    /// `will-download` interception checks — the auth header +
    /// owner-scoped server route replace origin/gesture gating
    /// (the interception shape itself stays SEAM-DESIGN, no
    /// webview). Size bounds live in the caller's staging path
    /// (`state::ARTIFACT_MAX_BYTES`).
    pub async fn download_artifact(&self, id: Uuid) -> Result<Vec<u8>, ClientError> {
        let path = format!("/api/artifacts/{id}");
        let response = self.send_checked(self.http.get(self.url(&path))).await?;
        response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|e| ClientError::Transport(e.to_string()))
    }

    pub async fn download_artifact_preview(
        &self,
        id: Uuid,
    ) -> Result<(String, Vec<u8>), ClientError> {
        // Bound the download before decoding any image in the chat window.
        const MAX_PREVIEW_BYTES: usize = 16 * 1024 * 1024;
        let path = format!("/api/artifacts/{id}");
        let mut response = self.send_checked(self.http.get(self.url(&path))).await?;
        let mime = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .filter(|value| value.starts_with("image/"))
            .ok_or_else(|| ClientError::Decode("The artifact is not an image.".into()))?
            .to_string();
        let too_large = || ClientError::Decode("This image is too large to preview.".into());
        if response
            .content_length()
            .is_some_and(|length| length > MAX_PREVIEW_BYTES as u64)
        {
            return Err(too_large());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| ClientError::Transport(e.to_string()))?
        {
            if chunk.len() > MAX_PREVIEW_BYTES - bytes.len() {
                return Err(too_large());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok((mime, bytes))
    }

    /// Feedback technical context (`GET /api/feedback/context`,
    /// desktop D14). Returns the raw server value: the dialog
    /// displays it for review but never edits it.
    pub async fn fetch_feedback_context(&self) -> Result<Value, ClientError> {
        self.get_json("/api/feedback/context").await
    }

    /// Creates a feedback report snapshot
    /// (`POST /api/feedback/report`, desktop D14). The GPUI
    /// dialog's direct-submission flow (`reportId: null`) does
    /// not need a snapshot; this method exists for the
    /// review-before-send surface and future wiring.
    pub async fn create_feedback_report(&self, body: Value) -> Result<Value, ClientError> {
        let response = self
            .send_checked(self.http.post(self.url("/api/feedback/report")).json(&body))
            .await?;
        response
            .json::<Value>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Submits one feedback draft (`POST /api/feedback`, desktop
    /// D14). `body` is built by
    /// `state::FeedbackDraft::build_submission` with the exact
    /// strict keys the server accepts. Returns the receipt.
    pub async fn submit_feedback(&self, body: Value) -> Result<Value, ClientError> {
        let response = self
            .send_checked(self.http.post(self.url("/api/feedback")).json(&body))
            .await?;
        response
            .json::<Value>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Sends a previously created feedback draft
    /// (`POST /api/feedback/drafts/{id}/send`, desktop D14).
    pub async fn send_feedback_draft(
        &self,
        draft_id: &str,
        report_id: Option<&str>,
    ) -> Result<Value, ClientError> {
        let path = format!("/api/feedback/drafts/{draft_id}/send");
        let body = serde_json::json!({ "reportId": report_id });
        let response = self
            .send_checked(self.http.post(self.url(&path)).json(&body))
            .await?;
        response
            .json::<Value>()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))
    }

    /// Feedback submission status (`GET /api/feedback/{id}`,
    /// desktop D14), shown as the dialog's receipt state.
    pub async fn fetch_feedback_status(&self, submission_id: &str) -> Result<Value, ClientError> {
        let path = format!("/api/feedback/{submission_id}");
        self.get_json(&path).await
    }

    /// Stops the in-flight turn. Returns how many turns were cancelled.
    pub async fn stop_generation(&self) -> Result<u64, ClientError> {
        let response = self
            .send_checked(self.http.post(self.url("/api/thread/stop")))
            .await?;
        let body: Value = response
            .json()
            .await
            .map_err(|e| ClientError::Decode(e.to_string()))?;
        Ok(body.get("cancelled").and_then(Value::as_u64).unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// One-shot fake Nod server on a real loopback listener: captures
    /// the full request (line + headers + body) and answers one canned
    /// HTTP response. Mirrors the `serve_once` pattern in nod-providers.
    async fn serve_once(
        status_line: &str,
        payload: String,
    ) -> (String, Arc<Mutex<String>>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let captured = Arc::new(Mutex::new(String::new()));
        let captured_writer = Arc::clone(&captured);
        let status_line = status_line.to_string();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let read = socket.read(&mut chunk).await.unwrap();
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&buffer).to_string();
                if let Some(split) = text.find("\r\n\r\n") {
                    let headers = &text[..split];
                    let content_length: usize = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    if buffer.len() >= split + 4 + content_length {
                        break;
                    }
                }
            }
            *captured_writer.lock().unwrap() = String::from_utf8_lossy(&buffer).to_string();
            let response = format!(
                "HTTP/1.1 {status_line}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                payload.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
        });
        (base, captured, handle)
    }

    fn desktop_client(base: &str) -> NodClient {
        NodClient::new(base, Auth::DesktopToken("test-desktop-token".to_string())).unwrap()
    }

    #[tokio::test]
    async fn desktop_requests_do_not_follow_redirects() {
        let (target, received, listener) = serve_once("200 OK", r#"{"ok":true}"#.into()).await;
        let (base, _, first) = serve_once(
            &format!("307 Temporary Redirect\r\nLocation: {target}/other"),
            String::new(),
        )
        .await;
        assert!(desktop_client(&base).fetch_health().await.is_err());
        first.await.unwrap();
        assert!(received.lock().unwrap().is_empty());
        listener.abort();
    }

    #[tokio::test]
    async fn fetch_state_sends_desktop_token_and_parses_messages_with_approval() {
        let thread_id = Uuid::new_v4();
        let msg_id = Uuid::new_v4();
        let approval_id = Uuid::new_v4();
        let payload = json!({
            "threadId": thread_id,
            "messages": [{
                "id": msg_id,
                "role": "assistant",
                "text": "Please confirm",
                "turnId": null,
                "createdAt": "2026-12-10T12:00:00Z",
                "approval": {
                    "id": approval_id,
                    "state": "pending",
                    "title": "Send an email",
                    "app": "Gmail",
                    "fields": [{ "label": "To", "value": "a@example.com" }]
                }
            }]
        })
        .to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let state = desktop_client(&base).fetch_state().await.unwrap();
        handle.await.unwrap();
        assert_eq!(state.thread_id, thread_id);
        assert_eq!(state.messages.len(), 1);
        assert_eq!(state.messages[0].role, MessageRole::Assistant);
        let approval = state.messages[0].approval.as_ref().unwrap();
        assert_eq!(approval.id, approval_id);
        assert!(approval.state.is_pending());
        assert_eq!(approval.fields.as_ref().unwrap()[0].value, "a@example.com");
        let sent = captured.lock().unwrap().clone();
        let sent_lower = sent.to_ascii_lowercase();
        assert!(
            sent_lower.contains("x-nod-desktop-token: test-desktop-token"),
            "desktop token header required: {sent}"
        );
        assert!(sent.contains("GET /api/state"), "state path: {sent}");
        assert!(
            !sent_lower.contains("authorization:"),
            "desktop mode must not send Bearer: {sent}"
        );
    }

    #[tokio::test]
    async fn fetch_session_sends_bearer_and_parses_gate_fields() {
        let payload = json!({
            "user": {
                "id": "local-development",
                "name": "You",
                "email": null,
                "avatarUrl": null
            },
            "settings": {
                "theme": "dark",
                "onboardingCompleted": false,
                "usageData": true,
                "usageDataRevision": "1",
                "traces": false,
                "teamBotsNotified": false,
                "teamBotsDismissed": false
            },
            "capabilities": {
                "developer": false,
                "turnTraces": false,
                "traces": false,
                "updatesEmail": false
            }
        })
        .to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let client = NodClient::new(&base, Auth::Bearer("remote-token".to_string())).unwrap();
        let session = client.fetch_session().await.unwrap();
        handle.await.unwrap();
        assert_eq!(session.settings.theme, "dark");
        assert!(!session.settings.onboarding_completed);
        let sent = captured.lock().unwrap().clone();
        assert!(
            sent.to_ascii_lowercase()
                .contains("authorization: bearer remote-token"),
            "bearer header required: {sent}"
        );
        assert!(sent.contains("GET /api/session"), "session path: {sent}");
    }

    #[tokio::test]
    async fn send_message_posts_text_and_client_id_and_parses_outcome() {
        let client_id = Uuid::new_v4();
        let payload = json!({
            "messageId": Uuid::new_v4(),
            "turnId": Uuid::new_v4(),
            "threadId": Uuid::new_v4()
        })
        .to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let outcome = desktop_client(&base)
            .send_message("hello nod", client_id)
            .await
            .unwrap();
        handle.await.unwrap();
        assert_eq!(outcome.thread_id.to_string().len(), 36);
        let sent = captured.lock().unwrap().clone();
        assert!(sent.contains("POST /api/messages"), "send path: {sent}");
        assert!(sent.contains("\"text\":\"hello nod\""), "body text: {sent}");
        assert!(
            sent.contains(&format!("\"clientMessageId\":\"{client_id}\"")),
            "body carries the idempotency id: {sent}"
        );
    }

    #[tokio::test]
    async fn send_message_409_maps_error_and_code() {
        let payload = json!({
            "error": "This approval is no longer waiting for an answer.",
            "code": "approval_unavailable"
        })
        .to_string();
        let (base, _captured, handle) = serve_once("409 Conflict", payload).await;
        let error = desktop_client(&base)
            .send_message("hi", Uuid::new_v4())
            .await
            .unwrap_err();
        handle.await.unwrap();
        match error {
            ClientError::Http {
                status,
                message,
                code,
            } => {
                assert_eq!(status, 409);
                assert!(message.contains("no longer waiting"), "{message}");
                assert_eq!(code.as_deref(), Some("approval_unavailable"));
            }
            other => panic!("expected Http error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fetch_session_401_is_unauthorized() {
        let payload = json!({ "error": "Enter your server authentication token." }).to_string();
        let (base, _captured, handle) = serve_once("401 Unauthorized", payload).await;
        let error = NodClient::new(&base, Auth::Bearer("wrong".to_string()))
            .unwrap()
            .fetch_session()
            .await
            .unwrap_err();
        handle.await.unwrap();
        assert!(error.is_unauthorized(), "{error:?}");
        assert_eq!(error.status(), Some(401));
    }

    #[tokio::test]
    async fn fetch_older_messages_passes_before_cursor() {
        let payload = json!({
            "threadId": Uuid::new_v4(),
            "messages": [],
            "hasMore": true
        })
        .to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let cursor = format!("2026-12-09T12:00:00+01:00|{}", Uuid::new_v4());
        let page = desktop_client(&base)
            .fetch_older_messages(&cursor)
            .await
            .unwrap();
        handle.await.unwrap();
        assert!(page.has_more);
        let sent = captured.lock().unwrap().clone();
        let target = sent.split_whitespace().nth(1).unwrap();
        let url = reqwest::Url::parse(&format!("{base}{target}")).unwrap();
        assert_eq!(url.path(), "/api/messages");
        assert_eq!(
            url.query_pairs().next().unwrap(),
            ("before".into(), cursor.into())
        );
    }

    #[tokio::test]
    async fn fetch_health_503_decodes_as_not_ok() {
        let payload = json!({ "ok": false, "error": "database unavailable" }).to_string();
        let (base, _captured, handle) = serve_once("503 Service Unavailable", payload).await;
        let health = desktop_client(&base).fetch_health().await.unwrap();
        handle.await.unwrap();
        assert!(!health.ok);
        assert_eq!(health.error.as_deref(), Some("database unavailable"));
    }

    #[tokio::test]
    async fn open_events_gets_event_stream_with_auth() {
        let payload = "event: refresh\ndata: {}\n\n".to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let mut response = desktop_client(&base).open_events().await.unwrap();
        let chunk = response.chunk().await.unwrap();
        handle.await.unwrap();
        assert!(chunk.is_some_and(|bytes| !bytes.is_empty()));
        let sent = captured.lock().unwrap().clone();
        assert!(sent.contains("GET /api/events"), "events path: {sent}");
        assert!(
            sent.to_ascii_lowercase()
                .contains("x-nod-desktop-token: test-desktop-token"),
            "events must carry the credential: {sent}"
        );
    }

    #[tokio::test]
    async fn open_events_401_maps_to_http_error() {
        let payload = json!({ "error": "Enter your server authentication token." }).to_string();
        let (base, _captured, handle) = serve_once("401 Unauthorized", payload).await;
        let error = desktop_client(&base).open_events().await.unwrap_err();
        handle.await.unwrap();
        assert!(error.is_unauthorized(), "{error:?}");
    }

    #[test]
    fn new_rejects_empty_token_and_bad_scheme() {
        assert!(matches!(
            NodClient::new("http://127.0.0.1:1", Auth::Bearer("  ".to_string())),
            Err(ClientError::InvalidConfig(_))
        ));
        assert!(matches!(
            NodClient::new("ftp://127.0.0.1", Auth::Bearer("t".to_string())),
            Err(ClientError::InvalidConfig(_))
        ));
        assert!(matches!(
            NodClient::new("not a url", Auth::Bearer("t".to_string())),
            Err(ClientError::InvalidConfig(_))
        ));
    }

    #[test]
    fn new_trims_trailing_slash() {
        let client =
            NodClient::new("http://127.0.0.1:4321/", Auth::Bearer("t".to_string())).unwrap();
        assert_eq!(client.base_url(), "http://127.0.0.1:4321");
        assert_eq!(client.url("/api/state"), "http://127.0.0.1:4321/api/state");
    }

    #[test]
    fn message_attachments_parse_tolerantly() {
        // Full attachment shape decodes.
        let with = serde_json::json!({
            "id": Uuid::new_v4(),
            "role": "assistant",
            "text": "here",
            "turnId": null,
            "createdAt": "2026-12-10T12:00:00Z",
            "attachments": [{
                "id": "123e4567-e89b-42d3-a456-426614174000",
                "name": "report.pdf",
                "mimeType": "application/pdf",
                "size": 42,
                "url": "/api/artifacts/123e4567-e89b-42d3-a456-426614174000"
            }]
        });
        let view: MessageView = serde_json::from_value(with).unwrap();
        assert_eq!(view.attachments.len(), 1);
        let att = &view.attachments[0];
        assert_eq!(att.name.as_deref(), Some("report.pdf"));
        assert_eq!(att.size, Some(42));
        assert!(att.id.is_some());
        // Id-only reference (the server's stored shape) decodes.
        let id_only = serde_json::json!({
            "id": Uuid::new_v4(),
            "role": "assistant",
            "text": "here",
            "turnId": null,
            "createdAt": "2026-12-10T12:00:00Z",
            "attachments": [{ "id": "123e4567-e89b-42d3-a456-426614174001" }]
        });
        let view: MessageView = serde_json::from_value(id_only).unwrap();
        assert_eq!(view.attachments.len(), 1);
        assert!(view.attachments[0].name.is_none());
        // Absent attachments (older servers) default to empty.
        let absent = serde_json::json!({
            "id": Uuid::new_v4(),
            "role": "user",
            "text": "hi",
            "turnId": null,
            "createdAt": "2026-12-10T12:00:00Z"
        });
        let view: MessageView = serde_json::from_value(absent).unwrap();
        assert!(view.attachments.is_empty());
    }

    #[tokio::test]
    async fn download_artifact_gets_bytes_with_auth() {
        let id = Uuid::new_v4();
        let (base, captured, handle) = serve_once("200 OK", "file-bytes".to_string()).await;
        let bytes = desktop_client(&base).download_artifact(id).await.unwrap();
        handle.await.unwrap();
        assert_eq!(bytes, b"file-bytes");
        let sent = captured.lock().unwrap().clone();
        assert!(
            sent.contains(&format!("GET /api/artifacts/{id}")),
            "download path: {sent}"
        );
        assert!(
            sent.to_ascii_lowercase()
                .contains("x-nod-desktop-token: test-desktop-token"),
            "download must carry the credential: {sent}"
        );
    }

    #[tokio::test]
    async fn submit_feedback_posts_to_feedback_route() {
        let payload = json!({ "submissionId": "abc", "status": "sent" }).to_string();
        let (base, captured, handle) = serve_once("200 OK", payload).await;
        let body = json!({
            "submissionId": Uuid::new_v4().to_string(),
            "category": "bug",
            "feedback": "it broke",
            "appVersion": "1.35.5",
            "appRelease": null,
            "platform": "linux",
            "development": false,
            "source": "desktop",
            "appModified": null,
            "reportId": null,
            "attachments": []
        });
        let receipt = desktop_client(&base).submit_feedback(body).await.unwrap();
        handle.await.unwrap();
        assert_eq!(receipt["status"], "sent");
        let sent = captured.lock().unwrap().clone();
        assert!(
            sent.contains("POST /api/feedback "),
            "feedback path: {sent}"
        );
        assert!(
            sent.contains("\"source\":\"desktop\""),
            "body source: {sent}"
        );
    }
}
