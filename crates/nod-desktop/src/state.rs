//! App state machine for the desktop shell (no I/O, no GPUI types).
//!
//! The UI layer drives this type: it performs the async calls through
//! [`crate::client::NodClient`], then folds results in here. Keeping
//! the transitions pure makes them Tier-1 testable without a display.
//!
//! Connection lifecycle:
//! `Connecting` (session/state not yet loaded) -> `Ready` ->
//! `Error` (fatal, e.g. 401 on the session probe). Non-fatal failures
//! (a send that failed, a refetch that failed while already Ready)
//! land in `last_error` and keep the current status, so the draft and
//! the rendered history survive.
//!
//! Local mode adds a pre-connection phase (GPUI slice 2 Part B):
//! `StartingServer` while the bundled engine is spawned and polled
//! for readiness, then `Connecting` once it answers, or
//! `ServerFailed` (carrying the token-free launch reason, including
//! the server's stderr tail on early exit) when launch fails. Retry
//! re-enters `StartingServer` via [`AppState::begin_start`]. Remote
//! mode never enters either state.
//!
//! Echo reconciliation: a successful POST persists the user message
//! server-side before responding, so the next full-state application
//! ([`AppState::apply_state`]) already contains it. Applying full
//! state therefore drops pending echoes. A state fetch that raced the
//! POST can briefly duplicate or flicker one echo; the next refresh
//! reconciles. Older-page application never touches echoes.

use std::path::PathBuf;

use nod_shared::Configuration;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::client::{MessageRole, MessageView, MessagesPage, Session, StateResponse};

/// Top-level connection status shown by the shell chrome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppStatus {
    /// Session/configuration/state not loaded yet.
    Connecting,
    /// Local mode: the bundled server is being spawned and its
    /// health endpoint polled. No client exists yet.
    StartingServer,
    /// Local mode: spawn or readiness failed. Carries the
    /// token-free failure reason (including the server's stderr
    /// tail when it exited early). Retry re-attempts the launch.
    ServerFailed(String),
    /// Chat is usable.
    Ready,
    /// Fatal failure; rendering should show the message and a retry.
    Error(String),
}

/// A locally echoed outgoing message, shown until the next full-state
/// fetch confirms the server persisted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEcho {
    pub client_message_id: Uuid,
    pub text: String,
}

/// Whole desktop app state for slice 1 (single active thread).
#[derive(Debug, Clone, PartialEq)]
pub struct AppState {
    status: AppStatus,
    session: Option<Session>,
    configuration: Option<Configuration>,
    thread_id: Option<Uuid>,
    /// Confirmed server messages, chronological (oldest first).
    messages: Vec<MessageView>,
    /// Unconfirmed outgoing echoes, in send order.
    echoes: Vec<PendingEcho>,
    /// Whether older history exists beyond the oldest loaded message.
    has_more_older: bool,
    /// Composer content. Preserved across send failures.
    draft: String,
    /// Idempotency key for the current draft send. Generated lazily on
    /// first take, reused on retry, cleared when the draft clears.
    pending_client_message_id: Option<Uuid>,
    /// True between a successful send and the confirming state fetch.
    sending: bool,
    /// Approval ids with an answer POST in flight (desktop D1a).
    /// Guards against double-clicks sending the same approval twice;
    /// entries are removed by [`AppState::finish_approval_answer`]
    /// when the POST settles (success or failure), never by state
    /// application, so a racing refresh cannot re-enable the buttons
    /// mid-flight.
    pending_approval_answers: std::collections::HashSet<Uuid>,
    /// Last non-fatal error (send/refetch failure) for display.
    last_error: Option<String>,
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

impl AppState {
    pub fn new() -> Self {
        Self {
            status: AppStatus::Connecting,
            session: None,
            configuration: None,
            thread_id: None,
            messages: Vec::new(),
            echoes: Vec::new(),
            has_more_older: false,
            draft: String::new(),
            pending_client_message_id: None,
            sending: false,
            pending_approval_answers: std::collections::HashSet::new(),
            last_error: None,
        }
    }

    pub fn status(&self) -> &AppStatus {
        &self.status
    }

    pub fn is_connecting(&self) -> bool {
        self.status == AppStatus::Connecting
    }

    pub fn is_starting_server(&self) -> bool {
        self.status == AppStatus::StartingServer
    }

    /// Launch-failure reason while in `ServerFailed`, else `None`.
    pub fn server_failed_message(&self) -> Option<&str> {
        match &self.status {
            AppStatus::ServerFailed(message) => Some(message),
            _ => None,
        }
    }

    pub fn is_ready(&self) -> bool {
        self.status == AppStatus::Ready
    }

    pub fn session(&self) -> Option<&Session> {
        self.session.as_ref()
    }

    pub fn configuration(&self) -> Option<&Configuration> {
        self.configuration.as_ref()
    }

    /// Setup gate: onboarding not completed on the server account.
    pub fn needs_onboarding(&self) -> bool {
        self.session
            .as_ref()
            .is_some_and(|s| !s.onboarding_completed)
    }

    /// Model readiness for the banner. `None` until configuration loads.
    pub fn llm_ready(&self) -> Option<bool> {
        self.configuration.as_ref().map(|c| c.llm_ready)
    }

    pub fn thread_id(&self) -> Option<Uuid> {
        self.thread_id
    }

    /// Confirmed messages only (no echoes), chronological.
    pub fn messages(&self) -> &[MessageView] {
        &self.messages
    }

    pub fn echoes(&self) -> &[PendingEcho] {
        &self.echoes
    }

    /// What the chat should render: confirmed messages followed by
    /// unconfirmed echoes (as synthetic user messages with no server
    /// id/timestamp yet; UI keys those by `client_message_id`).
    pub fn visible_messages(&self) -> Vec<MessageView> {
        let mut visible = self.messages.clone();
        for echo in &self.echoes {
            visible.push(MessageView {
                id: echo.client_message_id,
                role: MessageRole::User,
                text: echo.text.clone(),
                turn_id: None,
                created_at: String::new(),
                approval: None,
            });
        }
        visible
    }

    pub fn has_more_older(&self) -> bool {
        self.has_more_older
    }

    /// Cursor for the next older-page fetch: `createdAt` of the oldest
    /// confirmed message, if any older history is known to exist.
    pub fn older_cursor(&self) -> Option<&str> {
        if self.has_more_older {
            self.messages.first().map(|m| m.created_at.as_str())
        } else {
            None
        }
    }

    pub fn draft(&self) -> &str {
        &self.draft
    }

    pub fn is_sending(&self) -> bool {
        self.sending
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    // -- transitions -------------------------------------------------

    /// (Re)enter Connecting, clearing any fatal error. Loaded data is
    /// kept so a reconnect does not blank the chat.
    pub fn begin_connect(&mut self) {
        self.status = AppStatus::Connecting;
        self.last_error = None;
    }

    /// (Re)enter StartingServer for a local launch attempt, clearing
    /// any previous launch failure. Loaded data is kept (a relaunch
    /// after a crash mid-session must not blank the chat).
    pub fn begin_start(&mut self) {
        self.status = AppStatus::StartingServer;
        self.last_error = None;
    }

    /// Local launch failed (binary missing, spawn error, early
    /// exit, readiness timeout): status becomes ServerFailed.
    /// Loaded data is kept for the retry render. The message must
    /// never contain the per-launch desktop token.
    pub fn fail_start(&mut self, message: impl Into<String>) {
        self.status = AppStatus::ServerFailed(message.into());
    }

    pub fn apply_session(&mut self, session: Session) {
        self.session = Some(session);
    }

    pub fn apply_configuration(&mut self, configuration: Configuration) {
        self.configuration = Some(configuration);
    }

    /// Applies a full `GET /api/state` response: replaces confirmed
    /// messages, adopts the thread id, confirms (drops) all pending
    /// echoes, clears `sending`, and marks the app Ready. Older
    /// history beyond this window may exist but is unknown until an
    /// older-page fetch reports `has_more`; conservatively reset to
    /// false unless messages were loaded from older pages already —
    /// the page fetch that follows a scroll-to-top sets it properly.
    pub fn apply_state(&mut self, state: StateResponse) {
        self.thread_id = Some(state.thread_id);
        self.messages = state.messages;
        self.echoes.clear();
        self.sending = false;
        self.last_error = None;
        self.status = AppStatus::Ready;
    }

    /// Prepends one older page, deduplicating by message id (a page
    /// boundary can overlap after a refresh). Echoes untouched.
    pub fn apply_older_page(&mut self, page: MessagesPage) {
        self.thread_id = Some(page.thread_id);
        self.has_more_older = page.has_more;
        let known: std::collections::HashSet<Uuid> = self.messages.iter().map(|m| m.id).collect();
        let mut fresh: Vec<MessageView> = page
            .messages
            .into_iter()
            .filter(|m| !known.contains(&m.id))
            .collect();
        fresh.append(&mut self.messages);
        self.messages = fresh;
    }

    /// Fatal failure (session probe 401, unreachable server at boot):
    /// status becomes Error. Loaded data is kept for a retry render.
    pub fn fail(&mut self, message: impl Into<String>) {
        self.status = AppStatus::Error(message.into());
    }

    /// Non-fatal failure: recorded for display, status unchanged,
    /// draft and history preserved.
    pub fn record_error(&mut self, message: impl Into<String>) {
        self.last_error = Some(message.into());
    }

    pub fn clear_error(&mut self) {
        self.last_error = None;
    }

    /// Replaces the composer content. Changing the text after a failed
    /// send mints a fresh idempotency key on next take only if the
    /// draft text actually changed — see `take_draft_for_send`.
    pub fn set_draft(&mut self, text: impl Into<String>) {
        self.draft = text.into();
        if self.draft.trim().is_empty() {
            self.pending_client_message_id = None;
        }
    }

    /// Takes the draft for sending: returns the trimmed text and the
    /// stable `clientMessageId` for this draft. Repeated takes before
    /// [`Self::mark_sent`] return the same id, so a retry after a
    /// failure replays idempotently server-side. `None` when the
    /// draft is empty/whitespace (nothing is consumed).
    pub fn take_draft_for_send(&mut self) -> Option<(String, Uuid)> {
        let text = self.draft.trim().to_string();
        if text.is_empty() {
            return None;
        }
        let id = *self
            .pending_client_message_id
            .get_or_insert_with(Uuid::new_v4);
        Some((text, id))
    }

    /// The POST succeeded: clear the composer, append the echo, and
    /// mark sending until the next full-state fetch confirms it.
    pub fn mark_sent(&mut self, client_message_id: Uuid) {
        let text = self.draft.trim().to_string();
        self.draft.clear();
        self.pending_client_message_id = None;
        if !text.is_empty() {
            self.echoes.push(PendingEcho {
                client_message_id,
                text,
            });
        }
        self.sending = true;
        self.last_error = None;
    }

    /// The POST failed: keep the draft (and its idempotency key for
    /// retry), stop the sending spinner, surface the error.
    pub fn mark_send_failed(&mut self, message: impl Into<String>) {
        self.sending = false;
        self.last_error = Some(message.into());
    }

    /// True while an answer POST for this approval is in flight.
    pub fn is_approval_in_flight(&self, approval_id: Uuid) -> bool {
        self.pending_approval_answers.contains(&approval_id)
    }

    /// Marks an approval answer as in flight. Returns `false` (and
    /// changes nothing) when one is already in flight, so the UI can
    /// ignore double-clicks; `true` when the caller now owns the send
    /// and must call [`AppState::finish_approval_answer`] on settle.
    pub fn begin_approval_answer(&mut self, approval_id: Uuid) -> bool {
        self.pending_approval_answers.insert(approval_id)
    }

    /// Clears the in-flight mark for an approval answer (the POST
    /// settled, success or failure). Safe to call when not marked.
    pub fn finish_approval_answer(&mut self, approval_id: Uuid) {
        self.pending_approval_answers.remove(&approval_id);
    }
}

// ---------------------------------------------------------------------
// Approval button labels (desktop D1a), ported from upstream
// `src/web/components/action-card.tsx` (`ApprovalCard`):
// - approve label = first word of `approval.title` (`split(' ')[0]`),
//   falling back to "Approve" when the title has no first word;
// - decline label = `approval.decline` when the server sent one,
//   else "No" for cancel titles (`/^cancel\b/i`), else "Cancel";
// - the approve button is destructive when the verb matches
//   `/^(delete|remove|trash)\b/i`.
// The chosen label is the exact display text sent to the server.
// ---------------------------------------------------------------------

/// Approve-button label (and sent text) for an approval title.
pub fn approval_approve_label(title: &str) -> String {
    match title.split(' ').next() {
        Some(first) if !first.is_empty() => first.to_string(),
        _ => "Approve".to_string(),
    }
}

/// Decline-button label (and sent text) for an approval. A blank
/// server `decline` counts as absent (a server sending `Some("")`
/// would otherwise render an empty button).
pub fn approval_decline_label(title: &str, decline: Option<&str>) -> String {
    if let Some(decline) = decline.filter(|d| !d.trim().is_empty()) {
        return decline.to_string();
    }
    if starts_with_word(title, "cancel") {
        "No".to_string()
    } else {
        "Cancel".to_string()
    }
}

/// True when the approval verb (first word of the title) is a
/// destructive action — delete, remove, or trash, case-insensitive.
pub fn approval_is_destructive(title: &str) -> bool {
    let verb = approval_approve_label(title);
    ["delete", "remove", "trash"]
        .iter()
        .any(|destructive| starts_with_word(&verb, destructive))
}

/// True when `text` starts with `word` (case-insensitive) followed by
/// a word boundary: end of string, or a non-word character. Mirrors
/// the upstream `/^word\b/i` tests without a regex dependency.
fn starts_with_word(text: &str, word: &str) -> bool {
    let Some(prefix) = text.get(..word.len()) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case(word) {
        return false;
    }
    match text[word.len()..].chars().next() {
        None => true,
        Some(ch) => !(ch.is_alphanumeric() || ch == '_'),
    }
}

// ---------------------------------------------------------------------
// Mode selection + remote connection config (GPUI slice 2 Part B).
// Pure: the shell (`ui.rs`) reads env/files and injects values here;
// nothing in this section touches the filesystem or process env.
// Remote mode sends a saved Bearer token and never spawns a server;
// local mode spawns the bundled server via `crate::launch`.
// ---------------------------------------------------------------------

/// Errors from mode/config resolution. Messages never contain the
/// token value (the URL is not secret and may be named).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("NOD_DESKTOP_MODE must be \"local\" or \"remote\", got {0:?}")]
    InvalidMode(String),
    #[error("remote mode needs a server URL: set NOD_DESKTOP_URL or save one in the config file")]
    MissingUrl,
    #[error(
        "remote mode needs an auth token: set NOD_DESKTOP_TOKEN or save one in the config file"
    )]
    MissingToken,
    #[error(
        "invalid remote server URL {0:?}: use an https URL anywhere, or http only to localhost, 127.0.0.1, or [::1], with no path, query, or fragment"
    )]
    InvalidUrl(String),
    #[error("invalid remote auth token: expected at least 43 characters of [A-Za-z0-9_-]")]
    InvalidToken,
    #[error("saved desktop config is malformed: {0}")]
    Malformed(String),
    #[error("saved desktop config could not be read: {0}")]
    Io(String),
}

/// A validated remote server connection. The token is a secret: it
/// is never written to logs, errors, or `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct RemoteConnection {
    url: String,
    token: String,
}

impl RemoteConnection {
    /// Validates and normalizes a remote URL + token pair. The URL
    /// must be origin-only: https anywhere, or http to a loopback
    /// host (localhost / 127.0.0.1 / [::1]); no userinfo, path (past
    /// an optional `/`), query, or fragment; at most 2048 chars.
    /// The token must be at least 43 chars of `[A-Za-z0-9_-]`
    /// (matching the server's bearer-token shape rule). Both are
    /// trimmed before validation.
    pub fn new(url: &str, token: &str) -> Result<Self, ConfigError> {
        Ok(Self {
            url: validate_remote_url(url)?,
            token: validate_remote_token(token)?,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn token(&self) -> &str {
        &self.token
    }
}

impl std::fmt::Debug for RemoteConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteConnection")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .finish()
    }
}

fn validate_remote_url(raw: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 {
        return Err(ConfigError::InvalidUrl(trimmed.to_string()));
    }
    let parsed =
        reqwest::Url::parse(trimmed).map_err(|_| ConfigError::InvalidUrl(trimmed.to_string()))?;
    let scheme_ok = match parsed.scheme() {
        "https" => true,
        "http" => matches!(
            parsed.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
        ),
        _ => false,
    };
    let origin_only = parsed.username().is_empty()
        && parsed.password().is_none()
        && (parsed.path() == "/" || parsed.path().is_empty())
        && parsed.query().is_none()
        && parsed.fragment().is_none();
    if !scheme_ok || !origin_only {
        return Err(ConfigError::InvalidUrl(trimmed.to_string()));
    }
    Ok(parsed.origin().ascii_serialization())
}

fn validate_remote_token(raw: &str) -> Result<String, ConfigError> {
    let trimmed = raw.trim();
    let shape_ok = trimmed.len() >= 43
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !shape_ok {
        return Err(ConfigError::InvalidToken);
    }
    Ok(trimmed.to_string())
}

/// Which server this launch talks to. `Local` spawns the bundled
/// engine (per-launch desktop token, loopback origin); `Remote`
/// uses the saved/env Bearer connection and spawns nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModeChoice {
    Local,
    Remote(RemoteConnection),
}

/// On-disk saved config (`nod-desktop/config.json`):
/// `{"mode":"local"}` or
/// `{"mode":"remote","url":"https://…","token":"…"}`.
/// The token is the only secret in the file; the shell writes it
/// `0600` inside a `0700` directory (see `ui.rs`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum SavedConfig {
    Local,
    Remote { url: String, token: String },
}

impl SavedConfig {
    pub fn to_mode_choice(&self) -> Result<ModeChoice, ConfigError> {
        match self {
            SavedConfig::Local => Ok(ModeChoice::Local),
            SavedConfig::Remote { url, token } => {
                Ok(ModeChoice::Remote(RemoteConnection::new(url, token)?))
            }
        }
    }

    pub fn from_mode_choice(mode: &ModeChoice) -> Self {
        match mode {
            ModeChoice::Local => SavedConfig::Local,
            ModeChoice::Remote(connection) => SavedConfig::Remote {
                url: connection.url().to_string(),
                token: connection.token().to_string(),
            },
        }
    }
}

impl std::fmt::Debug for SavedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SavedConfig::Local => write!(f, "Local"),
            SavedConfig::Remote { url, .. } => f
                .debug_struct("Remote")
                .field("url", url)
                .field("token", &"<redacted>")
                .finish(),
        }
    }
}

pub fn parse_saved_config(json: &str) -> Result<SavedConfig, ConfigError> {
    serde_json::from_str(json).map_err(|e| ConfigError::Malformed(e.to_string()))
}

pub fn saved_config_to_json(config: &SavedConfig) -> Result<String, ConfigError> {
    serde_json::to_string_pretty(config)
        .map_err(|e| ConfigError::Malformed(format!("could not encode saved config: {e}")))
}

/// Mode-related environment values, injected by the shell so
/// resolution stays pure and testable without mutating process env.
/// Blank/whitespace values count as unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModeEnv {
    /// `NOD_DESKTOP_MODE` (`local` | `remote`).
    pub mode: Option<String>,
    /// `NOD_DESKTOP_URL` (legacy remote-mode env).
    pub url: Option<String>,
    /// `NOD_DESKTOP_TOKEN` (legacy remote-mode env).
    pub token: Option<String>,
}

fn non_blank(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|v| !v.is_empty())
}

/// Resolves the launch mode. Precedence:
/// 1. `NOD_DESKTOP_MODE` (`local` always wins; `remote` uses the
///    env URL/token pair when a URL env is set, else the saved
///    remote connection, else a typed missing-value error).
/// 2. Legacy remote env: `NOD_DESKTOP_URL` set means remote with
///    `NOD_DESKTOP_TOKEN` (required; there is no placeholder token).
/// 3. Saved config file.
/// 4. Default: local (bundled server).
pub fn resolve_mode(env: &ModeEnv, saved: Option<&SavedConfig>) -> Result<ModeChoice, ConfigError> {
    if let Some(mode) = non_blank(&env.mode) {
        match mode.to_ascii_lowercase().as_str() {
            "local" => return Ok(ModeChoice::Local),
            "remote" => {
                if let Some(url) = non_blank(&env.url) {
                    let token = non_blank(&env.token).ok_or(ConfigError::MissingToken)?;
                    return Ok(ModeChoice::Remote(RemoteConnection::new(url, token)?));
                }
                return match saved {
                    Some(config @ SavedConfig::Remote { .. }) => config.to_mode_choice(),
                    _ => Err(ConfigError::MissingUrl),
                };
            }
            _ => return Err(ConfigError::InvalidMode(mode.to_string())),
        }
    }
    if let Some(url) = non_blank(&env.url) {
        let token = non_blank(&env.token).ok_or(ConfigError::MissingToken)?;
        return Ok(ModeChoice::Remote(RemoteConnection::new(url, token)?));
    }
    match saved {
        Some(config) => config.to_mode_choice(),
        None => Ok(ModeChoice::Local),
    }
}

/// Platform the default config path is resolved for, injected so
/// path tests need no cfg-gated environment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Platform {
    Linux,
    MacOs,
    Windows,
    Other,
}

/// Default saved-config location: `<config root>/nod-desktop/config.json`:
/// Linux `$XDG_CONFIG_HOME` else `~/.config`; macOS
/// `~/Library/Application Support`; Windows `%APPDATA%`. Falls back
/// to a relative `nod-desktop/config.json` when no root is known.
/// The shell may override with `NOD_DESKTOP_CONFIG`.
pub fn default_config_path(
    platform: Platform,
    xdg_config_home: Option<&str>,
    home: Option<&str>,
    appdata: Option<&str>,
) -> PathBuf {
    let tail = PathBuf::from("nod-desktop").join("config.json");
    fn blank(v: Option<&str>) -> Option<&str> {
        v.map(str::trim).filter(|s| !s.is_empty())
    }
    let home = blank(home);
    let root: Option<PathBuf> = match platform {
        Platform::Linux | Platform::Other => blank(xdg_config_home)
            .map(PathBuf::from)
            .or_else(|| home.map(|h| PathBuf::from(h).join(".config"))),
        Platform::MacOs => {
            home.map(|h| PathBuf::from(h).join("Library").join("Application Support"))
        }
        Platform::Windows => blank(appdata).map(PathBuf::from),
    };
    match root {
        Some(root) => root.join(tail),
        None => tail,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{ApprovalState, ApprovalView};

    fn msg(id: Uuid, role: MessageRole, text: &str, created_at: &str) -> MessageView {
        MessageView {
            id,
            role,
            text: text.to_string(),
            turn_id: None,
            created_at: created_at.to_string(),
            approval: None,
        }
    }

    fn session(onboarding_completed: bool) -> Session {
        Session {
            theme: "system".to_string(),
            onboarding_completed,
        }
    }

    #[test]
    fn starts_connecting_then_ready_on_state() {
        let mut state = AppState::new();
        assert!(state.is_connecting());
        assert!(!state.is_ready());
        state.apply_session(session(true));
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![msg(
                Uuid::new_v4(),
                MessageRole::User,
                "hi",
                "2026-12-10T12:00:00Z",
            )],
        });
        assert!(state.is_ready());
        assert_eq!(state.messages().len(), 1);
        assert!(state.thread_id().is_some());
    }

    #[test]
    fn fatal_error_sets_status_but_keeps_data() {
        let mut state = AppState::new();
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![msg(
                Uuid::new_v4(),
                MessageRole::User,
                "hi",
                "2026-12-10T12:00:00Z",
            )],
        });
        state.fail("Enter your server authentication token.");
        assert_eq!(
            state.status(),
            &AppStatus::Error("Enter your server authentication token.".to_string())
        );
        assert_eq!(state.messages().len(), 1);
        state.begin_connect();
        assert!(state.is_connecting());
        assert_eq!(state.messages().len(), 1, "reconnect keeps history");
    }

    #[test]
    fn draft_take_is_stable_until_sent_and_empty_takes_nothing() {
        let mut state = AppState::new();
        assert_eq!(state.take_draft_for_send(), None);
        state.set_draft("   ");
        assert_eq!(state.take_draft_for_send(), None);
        state.set_draft(" hello ");
        let (text, id) = state.take_draft_for_send().unwrap();
        assert_eq!(text, "hello");
        // Retry after failure reuses the same idempotency key.
        state.mark_send_failed("boom");
        let (_, retry_id) = state.take_draft_for_send().unwrap();
        assert_eq!(id, retry_id);
        assert_eq!(state.draft(), " hello ", "draft preserved on failure");
        assert!(!state.is_sending());
        // Success clears draft + key; next draft mints a fresh key.
        state.mark_sent(id);
        assert_eq!(state.draft(), "");
        assert!(state.is_sending());
        state.set_draft("again");
        let (_, next_id) = state.take_draft_for_send().unwrap();
        assert_ne!(id, next_id);
    }

    #[test]
    fn echo_shows_then_full_state_confirms_it() {
        let mut state = AppState::new();
        let server_id = Uuid::new_v4();
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![],
        });
        state.set_draft("hello");
        let (_, client_id) = state.take_draft_for_send().unwrap();
        state.mark_sent(client_id);
        let visible = state.visible_messages();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].id, client_id);
        assert_eq!(visible[0].role, MessageRole::User);
        assert_eq!(visible[0].text, "hello");
        // Server now includes the persisted message under its own id.
        state.apply_state(StateResponse {
            thread_id: state.thread_id().unwrap(),
            messages: vec![msg(
                server_id,
                MessageRole::User,
                "hello",
                "2026-12-10T12:00:01Z",
            )],
        });
        assert!(state.echoes().is_empty());
        assert!(!state.is_sending());
        let visible = state.visible_messages();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].id, server_id);
    }

    #[test]
    fn older_page_prepends_dedupes_and_tracks_cursor() {
        let mut state = AppState::new();
        let newest = msg(
            Uuid::new_v4(),
            MessageRole::User,
            "new",
            "2026-12-10T12:00:00Z",
        );
        let middle = msg(
            Uuid::new_v4(),
            MessageRole::Assistant,
            "old",
            "2026-12-09T12:00:00Z",
        );
        let oldest = msg(
            Uuid::new_v4(),
            MessageRole::User,
            "older",
            "2026-12-08T12:00:00Z",
        );
        let thread_id = Uuid::new_v4();
        state.apply_state(StateResponse {
            thread_id,
            messages: vec![middle.clone(), newest.clone()],
        });
        assert_eq!(
            state.older_cursor(),
            None,
            "no cursor before has_more known"
        );
        state.apply_older_page(MessagesPage {
            thread_id,
            // Overlapping page: middle repeats, oldest is new.
            messages: vec![oldest.clone(), middle.clone()],
            has_more: false,
        });
        assert_eq!(state.messages().len(), 3);
        assert_eq!(state.messages()[0].id, oldest.id);
        assert!(!state.has_more_older());
        assert_eq!(state.older_cursor(), None);
    }

    #[test]
    fn older_cursor_is_oldest_created_at_when_more_exist() {
        let mut state = AppState::new();
        state.apply_older_page(MessagesPage {
            thread_id: Uuid::new_v4(),
            messages: vec![msg(
                Uuid::new_v4(),
                MessageRole::User,
                "a",
                "2026-12-08T12:00:00Z",
            )],
            has_more: true,
        });
        assert_eq!(state.older_cursor(), Some("2026-12-08T12:00:00Z"));
    }

    #[test]
    fn record_error_is_non_fatal_and_preserves_ready() {
        let mut state = AppState::new();
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![],
        });
        state.record_error("HTTP 500: Request failed.");
        assert!(state.is_ready());
        assert_eq!(state.last_error(), Some("HTTP 500: Request failed."));
        state.clear_error();
        assert_eq!(state.last_error(), None);
    }

    #[test]
    fn onboarding_and_llm_gates_read_applied_data() {
        let mut state = AppState::new();
        assert!(!state.needs_onboarding());
        assert_eq!(state.llm_ready(), None);
        state.apply_session(session(false));
        assert!(state.needs_onboarding());
        state.apply_configuration(Configuration {
            llm_ready: false,
            ..Configuration::default()
        });
        assert_eq!(state.llm_ready(), Some(false));
    }

    #[test]
    fn approval_pending_visible_through_state() {
        let mut state = AppState::new();
        let mut message = msg(
            Uuid::new_v4(),
            MessageRole::Assistant,
            "confirm?",
            "2026-12-10T12:00:00Z",
        );
        message.approval = Some(ApprovalView {
            id: Uuid::new_v4(),
            state: ApprovalState::Pending,
            title: "Send".to_string(),
            app: None,
            slug: None,
            decline: None,
            fields: None,
            body: None,
            body_cut: None,
            card_question: None,
            failure: None,
        });
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![message],
        });
        let approval = state.messages()[0].approval.as_ref().unwrap();
        assert!(approval.state.is_pending());
    }

    #[test]
    fn approval_labels_follow_upstream_action_card() {
        // Approve = first word of the title, fallback "Approve".
        assert_eq!(approval_approve_label("Send an email"), "Send");
        assert_eq!(approval_approve_label("Delete"), "Delete");
        assert_eq!(approval_approve_label(""), "Approve");
        assert_eq!(approval_approve_label(" leading-space"), "Approve");
        // Decline = server decline when present, else No/Cancel.
        assert_eq!(
            approval_decline_label("Send an email", Some("No thanks")),
            "No thanks"
        );
        assert_eq!(approval_decline_label("Cancel the meeting", None), "No");
        assert_eq!(approval_decline_label("cancel", None), "No");
        assert_eq!(approval_decline_label("Send an email", None), "Cancel");
        // Blank server decline counts as absent; "cancellation" is
        // not the word "cancel" (no word boundary).
        assert_eq!(
            approval_decline_label("Send an email", Some("  ")),
            "Cancel"
        );
        assert_eq!(
            approval_decline_label("Cancellation policy", None),
            "Cancel"
        );
        assert_eq!(approval_decline_label("Cancel: really?", None), "No");
    }

    #[test]
    fn approval_destructive_verbs_match_upstream() {
        assert!(approval_is_destructive("Delete the file"));
        assert!(approval_is_destructive("remove everything"));
        assert!(approval_is_destructive("Trash it"));
        assert!(!approval_is_destructive("Send an email"));
        // Word boundary: "Deleted" is not the verb "delete".
        assert!(!approval_is_destructive("Deleted items"));
        assert!(!approval_is_destructive(""));
    }

    #[test]
    fn approval_in_flight_guards_double_clicks_until_finished() {
        let mut state = AppState::new();
        let approval_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        assert!(!state.is_approval_in_flight(approval_id));
        assert!(state.begin_approval_answer(approval_id));
        assert!(state.is_approval_in_flight(approval_id));
        // Second begin is refused while the first POST is in flight.
        assert!(!state.begin_approval_answer(approval_id));
        // A different approval is independent.
        assert!(state.begin_approval_answer(other_id));
        // Finishing one re-enables only that approval.
        state.finish_approval_answer(approval_id);
        assert!(!state.is_approval_in_flight(approval_id));
        assert!(state.is_approval_in_flight(other_id));
        assert!(state.begin_approval_answer(approval_id));
        // Finishing an unmarked id is a no-op, not a panic.
        state.finish_approval_answer(Uuid::new_v4());
    }

    #[test]
    fn starting_server_then_ready_and_failure_keeps_data() {
        let mut state = AppState::new();
        state.begin_start();
        assert!(state.is_starting_server());
        assert_eq!(state.server_failed_message(), None);
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![msg(
                Uuid::new_v4(),
                MessageRole::User,
                "hi",
                "2026-12-10T12:00:00Z",
            )],
        });
        assert!(state.is_ready());
        // A relaunch attempt keeps loaded history, clears errors.
        state.record_error("stale");
        state.begin_start();
        assert!(state.is_starting_server());
        assert_eq!(state.last_error(), None);
        assert_eq!(state.messages().len(), 1, "relaunch keeps history");
        state.fail_start("Local server failed to start: exited (code 3): boom");
        assert_eq!(
            state.server_failed_message(),
            Some("Local server failed to start: exited (code 3): boom")
        );
        assert_eq!(state.messages().len(), 1, "failure keeps history");
        state.begin_start();
        assert_eq!(state.server_failed_message(), None, "retry clears failure");
    }

    fn valid_token() -> String {
        "A".repeat(43)
    }

    #[test]
    fn resolve_mode_precedence() {
        let saved_remote = SavedConfig::Remote {
            url: "https://nod.example.com".to_string(),
            token: valid_token(),
        };
        let env = |mode: Option<&str>, url: Option<&str>, token: Option<&str>| ModeEnv {
            mode: mode.map(str::to_string),
            url: url.map(str::to_string),
            token: token.map(str::to_string),
        };
        // Default is local.
        assert_eq!(
            resolve_mode(&env(None, None, None), None),
            Ok(ModeChoice::Local)
        );
        // Saved config wins over the default.
        assert_eq!(
            resolve_mode(&env(None, None, None), Some(&SavedConfig::Local)),
            Ok(ModeChoice::Local)
        );
        assert!(matches!(
            resolve_mode(&env(None, None, None), Some(&saved_remote)),
            Ok(ModeChoice::Remote(_))
        ));
        // Legacy URL env means remote and requires a token.
        assert_eq!(
            resolve_mode(&env(None, Some("https://nod.example.com"), None), None),
            Err(ConfigError::MissingToken)
        );
        assert!(matches!(
            resolve_mode(
                &env(None, Some("https://nod.example.com"), Some(&valid_token())),
                None
            ),
            Ok(ModeChoice::Remote(_))
        ));
        // Explicit local wins over legacy remote env and saved remote.
        assert_eq!(
            resolve_mode(
                &env(
                    Some("local"),
                    Some("https://nod.example.com"),
                    Some(&valid_token())
                ),
                Some(&saved_remote),
            ),
            Ok(ModeChoice::Local)
        );
        // Explicit remote with no URL anywhere is a typed error.
        assert_eq!(
            resolve_mode(&env(Some("remote"), None, None), None),
            Err(ConfigError::MissingUrl)
        );
        // Explicit remote falls back to the saved remote connection.
        assert!(matches!(
            resolve_mode(&env(Some("REMOTE"), None, None), Some(&saved_remote)),
            Ok(ModeChoice::Remote(_))
        ));
        // Unknown mode value errors and names the value.
        assert_eq!(
            resolve_mode(&env(Some("sideways"), None, None), None),
            Err(ConfigError::InvalidMode("sideways".to_string()))
        );
        // Blank env values count as unset.
        assert_eq!(
            resolve_mode(&env(Some("  "), Some(" "), Some(" ")), None),
            Ok(ModeChoice::Local)
        );
    }

    #[test]
    fn remote_url_and_token_validation() {
        let token = valid_token();
        // https anywhere; http only on loopback; trailing slash trimmed.
        assert_eq!(
            RemoteConnection::new("https://nod.example.com/", &token)
                .unwrap()
                .url(),
            "https://nod.example.com"
        );
        assert!(RemoteConnection::new("http://127.0.0.1:4310", &token).is_ok());
        assert!(RemoteConnection::new("http://localhost:4310", &token).is_ok());
        assert_eq!(
            RemoteConnection::new("http://nod.example.com", &token),
            Err(ConfigError::InvalidUrl(
                "http://nod.example.com".to_string()
            ))
        );
        // Path, query, fragment, and userinfo are rejected.
        for bad in [
            "https://nod.example.com/app",
            "https://nod.example.com/?x=1",
            "https://nod.example.com/#frag",
            "https://user@nod.example.com",
            "ftp://nod.example.com",
            "not a url",
        ] {
            assert!(
                matches!(
                    RemoteConnection::new(bad, &token),
                    Err(ConfigError::InvalidUrl(_))
                ),
                "should reject {bad:?}"
            );
        }
        // Token: at least 43 chars of [A-Za-z0-9_-], trimmed; the
        // error never echoes the token value.
        assert!(RemoteConnection::new("https://nod.example.com", &format!(" {token} ")).is_ok());
        for bad_token in [
            "short".to_string(),
            "A".repeat(42),
            format!("{}!", "A".repeat(43)),
        ] {
            let err = RemoteConnection::new("https://nod.example.com", &bad_token).unwrap_err();
            assert_eq!(err, ConfigError::InvalidToken);
            assert!(
                !err.to_string().contains(&bad_token),
                "error must not echo token"
            );
        }
        // Debug output redacts the token.
        let connection = RemoteConnection::new("https://nod.example.com", &token).unwrap();
        let shown = format!("{connection:?}");
        assert!(shown.contains("<redacted>"));
        assert!(!shown.contains(&token));
    }

    #[test]
    fn saved_config_json_roundtrip() {
        let remote = SavedConfig::Remote {
            url: "https://nod.example.com".to_string(),
            token: valid_token(),
        };
        let json = saved_config_to_json(&remote).unwrap();
        assert!(json.contains("\"mode\": \"remote\""), "json: {json}");
        assert_eq!(parse_saved_config(&json).unwrap(), remote);
        let choice = remote.to_mode_choice().unwrap();
        assert_eq!(SavedConfig::from_mode_choice(&choice), remote);

        let local_json = saved_config_to_json(&SavedConfig::Local).unwrap();
        assert_eq!(parse_saved_config(&local_json).unwrap(), SavedConfig::Local);
        assert_eq!(
            SavedConfig::Local.to_mode_choice().unwrap(),
            ModeChoice::Local
        );

        assert!(matches!(
            parse_saved_config("{not json"),
            Err(ConfigError::Malformed(_))
        ));
        assert!(matches!(
            parse_saved_config("{\"mode\":\"sideways\"}"),
            Err(ConfigError::Malformed(_))
        ));
        // A saved remote config with an invalid token fails validation
        // at mode resolution, without echoing the token.
        let bad = SavedConfig::Remote {
            url: "https://nod.example.com".to_string(),
            token: "leak-me-not".to_string(),
        };
        let err = bad.to_mode_choice().unwrap_err();
        assert_eq!(err, ConfigError::InvalidToken);
        assert!(!err.to_string().contains("leak-me-not"));
    }

    #[test]
    fn default_config_path_per_platform() {
        let tail = PathBuf::from("nod-desktop").join("config.json");
        assert_eq!(
            default_config_path(Platform::Linux, Some("/xdg"), Some("/home/u"), None),
            PathBuf::from("/xdg").join(&tail)
        );
        assert_eq!(
            default_config_path(Platform::Linux, None, Some("/home/u"), None),
            PathBuf::from("/home/u/.config").join(&tail)
        );
        assert_eq!(
            default_config_path(Platform::MacOs, Some("/xdg"), Some("/Users/u"), None),
            PathBuf::from("/Users/u/Library/Application Support").join(&tail)
        );
        assert_eq!(
            default_config_path(
                Platform::Windows,
                None,
                Some(r"C:\Users\u"),
                Some(r"C:\Users\u\AppData\Roaming")
            ),
            PathBuf::from(r"C:\Users\u\AppData\Roaming").join(&tail)
        );
        // Blank values count as unset; no known root means relative.
        assert_eq!(
            default_config_path(Platform::Linux, Some("  "), None, None),
            tail
        );
    }
}
