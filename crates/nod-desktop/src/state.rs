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
//! The POST attempt controls send admission. State refreshes reconcile
//! successful sends by their server message IDs, independent of POST timing.

use std::path::PathBuf;

use nod_shared::Configuration;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::client::{
    MessageRole, MessageView, MessagesPage, Session, StateResponse, SubmitOutcome,
};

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
    thread_id: Uuid,
    pub message_id: Uuid,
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
    /// Monotonically incremented whenever `draft` changes, so an in-flight
    /// send settling later never clears newer composer edits (F17).
    draft_revision: u64,
    /// Idempotency key for the current draft send. Generated lazily on
    /// first take, reused on retry, cleared when the draft edits or clears.
    pending_client_message_id: Option<Uuid>,
    /// Identity of the in-flight POST, distinct from the draft's retry key.
    pending_send: Option<Uuid>,
    /// Approval ids with an answer POST in flight (desktop D1a).
    /// Guards against double-clicks sending the same approval twice;
    /// entries are removed by [`AppState::finish_approval_answer`]
    /// when the POST settles (success or failure), never by state
    /// application, so a racing refresh cannot re-enable the buttons
    /// mid-flight.
    pending_approval_answers: std::collections::HashSet<Uuid>,
    /// Last non-fatal error (send/refetch failure) for display.
    last_error: Option<String>,
    /// Message a `nod://open…` deeplink (or second-instance IPC
    /// request, desktop D15) asked the window to show. The GPUI
    /// render consumes it as a highlight anchor; pixel scrolling
    /// to the anchored message is a named manual-smoke remainder
    /// (the message list has no scroll-offset handle yet).
    scroll_target: Option<Uuid>,
    /// Whether the desktop window currently holds keyboard focus
    /// (desktop D6 foreground suppression). Updated by the view
    /// from the compose field's focus each render — an interim
    /// proxy until GPUI window-focus events are wired (named
    /// remainder in `ui.rs`).
    window_focused: bool,
}

/// Immutable snapshot of one taken outgoing draft bound to its revision (F17).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingDraft {
    pub text: String,
    pub client_message_id: Uuid,
    revision: u64,
    attempt_id: Uuid,
}

fn message_key(message: &MessageView) -> Option<((i64, u32), Uuid)> {
    Some((timestamp_key(&message.created_at)?, message.id))
}

/// Compare the RFC3339 instants returned by PostgreSQL, including fractional
/// seconds and offsets. Keep the original spelling for the server cursor.
fn timestamp_key(timestamp: &str) -> Option<(i64, u32)> {
    let (date, time) = timestamp.split_once(['T', 't'])?;
    let (year, month_day) = date.split_once('-')?;
    let (month, day) = month_day.split_once('-')?;
    let year: i64 = year.parse().ok()?;
    let month: usize = month.parse().ok()?;
    let day: i64 = day.parse().ok()?;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let months = [
        31,
        28 + i64::from(leap),
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let month_index = month.checked_sub(1)?;
    if !(1..=9999).contains(&year) || !(1..=*months.get(month_index)?).contains(&day) {
        return None;
    }
    let previous_year = year - 1;
    let ordinal = 365 * previous_year + previous_year / 4 - previous_year / 100
        + previous_year / 400
        + months[..month_index].iter().sum::<i64>()
        + day;

    let (wall_time, offset) = if let Some(utc) = time.strip_suffix(['Z', 'z']) {
        (utc, 0)
    } else {
        let (wall_time, zone) = time.split_at(time.find(['+', '-'])?);
        let (hours, minutes) = zone[1..].split_once(':')?;
        let sign = if zone.starts_with('-') { -1 } else { 1 };
        (
            wall_time,
            sign * (60 * clock_part(hours, 23)? + clock_part(minutes, 59)?),
        )
    };
    let (hours, min_sec) = wall_time.split_once(':')?;
    let (minutes, sec_frac) = min_sec.split_once(':')?;
    let (seconds, fraction) = sec_frac.split_once('.').unwrap_or((sec_frac, ""));
    let nanos = if fraction.is_empty() {
        0
    } else {
        let padding = 9_u32.checked_sub(u32::try_from(fraction.len()).ok()?)?;
        fraction.parse::<u32>().ok()? * 10_u32.pow(padding)
    };
    let minutes = ordinal * 1440 + 60 * clock_part(hours, 23)? + clock_part(minutes, 59)?;
    Some(((minutes - offset) * 60 + clock_part(seconds, 59)?, nanos))
}

fn clock_part(part: &str, max: i64) -> Option<i64> {
    let number = part.parse().ok()?;
    (part.len() == 2 && (0..=max).contains(&number)).then_some(number)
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
            draft_revision: 0,
            pending_client_message_id: None,
            pending_send: None,
            pending_approval_answers: std::collections::HashSet::new(),
            last_error: None,
            scroll_target: None,
            window_focused: false,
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
            .is_some_and(|s| !s.settings.onboarding_completed)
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

    #[cfg(test)]
    pub fn echoes(&self) -> &[PendingEcho] {
        &self.echoes
    }

    /// What the chat should render: confirmed messages followed by
    /// unconfirmed echoes (synthetic user messages without a timestamp).
    pub fn visible_messages(&self) -> Vec<MessageView> {
        let mut visible = self.messages.clone();
        for echo in self
            .echoes
            .iter()
            .filter(|e| Some(e.thread_id) == self.thread_id)
        {
            visible.push(MessageView {
                id: echo.message_id,
                role: MessageRole::User,
                text: echo.text.clone(),
                display_text: None,
                reply_to_message_id: None,
                presentation: None,
                turn_id: None,
                created_at: String::new(),
                approval: None,
                attachments: Vec::new(),
            });
        }
        visible
    }

    pub fn has_more_older(&self) -> bool {
        self.has_more_older
    }

    /// Cursor for the next older-page fetch: `<createdAt>|<id>` of the
    /// oldest confirmed message, if any older history is known to exist.
    pub fn older_cursor(&self) -> Option<String> {
        if self.has_more_older {
            self.messages
                .first()
                .map(|m| format!("{}|{}", m.created_at, m.id))
        } else {
            None
        }
    }

    pub fn draft(&self) -> &str {
        &self.draft
    }

    pub fn is_sending(&self) -> bool {
        self.pending_send.is_some()
    }

    pub fn is_awaiting_send_confirmation(&self) -> bool {
        self.echoes
            .iter()
            .any(|echo| Some(echo.thread_id) == self.thread_id)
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

    /// Applies a full `GET /api/state` response: adopts the thread id,
    /// preserves older pages for the same thread, reconciles echoes, and
    /// marks the app Ready.
    pub fn apply_state(&mut self, mut state: StateResponse) {
        let incoming_start = state.messages.first().and_then(message_key);
        let incoming_ids: std::collections::HashSet<Uuid> =
            state.messages.iter().map(|m| m.id).collect();
        // A disjoint window must page from its own boundary to recover the gap.
        let covered_start = incoming_start.filter(|_| {
            self.thread_id == Some(state.thread_id)
                && state.has_more
                && self
                    .messages
                    .iter()
                    .rev()
                    .any(|m| incoming_ids.contains(&m.id))
        });
        self.thread_id = Some(state.thread_id);
        if let Some(start) = covered_start {
            self.messages.retain(|m| {
                !incoming_ids.contains(&m.id) && message_key(m).is_some_and(|key| key < start)
            });
            if self.messages.is_empty() {
                self.has_more_older = state.has_more;
            }
            self.messages.append(&mut state.messages);
        } else {
            self.messages = state.messages;
            self.has_more_older = state.has_more;
        }
        self.reconcile_echoes();
        self.last_error = None;
        self.status = AppStatus::Ready;
    }

    /// Prepends a page for the active thread and reconciles any echoes it confirms.
    pub fn apply_older_page(&mut self, page: MessagesPage) {
        if self.thread_id != Some(page.thread_id) {
            return;
        }
        self.has_more_older = page.has_more;
        let start = self.messages.first().and_then(message_key);
        let mut known: std::collections::HashSet<Uuid> =
            self.messages.iter().map(|m| m.id).collect();
        let mut fresh: Vec<MessageView> = page
            .messages
            .into_iter()
            .filter(|m| {
                start
                    .zip(message_key(m))
                    .is_some_and(|(start, key)| key < start)
                    && known.insert(m.id)
            })
            .collect();
        fresh.append(&mut self.messages);
        self.messages = fresh;
        self.reconcile_echoes();
    }

    fn reconcile_echoes(&mut self) {
        self.echoes.retain(|echo| {
            Some(echo.thread_id) == self.thread_id
                && !self.messages.iter().any(|m| m.id == echo.message_id)
        });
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

    /// Replaces the composer content. Any change increments
    /// `draft_revision` and clears `pending_client_message_id`, so a
    /// retry after editing mints a fresh idempotency key and in-flight
    /// sends never clobber newer text (F17).
    pub fn set_draft(&mut self, text: impl Into<String>) {
        let next = text.into();
        if next != self.draft {
            self.draft = next;
            self.draft_revision = self.draft_revision.wrapping_add(1);
            self.pending_client_message_id = None;
        }
    }

    /// Takes the draft for sending: returns an immutable [`OutgoingDraft`]
    /// snapshot bound to the current `draft_revision` and reserves a POST attempt.
    /// Returns `None` if already sending or empty/whitespace.
    pub fn take_draft_for_send(&mut self) -> Option<OutgoingDraft> {
        if self.is_sending() {
            return None;
        }
        let text = self.draft.trim().to_string();
        if text.is_empty() {
            return None;
        }
        let client_message_id = *self
            .pending_client_message_id
            .get_or_insert_with(Uuid::new_v4);
        let attempt_id = Uuid::new_v4();
        self.pending_send = Some(attempt_id);
        self.last_error = None;
        Some(OutgoingDraft {
            text,
            client_message_id,
            revision: self.draft_revision,
            attempt_id,
        })
    }

    /// Settles the matching POST and echoes its message if it is still absent.
    /// Returns whether to clear the composer, or `None` for a stale completion.
    pub fn mark_sent(&mut self, sent: &OutgoingDraft, outcome: SubmitOutcome) -> Option<bool> {
        if self.pending_send != Some(sent.attempt_id) {
            return None;
        }
        self.pending_send = None;
        if !self.messages.iter().any(|m| m.id == outcome.message_id) {
            self.echoes.push(PendingEcho {
                thread_id: outcome.thread_id,
                message_id: outcome.message_id,
                text: sent.text.clone(),
            });
        }
        self.last_error = None;
        if self.draft_revision == sent.revision {
            self.draft.clear();
            self.pending_client_message_id = None;
            Some(true)
        } else {
            Some(false)
        }
    }

    /// The POST failed: keep the draft (and its idempotency key for
    /// retry), stop the sending spinner, surface the error.
    pub fn mark_send_failed(&mut self, sent: &OutgoingDraft, message: impl Into<String>) {
        if self.pending_send == Some(sent.attempt_id) {
            self.pending_send = None;
            self.last_error = Some(message.into());
        }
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

    /// Anchors the pending `nod://open…` focus request (desktop
    /// D15) on a message id. The render highlights that message
    /// once and clears the anchor via
    /// [`AppState::take_scroll_target`].
    pub fn request_scroll_to(&mut self, message_id: Uuid) {
        self.scroll_target = Some(message_id);
    }

    pub fn scroll_target(&self) -> Option<Uuid> {
        self.scroll_target
    }

    /// Takes (and clears) the pending scroll/focus anchor.
    pub fn take_scroll_target(&mut self) -> Option<Uuid> {
        self.scroll_target.take()
    }

    pub fn set_window_focused(&mut self, focused: bool) {
        self.window_focused = focused;
    }

    pub fn window_focused(&self) -> bool {
        self.window_focused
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

// ---------------------------------------------------------------------
// Desktop preferences store (desktop D11), first-run setup machine
// (D5), notification preview/quiet hours (D6), deeplink + launch
// argv grammar (D15), artifact staging rules (D12), and the
// feedback draft (D14). All pure: the GPUI layer injects clock,
// paths, and file bytes; nothing here touches the filesystem,
// process env, or a display. Upstream shapes are ported from
// `desktop/main/{settings,notifications,app-links,artifact-files,
// feedback*}.mjs` in the local `~/projects/nod` checkout.
// ---------------------------------------------------------------------

fn default_theme_str() -> String {
    "system".to_string()
}

fn default_true() -> bool {
    true
}

fn default_quiet_start() -> String {
    "22:00".to_string()
}

fn default_quiet_end() -> String {
    "07:00".to_string()
}

fn default_zoom() -> f32 {
    1.0
}

/// Clamps a stored zoom factor into the upstream range 0.25–5
/// (`settings.mjs` zoomFactor). NaN falls back to 1.0.
pub fn clamped_zoom(zoom: f32) -> f32 {
    if zoom.is_nan() {
        1.0
    } else {
        zoom.clamp(0.25, 5.0)
    }
}

/// Screen size (logical pixels) the desktop UI's base sizes were
/// designed for: a 1080p display at platform scale 1.
pub const UI_REFERENCE_SIZE: (f32, f32) = (1920.0, 1080.0);
/// Largest automatic UI scale (an 8K display at platform scale 1).
pub const UI_AUTO_SCALE_MAX: f32 = 4.0;
/// Automatic scale moves in quarter steps so text stays on crisp,
/// predictable sizes instead of tracking odd resolutions exactly.
pub const UI_AUTO_SCALE_STEP: f32 = 0.25;
/// GPUI's default rem: every `text_sm()`, `p_2()` etc. derives
/// from it, so scaling the rem scales the whole UI.
pub const UI_BASE_REM_PX: f32 = 16.0;
/// Window size at scale 1, before the screen-share rule applies.
pub const UI_BASE_WINDOW: (f32, f32) = (1100.0, 720.0);
/// Share of the screen a new window takes (width, height).
pub const UI_WINDOW_SCREEN_SHARE: (f32, f32) = (0.7, 0.8);
/// A new window never covers more than this share of the screen.
pub const UI_WINDOW_SCREEN_MAX: f32 = 0.95;

/// Automatic UI scale for a display whose size GPUI reports in
/// logical pixels. When the OS already scales (a 4K screen at 200 %
/// reports 1920x1080 logical), this stays 1; when it does not (WSLg
/// and many X11 setups report a 4K screen as 3840x2160 at scale 1),
/// it scales text and layout up so they keep their 1080p size. The
/// smaller of the two axis ratios wins (ultrawide screens do not get
/// taller text), floored to [`UI_AUTO_SCALE_STEP`], never below 1.
pub fn auto_ui_scale(display_width: f32, display_height: f32) -> f32 {
    if !(display_width.is_finite() && display_height.is_finite())
        || display_width <= 0.0
        || display_height <= 0.0
    {
        return 1.0;
    }
    let ratio = (display_width / UI_REFERENCE_SIZE.0).min(display_height / UI_REFERENCE_SIZE.1);
    let stepped = (ratio / UI_AUTO_SCALE_STEP).floor() * UI_AUTO_SCALE_STEP;
    stepped.clamp(1.0, UI_AUTO_SCALE_MAX)
}

/// Effective UI scale: the automatic display scale times the
/// user's stored zoom preference (clamped like upstream).
pub fn effective_ui_scale(display_width: f32, display_height: f32, zoom: f32) -> f32 {
    auto_ui_scale(display_width, display_height) * clamped_zoom(zoom)
}

/// Initial window size for a display: the scaled base size or the
/// screen share, whichever is larger, capped at
/// [`UI_WINDOW_SCREEN_MAX`] of the screen. Unknown display: base size.
pub fn initial_window_size(display_width: f32, display_height: f32, scale: f32) -> (f32, f32) {
    let scale = if scale.is_finite() && scale > 0.0 {
        scale
    } else {
        1.0
    };
    if !(display_width.is_finite() && display_height.is_finite())
        || display_width <= 0.0
        || display_height <= 0.0
    {
        return (UI_BASE_WINDOW.0 * scale, UI_BASE_WINDOW.1 * scale);
    }
    let fit = |base: f32, share: f32, screen: f32| {
        (base * scale)
            .max(screen * share)
            .min(screen * UI_WINDOW_SCREEN_MAX)
    };
    (
        fit(UI_BASE_WINDOW.0, UI_WINDOW_SCREEN_SHARE.0, display_width),
        fit(UI_BASE_WINDOW.1, UI_WINDOW_SCREEN_SHARE.1, display_height),
    )
}

/// Width (logical pixels at UI scale 1) of the border the app draws
/// around its window when the compositor gives it no frame (WSLg,
/// GNOME on Wayland): pressing on it resizes the window.
pub const UI_RESIZE_BORDER_PX: f32 = 6.0;
/// Smallest window size at UI scale 1: the sidebar, a readable
/// message column and the composer still fit.
pub const UI_MIN_WINDOW: (f32, f32) = (640.0, 420.0);

/// A border or corner of a self-drawn window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameEdge {
    Top,
    TopRight,
    Right,
    BottomRight,
    Bottom,
    BottomLeft,
    Left,
    TopLeft,
}

/// Which frame edge a pointer at (`x`, `y`) inside a `width` x
/// `height` window is on, for a resize border `border` wide; `None`
/// inside the content. Sides that are tiled (snapped or maximized)
/// have no border, so they never resize. Corners take a square of
/// `border` on each side, widened to 2x so they are easy to hit.
pub fn frame_edge(
    x: f32,
    y: f32,
    width: f32,
    height: f32,
    border: f32,
    tiled: [bool; 4], // top, right, bottom, left
) -> Option<FrameEdge> {
    if !(x.is_finite() && y.is_finite()) || border <= 0.0 {
        return None;
    }
    let [t_tiled, r_tiled, b_tiled, l_tiled] = tiled;
    let corner = border * 2.0;
    let top = !t_tiled && y < border;
    let bottom = !b_tiled && y > height - border;
    let left = !l_tiled && x < border;
    let right = !r_tiled && x > width - border;
    let near_top = !t_tiled && y < corner;
    let near_bottom = !b_tiled && y > height - corner;
    let near_left = !l_tiled && x < corner;
    let near_right = !r_tiled && x > width - corner;
    let edge = if (top && near_left) || (left && near_top) {
        FrameEdge::TopLeft
    } else if (top && near_right) || (right && near_top) {
        FrameEdge::TopRight
    } else if (bottom && near_left) || (left && near_bottom) {
        FrameEdge::BottomLeft
    } else if (bottom && near_right) || (right && near_bottom) {
        FrameEdge::BottomRight
    } else if top {
        FrameEdge::Top
    } else if bottom {
        FrameEdge::Bottom
    } else if left {
        FrameEdge::Left
    } else if right {
        FrameEdge::Right
    } else {
        return None;
    };
    Some(edge)
}

/// GPUI-native desktop preferences (desktop D11): the upstream
/// settings record's desktop-owned fields (theme, notifications +
/// quiet hours feeding D6, launch-at-login + keep-awake feeding
/// D7, zoom, computerDirectory). The remote token is NOT stored
/// here — it stays in [`SavedConfig`] (0600 file; OS-keychain
/// sealing via `keyring` is a named follow-up slice, plan D11).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DesktopPrefs {
    #[serde(default = "default_theme_str")]
    pub theme: String,
    #[serde(default = "default_true")]
    pub notifications: bool,
    #[serde(default)]
    pub quiet_hours_enabled: bool,
    #[serde(default = "default_quiet_start")]
    pub quiet_start: String,
    #[serde(default = "default_quiet_end")]
    pub quiet_end: String,
    #[serde(default)]
    pub launch_at_login: bool,
    #[serde(default)]
    pub keep_awake: bool,
    #[serde(default = "default_zoom")]
    pub zoom: f32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub computer_directory: Option<PathBuf>,
}

impl Default for DesktopPrefs {
    fn default() -> Self {
        Self {
            theme: default_theme_str(),
            notifications: true,
            quiet_hours_enabled: false,
            quiet_start: default_quiet_start(),
            quiet_end: default_quiet_end(),
            launch_at_login: false,
            keep_awake: false,
            zoom: 1.0,
            computer_directory: None,
        }
    }
}

fn valid_hhmm(value: &str) -> bool {
    let b = value.as_bytes();
    b.len() == 5
        && b[2] == b':'
        && b[0].is_ascii_digit()
        && b[1].is_ascii_digit()
        && b[3].is_ascii_digit()
        && b[4].is_ascii_digit()
}

/// Quiet-hours test ported from upstream `isQuietTime`
/// (`notifications.mjs`): `now_hhmm` is a local "HH:MM" (24h,
/// zero-padded) string, compared lexicographically like upstream's
/// en-GB formatted time. Disabled, equal bounds, or malformed
/// bounds are never quiet.
pub fn is_quiet_time(prefs: &DesktopPrefs, now_hhmm: &str) -> bool {
    if !prefs.quiet_hours_enabled
        || !valid_hhmm(now_hhmm)
        || !valid_hhmm(&prefs.quiet_start)
        || !valid_hhmm(&prefs.quiet_end)
        || prefs.quiet_start == prefs.quiet_end
    {
        return false;
    }
    if prefs.quiet_start < prefs.quiet_end {
        now_hhmm >= prefs.quiet_start.as_str() && now_hhmm < prefs.quiet_end.as_str()
    } else {
        now_hhmm >= prefs.quiet_start.as_str() || now_hhmm < prefs.quiet_end.as_str()
    }
}

/// Notification gate (desktop D6): the notifications preference
/// is on, the window is not focused (upstream foreground
/// suppression), and quiet hours (D11 store) allow.
pub fn should_notify(prefs: &DesktopPrefs, now_hhmm: &str, window_focused: bool) -> bool {
    prefs.notifications && !window_focused && !is_quiet_time(prefs, now_hhmm)
}

/// On-disk settings envelope (schema version 2, like upstream's
/// `settings.mjs` v2 record): the D4 connection config plus the
/// D11 preferences, in the same `config.json` file (still `0600`).
/// Legacy bare [`SavedConfig`] files parse as version 2 with
/// default preferences — see [`parse_desktop_settings`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DesktopSettings {
    pub version: u32,
    pub connection: SavedConfig,
    pub prefs: DesktopPrefs,
}

impl DesktopSettings {
    pub const VERSION: u32 = 2;

    pub fn new(connection: SavedConfig, prefs: DesktopPrefs) -> Self {
        Self {
            version: Self::VERSION,
            connection,
            prefs,
        }
    }

    pub fn from_saved(connection: SavedConfig) -> Self {
        Self::new(connection, DesktopPrefs::default())
    }
}

/// Parses a settings file: the version-2 envelope when present,
/// otherwise the legacy bare connection config (D4 files written
/// before D11) with default preferences. A version-2 envelope
/// with an unknown version is malformed, never silently reset.
pub fn parse_desktop_settings(json: &str) -> Result<DesktopSettings, ConfigError> {
    if let Ok(settings) = serde_json::from_str::<DesktopSettings>(json) {
        if settings.version != DesktopSettings::VERSION {
            return Err(ConfigError::Malformed(format!(
                "unsupported desktop settings version {}",
                settings.version
            )));
        }
        return Ok(settings);
    }
    // Legacy bare SavedConfig ({"mode": ...}) has no version field
    // and fails the envelope parse above; fall back to it.
    let is_envelope =
        serde_json::from_str::<serde_json::Value>(json).is_ok_and(|v| v.get("version").is_some());
    if is_envelope {
        return Err(ConfigError::Malformed(
            "desktop settings envelope is malformed".to_string(),
        ));
    }
    parse_saved_config(json).map(DesktopSettings::from_saved)
}

pub fn desktop_settings_to_json(settings: &DesktopSettings) -> Result<String, ConfigError> {
    serde_json::to_string_pretty(settings)
        .map_err(|e| ConfigError::Malformed(format!("could not encode desktop settings: {e}")))
}

/// First-run gate (desktop D5): setup shows only when no saved
/// config exists and no mode was forced by the environment.
/// Returning users (saved local or remote config) boot straight
/// to chat exactly as before.
pub fn needs_first_run_setup(saved_exists: bool, env_mode_forced: bool) -> bool {
    !saved_exists && !env_mode_forced
}

/// Status text for the guest-runtime step of the setup flow.
/// WSL/Lima guest provisioning stays SEAM-EXTERNAL (desktop D3b,
/// gated on D9 packaging); the GPUI setup shows this note and
/// fails closed to local embedded mode — it never pretends a
/// guest started.
pub const GUEST_RUNTIME_UNAVAILABLE: &str =
    "WSL/Lima guest runtime is not available in this build; local embedded mode is used.";

/// GPUI SetupView state machine (desktop D5) over the existing
/// `launch.rs` lifecycle: choose local/remote, confirm the
/// storage (profile) directory, prepare (the launch lifecycle
/// runs), then hand off to chat/onboarding. The `nod-setup://`
/// protocol shape stays SEAM-DESIGN (`main.rs`); only the native
/// GPUI flow is implemented here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetupStep {
    ChooseMode,
    ChooseStorage,
    Preparing,
    Failed(String),
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetupState {
    pub step: SetupStep,
    /// True when the user chose a remote server (the D4 SERVER
    /// section then owns URL/token entry + probe).
    pub remote: bool,
    /// Confirmed storage directory override; `None` keeps the
    /// platform-default profile root from `launch.rs`.
    pub storage_dir: Option<PathBuf>,
}

impl Default for SetupState {
    fn default() -> Self {
        Self::new()
    }
}

impl SetupState {
    pub fn new() -> Self {
        Self {
            step: SetupStep::ChooseMode,
            remote: false,
            storage_dir: None,
        }
    }

    /// True while the setup panel replaces the chat area.
    pub fn is_active(&self) -> bool {
        matches!(
            self.step,
            SetupStep::ChooseMode | SetupStep::ChooseStorage | SetupStep::Preparing
        )
    }

    pub fn choose_remote(&mut self, remote: bool) {
        self.remote = remote;
        self.step = SetupStep::ChooseStorage;
    }

    /// Local branch: record the storage choice and enter the
    /// preparing phase (the caller launches via `launch.rs`).
    pub fn confirm_storage(&mut self, storage_dir: Option<PathBuf>) {
        self.storage_dir = storage_dir;
        self.step = SetupStep::Preparing;
    }

    pub fn mark_ready(&mut self) {
        self.step = SetupStep::Done;
    }

    pub fn fail(&mut self, message: impl Into<String>) {
        self.step = SetupStep::Failed(message.into());
    }

    pub fn failed_message(&self) -> Option<&str> {
        match &self.step {
            SetupStep::Failed(message) => Some(message),
            _ => None,
        }
    }
}

/// Percent-encodes like JS `encodeURIComponent` (unreserved set
/// kept verbatim, everything else `%XX` over UTF-8 bytes). Used
/// for the encoded secret variant in notification redaction.
fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => out.push(byte as char),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Upstream `redactPreview`: every secret of at least 8 chars, in
/// both raw and percent-encoded form, becomes `[redacted]`.
fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for secret in secrets {
        if secret.chars().count() >= 8 {
            out = out.replace(secret, "[redacted]");
            let encoded = percent_encode(secret);
            if encoded != *secret {
                out = out.replace(&encoded, "[redacted]");
            }
        }
    }
    out
}

fn decode_named_entity(entity: &str) -> Option<String> {
    let named = match entity.to_ascii_lowercase().as_str() {
        "amp" => "&",
        "lt" => "<",
        "gt" => ">",
        "quot" => "\"",
        "apos" => "'",
        "nbsp" => " ",
        _ => return None,
    };
    Some(named.to_string())
}

/// One `plain()` pass of upstream `assistantNotificationPreview`
/// (`notifications.mjs`): entities decoded, comments/script/style
/// and fenced code removed, links kept as their text, URLs reduced
/// to hostnames, markdown markers stripped, control characters
/// dropped, whitespace collapsed, secrets redacted at both ends.
fn notification_plain(value: &str, secrets: &[&str]) -> String {
    let source: String = redact_secrets(value, secrets)
        .chars()
        .take(16_384)
        .collect();
    // Entities: &name; / &#123; / &#x1F; — hand scan, no regex dep.
    let mut decoded = String::with_capacity(source.len());
    let bytes = source.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'&'
            && let Some(end) = source[i..].find(';')
        {
            let entity = &source[i + 1..i + end];
            let replacement = if let Some(hex) = entity
                .strip_prefix("#x")
                .or_else(|| entity.strip_prefix("#X"))
            {
                u32::from_str_radix(hex, 16)
                    .ok()
                    .filter(|&c| (1..=0x10ffff).contains(&c))
                    .and_then(char::from_u32)
                    .map(|c| c.to_string())
            } else if let Some(dec) = entity.strip_prefix('#') {
                dec.parse::<u32>()
                    .ok()
                    .filter(|&c| (1..=0x10ffff).contains(&c))
                    .and_then(char::from_u32)
                    .map(|c| c.to_string())
            } else {
                decode_named_entity(entity)
            };
            if let Some(replacement) = replacement {
                decoded.push_str(&replacement);
                i += end + 1;
                continue;
            }
        }
        let ch = source[i..].chars().next().unwrap_or('\0');
        decoded.push(ch);
        i += ch.len_utf8();
    }
    // Drop HTML comments, script/style blocks, and fenced code.
    let mut no_blocks = String::with_capacity(decoded.len());
    let mut rest = decoded.as_str();
    loop {
        let lower = rest.to_ascii_lowercase();
        let comment = lower.find("<!--");
        let script = lower.find("<script");
        let style = lower.find("<style");
        let fence = rest.find("```").map(|p| (p, 3usize));
        let tilde = rest.find("~~~").map(|p| (p, 3usize));
        let candidates: Vec<(usize, BlockKind)> = [
            comment.map(|p| (p, BlockKind::Comment)),
            script.map(|p| (p, BlockKind::TagBlock("script"))),
            style.map(|p| (p, BlockKind::TagBlock("style"))),
            fence.map(|(p, _)| (p, BlockKind::Fence("```"))),
            tilde.map(|(p, _)| (p, BlockKind::Fence("~~~"))),
        ]
        .into_iter()
        .flatten()
        .collect();
        let Some((start, kind)) = candidates.into_iter().min_by_key(|(p, _)| *p) else {
            no_blocks.push_str(rest);
            break;
        };
        no_blocks.push_str(&rest[..start]);
        let after = match kind {
            BlockKind::Comment => match rest[start..].find("-->") {
                Some(end) => &rest[start + end + 3..],
                None => "",
            },
            BlockKind::TagBlock(tag) => {
                let close = format!("</{tag}>");
                match rest[start..].to_ascii_lowercase().find(&close) {
                    Some(end) => &rest[start + end + close.len()..],
                    None => "",
                }
            }
            BlockKind::Fence(marker) => match rest[start + marker.len()..].find(marker) {
                Some(end) => &rest[start + marker.len() + end + marker.len()..],
                None => "",
            },
        };
        if after.is_empty() {
            break;
        }
        rest = after;
    }
    // Per line: drop link-reference definitions, unwrap links and
    // images to their text, strip tags, reduce bare URLs to the
    // hostname, and strip leading markdown markers.
    let mut lines: Vec<String> = Vec::new();
    for line in no_blocks.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('[') && trimmed.contains("]:") {
            continue;
        }
        let mut text = unwrap_links(line);
        text = strip_tags(&text);
        text = reduce_urls(&text);
        text = strip_leading_markdown(&text);
        lines.push(text);
    }
    let mut text = lines.join("\n");
    // Inline emphasis/code markers removed, content kept (the
    // upstream regex pass; marker runs handled left to right).
    for marker in ["***", "**", "~~", "__", "*", "_", "`"] {
        text = text.replace(marker, "");
    }
    text.retain(|c| !matches!(c, '\u{0}'..='\u{8}' | '\u{b}' | '\u{c}' | '\u{e}'..='\u{1f}' | '\u{7f}'..='\u{9f}'));
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    redact_secrets(&collapsed, secrets)
}

enum BlockKind<'a> {
    Comment,
    TagBlock(&'a str),
    Fence(&'a str),
}

/// `[text](url)` / `![text](url)` / `[text][ref]` become `text`.
fn unwrap_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    loop {
        let Some(open) = rest.find('[') else {
            out.push_str(rest);
            break;
        };
        let Some(close_rel) = rest[open..].find(']') else {
            out.push_str(rest);
            break;
        };
        let close = open + close_rel;
        let after = &rest[close + 1..];
        if after.starts_with('(') {
            if let Some(end) = after.find(')') {
                out.push_str(&rest[..open]);
                out.push_str(&rest[open + 1..close]);
                rest = &after[end + 1..];
                continue;
            }
        } else if after.starts_with('[')
            && let Some(end) = after.find(']')
        {
            out.push_str(&rest[..open]);
            out.push_str(&rest[open + 1..close]);
            rest = &after[end + 1..];
            continue;
        }
        out.push_str(&rest[..=close]);
        rest = after;
    }
    out
}

/// Removes `<...>` tag spans (upstream `<[A-Za-z/!?][^>]*>`),
/// keeping text outside tags.
fn strip_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let Some(start) = rest.find('<') else {
            out.push_str(rest);
            break;
        };
        let next = rest[start + 1..].chars().next().unwrap_or('\0');
        if (next.is_ascii_alphabetic() || matches!(next, '/' | '!' | '?'))
            && let Some(end) = rest[start..].find('>')
        {
            out.push_str(&rest[..start]);
            rest = &rest[start + end + 1..];
            continue;
        }
        out.push_str(&rest[..=start]);
        rest = &rest[start + 1..];
    }
    out
}

/// Bare `http(s)://…` URLs become their hostname (upstream
/// `new URL(url).hostname`, falling back to the raw URL).
fn reduce_urls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let http = rest.find("http://").map(|p| (p, 7usize));
        let https = rest.find("https://").map(|p| (p, 8usize));
        let Some((start, scheme_len)) = [http, https].into_iter().flatten().min_by_key(|(p, _)| *p)
        else {
            out.push_str(rest);
            break;
        };
        let url_start = start + scheme_len;
        let url_end = rest[url_start..]
            .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '(' | ')' | '"'))
            .map(|p| url_start + p)
            .unwrap_or(rest.len());
        let url = &rest[start..url_end];
        out.push_str(&rest[..start]);
        match reqwest::Url::parse(url)
            .ok()
            .and_then(|u| u.host_str().map(str::to_string))
        {
            Some(host) => out.push_str(&host),
            None => out.push_str(url),
        }
        rest = &rest[url_end..];
    }
    out
}

fn strip_leading_markdown(line: &str) -> String {
    let mut text = line.trim_start();
    // Up to 3 spaces were already trimmed; headings, quotes, and
    // list markers go (upstream regex on the raw line).
    for _ in 0..7 {
        let t = text.trim_start_matches('#');
        if t.len() != text.len() {
            text = t.trim_start();
            continue;
        }
        if let Some(r) = text.strip_prefix("> ") {
            text = r;
            continue;
        }
        if let Some(r) = text
            .strip_prefix("- ")
            .or_else(|| text.strip_prefix("+ ").or_else(|| text.strip_prefix("* ")))
        {
            text = r;
            continue;
        }
        break;
    }
    // Ordered list "12. " / "12) ".
    let digits: usize = text.chars().take_while(|c| c.is_ascii_digit()).count();
    if digits > 0 && digits < text.len() && matches!(text.as_bytes()[digits], b'.' | b')') {
        let after = &text[digits + 1..];
        if after.starts_with(' ') {
            return after.trim_start().to_string();
        }
    }
    text.to_string()
}

/// Notification body preview for an assistant message (desktop
/// D6), upstream `assistantNotificationPreview`: plain-text
/// extraction with secret redaction, truncated to 240 chars
/// (239 + ellipsis). Empty text falls back to the attachment
/// summary lines, then the generic line.
pub fn notification_preview_for_message(
    text: &str,
    attachment_names: &[String],
    secrets: &[&str],
) -> String {
    let mut plain = notification_plain(text, secrets);
    if plain.is_empty() {
        plain = match attachment_names.len() {
            0 => "You have a new message from Nod.".to_string(),
            1 => {
                let name = notification_plain(&attachment_names[0], secrets);
                if name.is_empty() {
                    "Shared an attachment.".to_string()
                } else {
                    format!("Shared {name}")
                }
            }
            n => format!("Shared {n} attachments."),
        };
    }
    let chars: Vec<char> = plain.chars().collect();
    if chars.len() > 240 {
        let head: String = chars[..239].iter().collect();
        format!("{}…", head.trim_end())
    } else {
        plain
    }
}

/// Text-only notification preview (no attachment context).
pub fn notification_preview(text: &str, secrets: &[&str]) -> String {
    notification_preview_for_message(text, &[], secrets)
}

/// GPUI pages a `nod://open<path>` deeplink may target (desktop
/// D15). Upstream checks its SPA page map (`app-links.mjs`); the
/// GPUI equivalents are the setup/settings surfaces plus the
/// prepared-issue route, which is validated as a UUID below.
pub const DEEPLINK_PAGES: &[&str] = &[
    "/",
    "/settings",
    "/settings/general",
    "/settings/connection",
    "/settings/notifications",
    "/settings/computer-use",
    "/welcome",
];

/// Parses a `nod://open<path>` value, ported 1:1 from upstream
/// `appOpenPath` (`app-links.mjs`): the `nod://open` prefix must
/// round-trip exactly, and the path must be a known page or
/// `/prepared/<uuid>`. Anything else is `None` (ignored).
pub fn parse_app_open_path(value: &str, pages: &[&str]) -> Option<String> {
    let path = value.strip_prefix("nod://open")?;
    if format!("nod://open{path}") != value {
        return None;
    }
    if pages.contains(&path) {
        return Some(path.to_string());
    }
    if let Some(id) = path.strip_prefix("/prepared/")
        && Uuid::parse_str(id).is_ok()
        && !id.contains('/')
    {
        return Some(path.to_string());
    }
    None
}

/// Parsed process launch arguments (desktop D15 argv grammar,
/// ported from upstream `main.mjs` second-instance handling):
/// `--quit`, `--background`, and the first `nod://open…` value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaunchArgs {
    pub quit: bool,
    pub background: bool,
    pub deeplink: Option<String>,
}

/// Parses launch argv (excluding nothing — argv[0] is skipped
/// when present by the caller's convention of passing full argv;
/// a bare program name never matches any flag).
pub fn parse_launch_args(argv: &[String], pages: &[&str]) -> LaunchArgs {
    let mut out = LaunchArgs::default();
    for arg in argv.iter().skip(1) {
        match arg.as_str() {
            "--quit" => out.quit = true,
            "--background" => out.background = true,
            value if out.deeplink.is_none() => {
                out.deeplink = parse_app_open_path(value, pages);
            }
            _ => {}
        }
    }
    out
}

/// Validates an artifact id from a message attachment (desktop
/// D12): the staging cache is keyed by UUID only, mirroring
/// upstream `artifact-files.mjs` `prepare` id validation — a
/// non-UUID id can never become a filesystem path or a URL.
pub fn validate_artifact_id(id: &str) -> Result<Uuid, String> {
    Uuid::parse_str(id.trim()).map_err(|_| "This file is unavailable.".to_string())
}

/// Download filename sanitization ported from
/// `artifact-files.mjs`: basename across both separators,
/// control characters dropped, `<>:"|?*` replaced with `_`,
/// trailing dots/spaces trimmed, Windows device names
/// (`con`, `prn`, `aux`, `nul`, `com1`…`lpt9`) prefixed with
/// `_`, and empty/dot results falling back to `download`.
pub fn safe_download_name(name: &str) -> String {
    let base = name
        .replace('\\', "/")
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_string();
    let mut cleaned: String = base
        .chars()
        .filter(|c| !c.is_control())
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') {
                '_'
            } else {
                c
            }
        })
        .collect();
    while cleaned.ends_with('.') || cleaned.ends_with(' ') {
        cleaned.pop();
    }
    let stem = cleaned.split('.').next().unwrap_or_default();
    let lowered = stem.to_ascii_lowercase();
    let numbered_device = lowered.len() == 4
        && lowered.get(..3).is_some_and(|prefix| {
            (prefix == "com" || prefix == "lpt")
                && lowered[3..].chars().all(|c| ('1'..='9').contains(&c))
        });
    let reserved = matches!(lowered.as_str(), "con" | "prn" | "aux" | "nul") || numbered_device;
    if reserved {
        cleaned = format!("_{cleaned}");
    }
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        cleaned = "download".to_string();
    }
    cleaned
}

/// Maximum staged/downloaded artifact size (upstream
/// `artifact-files.mjs` streams abort past 90 MiB).
pub const ARTIFACT_MAX_BYTES: u64 = 90 * 1024 * 1024;

/// Only paths created here are eligible for eviction and cleanup.
#[derive(Debug)]
pub struct StagedFile(PathBuf);

impl StagedFile {
    pub fn create(name: &str, bytes: &[u8]) -> std::io::Result<Self> {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!("nod-file-{}", Uuid::new_v4()));
        let mut builder = std::fs::DirBuilder::new();
        let mut options = std::fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
            builder.mode(0o700);
            options.mode(0o600);
        }
        builder.create(&dir)?;
        let path = dir.join(safe_download_name(name));
        let mut file = options
            .write(true)
            .create_new(true)
            .open(&path)
            .inspect_err(|_| {
                let _ = std::fs::remove_dir(&dir);
            })?;
        let staged = Self(path);
        file.write_all(bytes)?;
        Ok(staged)
    }

    pub fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if std::fs::remove_file(&self.0).is_ok()
            && let Some(dir) = self.0.parent()
        {
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// FIFO staging cache. Replacing or evicting an entry drops its file.
#[derive(Debug, Default)]
pub struct StagingCache {
    entries: std::collections::VecDeque<(Uuid, StagedFile)>,
}

impl StagingCache {
    pub const CAPACITY: usize = 8;

    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, id: Uuid, file: StagedFile) {
        self.entries.retain(|(key, _)| *key != id);
        if self.entries.len() >= Self::CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back((id, file));
    }
}

/// Standard base64 encoding (with padding), kept local so the
/// feedback submission path needs no new dependency — the
/// server requires the canonical encoding (`feedback.rs`
/// re-encodes and compares). Known-vector tested below.
pub fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        out.push(ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Attachment size ceiling for feedback submissions (desktop
/// D14; upstream dialog caps screenshots at 2 MB and the server
/// enforces the same bound).
pub const FEEDBACK_ATTACHMENT_MAX_BYTES: usize = 2 * 1024 * 1024;

/// MIME type for a feedback attachment by filename extension —
/// the server's supported set (`feedback.rs`
/// `ATTACHMENT_MIME_TYPES` shapes). `None` refuses the file
/// before any upload is attempted.
pub fn feedback_mime_for_name(name: &str) -> Option<&'static str> {
    let ext = name.rsplit('.').next()?.to_ascii_lowercase();
    match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "webp" => Some("image/webp"),
        "pdf" => Some("application/pdf"),
        "txt" => Some("text/plain"),
        "csv" => Some("text/csv"),
        "json" => Some("application/json"),
        _ => None,
    }
}

/// Feedback dialog phase (desktop D14): review-before-send
/// (`Ready` shows the exact submission shape summary), then
/// Sending, then the server receipt or a recorded failure.
/// Automatic screenshot capture stays SEAM-EXTERNAL (no GPUI
/// 0.3 capture API; `main.rs`); the interim honest equivalent
/// is an attached image via the D12 file picker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedbackPhase {
    Idle,
    Ready,
    Sending,
    Sent(String),
    Failed(String),
}

/// Pure feedback draft (desktop D14). The GPUI dialog fills
/// category/text/attachment; [`FeedbackDraft::build_submission`]
/// produces the exact strict-key body the server's
/// `parse_submission` accepts (`POST /api/feedback`).
#[derive(Debug, Clone, PartialEq)]
pub struct FeedbackDraft {
    pub category: String,
    pub text: String,
    /// (name, mime type, raw bytes) of the attached image/file.
    pub attachment: Option<(String, String, Vec<u8>)>,
    pub phase: FeedbackPhase,
}

impl Default for FeedbackDraft {
    fn default() -> Self {
        Self::new()
    }
}

impl FeedbackDraft {
    pub fn new() -> Self {
        Self {
            category: "bug".to_string(),
            text: String::new(),
            attachment: None,
            phase: FeedbackPhase::Idle,
        }
    }

    pub fn set_category(&mut self, category: &str) {
        if matches!(category, "bug" | "feature" | "other") {
            self.category = category.to_string();
            self.refresh_phase();
        }
    }

    pub fn set_text(&mut self, text: impl Into<String>) {
        self.text = text.into();
        self.refresh_phase();
    }

    /// Attaches picked file bytes after the size/MIME gates.
    /// The filename must be a bare name (the server rejects
    /// separators and control characters).
    pub fn attach(&mut self, name: &str, mime_type: &str, bytes: Vec<u8>) -> Result<(), String> {
        let bare = safe_download_name(name);
        if bare != name || name.is_empty() || name.chars().count() > 160 {
            return Err("Choose a supported attachment up to 2 MB.".to_string());
        }
        if bytes.is_empty() || bytes.len() > FEEDBACK_ATTACHMENT_MAX_BYTES {
            return Err("Choose a supported attachment up to 2 MB.".to_string());
        }
        if feedback_mime_for_name(name) != Some(mime_type) {
            return Err("Choose a supported attachment up to 2 MB.".to_string());
        }
        self.attachment = Some((name.to_string(), mime_type.to_string(), bytes));
        self.refresh_phase();
        Ok(())
    }

    pub fn detach(&mut self) {
        self.attachment = None;
        self.refresh_phase();
    }

    fn refresh_phase(&mut self) {
        if matches!(self.phase, FeedbackPhase::Sending | FeedbackPhase::Sent(_)) {
            return;
        }
        self.phase = if self.text.trim().is_empty() {
            FeedbackPhase::Idle
        } else {
            FeedbackPhase::Ready
        };
    }

    pub fn can_send(&self) -> bool {
        self.phase == FeedbackPhase::Ready && !self.text.trim().is_empty()
    }

    /// Builds the strict-key submission body for
    /// `POST /api/feedback`. `app_version` must be non-empty
    /// (the server requires 1–100 chars); `report_id` is `null`
    /// for a direct submission (the report-snapshot flow stays
    /// a named remainder — see `ui.rs`).
    pub fn build_submission(
        &self,
        app_version: &str,
        platform: Option<&str>,
        development: bool,
    ) -> Result<serde_json::Value, String> {
        let feedback = self.text.trim();
        if feedback.is_empty() || feedback.chars().count() > 12_000 {
            return Err("Describe the problem or suggestion first.".to_string());
        }
        if app_version.trim().is_empty() || app_version.chars().count() > 100 {
            return Err("App version is unavailable.".to_string());
        }
        let attachments = match &self.attachment {
            Some((name, mime, bytes)) => serde_json::json!([{
                "name": name,
                "mimeType": mime,
                "data": base64_encode(bytes),
            }]),
            None => serde_json::json!([]),
        };
        Ok(serde_json::json!({
            "submissionId": Uuid::new_v4().to_string(),
            "category": self.category,
            "feedback": feedback,
            "appVersion": app_version,
            "appRelease": null,
            "platform": platform,
            "development": development,
            "source": "desktop",
            "appModified": null,
            "reportId": null,
            "attachments": attachments,
        }))
    }

    pub fn mark_sending(&mut self) {
        self.phase = FeedbackPhase::Sending;
    }

    pub fn mark_sent(&mut self, receipt_summary: impl Into<String>) {
        self.phase = FeedbackPhase::Sent(receipt_summary.into());
    }

    pub fn mark_failed(&mut self, message: impl Into<String>) {
        self.phase = FeedbackPhase::Failed(message.into());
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
            display_text: None,
            reply_to_message_id: None,
            presentation: None,
            turn_id: None,
            created_at: created_at.to_string(),
            approval: None,
            attachments: Vec::new(),
        }
    }

    fn session(onboarding_completed: bool) -> Session {
        Session {
            settings: crate::client::SessionSettings {
                theme: "system".to_string(),
                onboarding_completed,
            },
            capabilities: crate::client::SessionCapabilities::default(),
        }
    }

    fn outcome(thread_id: Uuid) -> SubmitOutcome {
        SubmitOutcome {
            message_id: Uuid::new_v4(),
            turn_id: Uuid::new_v4(),
            thread_id,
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
            has_more: false,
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
            has_more: false,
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
        let first = state.take_draft_for_send().unwrap();
        assert_eq!(first.text, "hello");
        assert!(state.is_sending());
        // Cannot take again while already in-flight.
        assert_eq!(state.take_draft_for_send(), None);
        // Retry without editing after failure reuses the same idempotency key.
        state.mark_send_failed(&first, "boom");
        assert!(!state.is_sending());
        let retry = state.take_draft_for_send().unwrap();
        assert_eq!(first.client_message_id, retry.client_message_id);
        assert_eq!(state.draft(), " hello ", "draft preserved on failure");
        // Success clears draft + key when revision matches; next draft mints a fresh key.
        assert_eq!(state.mark_sent(&retry, outcome(Uuid::new_v4())), Some(true));
        assert_eq!(state.draft(), "");
        assert!(!state.is_sending());
        state.set_draft("again");
        let next = state.take_draft_for_send().unwrap();
        assert_ne!(first.client_message_id, next.client_message_id);
    }

    #[test]
    fn draft_edited_in_flight_is_preserved_and_failed_edit_mints_new_id() {
        let mut state = AppState::new();
        state.set_draft("first message");
        let sent = state.take_draft_for_send().unwrap();
        // User starts typing the next message while POST is in flight.
        state.set_draft("typing next message");
        assert_eq!(state.mark_sent(&sent, outcome(Uuid::new_v4())), Some(false));
        assert_eq!(state.draft(), "typing next message");
        assert_eq!(state.echoes().len(), 1);
        assert_eq!(state.echoes()[0].text, "first message");

        // Editing a failed draft mints a brand new client_message_id.
        let mut failed_state = AppState::new();
        failed_state.set_draft("original");
        let d1 = failed_state.take_draft_for_send().unwrap();
        failed_state.mark_send_failed(&d1, "network error");
        failed_state.set_draft("edited draft");
        let d2 = failed_state.take_draft_for_send().unwrap();
        assert_ne!(d1.client_message_id, d2.client_message_id);
    }

    #[test]
    fn polls_leave_pending_post_owned_by_its_attempt() {
        let mut state = AppState::new();
        let snapshot = StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![],
            has_more: false,
        };
        state.apply_state(snapshot.clone());
        state.set_draft("one draft");
        let first = state.take_draft_for_send().unwrap();
        state.apply_state(snapshot);
        assert!(state.is_sending());
        assert!(state.take_draft_for_send().is_none());

        state.mark_send_failed(&first, "first attempt timed out");
        let retry = state.take_draft_for_send().unwrap();
        assert_eq!(retry.client_message_id, first.client_message_id);
        state.mark_send_failed(&first, "stale failure");
        assert_eq!(
            state.mark_sent(&first, outcome(state.thread_id().unwrap())),
            None
        );
        assert!(state.is_sending());
        assert!(state.last_error().is_none());

        let result = outcome(state.thread_id().unwrap());
        assert_eq!(state.mark_sent(&retry, result.clone()), Some(true));
        state.mark_send_failed(&first, "stale failure after retry succeeded");
        assert!(state.last_error().is_none());
        assert_eq!(state.visible_messages()[0].id, result.message_id);
    }

    #[test]
    fn echo_shows_then_full_state_confirms_it() {
        let mut state = AppState::new();
        let empty = StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![],
            has_more: false,
        };
        state.apply_state(empty.clone());
        state.set_draft("hello");
        let outgoing = state.take_draft_for_send().unwrap();
        let result = outcome(empty.thread_id);
        let server_id = result.message_id;
        assert_eq!(state.mark_sent(&outgoing, result), Some(true));
        state.apply_state(empty);
        let visible = state.visible_messages();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].id, server_id);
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
            has_more: false,
        });
        assert!(state.echoes().is_empty());
        assert!(!state.is_sending());
        let visible = state.visible_messages();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].id, server_id);
    }

    #[test]
    fn confirmation_before_post_response_does_not_duplicate_the_message() {
        let mut state = AppState::new();
        let result = outcome(Uuid::new_v4());
        let persisted = msg(
            result.message_id,
            MessageRole::User,
            "hello",
            "2026-12-10T12:00:01Z",
        );
        state.set_draft("hello");
        let outgoing = state.take_draft_for_send().unwrap();
        state.apply_state(StateResponse {
            thread_id: result.thread_id,
            messages: vec![persisted.clone()],
            has_more: false,
        });
        assert!(state.is_sending());
        assert_eq!(state.mark_sent(&outgoing, result), Some(true));
        assert_eq!(state.visible_messages(), [persisted]);
    }

    #[test]
    fn older_page_prepends_dedupes_and_tracks_cursor_and_survives_refresh() {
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
            has_more: true,
        });
        assert_eq!(
            state.older_cursor(),
            Some(format!("{}|{}", middle.created_at, middle.id)),
            "initial state carries has_more and composite cursor"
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

        // Subsequent GET /api/state refresh on same thread preserves loaded `oldest`.
        state.apply_state(StateResponse {
            thread_id,
            messages: vec![middle.clone(), newest.clone()],
            has_more: true,
        });
        assert_eq!(state.messages().len(), 3);
        assert_eq!(state.messages()[0].id, oldest.id);
        assert!(!state.has_more_older());
    }

    #[test]
    fn older_cursor_is_oldest_created_at_and_id_when_more_exist() {
        let mut state = AppState::new();
        let id = Uuid::new_v4();
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![msg(id, MessageRole::User, "a", "2026-12-08T12:00:00Z")],
            has_more: true,
        });
        assert_eq!(
            state.older_cursor(),
            Some(format!("2026-12-08T12:00:00Z|{id}"))
        );
    }

    #[test]
    fn overlapping_history_orders_by_instant_then_id() {
        let mut state = AppState::new();
        let thread_id = Uuid::new_v4();
        let first = msg(
            Uuid::from_u128(1),
            MessageRole::User,
            "first",
            "2026-12-10T12:00:00Z",
        );
        let second = msg(
            Uuid::from_u128(2),
            MessageRole::User,
            "second",
            "2026-12-10T13:00:00.1+01:00",
        );
        let third = msg(
            Uuid::from_u128(3),
            MessageRole::User,
            "third",
            "2026-12-10T12:00:00.100Z",
        );
        state.apply_state(StateResponse {
            thread_id,
            messages: vec![first.clone(), second.clone(), third.clone()],
            has_more: false,
        });
        state.apply_state(StateResponse {
            thread_id,
            messages: vec![third.clone()],
            has_more: true,
        });
        assert_eq!(state.messages(), &[first, second, third]);
        assert!(!state.has_more_older());
    }

    #[test]
    fn disjoint_state_window_pages_through_the_gap() {
        let mut state = AppState::new();
        let thread_id = Uuid::new_v4();
        let history = (1..=154)
            .map(|id| {
                msg(
                    Uuid::from_u128(id),
                    MessageRole::User,
                    "message",
                    "2026-12-10T12:00:00Z",
                )
            })
            .collect::<Vec<_>>();
        state.apply_state(StateResponse {
            thread_id,
            messages: history[..2].to_vec(),
            has_more: false,
        });
        state.apply_state(StateResponse {
            thread_id,
            messages: history[3..].to_vec(),
            has_more: true,
        });
        assert_eq!(state.messages(), &history[3..]);
        let first = &history[3];
        assert_eq!(
            state.older_cursor(),
            Some(format!("{}|{}", first.created_at, first.id))
        );
        state.apply_older_page(MessagesPage {
            thread_id,
            messages: history[..3].to_vec(),
            has_more: false,
        });
        assert_eq!(state.messages(), history);
        assert!(!state.has_more_older());
    }

    #[test]
    fn older_page_for_previous_thread_leaves_current_history_untouched() {
        let mut state = AppState::new();
        let old_thread = Uuid::new_v4();
        let current_thread = Uuid::new_v4();
        let current = msg(
            Uuid::new_v4(),
            MessageRole::User,
            "current",
            "2026-12-10T12:00:00Z",
        );
        for thread_id in [old_thread, current_thread] {
            state.apply_state(StateResponse {
                thread_id,
                messages: vec![current.clone()],
                has_more: true,
            });
        }
        let before = state.clone();
        state.apply_older_page(MessagesPage {
            thread_id: old_thread,
            messages: vec![msg(
                Uuid::new_v4(),
                MessageRole::Assistant,
                "old",
                "2026-12-09T12:00:00Z",
            )],
            has_more: false,
        });
        assert_eq!(state, before);
    }

    #[test]
    fn record_error_is_non_fatal_and_preserves_ready() {
        let mut state = AppState::new();
        state.apply_state(StateResponse {
            thread_id: Uuid::new_v4(),
            messages: vec![],
            has_more: false,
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
            has_more: false,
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
            has_more: false,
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

    #[test]
    fn msg_helper_carries_empty_attachments() {
        // (Compile-time anchor: MessageView gained `attachments`;
        // the `msg` helper above sets it empty.)
        let m = msg(
            Uuid::new_v4(),
            MessageRole::User,
            "hi",
            "2026-12-10T12:00:00Z",
        );
        assert!(m.attachments.is_empty());
    }

    #[test]
    fn prefs_defaults_zoom_clamp_and_quiet_hours() {
        let prefs = DesktopPrefs::default();
        assert_eq!(prefs.theme, "system");
        assert!(prefs.notifications);
        assert!(!prefs.quiet_hours_enabled);
        assert_eq!(clamped_zoom(0.1), 0.25);
        assert_eq!(clamped_zoom(9.0), 5.0);
        assert_eq!(clamped_zoom(f32::NAN), 1.0);
        // Disabled hours are never quiet.
        assert!(!is_quiet_time(&prefs, "23:00"));
        let mut quiet = DesktopPrefs {
            quiet_hours_enabled: true,
            ..DesktopPrefs::default()
        };
        // Default window 22:00-07:00 wraps midnight.
        assert!(is_quiet_time(&quiet, "22:00"));
        assert!(is_quiet_time(&quiet, "03:30"));
        assert!(!is_quiet_time(&quiet, "07:00"));
        assert!(!is_quiet_time(&quiet, "12:00"));
        quiet.quiet_start = "09:00".to_string();
        quiet.quiet_end = "17:00".to_string();
        assert!(is_quiet_time(&quiet, "09:00"));
        assert!(!is_quiet_time(&quiet, "17:00"));
        // Equal bounds and malformed values are never quiet.
        quiet.quiet_end = "09:00".to_string();
        assert!(!is_quiet_time(&quiet, "09:00"));
        assert!(!is_quiet_time(&quiet, "9am"));
        // should_notify combines preference, focus, quiet hours.
        let mut prefs2 = DesktopPrefs {
            quiet_hours_enabled: true,
            ..DesktopPrefs::default()
        };
        assert!(should_notify(&prefs2, "12:00", false));
        assert!(!should_notify(&prefs2, "12:00", true));
        assert!(!should_notify(&prefs2, "23:00", false));
        prefs2.notifications = false;
        assert!(!should_notify(&prefs2, "12:00", false));
    }

    /// Live launch 2026-12-18: WSLg reports a 4K screen as
    /// 3840x2160 at platform scale 1, so the fixed 1100x720 window
    /// and 15 px text came out a quarter-screen and tiny.
    #[test]
    fn auto_ui_scale_tracks_unscaled_high_resolution_displays() {
        assert_eq!(auto_ui_scale(3840.0, 2160.0), 2.0);
        assert_eq!(auto_ui_scale(1920.0, 1080.0), 1.0);
        // OS-scaled 4K at 200 % reports 1080p logical: no double scaling.
        assert_eq!(auto_ui_scale(1920.0, 1080.0), 1.0);
        assert_eq!(auto_ui_scale(2560.0, 1440.0), 1.25);
        assert_eq!(auto_ui_scale(1366.0, 768.0), 1.0, "never below 1");
        assert_eq!(
            auto_ui_scale(5120.0, 1440.0),
            1.25,
            "ultrawide: height decides"
        );
        assert_eq!(auto_ui_scale(15360.0, 8640.0), UI_AUTO_SCALE_MAX);
        assert_eq!(auto_ui_scale(0.0, 1080.0), 1.0);
        assert_eq!(auto_ui_scale(f32::NAN, 1080.0), 1.0);
        assert_eq!(effective_ui_scale(3840.0, 2160.0, 1.5), 3.0);
        assert_eq!(effective_ui_scale(3840.0, 2160.0, f32::NAN), 2.0);
    }

    #[test]
    fn initial_window_size_follows_the_screen() {
        assert_eq!(initial_window_size(3840.0, 2160.0, 2.0), (2688.0, 1728.0));
        assert_eq!(initial_window_size(1920.0, 1080.0, 1.0), (1344.0, 864.0));
        // Small screen: base size, but never past 95 % of it.
        let (w, h) = initial_window_size(1280.0, 720.0, 1.0);
        assert_eq!((w, h), (1100.0, 684.0));
        // A large zoom cannot push the window off the screen.
        let (w, h) = initial_window_size(1920.0, 1080.0, 3.0);
        assert_eq!((w, h), (1824.0, 1026.0));
        assert_eq!(initial_window_size(0.0, 0.0, 2.0), (2200.0, 1440.0));
    }

    #[test]
    fn frame_edge_finds_borders_corners_and_respects_tiling() {
        let free = [false; 4];
        let (w, h, b) = (800.0, 600.0, 6.0);
        // Content and title bar area: no edge, so the click reaches the UI.
        assert_eq!(frame_edge(400.0, 300.0, w, h, b, free), None);
        assert_eq!(frame_edge(400.0, 20.0, w, h, b, free), None);
        // Plain sides.
        assert_eq!(frame_edge(400.0, 2.0, w, h, b, free), Some(FrameEdge::Top));
        assert_eq!(
            frame_edge(400.0, 598.0, w, h, b, free),
            Some(FrameEdge::Bottom)
        );
        assert_eq!(frame_edge(1.0, 300.0, w, h, b, free), Some(FrameEdge::Left));
        assert_eq!(
            frame_edge(799.0, 300.0, w, h, b, free),
            Some(FrameEdge::Right)
        );
        // Corners, including the widened grab zone along each side.
        assert_eq!(
            frame_edge(1.0, 1.0, w, h, b, free),
            Some(FrameEdge::TopLeft)
        );
        assert_eq!(
            frame_edge(10.0, 2.0, w, h, b, free),
            Some(FrameEdge::TopLeft)
        );
        assert_eq!(
            frame_edge(798.0, 10.0, w, h, b, free),
            Some(FrameEdge::TopRight)
        );
        assert_eq!(
            frame_edge(2.0, 590.0, w, h, b, free),
            Some(FrameEdge::BottomLeft)
        );
        assert_eq!(
            frame_edge(795.0, 599.0, w, h, b, free),
            Some(FrameEdge::BottomRight)
        );
        // A maximized window (all sides tiled) never resizes from its edge.
        assert_eq!(frame_edge(0.0, 0.0, w, h, b, [true; 4]), None);
        // Snapped to the left half: left/top/bottom tiled, right still resizes.
        let left_half = [true, false, true, true];
        assert_eq!(frame_edge(1.0, 300.0, w, h, b, left_half), None);
        assert_eq!(
            frame_edge(799.0, 2.0, w, h, b, left_half),
            Some(FrameEdge::Right)
        );
        // Bad input never resizes.
        assert_eq!(frame_edge(f32::NAN, 1.0, w, h, b, free), None);
        assert_eq!(frame_edge(1.0, 1.0, w, h, 0.0, free), None);
    }

    #[test]
    fn desktop_settings_envelope_roundtrip_and_legacy_fallback() {
        let prefs = DesktopPrefs {
            notifications: false,
            zoom: 1.5,
            ..DesktopPrefs::default()
        };
        let settings = DesktopSettings::new(SavedConfig::Local, prefs.clone());
        let json = desktop_settings_to_json(&settings).unwrap();
        assert!(json.contains("\"version\": 2"), "json: {json}");
        assert_eq!(parse_desktop_settings(&json).unwrap(), settings);
        // Legacy bare config files parse with default prefs.
        let legacy = "{\"mode\":\"local\"}";
        let parsed = parse_desktop_settings(legacy).unwrap();
        assert_eq!(parsed.connection, SavedConfig::Local);
        assert_eq!(parsed.prefs, DesktopPrefs::default());
        // Unknown envelope version is an error, never a reset.
        let future = "{\"version\":99,\"connection\":{\"mode\":\"local\"},\"prefs\":{}}";
        assert!(matches!(
            parse_desktop_settings(future),
            Err(ConfigError::Malformed(_))
        ));
    }

    #[test]
    fn setup_machine_first_run_gate_and_transitions() {
        assert!(needs_first_run_setup(false, false));
        assert!(!needs_first_run_setup(true, false));
        assert!(!needs_first_run_setup(false, true));
        let mut setup = SetupState::new();
        assert!(setup.is_active());
        setup.choose_remote(false);
        assert_eq!(setup.step, SetupStep::ChooseStorage);
        setup.confirm_storage(Some(PathBuf::from("/data/profile")));
        assert_eq!(setup.step, SetupStep::Preparing);
        assert!(setup.is_active());
        setup.fail("boom");
        assert_eq!(setup.failed_message(), Some("boom"));
        assert!(!setup.is_active());
        setup.mark_ready();
        assert_eq!(setup.step, SetupStep::Done);
        // Fail-closed guest note (D3b SEAM-EXTERNAL, doc above):
        // names the unavailable runtime and the local fallback.
        assert!(GUEST_RUNTIME_UNAVAILABLE.contains("not available"));
        assert!(GUEST_RUNTIME_UNAVAILABLE.contains("local embedded mode"));
    }

    #[test]
    fn notification_preview_redacts_strips_and_truncates() {
        let secret = "hunter2-secret-value";
        let text = format!(
            "# Hello **world** see https://example.com/a?x=1 and [docs](https://nod.example.com/guide) token {secret} <b>bold</b>"
        );
        let preview = notification_preview(&text, &[secret]);
        assert!(!preview.contains(secret), "preview: {preview}");
        assert!(preview.contains("[redacted]"), "preview: {preview}");
        assert!(preview.contains("example.com"), "url hostname: {preview}");
        assert!(preview.contains("docs"), "link text kept: {preview}");
        assert!(!preview.contains('#'), "heading stripped: {preview}");
        assert!(!preview.contains('*'), "emphasis stripped: {preview}");
        assert!(preview.contains("bold"), "tag text kept: {preview}");
        // Short secrets (<8 chars) are not redacted upstream.
        let short = notification_preview("code abc1234 here", &["abc1234"]);
        assert!(short.contains("abc1234"), "short secret kept: {short}");
        // Attachment fallbacks mirror upstream lines.
        assert_eq!(
            notification_preview_for_message("", &["report.pdf".to_string()], &[]),
            "Shared report.pdf"
        );
        assert_eq!(
            notification_preview_for_message("", &["a".to_string(), "b".to_string()], &[]),
            "Shared 2 attachments."
        );
        assert_eq!(
            notification_preview("", &[]),
            "You have a new message from Nod."
        );
        // Truncation: >240 chars becomes 239 + ellipsis.
        let long = "x".repeat(300);
        let preview = notification_preview(&long, &[]);
        assert!(preview.ends_with('…'), "preview: {preview}");
        assert_eq!(preview.chars().count(), 240);
    }

    #[test]
    fn deeplink_and_launch_args_follow_upstream_grammar() {
        let pages: &[&str] = &["/", "/settings/general"];
        assert_eq!(
            parse_app_open_path("nod://open/settings/general", pages).as_deref(),
            Some("/settings/general")
        );
        assert_eq!(parse_app_open_path("nod://open/nope", pages), None);
        let uuid = Uuid::new_v4();
        assert_eq!(
            parse_app_open_path(&format!("nod://open/prepared/{uuid}"), pages).as_deref(),
            Some(format!("/prepared/{uuid}").as_str())
        );
        assert_eq!(
            parse_app_open_path("nod://open/prepared/not-a-uuid", pages),
            None
        );
        assert_eq!(
            parse_app_open_path("https://example.com/settings", pages),
            None
        );
        let argv: Vec<String> = [
            "nod-desktop",
            "--background",
            &format!("nod://open/prepared/{uuid}"),
            "--quit",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let parsed = parse_launch_args(&argv, pages);
        assert!(parsed.background);
        assert!(parsed.quit);
        assert_eq!(parsed.deeplink, Some(format!("/prepared/{uuid}")));
    }

    #[test]
    fn staging_cache_evicts_oldest_and_names_are_sanitized() {
        let mut cache = StagingCache::new();
        let first = StagedFile::create("../report.pdf", b"private").unwrap();
        let path = first.path().to_owned();
        assert_eq!(path.file_name().unwrap(), "report.pdf");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for item in [path.as_path(), path.parent().unwrap()] {
                assert_eq!(item.metadata().unwrap().permissions().mode() & 0o077, 0);
            }
        }
        cache.insert(Uuid::new_v4(), first);
        for _ in 0..StagingCache::CAPACITY {
            cache.insert(
                Uuid::new_v4(),
                StagedFile::create("report.pdf", b"x").unwrap(),
            );
        }
        assert_eq!(cache.entries.len(), StagingCache::CAPACITY);
        assert!(!path.exists());
        assert!(!path.parent().unwrap().exists());
        assert!(validate_artifact_id(&Uuid::new_v4().to_string()).is_ok());
        assert!(validate_artifact_id("../etc/passwd").is_err());
        assert_eq!(safe_download_name("/a/b/report.pdf"), "report.pdf");
        assert_eq!(safe_download_name(r"C:\x\evil*.txt"), "evil_.txt");
        assert_eq!(safe_download_name("con.txt"), "_con.txt");
        assert_eq!(safe_download_name(""), "download");
        assert_eq!(safe_download_name(".."), "download");
    }

    #[test]
    fn feedback_draft_builds_strict_submission_and_gates_attachment() {
        let mut draft = FeedbackDraft::new();
        assert!(!draft.can_send());
        draft.set_text("  The button overlaps text.  ");
        assert!(draft.can_send());
        let body = draft
            .build_submission("1.35.5", Some("linux"), false)
            .unwrap();
        let object = body.as_object().unwrap();
        let expected_keys = [
            "submissionId",
            "category",
            "feedback",
            "appVersion",
            "appRelease",
            "platform",
            "development",
            "source",
            "appModified",
            "reportId",
            "attachments",
        ];
        for key in expected_keys {
            assert!(object.contains_key(key), "missing {key} in {body}");
        }
        assert_eq!(object["category"], "bug");
        assert_eq!(object["feedback"], "The button overlaps text.");
        assert_eq!(object["source"], "desktop");
        assert_eq!(object["attachments"], serde_json::json!([]));
        // Attachment gates: bare name, supported MIME, size.
        assert!(draft.attach("shot.png", "image/png", vec![1, 2, 3]).is_ok());
        assert!(
            draft.attach("../shot.png", "image/png", vec![1]).is_err(),
            "path-y name refused"
        );
        assert!(
            draft.attach("shot.png", "image/png", vec![]).is_err(),
            "empty refused"
        );
        assert!(
            draft.attach("shot.exe", "image/png", vec![1]).is_err(),
            "unsupported extension refused"
        );
        // base64 known vectors (server re-encodes and compares).
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"hello"), "aGVsbG8=");
    }

    #[test]
    fn scroll_target_takes_once() {
        let mut state = AppState::new();
        let id = Uuid::new_v4();
        assert_eq!(state.take_scroll_target(), None);
        state.request_scroll_to(id);
        assert_eq!(state.scroll_target(), Some(id));
        assert_eq!(state.take_scroll_target(), Some(id));
        assert_eq!(state.take_scroll_target(), None);
        assert!(!state.window_focused());
        state.set_window_focused(true);
        assert!(state.window_focused());
    }

    #[test]
    fn session_capabilities_default_disables_feedback() {
        let raw = r#"{"settings":{"theme":"dark","onboardingCompleted":true}}"#;
        let parsed: Session = serde_json::from_str(raw).expect("backwards-compatible session JSON");
        assert!(!parsed.capabilities.feedback);

        let enabled: Session =
            serde_json::from_str(r#"{"settings":{},"capabilities":{"feedback":true}}"#)
                .expect("session with capabilities");
        assert!(enabled.capabilities.feedback);
    }
}
