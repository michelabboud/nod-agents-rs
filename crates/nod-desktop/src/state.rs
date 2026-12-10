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
//! Echo reconciliation: a successful POST persists the user message
//! server-side before responding, so the next full-state application
//! ([`AppState::apply_state`]) already contains it. Applying full
//! state therefore drops pending echoes. A state fetch that raced the
//! POST can briefly duplicate or flicker one echo; the next refresh
//! reconciles. Older-page application never touches echoes.

use nod_shared::Configuration;
use uuid::Uuid;

use crate::client::{MessageRole, MessageView, MessagesPage, Session, StateResponse};

/// Top-level connection status shown by the shell chrome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppStatus {
    /// Session/configuration/state not loaded yet.
    Connecting,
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
            last_error: None,
        }
    }

    pub fn status(&self) -> &AppStatus {
        &self.status
    }

    pub fn is_connecting(&self) -> bool {
        self.status == AppStatus::Connecting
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
}
