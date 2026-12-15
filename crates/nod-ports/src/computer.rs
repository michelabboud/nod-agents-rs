//! Port of upstream `src/ports/computer.ts`: the container-browser
//! surface (the `Computer` port **is** the browser; the model-facing
//! desktop `computer` tool is a different surface owned by a later
//! slice).
//!
//! Intent types only — no vendor, protocol, or transport types cross
//! this boundary (the `nod-providers` browser client maps these to
//! the newline-JSON container protocol). Cancellation uses
//! `tokio_util::sync::CancellationToken` in place of `AbortSignal`,
//! matching the speech port.
//!
//! Recorded Slice 8 decisions carried by this module's docs:
//! - The loopback SSRF proxy stays container-side (inside the
//!   `nod-browser` worker next to Chromium); this port carries no
//!   proxy surface. Host-side public-URL validation lives in the
//!   providers client and reuses the shared public-address guard.
//! - `view` collects frames in the Phase 4 core client; the live
//!   ack-paced streaming endpoint is layered on later without
//!   changing the other methods.

use std::collections::BTreeMap;
use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Host->worker request cap (upstream `browserRequestBytes`,
/// `ports/computer.ts:74`).
pub const BROWSER_REQUEST_BYTES: usize = 16 * 1024 * 1024;
/// Worker->host response cap (container protocol `responseBytes`).
pub const BROWSER_RESPONSE_BYTES: usize = 17 * 1024 * 1024;
/// Still-image cap for screenshots/checkout images (protocol
/// `imageBytes`).
pub const BROWSER_IMAGE_BYTES: usize = 12 * 1024 * 1024;
/// One transfer chunk cap (protocol `transferBytes`); upload data
/// frames and download chunk frames stay within it.
pub const BROWSER_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Download/upload file cap (upstream `fileBytes`, shared/files).
pub const BROWSER_FILE_BYTES: usize = 90 * 1024 * 1024;

/// Browser error codes (upstream `shared/browser-errors.ts`, 24
/// codes) plus the three container-wire codes (`cancelled`,
/// `locked`, `unavailable`) that never reach the model verbatim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BrowserErrorCode {
    ClickIntercepted,
    NavigationFailed,
    ActionFailed,
    DialogOpen,
    NotOpen,
    StartFailed,
    Restarted,
    ObservationFailed,
    SnapshotScopeMissing,
    SnapshotScopeInvalid,
    WaitConditionRequired,
    CardPaused,
    ScriptPaused,
    CardReload,
    CardField,
    CardDisabled,
    CardSite,
    CardTotal,
    CardUnread,
    CardChanged,
    /// A payment frame navigated to another origin while card
    /// fields were being prepared (upstream
    /// `browser_card_frame_moved`, 4369bb17): nothing was entered,
    /// and the detail names the from/to origins.
    CardFrameMoved,
    TargetChanged,
    ScriptWrites,
    DownloadControl,
    SessionsBusy,
    /// Wire `cancelled`: the caller cancelled the operation.
    Cancelled,
    /// Wire `locked`: credential entry in progress (HTTP 423).
    Locked,
    /// Wire `unavailable`: no browser is configured or reachable.
    Unavailable,
}

impl BrowserErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ClickIntercepted => "browser_click_intercepted",
            Self::NavigationFailed => "browser_navigation_failed",
            Self::ActionFailed => "browser_action_failed",
            Self::DialogOpen => "browser_dialog_open",
            Self::NotOpen => "browser_not_open",
            Self::StartFailed => "browser_start_failed",
            Self::Restarted => "browser_restarted",
            Self::ObservationFailed => "browser_observation_failed",
            Self::SnapshotScopeMissing => "browser_snapshot_scope_missing",
            Self::SnapshotScopeInvalid => "browser_snapshot_scope_invalid",
            Self::WaitConditionRequired => "browser_wait_condition_required",
            Self::CardPaused => "browser_card_paused",
            Self::ScriptPaused => "browser_script_paused",
            Self::CardReload => "browser_card_reload",
            Self::CardField => "browser_card_field",
            Self::CardDisabled => "browser_card_disabled",
            Self::CardSite => "browser_card_site",
            Self::CardTotal => "browser_card_total",
            Self::CardUnread => "browser_card_unread",
            Self::CardChanged => "browser_card_changed",
            Self::CardFrameMoved => "browser_card_frame_moved",
            Self::TargetChanged => "browser_target_changed",
            Self::ScriptWrites => "browser_script_writes",
            Self::DownloadControl => "browser_download_control",
            Self::SessionsBusy => "browser_sessions_busy",
            Self::Cancelled => "cancelled",
            Self::Locked => "locked",
            Self::Unavailable => "unavailable",
        }
    }

    /// Parse a wire/protocol error string. Unknown strings return
    /// `None` so callers can fall back to `ActionFailed` with the
    /// original detail preserved.
    pub fn from_wire_str(value: &str) -> Option<Self> {
        Some(match value {
            "browser_click_intercepted" => Self::ClickIntercepted,
            "browser_navigation_failed" => Self::NavigationFailed,
            "browser_action_failed" => Self::ActionFailed,
            "browser_dialog_open" => Self::DialogOpen,
            "browser_not_open" => Self::NotOpen,
            "browser_start_failed" => Self::StartFailed,
            "browser_restarted" => Self::Restarted,
            "browser_observation_failed" => Self::ObservationFailed,
            "browser_snapshot_scope_missing" => Self::SnapshotScopeMissing,
            "browser_snapshot_scope_invalid" => Self::SnapshotScopeInvalid,
            "browser_wait_condition_required" => Self::WaitConditionRequired,
            "browser_card_paused" => Self::CardPaused,
            "browser_script_paused" => Self::ScriptPaused,
            "browser_card_reload" => Self::CardReload,
            "browser_card_field" => Self::CardField,
            "browser_card_disabled" => Self::CardDisabled,
            "browser_card_site" => Self::CardSite,
            "browser_card_total" => Self::CardTotal,
            "browser_card_unread" => Self::CardUnread,
            "browser_card_changed" => Self::CardChanged,
            "browser_card_frame_moved" => Self::CardFrameMoved,
            "browser_target_changed" => Self::TargetChanged,
            "browser_script_writes" => Self::ScriptWrites,
            "browser_download_control" => Self::DownloadControl,
            "browser_sessions_busy" => Self::SessionsBusy,
            "cancelled" => Self::Cancelled,
            "locked" => Self::Locked,
            "unavailable" => Self::Unavailable,
            _ => return None,
        })
    }
}

/// Typed browser failure. `not_run` marks failures proven to have
/// happened before dispatch (approval-replay target changes), so
/// the approvals layer records `expired` instead of `uncertain`.
/// `status_code` carries 423 for the credential lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserError {
    pub code: BrowserErrorCode,
    pub detail: Option<String>,
    pub status_code: Option<u16>,
    pub not_run: bool,
}

impl BrowserError {
    pub fn new(code: BrowserErrorCode) -> Self {
        Self {
            code,
            detail: None,
            status_code: None,
            not_run: false,
        }
    }

    pub fn with_detail(code: BrowserErrorCode, detail: impl Into<String>) -> Self {
        Self {
            detail: Some(detail.into()),
            ..Self::new(code)
        }
    }

    /// Fail-closed "no browser here": nothing was spawned or sent.
    pub fn unavailable(detail: impl Into<String>) -> Self {
        Self::with_detail(BrowserErrorCode::Unavailable, detail)
    }

    /// Credential-entry lock (wire `locked`, HTTP 423).
    pub fn locked(detail: impl Into<String>) -> Self {
        Self {
            status_code: Some(423),
            ..Self::with_detail(BrowserErrorCode::Locked, detail)
        }
    }

    /// Approval-binding mismatch detected before commit.
    pub fn target_changed(detail: impl Into<String>) -> Self {
        Self {
            not_run: true,
            ..Self::with_detail(BrowserErrorCode::TargetChanged, detail)
        }
    }

    pub fn is_locked(&self) -> bool {
        self.code == BrowserErrorCode::Locked || self.status_code == Some(423)
    }
}

impl fmt::Display for BrowserError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(detail) => write!(f, "{}: {}", self.code.as_str(), detail),
            None => write!(f, "{}", self.code.as_str()),
        }
    }
}

impl std::error::Error for BrowserError {}

pub type BrowserResult<T> = Result<T, BrowserError>;

/// The 21 `BrowserAction.action` values (upstream
/// `ports/computer.ts:18-40`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowserActionKind {
    #[default]
    Open,
    Snapshot,
    Click,
    Fill,
    Type,
    Press,
    Scroll,
    Select,
    Check,
    Uncheck,
    Hover,
    Drag,
    Back,
    Forward,
    Reload,
    TabList,
    TabSwitch,
    Evaluate,
    Wait,
    AcceptDialog,
    DismissDialog,
}

/// `load` values for the `wait` action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LoadState {
    #[serde(rename = "load")]
    Load,
    #[serde(rename = "domcontentloaded")]
    DomContentLoaded,
    #[serde(rename = "networkidle")]
    NetworkIdle,
}

/// `direction` values for the `scroll` action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScrollDirection {
    Up,
    Down,
}

/// A fractional page point (`x`/`y` are fractions in `0..=1`).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct BrowserPoint {
    pub x: f64,
    pub y: f64,
}

/// One browser step (upstream `BrowserAction`, `computer.ts:18-64`).
/// All fields besides `action` are optional in the upstream wire
/// shape; the client validates each kind's requirements before
/// dispatch.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BrowserAction {
    pub action: BrowserActionKind,
    pub url: Option<String>,
    pub script: Option<String>,
    pub tab_id: Option<String>,
    pub selector: Option<String>,
    pub target_selector: Option<String>,
    pub x: Option<f64>,
    pub y: Option<f64>,
    pub points: Option<Vec<BrowserPoint>>,
    /// Gesture duration; upstream cap 120_000 ms.
    pub duration_ms: Option<u64>,
    pub text: Option<String>,
    pub key: Option<String>,
    pub load: Option<LoadState>,
    pub direction: Option<ScrollDirection>,
    pub amount: Option<f64>,
    /// Wait budget; upstream cap 120_000 ms.
    pub wait_ms: Option<u64>,
    pub offset: Option<u64>,
    pub time_zone: Option<String>,
    pub locale: Option<String>,
    pub expect_origin: Option<String>,
    pub expect_url: Option<String>,
    /// Expected tab target id (sha256 hex upstream).
    pub expect_target: Option<String>,
    /// Script classification hint: the caller asserts the script
    /// does not write to the page.
    pub read_only: Option<bool>,
    /// `false` returns an empty observation text (token saving).
    pub observe: Option<bool>,
}

impl BrowserAction {
    pub fn new(action: BrowserActionKind) -> Self {
        Self {
            action,
            ..Self::default()
        }
    }

    pub fn has_expectations(&self) -> bool {
        self.expect_origin.is_some() || self.expect_url.is_some() || self.expect_target.is_some()
    }

    pub fn expectations(&self) -> Expectations {
        Expectations {
            origin: self.expect_origin.clone(),
            url: self.expect_url.clone(),
            target: self.expect_target.clone(),
        }
    }

    /// Actions that never mutate the page (fencing exemption for
    /// `evaluate` depends on the `read_only` flag).
    pub fn is_read_only_kind(&self) -> bool {
        use BrowserActionKind::*;
        match self.action {
            Snapshot | TabList | Wait => true,
            Evaluate => self.read_only == Some(true),
            _ => false,
        }
    }
}

/// Approval-binding expectations checked before a committing
/// action runs (`expectOrigin/expectUrl/expectTarget`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Expectations {
    pub origin: Option<String>,
    pub url: Option<String>,
    pub target: Option<String>,
}

impl Expectations {
    pub fn any(&self) -> bool {
        self.origin.is_some() || self.url.is_some() || self.target.is_some()
    }

    /// Compare against a page identity. Any mismatch is a
    /// `TargetChanged` failure with `not_run` set.
    pub fn check(&self, origin: &str, url: &str, target: Option<&str>) -> BrowserResult<()> {
        if let Some(expected) = &self.origin
            && expected != origin
        {
            return Err(BrowserError::target_changed(format!(
                "expected origin {expected}, on {origin}"
            )));
        }
        if let Some(expected) = &self.url
            && expected != url
        {
            return Err(BrowserError::target_changed(format!(
                "expected url {expected}, on {url}"
            )));
        }
        if let Some(expected) = &self.target
            && target != Some(expected.as_str())
        {
            return Err(BrowserError::target_changed(format!(
                "expected target {expected}, on {}",
                target.unwrap_or("<none>")
            )));
        }
        Ok(())
    }
}

/// Result of one `act` step (upstream `BrowserObservation`).
/// `unmet` is set when a `wait` condition expired without throwing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BrowserObservation {
    pub text: String,
    pub url: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub unmet: bool,
}

/// One named control on the current page (approval binding).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserControl {
    pub role: String,
    pub name: String,
}

/// Form-submission destination of the current page
/// (`{method, to} | 'unknown'` upstream).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PageSubmits {
    Known { method: String, to: String },
    Unknown(String),
}

/// Approval-binding page read (upstream `BrowserPage`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BrowserPage {
    pub origin: String,
    pub url: String,
    pub target: Option<String>,
    pub controls: Vec<BrowserControl>,
    pub submits: Option<PageSubmits>,
    pub drop_target: Option<Vec<BrowserControl>>,
    pub dialog: Option<String>,
}

/// Download selector/url/naming inputs (upstream
/// `BrowserDownloadInput`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BrowserDownloadInput {
    pub selector: Option<String>,
    pub url: Option<String>,
    pub name: Option<String>,
    pub expect_origin: Option<String>,
    pub expect_url: Option<String>,
    pub expect_target: Option<String>,
}

impl BrowserDownloadInput {
    pub fn expectations(&self) -> Expectations {
        Expectations {
            origin: self.expect_origin.clone(),
            url: self.expect_url.clone(),
            target: self.expect_target.clone(),
        }
    }
}

/// One completed download. `bytes` is already size-capped and
/// MIME-sniffed by the client (`BROWSER_FILE_BYTES`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadedFile {
    pub bytes: Vec<u8>,
    pub name: String,
    pub mime_type: String,
}

/// Upload inputs (upstream `BrowserUploadInput`). `bytes` travel
/// as chunked data frames; the port carries them whole.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserUploadInput {
    pub selector: String,
    pub name: String,
    pub bytes: Vec<u8>,
    pub expect_origin: Option<String>,
    pub expect_url: Option<String>,
    pub expect_target: Option<String>,
}

impl BrowserUploadInput {
    pub fn expectations(&self) -> Expectations {
        Expectations {
            origin: self.expect_origin.clone(),
            url: self.expect_url.clone(),
            target: self.expect_target.clone(),
        }
    }
}

/// Credential field kind (upstream `CredentialKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CredentialKind {
    Identifier,
    Password,
    Otp,
}

/// A password selector: one field, or one field per OTP character.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CredentialSelector {
    Single(String),
    Multiple(Vec<String>),
}

/// Private credential entry (upstream `CredentialInput`). Field
/// values are secrets: `Debug` redacts them, and the client treats
/// the whole entry as masking material for later observations.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CredentialInput {
    pub thread_id: String,
    pub origin: String,
    pub kind: Option<CredentialKind>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub code: Option<String>,
    pub username_selector: Option<String>,
    pub password_selector: Option<CredentialSelector>,
    pub submit_selector: Option<String>,
}

impl fmt::Debug for CredentialInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialInput")
            .field("thread_id", &self.thread_id)
            .field("origin", &self.origin)
            .field("kind", &self.kind)
            .field("username", &self.username.as_ref().map(|_| "[redacted]"))
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("code", &self.code.as_ref().map(|_| "[redacted]"))
            .field("username_selector", &self.username_selector)
            .field("password_selector", &self.password_selector)
            .field("submit_selector", &self.submit_selector)
            .finish()
    }
}

/// Successful credential submission (upstream
/// `CredentialSubmission`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialSubmission {
    pub status: SubmissionStatus,
}

/// The only submission status upstream reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SubmissionStatus {
    #[default]
    Submitted,
}

/// One card-field selector, optionally with format/locale
/// (upstream `CardExpiryField`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CardExpiryField {
    Selector(String),
    Detailed {
        selector: String,
        format: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locale: Option<String>,
    },
}

/// Card field selectors (upstream `CardFields`). The string
/// fields name page fields; they never carry card values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CardFields {
    pub number: String,
    pub expiry: Option<CardExpiryField>,
    pub expiry_month: Option<CardExpiryField>,
    pub expiry_year: Option<CardExpiryField>,
    pub security_code: Option<String>,
    pub name: Option<String>,
}

/// Card values for one private entry (upstream `CardEntry.card`).
/// `Debug` redacts the number and security code.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CardDetails {
    pub card_number: String,
    pub expiry_month: u32,
    pub expiry_year: u32,
    pub cardholder: String,
    pub security_code: Option<String>,
}

impl fmt::Debug for CardDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CardDetails")
            .field("card_number", &"[redacted]")
            .field("expiry_month", &self.expiry_month)
            .field("expiry_year", &self.expiry_year)
            .field("cardholder", &self.cardholder)
            .field(
                "security_code",
                &self.security_code.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// One approved private card entry (upstream `CardEntry`).
/// `document`/`destinations` bind the entry to the exact page and
/// form destinations read back at approval time. `Debug` redacts
/// the card values via `CardDetails`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CardEntry {
    pub thread_id: String,
    pub fields: CardFields,
    pub document: String,
    pub destinations: BTreeMap<String, String>,
    pub submit_selector: Option<String>,
    pub card: CardDetails,
}

/// Card approval binding read (upstream `cardDestinations`
/// result): the document plus each field's form destination.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CardDestinations {
    pub document: String,
    pub destinations: BTreeMap<String, String>,
}

/// Credentials typed by the human during handoff, captured only
/// for values typed after the caller's `since` instant. `Debug`
/// redacts both secrets.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypedLogin {
    pub origin: String,
    pub username: String,
    pub password: String,
}

impl fmt::Debug for TypedLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedLogin")
            .field("origin", &self.origin)
            .field("username", &"[redacted]")
            .field("password", &"[redacted]")
            .finish()
    }
}

/// Human handoff input (upstream `shared/browser-handoff.ts`;
/// coordinates are page fractions in `0..=1`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HandoffInput {
    Mouse {
        event: MouseEvent,
        x: f64,
        y: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        button: Option<MouseButton>,
    },
    Wheel {
        #[serde(rename = "deltaX")]
        delta_x: i64,
        #[serde(rename = "deltaY")]
        delta_y: i64,
    },
    Text {
        text: String,
    },
    Copy,
    Key {
        key: String,
    },
}

/// Mouse event phase for `HandoffInput::Mouse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MouseEvent {
    Move,
    Down,
    Up,
}

/// Mouse button for `HandoffInput::Mouse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MouseButton {
    Left,
    Middle,
    Right,
}

/// One live-view frame. `image` is a JPEG in the upstream stream;
/// the port carries decoded bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserViewFrame {
    pub image: Vec<u8>,
    pub origin: Option<String>,
}

/// Cached screen freshness for a thread (upstream `screenStatus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScreenState {
    #[serde(rename = "live")]
    Live,
    #[serde(rename = "last_known")]
    LastKnown,
    #[serde(rename = "unavailable")]
    Unavailable,
}

/// Live frame sink for [`Computer::view_stream`] (same shape as
/// [`WorkspaceDataSink`]: invoked synchronously per frame).
pub type BrowserViewSink = std::sync::Arc<dyn Fn(BrowserViewFrame) + Send + Sync>;

/// Screen cache entry returned by `Computer::screen_status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ScreenStatus {
    pub state: ScreenState,
    pub captured_at: Option<String>,
}

impl Default for ScreenStatus {
    fn default() -> Self {
        Self {
            state: ScreenState::Unavailable,
            captured_at: None,
        }
    }
}

/// The browser port (upstream `Computer`, `ports/computer.ts:152-192`).
///
/// Implementations are fail-closed: with no browser configured,
/// every fallible method returns `Unavailable` without side
/// effects. Read-only methods (`screenshot`, `current_page`,
/// `typed_login`, read-only `act` kinds) never fence a session on
/// cancellation; mutating failures fence the thread's session
/// until an `open` recovers it (client contract, providers layer).
#[async_trait]
pub trait Computer: Send + Sync {
    async fn act(
        &self,
        thread_id: &str,
        action: &BrowserAction,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserObservation>;

    async fn download(
        &self,
        thread_id: &str,
        input: &BrowserDownloadInput,
        signal: CancellationToken,
    ) -> BrowserResult<DownloadedFile>;

    async fn upload(
        &self,
        thread_id: &str,
        input: &BrowserUploadInput,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserObservation>;

    /// Still PNG, or `None` when no screen is available. While
    /// credentials are being injected this fails `Locked` (423).
    async fn screenshot(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Option<Vec<u8>>>;

    /// One human handoff input. `Copy` returns the copied text.
    async fn control(
        &self,
        thread_id: &str,
        input: &HandoffInput,
        signal: CancellationToken,
    ) -> BrowserResult<Option<String>>;

    /// Live-view frames. The core client collects frames until
    /// the stream ends, the frame cap is reached, or `signal`
    /// cancels (which returns the frames collected so far); the
    /// streaming handoff endpoint layers over the same transport.
    async fn view(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Vec<BrowserViewFrame>>;

    /// Streaming live-view: each frame is pushed to `sink` as it
    /// arrives (upstream `computer.view` async iterator). The
    /// default impl drains the batch [`Self::view`] collection
    /// into the sink, keeping existing implementations compiling;
    /// the bridge client overrides it to forward frames live.
    /// Returns when the view stream ends or `signal` cancels.
    async fn view_stream(
        &self,
        thread_id: &str,
        signal: CancellationToken,
        sink: BrowserViewSink,
    ) -> BrowserResult<()> {
        let frames = self.view(thread_id, signal).await?;
        for frame in frames {
            sink(frame);
        }
        Ok(())
    }

    /// Handoff typed-login capture. Optional upstream; the
    /// default captures nothing.
    async fn typed_login(
        &self,
        _thread_id: &str,
        _since_ms: u64,
        _signal: CancellationToken,
    ) -> BrowserResult<Option<TypedLogin>> {
        Ok(None)
    }

    /// Cached screen freshness; never fails and never blocks.
    async fn screen_status(&self, thread_id: &str) -> ScreenStatus;

    async fn inject_credentials(
        &self,
        input: &CredentialInput,
        signal: CancellationToken,
    ) -> BrowserResult<CredentialSubmission>;

    async fn fill_card(&self, input: &CardEntry, signal: CancellationToken) -> BrowserResult<()>;

    async fn card_destinations(
        &self,
        thread_id: &str,
        fields: &CardFields,
        signal: CancellationToken,
    ) -> BrowserResult<CardDestinations>;

    async fn checkout_image(
        &self,
        thread_id: &str,
        signal: CancellationToken,
    ) -> BrowserResult<Vec<u8>>;

    async fn current_page(
        &self,
        thread_id: &str,
        step: Option<&BrowserAction>,
        signal: CancellationToken,
    ) -> BrowserResult<BrowserPage>;

    /// Eviction shield: held sessions are never evicted.
    async fn hold(
        &self,
        thread_id: &str,
        held: bool,
        signal: CancellationToken,
    ) -> BrowserResult<()>;

    /// Close the tab; screen files survive for `last_known`.
    async fn close(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()>;

    /// Delete downloads, screen files, and metadata for a thread.
    async fn clear(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()>;

    /// Like `clear`, and fence the thread against future use.
    async fn discard(&self, thread_id: &str, signal: CancellationToken) -> BrowserResult<()>;

    /// Close every session and the owner browser.
    async fn dispose(&self, signal: CancellationToken) -> BrowserResult<()>;
}

// ---- Workspace port (Slice 9, upstream `ports/computer.ts:193-241`) ------
//
// Intent types only. The `nod-providers` workspace client maps these
// onto per-command `docker exec` processes running the Python
// supervisor inside the `nod-workspace` container. `LOCAL_FILES_*`
// (owner-computer surface) is **not** executed through this port:
// plan Slice 9 keeps it behind the existing `localFiles` seams in
// `nod-server` (desktop-only, owner opt-in); only its action
// vocabulary is pinned below so callers route, never execute here.

/// Supervisor request-line cap: one JSON line, at most 1 MiB
/// (upstream `command.ts` request guard).
pub const WORKSPACE_REQUEST_BYTES: usize = 1024 * 1024;
/// Default `exec` timeout (upstream `index.ts` session exec).
pub const WORKSPACE_DEFAULT_TIMEOUT_MS: u64 = 600_000;
/// Minimum enforced `exec` timeout (upstream clamps to 1 s).
pub const WORKSPACE_MIN_TIMEOUT_MS: u64 = 1_000;
/// Connected-CLI install step budget (upstream `cliInstallTimeoutMs`).
pub const CLI_INSTALL_TIMEOUT_MS: u64 = 600_000;
/// Default connected-CLI run budget in seconds (upstream session).
pub const CONNECTED_CLI_DEFAULT_TIMEOUT_SECONDS: u64 = 3_540;
/// Artifact read chunk (upstream `artifactChunk`).
pub const ARTIFACT_CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Artifact write chunk, raw bytes per helper call (upstream).
pub const ARTIFACT_WRITE_CHUNK_BYTES: usize = 512 * 1024;
/// Default transport output cap per command (upstream 16 MiB).
pub const WORKSPACE_DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;
/// Owner-computer read cap (`LOCAL_FILES_READ`, upstream 256 KiB).
pub const LOCAL_FILES_READ_BYTES: usize = 256 * 1024;
/// Owner-computer write cap (`LOCAL_FILES_WRITE`, upstream 1 MiB).
pub const LOCAL_FILES_WRITE_BYTES: usize = 1024 * 1024;
/// Owner-computer batch cap (move/trash, upstream 200).
pub const LOCAL_FILES_BATCH: usize = 200;

/// Workspace failure codes. `not_run` marks failures proven before
/// dispatch (bad paths, fail-closed, confinement) so approvals
/// settle `expired`; `uncertain` marks failures where process death
/// could not be proven until the stop-check ran (supervision latch).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkspaceErrorCode {
    InvalidPath,
    InvalidThread,
    PathEscapes,
    Symlink,
    Missing,
    NotFile,
    IsDirectory,
    NotDirectory,
    TooLarge,
    Changed,
    NoSpace,
    Permission,
    ReadOnly,
    NameTooLong,
    MissingBase,
    Cancelled,
    Timeout,
    InstallTimeout,
    OutputLimit,
    ConnectionClosed,
    InvalidRequest,
    Failed,
    Uncertain,
    Unavailable,
}

impl WorkspaceErrorCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidPath => "workspace_invalid_path",
            Self::InvalidThread => "workspace_invalid_thread",
            Self::PathEscapes => "workspace_path_escapes",
            Self::Symlink => "workspace_symlink",
            Self::Missing => "workspace_missing",
            Self::NotFile => "workspace_not_file",
            Self::IsDirectory => "workspace_is_directory",
            Self::NotDirectory => "workspace_not_directory",
            Self::TooLarge => "workspace_too_large",
            Self::Changed => "workspace_changed",
            Self::NoSpace => "workspace_no_space",
            Self::Permission => "workspace_permission",
            Self::ReadOnly => "workspace_read_only",
            Self::NameTooLong => "workspace_name_too_long",
            Self::MissingBase => "workspace_missing_base",
            Self::Cancelled => "cancelled",
            Self::Timeout => "workspace_timeout",
            Self::InstallTimeout => "workspace_install_timeout",
            Self::OutputLimit => "workspace_output_limit",
            Self::ConnectionClosed => "workspace_connection_closed",
            Self::InvalidRequest => "workspace_invalid_request",
            Self::Failed => "workspace_failed",
            Self::Uncertain => "workspace_uncertain",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Typed workspace failure (mirror of `BrowserError` shape).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceError {
    pub code: WorkspaceErrorCode,
    pub detail: Option<String>,
    pub not_run: bool,
    pub uncertain: bool,
}

impl WorkspaceError {
    pub fn new(code: WorkspaceErrorCode) -> Self {
        Self {
            code,
            detail: None,
            not_run: false,
            uncertain: false,
        }
    }

    pub fn with_detail(code: WorkspaceErrorCode, detail: impl Into<String>) -> Self {
        Self {
            detail: Some(detail.into()),
            ..Self::new(code)
        }
    }

    /// Proven before dispatch: nothing ran on the workspace.
    pub fn not_run(code: WorkspaceErrorCode, detail: impl Into<String>) -> Self {
        Self {
            not_run: true,
            ..Self::with_detail(code, detail)
        }
    }

    /// Fail-closed "no workspace here": nothing spawned or sent.
    pub fn unavailable(detail: impl Into<String>) -> Self {
        Self::not_run(WorkspaceErrorCode::Unavailable, detail)
    }

    /// Death unproven: the supervision layer must run the
    /// stop-check (and latch on failure) before reuse.
    pub fn uncertain(detail: impl Into<String>) -> Self {
        Self {
            uncertain: true,
            ..Self::with_detail(WorkspaceErrorCode::Uncertain, detail)
        }
    }

    pub fn cancelled(detail: impl Into<String>) -> Self {
        Self::with_detail(WorkspaceErrorCode::Cancelled, detail)
    }
}

impl fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.detail {
            Some(detail) => write!(f, "{}: {}", self.code.as_str(), detail),
            None => write!(f, "{}", self.code.as_str()),
        }
    }
}

impl std::error::Error for WorkspaceError {}

pub type WorkspaceResult<T> = Result<T, WorkspaceError>;

/// Connected-CLI install source (upstream `CliSource`). The URL
/// `sha256` pin is optional upstream (the supervisor computes and
/// records the digest when absent); Slice 9 keeps parity and relies
/// on the sealed per-CLI install tree plus one-shot temp home.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CliSource {
    Npm {
        npm: String,
    },
    Pypi {
        pypi: String,
    },
    Url {
        url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sha256: Option<String>,
    },
}

/// One saved connected CLI path (upstream `ConnectedCli`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectedCli {
    pub id: String,
    pub command: String,
    pub source: CliSource,
}

/// Connected-CLI run result (upstream `ConnectedCliResult`).
/// `output` is stdout+stderr concatenated as UTF-8 (lossy).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConnectedCliResult {
    pub exit_code: i32,
    pub output: String,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
}

/// Options for `WorkspaceSession::exec` (upstream
/// `WorkspaceExecOptions`; `signal` travels separately as a
/// `CancellationToken`). `on_data`, when set, receives every output
/// chunk live **and** output is still collected (capped) for the
/// result — a Rust superset of upstream's stream-only exec return.
pub type WorkspaceDataSink = std::sync::Arc<dyn Fn(&[u8]) + Send + Sync>;

#[derive(Default)]
pub struct WorkspaceExecOptions {
    pub input: Option<String>,
    pub timeout_ms: Option<u64>,
    pub max_bytes: Option<usize>,
    /// Session-notice flag (upstream `notices`); carried for parity,
    /// no transport effect in the docker core.
    pub session_notice: bool,
    pub on_data: Option<WorkspaceDataSink>,
}

impl fmt::Debug for WorkspaceExecOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkspaceExecOptions")
            .field("input", &self.input)
            .field("timeout_ms", &self.timeout_ms)
            .field("max_bytes", &self.max_bytes)
            .field("session_notice", &self.session_notice)
            .field("on_data", &self.on_data.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Collected `exec` result. Upstream returns only the exit code
/// (bytes go to `onData`); the Rust core also returns the capped
/// collected streams so callers that need them need no second pass.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkspaceExecResult {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Why an artifact is being read (upstream `readArtifact` purpose).
/// The docker core treats both purposes identically today.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactPurpose {
    Attachment,
    Publication,
}

/// Owner-computer file actions (upstream `localFileSchemas`). Pinned
/// for routing only: execution stays behind the `localFiles` seams
/// in `nod-server` (Slice 9 OUT clause) and must never dispatch
/// through the workspace container port.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LocalFilesAction {
    List,
    Read,
    Import,
    CreateFolder,
    Move,
    Trash,
    Write,
    Edit,
    Export,
    KeepOut,
}

impl LocalFilesAction {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::List => "LOCAL_FILES_LIST",
            Self::Read => "LOCAL_FILES_READ",
            Self::Import => "LOCAL_FILES_IMPORT",
            Self::CreateFolder => "LOCAL_FILES_CREATE_FOLDER",
            Self::Move => "LOCAL_FILES_MOVE",
            Self::Trash => "LOCAL_FILES_TRASH",
            Self::Write => "LOCAL_FILES_WRITE",
            Self::Edit => "LOCAL_FILES_EDIT",
            Self::Export => "LOCAL_FILES_EXPORT",
            Self::KeepOut => "LOCAL_FILES_KEEP_OUT",
        }
    }

    pub fn from_wire_str(value: &str) -> Option<Self> {
        Some(match value {
            "LOCAL_FILES_LIST" => Self::List,
            "LOCAL_FILES_READ" => Self::Read,
            "LOCAL_FILES_IMPORT" => Self::Import,
            "LOCAL_FILES_CREATE_FOLDER" => Self::CreateFolder,
            "LOCAL_FILES_MOVE" => Self::Move,
            "LOCAL_FILES_TRASH" => Self::Trash,
            "LOCAL_FILES_WRITE" => Self::Write,
            "LOCAL_FILES_EDIT" => Self::Edit,
            "LOCAL_FILES_EXPORT" => Self::Export,
            "LOCAL_FILES_KEEP_OUT" => Self::KeepOut,
            _ => return None,
        })
    }
}

/// True for every `LOCAL_FILES_*` wire action name.
pub fn is_local_files_action(value: &str) -> bool {
    LocalFilesAction::from_wire_str(value).is_some()
}

/// Unix group every bot workspace user runs under (upstream
/// `botGroup`, `docker/command.ts`): the shared `team/` folder
/// is group-writable so bots can read each other's notes while
/// only the owning uid can write its own.
pub const BOT_GROUP: u32 = 1003;

/// Lowest assignable bot uid (upstream `botAccount` range
/// `100_000..=1_000_000_000`; the `bots.uid` column assigns from
/// `100000` upward per owner).
pub const BOT_UID_MIN: u32 = 100_000;

/// Highest assignable bot uid (upstream `botAccount` ceiling).
pub const BOT_UID_MAX: u32 = 1_000_000_000;

/// One bot's workspace identity (upstream `BotAccount` in
/// `docker/command.ts`, carried on `Workspace.open`'s optional
/// `bot` and on `Workspace.retireBot`). The `id` is the bot row
/// uuid (upstream `botIdentity` shape); the `uid` is the
/// per-owner sequence the `bots` table assigned at creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BotAccount {
    pub id: Uuid,
    pub uid: u32,
}

impl BotAccount {
    /// Validate the uid range (upstream `botAccount` throws
    /// `Invalid bot user.` outside it). Returns `self` so call
    /// sites can validate-and-keep in one expression.
    pub fn validate(self) -> WorkspaceResult<Self> {
        if !(BOT_UID_MIN..=BOT_UID_MAX).contains(&self.uid) {
            return Err(WorkspaceError::not_run(
                WorkspaceErrorCode::InvalidRequest,
                "Invalid bot user.",
            ));
        }
        Ok(self)
    }

    /// The `docker exec --user` value for this bot
    /// (`<uid>:1003`, upstream `launcher`).
    pub fn user(&self) -> String {
        format!("{}:{BOT_GROUP}", self.uid)
    }
}

/// One task workspace inside the container (upstream
/// `WorkspaceSession`). `path` is the in-container absolute path
/// (`/workspace/<threadId>`). Implementations are fail-closed and
/// supervision-latched: after an unprovable death the session (and
/// its workspace) reports unavailable until process death is proven
/// stopped or the process restarts.
#[async_trait]
pub trait WorkspaceSession: Send + Sync {
    fn path(&self) -> &str;
    fn instructions(&self) -> &str;
    fn available(&self) -> bool;

    async fn exec(
        &self,
        script: &str,
        options: &WorkspaceExecOptions,
        signal: CancellationToken,
    ) -> WorkspaceResult<WorkspaceExecResult>;

    /// Run a saved connected CLI as its own Unix user. Default:
    /// unavailable (upstream makes the method optional; only
    /// workspaces wired with a connected-command runner expose it).
    async fn run_connected_cli(
        &self,
        _cli: &ConnectedCli,
        _args: &[String],
        _environment: &std::collections::BTreeMap<String, String>,
        _timeout_seconds: Option<u64>,
        _signal: CancellationToken,
    ) -> WorkspaceResult<ConnectedCliResult> {
        Err(WorkspaceError::unavailable(
            "connected CLIs are not available in this workspace",
        ))
    }
}

/// The workspace port (upstream `Workspace`). `open` is synchronous
/// upstream; here it validates the thread/workspace-root binding
/// and returns the session handle.
#[async_trait]
pub trait Workspace: Send + Sync {
    fn connected_cli_available(&self) -> bool;
    fn available(&self) -> bool;

    async fn open(
        &self,
        thread_id: &str,
        workspace_path: &std::path::Path,
        signal: CancellationToken,
    ) -> WorkspaceResult<std::sync::Arc<dyn WorkspaceSession>>;

    /// Open a session, optionally as one bot (upstream
    /// `Workspace.open`'s optional `bot` input; plan 06 slice
    /// 6G drift note: the Rust trait keeps `open`'s frozen
    /// three-argument shape for its non-owned callers
    /// (`approvals.rs`) and carries the bot here instead).
    /// `None` is exactly [`Workspace::open`]. The default
    /// fails closed for `Some(bot)`: a bot session must never
    /// silently run as the shared `node` user, so a workspace
    /// without bot support refuses rather than degrades.
    async fn open_bot(
        &self,
        thread_id: &str,
        workspace_path: &std::path::Path,
        signal: CancellationToken,
        bot: Option<BotAccount>,
    ) -> WorkspaceResult<std::sync::Arc<dyn WorkspaceSession>> {
        match bot {
            None => self.open(thread_id, workspace_path, signal).await,
            Some(bot) => {
                let _ = bot.validate()?;
                Err(WorkspaceError::unavailable(
                    "bot workspaces are not available in this workspace",
                ))
            }
        }
    }

    /// Retire one bot's workspace footprint (upstream optional
    /// `Workspace.retireBot`): stop the bot user's processes
    /// and remove its `team/<botId>.md` note. The default
    /// fails closed (unavailable) so callers never mistake an
    /// unretired workspace for a cleaned one.
    async fn retire_bot(
        &self,
        _thread_id: &str,
        bot: BotAccount,
        _signal: CancellationToken,
    ) -> WorkspaceResult<()> {
        let _ = bot.validate()?;
        Err(WorkspaceError::unavailable(
            "bot workspace retirement is not available in this workspace",
        ))
    }

    async fn read_artifact(
        &self,
        thread_id: &str,
        path: &str,
        max_bytes: usize,
        purpose: Option<ArtifactPurpose>,
        signal: CancellationToken,
    ) -> WorkspaceResult<Vec<u8>>;

    async fn write_artifact(
        &self,
        thread_id: &str,
        path: &str,
        bytes: &[u8],
        signal: CancellationToken,
    ) -> WorkspaceResult<()>;

    /// Poison the in-process handle only; the container itself is
    /// never stopped or removed by the server (operator/compose
    /// owns container lifecycle, upstream parity).
    async fn dispose(&self, signal: CancellationToken) -> WorkspaceResult<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_codes_round_trip_wire_strings() {
        let codes = [
            BrowserErrorCode::ClickIntercepted,
            BrowserErrorCode::NavigationFailed,
            BrowserErrorCode::ActionFailed,
            BrowserErrorCode::DialogOpen,
            BrowserErrorCode::NotOpen,
            BrowserErrorCode::StartFailed,
            BrowserErrorCode::Restarted,
            BrowserErrorCode::ObservationFailed,
            BrowserErrorCode::SnapshotScopeMissing,
            BrowserErrorCode::SnapshotScopeInvalid,
            BrowserErrorCode::WaitConditionRequired,
            BrowserErrorCode::CardPaused,
            BrowserErrorCode::ScriptPaused,
            BrowserErrorCode::CardReload,
            BrowserErrorCode::CardField,
            BrowserErrorCode::CardDisabled,
            BrowserErrorCode::CardSite,
            BrowserErrorCode::CardTotal,
            BrowserErrorCode::CardUnread,
            BrowserErrorCode::CardChanged,
            BrowserErrorCode::TargetChanged,
            BrowserErrorCode::ScriptWrites,
            BrowserErrorCode::DownloadControl,
            BrowserErrorCode::SessionsBusy,
            BrowserErrorCode::Cancelled,
            BrowserErrorCode::Locked,
            BrowserErrorCode::Unavailable,
        ];
        for code in codes {
            assert_eq!(BrowserErrorCode::from_wire_str(code.as_str()), Some(code));
        }
        assert_eq!(BrowserErrorCode::from_wire_str("browser_nope"), None);
        assert_eq!(BrowserErrorCode::from_wire_str(""), None);
    }

    #[test]
    fn locked_error_carries_423_and_target_changed_is_not_run() {
        let locked = BrowserError::locked("injecting");
        assert!(locked.is_locked());
        assert_eq!(locked.status_code, Some(423));
        let changed = BrowserError::target_changed("moved");
        assert!(changed.not_run);
        assert_eq!(changed.code, BrowserErrorCode::TargetChanged);
    }

    #[test]
    fn expectations_match_and_mismatch() {
        let expect = Expectations {
            origin: Some("https://example.com".into()),
            url: Some("https://example.com/a".into()),
            target: Some("t1".into()),
        };
        assert!(
            expect
                .check("https://example.com", "https://example.com/a", Some("t1"))
                .is_ok()
        );
        for (origin, url, target) in [
            ("https://other.com", "https://example.com/a", Some("t1")),
            ("https://example.com", "https://example.com/b", Some("t1")),
            ("https://example.com", "https://example.com/a", Some("t2")),
            ("https://example.com", "https://example.com/a", None),
        ] {
            let err = expect.check(origin, url, target).unwrap_err();
            assert_eq!(err.code, BrowserErrorCode::TargetChanged);
            assert!(err.not_run);
        }
        assert!(
            Expectations::default()
                .check("anything", "anything", None)
                .is_ok()
        );
    }

    #[test]
    fn action_serde_uses_upstream_field_names() {
        let action = BrowserAction {
            action: BrowserActionKind::Wait,
            text: Some("ready".into()),
            wait_ms: Some(5000),
            ..BrowserAction::default()
        };
        let value = serde_json::to_value(&action).unwrap();
        assert_eq!(value["action"], "wait");
        assert_eq!(value["waitMs"], 5000);
        assert!(value.get("selector").is_none_or(|v| v.is_null()));
        let back: BrowserAction = serde_json::from_value(value).unwrap();
        assert_eq!(back, action);
    }

    #[test]
    fn secrets_debug_redacts() {
        let login = TypedLogin {
            origin: "https://example.com".into(),
            username: "someone".into(),
            password: "hunter2".into(),
        };
        let text = format!("{login:?}");
        assert!(!text.contains("hunter2"));
        assert!(!text.contains("someone"));
        let cred = CredentialInput {
            password: Some("hunter2".into()),
            ..CredentialInput::default()
        };
        assert!(!format!("{cred:?}").contains("hunter2"));
    }

    #[test]
    fn workspace_types_serde_and_local_files_vocabulary() {
        let cli = ConnectedCli {
            id: "123e4567-e89b-12d3-a456-426614174000".into(),
            command: "mycli".into(),
            source: CliSource::Url {
                url: "https://example.com/mycli".into(),
                sha256: None,
            },
        };
        let value = serde_json::to_value(&cli).unwrap();
        assert_eq!(value["command"], "mycli");
        assert_eq!(value["source"]["url"], "https://example.com/mycli");
        assert!(value["source"].get("sha256").is_none());
        let back: ConnectedCli = serde_json::from_value(value).unwrap();
        assert_eq!(back, cli);

        let npm = ConnectedCli {
            source: CliSource::Npm {
                npm: "pkg@1".into(),
            },
            ..cli
        };
        let value = serde_json::to_value(&npm).unwrap();
        assert_eq!(value["source"]["npm"], "pkg@1");

        for action in [
            LocalFilesAction::List,
            LocalFilesAction::Read,
            LocalFilesAction::Import,
            LocalFilesAction::CreateFolder,
            LocalFilesAction::Move,
            LocalFilesAction::Trash,
            LocalFilesAction::Write,
            LocalFilesAction::Edit,
            LocalFilesAction::Export,
            LocalFilesAction::KeepOut,
        ] {
            assert_eq!(
                LocalFilesAction::from_wire_str(action.as_str()),
                Some(action)
            );
            assert!(is_local_files_action(action.as_str()));
        }
        assert!(!is_local_files_action("LOCAL_FILES_NOPE"));
        assert!(!is_local_files_action("CONNECTED_CLI"));

        let un = WorkspaceError::unavailable("off");
        assert!(un.not_run && !un.uncertain);
        let unc = WorkspaceError::uncertain("lost");
        assert!(unc.uncertain && !unc.not_run);
    }
}
