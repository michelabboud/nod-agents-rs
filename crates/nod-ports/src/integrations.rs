//! Integrations port (port of upstream `src/ports/integrations.ts`):
//! provider/session traits, connection error taxonomy, and
//! shared data types. The legacy lazy-download closure is
//! represented as an explicit marker struct; the server fetches
//! the bytes on demand.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::proactivity::{ObservationBatch, ObservationCursorExpired, ObservationQuery};

pub const DEFAULT_CONNECTION_SERVICE: &str = "https://composio.n8n.cloud";

pub const INTEGRATION_CATALOG_PROXY_ERROR_CODES: [&str; 14] = [
    "rate_limited",
    "installation_busy",
    "public_budget_exceeded",
    "provider_rate_limited",
    "service_unavailable",
    "security_service_unavailable",
    "public_access_unavailable",
    "provider_unavailable",
    "provider_request_failed",
    "catalog_unavailable",
    "operation_timeout",
    "invalid_limit_configuration",
    "invalid_provider_response",
    "unsafe_provider_response",
];

const INTEGRATION_CONNECTION_CODES: [&str; 40] = [
    "rate_limited",
    "installation_busy",
    "public_budget_exceeded",
    "provider_rate_limited",
    "service_unavailable",
    "security_service_unavailable",
    "public_access_unavailable",
    "provider_unavailable",
    "provider_request_failed",
    "catalog_unavailable",
    "operation_timeout",
    "invalid_limit_configuration",
    "invalid_provider_response",
    "unsafe_provider_response",
    "connections_unavailable",
    "not_found",
    "installation_enrollment_required",
    "installation_revoked",
    "browser_pairing_required",
    "account_unavailable",
    "account_revoking",
    "toolkit_unavailable",
    "invalid_callback",
    "invalid_ui_origin",
    "invalid_authentication",
    "expired_authentication",
    "request_already_used",
    "json_required",
    "invalid_json",
    "invalid_request",
    "request_too_large",
    "request_timeout",
    "upload_busy",
    "file_too_large",
    "invalid_file_data",
    "tool_account_mismatch",
    "invalid_upload_session",
    "invalid_storage_destination",
    "file_upload_failed",
    "file_verification_failed",
];

pub fn connection_code(value: &Value) -> Option<&'static str> {
    let text = value.as_str()?;
    INTEGRATION_CONNECTION_CODES
        .iter()
        .copied()
        .find(|code| *code == text)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionReason {
    Authorization,
    Permission,
    RateLimit,
    Timeout,
    Unavailable,
    InvalidRequest,
}

impl ConnectionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectionReason::Authorization => "authorization",
            ConnectionReason::Permission => "permission",
            ConnectionReason::RateLimit => "rate_limit",
            ConnectionReason::Timeout => "timeout",
            ConnectionReason::Unavailable => "unavailable",
            ConnectionReason::InvalidRequest => "invalid_request",
        }
    }
}

pub fn connection_reason(
    status: Option<i64>,
    timed_out: bool,
    unreachable: bool,
) -> Option<ConnectionReason> {
    match status {
        Some(401) => Some(ConnectionReason::Authorization),
        Some(403) => Some(ConnectionReason::Permission),
        Some(429) => Some(ConnectionReason::RateLimit),
        Some(408) | Some(504) => Some(ConnectionReason::Timeout),
        Some(code) if (500..=599).contains(&code) => Some(ConnectionReason::Unavailable),
        Some(code) if (400..=499).contains(&code) => Some(ConnectionReason::InvalidRequest),
        _ if timed_out => Some(ConnectionReason::Timeout),
        _ if unreachable => Some(ConnectionReason::Unavailable),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionPhase {
    Session,
    Link,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegrationConnectionError {
    pub reason: ConnectionReason,
    pub phase: ConnectionPhase,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub message: String,
}

impl IntegrationConnectionError {
    pub fn new(
        reason: ConnectionReason,
        phase: ConnectionPhase,
        status: Option<u16>,
        code: Option<&str>,
    ) -> Self {
        let mut message = if let Some(code) = code {
            format!("The connection service refused this request: {code}.")
        } else {
            match reason {
                ConnectionReason::Authorization | ConnectionReason::Permission => {
                    "The connection service could not authorize this request. Try connecting again, and contact support if it keeps failing."
                }
                ConnectionReason::RateLimit => {
                    "The connection service is receiving too many requests. Wait a moment, then try connecting again."
                }
                ConnectionReason::Timeout => {
                    "The connection service took too long to respond. Try connecting again."
                }
                ConnectionReason::InvalidRequest => {
                    "The connection service rejected this request. Try connecting again, and contact support if it keeps failing."
                }
                ConnectionReason::Unavailable => {
                    "The connection service could not complete the connection. Try connecting again shortly."
                }
            }
            .to_string()
        };
        if let Some(status) = status {
            message.push_str(&format!(" HTTP {status}."));
        }
        Self {
            reason,
            phase,
            status,
            code: code.map(str::to_string),
            message,
        }
    }

    pub fn status_code(&self) -> u16 {
        match self.reason {
            ConnectionReason::Authorization | ConnectionReason::Permission => 503,
            ConnectionReason::RateLimit => 429,
            ConnectionReason::Timeout => 504,
            // Upstream 6ef4527f: a service-reported 503 keeps its
            // status instead of collapsing to the generic 502, so
            // background refusals stay distinguishable downstream.
            _ if self.status == Some(503) => 503,
            _ => 502,
        }
    }
}

impl std::fmt::Display for IntegrationConnectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for IntegrationConnectionError {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationBackoff {
    pub until: i64,
    pub status: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IntegrationCatalogFailure {
    pub reason: ConnectionReason,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub message: String,
}

impl IntegrationCatalogFailure {
    pub fn new(reason: ConnectionReason, status: Option<u16>, code: Option<&str>) -> Self {
        let mut message = if code == Some("public_budget_exceeded") {
            "The app request limit has been reached. Wait for it to reset before trying again."
                .to_string()
        } else if code == Some("provider_rate_limited") {
            "The app provider is limiting requests. Wait for its limit to reset before trying again."
                .to_string()
        } else {
            match reason {
                ConnectionReason::RateLimit => {
                    "The app catalog is receiving too many requests. Wait a moment, then try again."
                }
                ConnectionReason::Timeout => {
                    "The app catalog took too long to respond. Try again shortly."
                }
                ConnectionReason::Authorization | ConnectionReason::Permission => {
                    "The app catalog could not authorize this request. Try again later."
                }
                ConnectionReason::InvalidRequest => {
                    "The app catalog request was rejected. Try again later."
                }
                _ => "The app catalog is unavailable. Try again later.",
            }
            .to_string()
        };
        if let Some(code) = code {
            message.push_str(&format!(" Proxy code: {code}."));
        }
        if let Some(status) = status {
            message.push_str(&format!(" HTTP {status}."));
        }
        Self {
            reason,
            status,
            code: code.map(str::to_string),
            message,
        }
    }

    pub fn status_code(&self) -> u16 {
        if self.status == Some(502) {
            502
        } else {
            match self.reason {
                ConnectionReason::RateLimit => 429,
                ConnectionReason::Timeout => 504,
                ConnectionReason::InvalidRequest => 502,
                _ => 503,
            }
        }
    }
}

impl std::fmt::Display for IntegrationCatalogFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for IntegrationCatalogFailure {}

pub const CATALOG_ACCESS_CODES: [&str; 3] = [
    "installation_enrollment_required",
    "installation_revoked",
    "browser_pairing_required",
];

#[derive(Debug, Clone, PartialEq)]
pub struct IntegrationCatalogAccessDenied {
    pub code: Option<String>,
    pub message: String,
}

impl IntegrationCatalogAccessDenied {
    pub fn new(code: Option<&str>) -> Self {
        let mut message = match code {
            Some("installation_enrollment_required") => {
                "This Nod installation needs enrollment for app access. Contact support if it remains blocked."
            }
            Some("installation_revoked") => {
                "App access for this Nod installation was revoked. Contact support to restore it."
            }
            Some("browser_pairing_required") => {
                "App access needs browser pairing. Complete the app connection in your browser, then try again."
            }
            _ => "The app catalog could not authorize this request. Contact support if it persists.",
        }
        .to_string();
        if let Some(code) = code {
            message.push_str(&format!(" Proxy code: {code}. HTTP 403."));
        }
        Self {
            code: code.map(str::to_string),
            message,
        }
    }
}

impl std::fmt::Display for IntegrationCatalogAccessDenied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for IntegrationCatalogAccessDenied {}

#[derive(Debug, Clone)]
pub struct IntegrationPermissionError(pub String);

impl std::fmt::Display for IntegrationPermissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for IntegrationPermissionError {}

#[derive(Debug, Clone)]
pub struct IntegrationInboxCursorExpired;

impl std::fmt::Display for IntegrationInboxCursorExpired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "The integration inbox cursor has expired.")
    }
}

impl std::error::Error for IntegrationInboxCursorExpired {}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegrationInboxTransientError {
    pub status: Option<u16>,
    pub code: Option<String>,
    pub retry_after_ms: i64,
    pub message: String,
}

impl IntegrationInboxTransientError {
    pub fn new(status: Option<u16>, code: Option<&str>) -> Self {
        let mut message = "The inbox check temporarily failed".to_string();
        if let Some(status) = status {
            message.push_str(&format!(" (HTTP {status})"));
        }
        if let Some(code) = code {
            message.push_str(&format!(": {code}"));
        }
        message.push('.');
        Self {
            retry_after_ms: if code == Some("public_budget_exceeded") {
                300_000
            } else {
                60_000
            },
            status,
            code: code.map(str::to_string),
            message,
        }
    }
}

impl std::fmt::Display for IntegrationInboxTransientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for IntegrationInboxTransientError {}

#[derive(Debug, Clone)]
pub struct ScheduledAppReadError(pub String);

impl std::fmt::Display for ScheduledAppReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ScheduledAppReadError {}

pub const SCHEDULED_READ_RETRY_DELAY_MIN_MS: i64 = 15_000;
pub const SCHEDULED_READ_RETRY_DELAY_MAX_MS: i64 = 45_000;

pub fn random_scheduled_read_retry_delay_ms(random: f64) -> i64 {
    let clamped = random.clamp(0.0, 1.0);
    (SCHEDULED_READ_RETRY_DELAY_MIN_MS as f64
        + clamped * (SCHEDULED_READ_RETRY_DELAY_MAX_MS - SCHEDULED_READ_RETRY_DELAY_MIN_MS) as f64)
        as i64
}

/// Unified integration error (upstream's distinct classes).
#[derive(Debug)]
pub enum IntegrationError {
    Connection(IntegrationConnectionError),
    Catalog(IntegrationCatalogFailure),
    CatalogAccessDenied(IntegrationCatalogAccessDenied),
    Permission(IntegrationPermissionError),
    InboxTransient(IntegrationInboxTransientError),
    InboxCursorExpired,
    ObservationCursorExpired(ObservationCursorExpired),
    Message(String),
}

impl IntegrationError {
    pub fn message(text: impl Into<String>) -> Self {
        IntegrationError::Message(text.into())
    }

    pub fn status_code(&self) -> u16 {
        match self {
            IntegrationError::Connection(error) => error.status_code(),
            IntegrationError::Catalog(error) => error.status_code(),
            IntegrationError::CatalogAccessDenied(_) => 403,
            IntegrationError::Permission(_) => 403,
            IntegrationError::InboxTransient(_) => 503,
            _ => 502,
        }
    }
}

impl std::fmt::Display for IntegrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IntegrationError::Connection(error) => write!(f, "{error}"),
            IntegrationError::Catalog(error) => write!(f, "{error}"),
            IntegrationError::CatalogAccessDenied(error) => write!(f, "{error}"),
            IntegrationError::Permission(error) => write!(f, "{error}"),
            IntegrationError::InboxTransient(error) => write!(f, "{error}"),
            IntegrationError::InboxCursorExpired => {
                write!(f, "The integration inbox cursor has expired.")
            }
            IntegrationError::ObservationCursorExpired(error) => write!(f, "{error}"),
            IntegrationError::Message(text) => write!(f, "{text}"),
        }
    }
}

impl std::error::Error for IntegrationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            IntegrationError::Connection(error) => Some(error),
            IntegrationError::Catalog(error) => Some(error),
            IntegrationError::CatalogAccessDenied(error) => Some(error),
            IntegrationError::Permission(error) => Some(error),
            IntegrationError::InboxTransient(error) => Some(error),
            IntegrationError::ObservationCursorExpired(error) => Some(error),
            _ => None,
        }
    }
}

impl From<IntegrationConnectionError> for IntegrationError {
    fn from(error: IntegrationConnectionError) -> Self {
        IntegrationError::Connection(error)
    }
}

impl From<IntegrationCatalogFailure> for IntegrationError {
    fn from(error: IntegrationCatalogFailure) -> Self {
        IntegrationError::Catalog(error)
    }
}

impl From<IntegrationCatalogAccessDenied> for IntegrationError {
    fn from(error: IntegrationCatalogAccessDenied) -> Self {
        IntegrationError::CatalogAccessDenied(error)
    }
}

impl From<IntegrationPermissionError> for IntegrationError {
    fn from(error: IntegrationPermissionError) -> Self {
        IntegrationError::Permission(error)
    }
}

impl From<IntegrationInboxTransientError> for IntegrationError {
    fn from(error: IntegrationInboxTransientError) -> Self {
        IntegrationError::InboxTransient(error)
    }
}

impl From<ObservationCursorExpired> for IntegrationError {
    fn from(error: ObservationCursorExpired) -> Self {
        IntegrationError::ObservationCursorExpired(error)
    }
}

impl From<IntegrationInboxCursorExpired> for IntegrationError {
    fn from(_error: IntegrationInboxCursorExpired) -> Self {
        IntegrationError::InboxCursorExpired
    }
}

// ---- Data types --------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationServiceInfo {
    pub slug: String,
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "logoUrl")]
    pub logo_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
}

pub struct BuiltinService {
    pub slug: &'static str,
    pub name: &'static str,
    pub description: &'static str,
}

pub const BUILTIN_SERVICES: [BuiltinService; 10] = [
    BuiltinService {
        slug: "gmail",
        name: "Gmail",
        description: "Find email and stay on top of replies.",
    },
    BuiltinService {
        slug: "googlecalendar",
        name: "Google Calendar",
        description: "Plan your time and follow meeting changes.",
    },
    BuiltinService {
        slug: "googledrive",
        name: "Google Drive",
        description: "Find files and keep documents within reach.",
    },
    BuiltinService {
        slug: "googlesheets",
        name: "Google Sheets",
        description: "Read and update your spreadsheets.",
    },
    BuiltinService {
        slug: "googledocs",
        name: "Google Docs",
        description: "Work with your notes and documents.",
    },
    BuiltinService {
        slug: "slack",
        name: "Slack",
        description: "Find conversations and keep up with your team.",
    },
    BuiltinService {
        slug: "notion",
        name: "Notion",
        description: "Find and work with your pages and databases.",
    },
    BuiltinService {
        slug: "linear",
        name: "Linear",
        description: "Find and work with your projects and issues.",
    },
    BuiltinService {
        slug: "n8n",
        name: "n8n",
        description: "Build, test and run your workflows and agents.",
    },
    BuiltinService {
        slug: "outlook",
        name: "Outlook",
        description: "Read email and plan your calendar.",
    },
];

pub fn builtin_service(slug: &str) -> Option<&'static BuiltinService> {
    BUILTIN_SERVICES.iter().find(|service| service.slug == slug)
}

#[derive(Debug, Clone)]
pub struct IntegrationFile {
    pub name: String,
    pub mime_type: String,
    pub bytes: Vec<u8>,
}

/// A downloadable file reference inside a tool result
/// (upstream's lazy `IntegrationDownload`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationDownload {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "mimeType")]
    pub mime_type: Option<String>,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchSuggestion {
    #[serde(rename = "useCase")]
    pub use_case: String,
    #[serde(rename = "primaryToolSlugs")]
    pub primary_tool_slugs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IntegrationSearch {
    pub tools: Value,
    pub suggestions: Vec<SearchSuggestion>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationAuthorization {
    pub account_id: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_secret: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationEvent {
    pub id: String,
    #[serde(rename = "ownerId")]
    pub owner_id: String,
    pub service: String,
    #[serde(rename = "accountId")]
    pub account_id: String,
    #[serde(rename = "subscriptionId")]
    pub subscription_id: String,
    pub trigger: String,
    pub data: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SentEmail {
    pub from: String,
    pub to: Vec<String>,
    pub automated: bool,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxSnippet {
    pub subject: String,
    pub snippet: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxThread {
    pub subject: String,
    pub from: String,
    pub received: String,
    pub messages: usize,
    #[serde(rename = "waitingOnYou")]
    pub waiting_on_you: bool,
    pub flagged: bool,
    pub automated: bool,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InboxPollMessage {
    pub id: String,
    #[serde(rename = "threadId")]
    pub thread_id: String,
    pub subject: String,
    pub sender: String,
    #[serde(rename = "receivedAt")]
    pub received_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntegrationInboxPoll {
    pub cursor: String,
    #[serde(rename = "hasMore")]
    pub has_more: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "retryAfterMs"
    )]
    pub retry_after_ms: Option<i64>,
    pub messages: Vec<InboxPollMessage>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectedApp {
    pub slug: String,
    pub name: String,
    pub status: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "connectionId"
    )]
    pub connection_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "accountId")]
    pub account_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountName"
    )]
    pub account_name: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "accountEmail"
    )]
    pub account_email: Option<String>,
    #[serde(rename = "supportsTriggers")]
    pub supports_triggers: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "triggersEnabled"
    )]
    pub triggers_enabled: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "triggerStatus"
    )]
    pub trigger_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "checkedAt")]
    pub checked_at: Option<String>,
    pub access: Vec<String>,
}

// ---- Traits -------------------------------------------------------------------

#[async_trait::async_trait]
pub trait IntegrationSession: Send + Sync {
    fn id(&self) -> &str;
    async fn authorize(
        &self,
        service: &str,
        callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError>;
    async fn search(&self, query: &str) -> Result<IntegrationSearch, IntegrationError>;
    async fn offers(&self, action: &str) -> Result<bool, IntegrationError>;
    async fn execute(
        &self,
        action: &str,
        args: &Map<String, Value>,
        account_id: Option<&str>,
    ) -> Result<Value, IntegrationError>;
    async fn upload(
        &self,
        action: &str,
        file: IntegrationFile,
        account_id: Option<&str>,
    ) -> Result<Value, IntegrationError>;
}

#[async_trait::async_trait]
pub trait ActivityReader: Send + Sync {
    async fn read(
        &self,
        account_id: &str,
        query: &ObservationQuery,
    ) -> Result<ObservationBatch, IntegrationError>;
    async fn change_token(&self, _account_id: &str) -> Result<String, IntegrationError> {
        Err(IntegrationError::message("change token unavailable"))
    }
    fn identity(&self, account_id: &str, _email: Option<&str>) -> String {
        account_id.to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionStatus {
    #[serde(rename = "pairingConfirmed")]
    pub pairing_confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct PendingCallback {
    pub account_id: String,
    pub verification_secret: Option<String>,
    pub service: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CallbackOutcome {
    pub state: String,
    #[serde(rename = "accountId")]
    pub account_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "pendingAccountId"
    )]
    pub pending_account_id: Option<String>,
    pub success: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReconnectAuthorization {
    pub account_id: String,
    pub url: String,
    pub verification_secret: Option<String>,
    pub auth_config_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InspectOutcome {
    pub active: bool,
    pub service: String,
    pub account_name: Option<String>,
    pub account_email: Option<String>,
    pub auth_config_id: Option<String>,
}

#[async_trait::async_trait]
pub trait IntegrationProvider: Send + Sync {
    fn id(&self) -> &str;
    fn configured(&self) -> bool;
    fn configuration_id(&self) -> Option<String> {
        None
    }
    fn owns_connection_url(&self, _url: &str) -> bool {
        false
    }
    fn connection_backoff(&self) -> Option<IntegrationBackoff> {
        None
    }
    fn supported_services(&self) -> Vec<String> {
        Vec::new()
    }
    async fn list_services(&self) -> Result<Vec<IntegrationServiceInfo>, IntegrationError> {
        Err(IntegrationError::message("service catalog unavailable"))
    }
    fn webhooks_configured(&self) -> bool {
        false
    }
    fn supports_subscriptions(&self) -> Vec<String> {
        Vec::new()
    }
    fn has_authorize(&self) -> bool {
        true
    }
    async fn authorize(
        &self,
        _owner_id: &str,
        _service: &str,
        _callback_url: &str,
    ) -> Result<IntegrationAuthorization, IntegrationError> {
        Err(IntegrationError::message("authorization unavailable"))
    }
    async fn connection_status(
        &self,
        _owner_id: &str,
        _url: &str,
    ) -> Result<ConnectionStatus, IntegrationError> {
        Err(IntegrationError::message("connection status unavailable"))
    }
    async fn create_session(
        &self,
        _owner_id: &str,
        _accounts: &BTreeMap<String, Vec<String>>,
    ) -> Result<std::sync::Arc<dyn IntegrationSession>, IntegrationError> {
        Err(IntegrationError::message("sessions unavailable"))
    }
    async fn delete_session(&self, _id: &str) -> Result<(), IntegrationError> {
        Ok(())
    }
    fn supports_reconnect(&self, _service: &str) -> bool {
        false
    }
    async fn reconnect_account(
        &self,
        _owner_id: &str,
        _service: &str,
        _account_id: &str,
        _callback_url: &str,
    ) -> Result<ReconnectAuthorization, IntegrationError> {
        Err(IntegrationError::message("reconnect unavailable"))
    }
    async fn inspect_account(
        &self,
        _id: &str,
        _owner_id: &str,
        _verify_owner: bool,
    ) -> Result<InspectOutcome, IntegrationError> {
        Err(IntegrationError::message("inspection unavailable"))
    }
    async fn delete_account(
        &self,
        _id: &str,
        _owner_id: Option<&str>,
    ) -> Result<(), IntegrationError> {
        Err(IntegrationError::message("deletion unavailable"))
    }
    async fn sent_emails(&self, _account_id: &str) -> Result<Vec<SentEmail>, IntegrationError> {
        Err(IntegrationError::message("sent mail unavailable"))
    }
    async fn inbox_snippets(
        &self,
        _account_id: &str,
    ) -> Result<Vec<InboxSnippet>, IntegrationError> {
        Err(IntegrationError::message("inbox snippets unavailable"))
    }
    async fn inbox_threads(&self, _account_id: &str) -> Result<Vec<InboxThread>, IntegrationError> {
        Err(IntegrationError::message("inbox threads unavailable"))
    }
    fn activity(&self, _service: &str) -> Option<std::sync::Arc<dyn ActivityReader>> {
        None
    }
    async fn poll_inbox(
        &self,
        _account_id: &str,
        _cursor: Option<String>,
    ) -> Result<IntegrationInboxPoll, IntegrationError> {
        Err(IntegrationError::message("inbox polling unavailable"))
    }
    async fn parse_callback(
        &self,
        _query: &Value,
        _pending: Option<&PendingCallback>,
    ) -> Result<CallbackOutcome, IntegrationError> {
        Err(IntegrationError::message("callback unavailable"))
    }
    async fn subscribe(
        &self,
        _owner_id: &str,
        _service: &str,
        _account_id: &str,
    ) -> Result<String, IntegrationError> {
        Err(IntegrationError::message(
            "Automatic updates are unavailable for this service.",
        ))
    }
    async fn unsubscribe(&self, _id: &str) -> Result<(), IntegrationError> {
        Err(IntegrationError::message(
            "Automatic updates are unavailable for this service.",
        ))
    }
    async fn verify_webhook(
        &self,
        _body: &Value,
        _headers: &BTreeMap<String, Vec<String>>,
    ) -> Result<IntegrationEvent, IntegrationError> {
        Err(IntegrationError::message("The webhook is not configured."))
    }
    fn matches_subscription(&self, _service: &str, _trigger: &str) -> bool {
        false
    }
}

/// Browser broker for interactive app authorization (upstream
/// `IntegrationConnectionBrowser`; desktop-owned, Phase 5).
pub type BrowserStartFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, String>> + Send>>;

#[async_trait::async_trait]
pub trait IntegrationConnectionBrowser: Send + Sync {
    async fn open(
        &self,
        id: &str,
        broker_origin: &str,
        start: std::sync::Arc<
            dyn Fn(Option<Value>, String, Option<Value>) -> BrowserStartFuture + Send + Sync,
        >,
        app: Option<&str>,
    ) -> Result<String, String>;
    fn owns(&self, url: &str) -> bool;
    fn remote(&self, url: &str) -> Option<String>;
    fn finish(&self, id: &str);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn connection_reason_mapping() {
        assert_eq!(
            connection_reason(Some(401), false, false),
            Some(ConnectionReason::Authorization)
        );
        assert_eq!(
            connection_reason(Some(403), false, false),
            Some(ConnectionReason::Permission)
        );
        assert_eq!(
            connection_reason(Some(429), false, false),
            Some(ConnectionReason::RateLimit)
        );
        assert_eq!(
            connection_reason(Some(408), false, false),
            Some(ConnectionReason::Timeout)
        );
        assert_eq!(
            connection_reason(Some(503), false, false),
            Some(ConnectionReason::Unavailable)
        );
        assert_eq!(
            connection_reason(Some(400), false, false),
            Some(ConnectionReason::InvalidRequest)
        );
        assert_eq!(
            connection_reason(None, true, false),
            Some(ConnectionReason::Timeout)
        );
        assert_eq!(
            connection_reason(None, false, true),
            Some(ConnectionReason::Unavailable)
        );
        assert_eq!(connection_reason(None, false, false), None);
        assert_eq!(connection_reason(Some(200), false, false), None);
    }

    #[test]
    fn connection_codes_and_error_messages() {
        assert_eq!(
            connection_code(&json!("expired_authentication")),
            Some("expired_authentication")
        );
        assert_eq!(connection_code(&json!("nope")), None);
        assert_eq!(connection_code(&json!(42)), None);

        let denied = IntegrationCatalogAccessDenied::new(Some("installation_revoked"));
        assert!(
            denied
                .message
                .ends_with("Proxy code: installation_revoked. HTTP 403.")
        );
        let failure = IntegrationCatalogFailure::new(
            ConnectionReason::RateLimit,
            Some(503),
            Some("public_budget_exceeded"),
        );
        assert_eq!(failure.status_code(), 429);
        assert!(
            failure
                .message
                .contains("Proxy code: public_budget_exceeded. HTTP 503.")
        );
        let transient =
            IntegrationInboxTransientError::new(Some(429), Some("public_budget_exceeded"));
        assert_eq!(transient.retry_after_ms, 300_000);
        assert_eq!(
            transient.message,
            "The inbox check temporarily failed (HTTP 429): public_budget_exceeded."
        );
    }

    #[test]
    fn connection_error_503_keeps_its_status() {
        // 6ef4527f: a service-reported 503 surfaces as 503, not the
        // generic 502, so background refusals stay distinguishable.
        let unavailable = IntegrationConnectionError::new(
            ConnectionReason::Unavailable,
            ConnectionPhase::Session,
            Some(503),
            Some("toolkit_unavailable"),
        );
        assert_eq!(unavailable.status_code(), 503);
        let other = IntegrationConnectionError::new(
            ConnectionReason::Unavailable,
            ConnectionPhase::Session,
            Some(500),
            None,
        );
        assert_eq!(other.status_code(), 502);
        let rate_limited = IntegrationConnectionError::new(
            ConnectionReason::RateLimit,
            ConnectionPhase::Session,
            Some(503),
            None,
        );
        assert_eq!(rate_limited.status_code(), 429);
    }
}
