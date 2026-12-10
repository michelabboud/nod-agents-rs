//! Agent port (Phase 4 Slice 1, plan §2.2 item 1): intent types only.
//!
//! The executor in `nod-runtime` runs a claimed turn against this port;
//! the concrete model call lives in `nod-providers` behind it. No vendor
//! types cross this boundary: credentials never appear here, and the
//! fence travels as the raw `i32` token stored on the turn row (the
//! `TurnFence` wrapper itself lives in `nod-runtime`, which depends on
//! this crate, not the other way round).
//!
//! `Waiting` is deliberately absent in Slice 1: without tools no code
//! path can pause for approvals or questions. Slice 4 adds it with the
//! tools that can produce it.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// One prior message handed to the model, oldest first. Built by
/// `nod-server` from Postgres in Slice 1 (last 30 visible messages of
/// the thread, chronological, excluding the turn's source message);
/// Slice 5 replaces the source, not this type.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryMessage {
    /// `"user"` or `"assistant"` (the roles the Slice 1 loader emits).
    pub role: String,
    pub text: String,
}

impl HistoryMessage {
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: "user".to_string(),
            text: text.into(),
        }
    }

    pub fn assistant(text: impl Into<String>) -> Self {
        Self {
            role: "assistant".to_string(),
            text: text.into(),
        }
    }
}

/// Everything one turn execution needs. `fence_token` is the token the
/// turn was claimed with; every DB write the caller makes on behalf of
/// this request must still match it (see `TurnFence` in `nod-runtime`).
#[derive(Debug, Clone)]
pub struct TurnRequest {
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub session_id: Uuid,
    pub fence_token: i32,
    pub system_prompt: String,
    pub history: Vec<HistoryMessage>,
    pub user_text: String,
    pub cancel: CancellationToken,
}

/// Upstream `ModelFailure.kind` vocabulary (research-turn §5.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFailureKind {
    Authentication,
    Permission,
    RateLimited,
    Timeout,
    Unavailable,
    InvalidRequest,
    Unknown,
    ToolsUnsupported,
    QuotaExhausted,
    ContextTooLarge,
    OutputLimit,
    InvalidToolCalls,
}

impl ModelFailureKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Authentication => "authentication",
            Self::Permission => "permission",
            Self::RateLimited => "rate_limited",
            Self::Timeout => "timeout",
            Self::Unavailable => "unavailable",
            Self::InvalidRequest => "invalid_request",
            Self::Unknown => "unknown",
            Self::ToolsUnsupported => "tools_unsupported",
            Self::QuotaExhausted => "quota_exhausted",
            Self::ContextTooLarge => "context_too_large",
            Self::OutputLimit => "output_limit",
            Self::InvalidToolCalls => "invalid_tool_calls",
        }
    }

    /// Parse the upstream wire spelling. Unknown spellings map to
    /// `Unknown` rather than failing construction.
    pub fn from_upstream_str(value: &str) -> Self {
        match value {
            "authentication" => Self::Authentication,
            "permission" => Self::Permission,
            "rate_limited" => Self::RateLimited,
            "timeout" => Self::Timeout,
            "unavailable" => Self::Unavailable,
            "invalid_request" => Self::InvalidRequest,
            "tools_unsupported" => Self::ToolsUnsupported,
            "quota_exhausted" => Self::QuotaExhausted,
            "context_too_large" => Self::ContextTooLarge,
            "output_limit" => Self::OutputLimit,
            "invalid_tool_calls" => Self::InvalidToolCalls,
            _ => Self::Unknown,
        }
    }

    /// Transient kinds eligible for the one read-only retry (plan
    /// §2.3 rule 4: `rate_limited|timeout|unavailable`).
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::RateLimited | Self::Timeout | Self::Unavailable)
    }
}

/// A classified model failure. `status` is the HTTP status when the
/// provider returned one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelFailure {
    pub kind: ModelFailureKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
}

impl ModelFailure {
    pub fn new(kind: ModelFailureKind, status: Option<u16>) -> Self {
        Self { kind, status }
    }

    pub fn simple(kind: ModelFailureKind) -> Self {
        Self { kind, status: None }
    }

    pub fn is_transient(&self) -> bool {
        self.kind.is_transient()
    }
}

/// Token usage reported by the provider, when it reports any.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

/// Terminal status of one `Agent::run_turn` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentOutcomeStatus {
    Succeeded,
    Failed,
}

/// Result of one model call. On `Failed`, `failure` classifies it and
/// `assistant_text` is `None`; on `Succeeded` the caller must still
/// treat empty text as a failure (the executor does).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentOutcome {
    pub status: AgentOutcomeStatus,
    pub assistant_text: Option<String>,
    pub failure: Option<ModelFailure>,
    pub usage: Option<Usage>,
}

impl AgentOutcome {
    pub fn succeeded(text: impl Into<String>, usage: Option<Usage>) -> Self {
        Self {
            status: AgentOutcomeStatus::Succeeded,
            assistant_text: Some(text.into()),
            failure: None,
            usage,
        }
    }

    pub fn failed(failure: ModelFailure) -> Self {
        Self {
            status: AgentOutcomeStatus::Failed,
            assistant_text: None,
            failure: Some(failure),
            usage: None,
        }
    }
}

/// Errors that prevent an outcome from existing at all. The executor
/// maps these onto the same settle classification as `Failed`
/// outcomes: `Transport` is the offline class (transient), `Cancelled`
/// settles cancelled, `Provider` carries the classified failure.
#[derive(Debug, Error)]
pub enum AgentError {
    #[error("agent call cancelled")]
    Cancelled,
    #[error("agent transport failure: {0}")]
    Transport(String),
    #[error("agent provider failure: {0:?}")]
    Provider(ModelFailure),
}

impl AgentError {
    /// The `ModelFailure` this error classifies as.
    pub fn failure(&self) -> ModelFailure {
        match self {
            Self::Cancelled => ModelFailure::simple(ModelFailureKind::Unknown),
            Self::Transport(_) => ModelFailure::simple(ModelFailureKind::Unavailable),
            Self::Provider(failure) => *failure,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }
}

/// The model-call port. Implementations live in `nod-providers`
/// (Slice 1: `ChatClientAgent` over the non-streaming `ChatClient`);
/// tests inject scripted fakes through `Arc<dyn Agent>`.
#[async_trait]
pub trait Agent: Send + Sync {
    async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_wire_spellings_round_trip() {
        for kind in [
            ModelFailureKind::Authentication,
            ModelFailureKind::Permission,
            ModelFailureKind::RateLimited,
            ModelFailureKind::Timeout,
            ModelFailureKind::Unavailable,
            ModelFailureKind::InvalidRequest,
            ModelFailureKind::Unknown,
            ModelFailureKind::ToolsUnsupported,
            ModelFailureKind::QuotaExhausted,
            ModelFailureKind::ContextTooLarge,
            ModelFailureKind::OutputLimit,
            ModelFailureKind::InvalidToolCalls,
        ] {
            assert_eq!(ModelFailureKind::from_upstream_str(kind.as_str()), kind);
        }
        assert_eq!(
            ModelFailureKind::from_upstream_str("something_new"),
            ModelFailureKind::Unknown
        );
    }

    #[test]
    fn transient_kinds_are_exactly_the_retry_eligible_ones() {
        assert!(ModelFailureKind::RateLimited.is_transient());
        assert!(ModelFailureKind::Timeout.is_transient());
        assert!(ModelFailureKind::Unavailable.is_transient());
        assert!(!ModelFailureKind::Authentication.is_transient());
        assert!(!ModelFailureKind::ContextTooLarge.is_transient());
        assert!(!ModelFailureKind::OutputLimit.is_transient());
        assert!(!ModelFailureKind::Unknown.is_transient());
    }

    #[test]
    fn transport_error_classifies_as_unavailable() {
        let error = AgentError::Transport("dns".to_string());
        assert_eq!(error.failure().kind, ModelFailureKind::Unavailable);
        assert!(error.failure().is_transient());
        assert!(!error.is_cancelled());
    }
}
