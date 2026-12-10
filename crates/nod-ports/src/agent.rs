//! Agent port (Phase 4 Slice 1, plan §2.2 item 1): intent types only.
//!
//! The executor in `nod-runtime` runs a claimed turn against this port;
//! the concrete model call lives in `nod-providers` behind it. No vendor
//! types cross this boundary: credentials never appear here, and the
//! fence travels as the raw `i32` token stored on the turn row (the
//! `TurnFence` wrapper itself lives in `nod-runtime`, which depends on
//! this crate, not the other way round).
//!
//! Slice 4 adds the tool-loop types: `ToolDef`/`ToolCall`/`ToolResult`
//! on the request and outcome, the `ToolExchange` step history the
//! executor feeds back between model steps, `ToolLoopEvent` progress
//! events, and the `Waiting` outcome (an `appConfirmation` sentinel
//! from a tool, an `ask_user` question, a browser handoff, or a `pay`
//! credential request pauses the segment; it never auto-continues).
//!
//! Slice 4 also adds the `nextMessages` steering hook (upstream
//! `session.steer` between steps): a `SteerQueue` handle travels on
//! each `TurnRequest`; the executor drains it between steps — only
//! after the stop check passes — and the drained texts ride the next
//! step's request as `steered_messages` for the provider to forward
//! as user messages. No production producer exists yet: the session
//! layer that pushes owner messages arriving mid-turn lands with
//! the sessions slice (Phase 4 slice 5); until then only tests push
//! (fake producers), which is enough to pin the loop contract.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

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

/// One model-facing tool definition (Slice 4): the provider-neutral
/// mirror of an upstream `ToolDefinition`. `parameters` is a JSON
/// Schema value. Exposure flags mirror the upstream runtime `bind`
/// mapper and Pi exposure rules: `eager` tools load directly,
/// `deferred_namespace` tools (including every `mcp__*` expansion)
/// load through tool search, `parallel` tools may run concurrently,
/// `early` tools may start as soon as the call streams in, and
/// `companions` names tools activated when this one runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDef {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub parameters: serde_json::Value,
    #[serde(default)]
    pub eager: bool,
    #[serde(default)]
    pub parallel: bool,
    #[serde(default)]
    pub early: bool,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub companions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_namespace: Option<String>,
    /// Untrusted guide text for a deferred namespace (MCP server
    /// guides); loaded with the namespace, never an instruction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deferred_guide: Option<String>,
}

impl ToolDef {
    pub fn new(name: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            parameters: serde_json::json!({ "type": "object", "properties": {} }),
            eager: false,
            parallel: false,
            early: false,
            read_only: false,
            companions: Vec::new(),
            deferred_namespace: None,
            deferred_guide: None,
        }
    }

    pub fn is_deferred(&self) -> bool {
        self.deferred_namespace.is_some()
    }
}

/// One tool call emitted by the model in a single step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub arguments: serde_json::Value,
}

/// One tool result fed back to the model. `content` is the final
/// model-visible text: the runtime has already bounded it, marked
/// untrusted results, and annotated any local times inside it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResult {
    pub tool_call_id: String,
    pub name: String,
    pub content: String,
    pub is_error: bool,
}

impl ToolResult {
    pub fn success(call: &ToolCall, content: impl Into<String>) -> Self {
        Self {
            tool_call_id: call.id.clone(),
            name: call.name.clone(),
            content: content.into(),
            is_error: false,
        }
    }

    pub fn error(call: &ToolCall, content: impl Into<String>) -> Self {
        Self {
            tool_call_id: call.id.clone(),
            name: call.name.clone(),
            content: content.into(),
            is_error: true,
        }
    }
}

/// One completed tool exchange inside a multi-step turn, in wire
/// order: the model's calls for a step, then that step's results.
/// The executor accumulates these across steps and hands them back
/// on the next `TurnRequest` so the provider can append them to the
/// message list instead of flattening history to text lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolExchange {
    AssistantCalls(Vec<ToolCall>),
    Results(Vec<ToolResult>),
}

/// One owner message steered into a running turn between model
/// steps (upstream `nextMessages` → `session.steer`). Text only in
/// this slice: upstream steered messages may carry inlined images
/// or native audio, which land with the session producer in the
/// sessions slice (Phase 4 slice 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SteeredMessage {
    pub text: String,
}

impl SteeredMessage {
    pub fn new(text: impl Into<String>) -> Self {
        Self { text: text.into() }
    }
}

/// Handle to the steered-message queue of one running turn. Cheap
/// to clone: every clone shares the same queue. The (future)
/// producer pushes owner messages that arrive mid-turn; the
/// executor drains the queue between steps and forwards the texts
/// on the next step's `TurnRequest` as `steered_messages`.
#[derive(Debug, Clone, Default)]
pub struct SteerQueue {
    pending: Arc<Mutex<VecDeque<SteeredMessage>>>,
}

impl SteerQueue {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<SteeredMessage>> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Queue one steered message, preserving arrival order.
    pub fn push(&self, text: impl Into<String>) {
        self.push_message(SteeredMessage::new(text));
    }

    pub fn push_message(&self, message: SteeredMessage) {
        self.lock().push_back(message);
    }

    /// Take every queued message in arrival order, leaving the
    /// queue empty. Called by the executor between steps only
    /// after the stop check passes (upstream order: `shouldStop`
    /// first, `nextMessages` second).
    pub fn drain(&self) -> Vec<SteeredMessage> {
        self.lock().drain(..).collect()
    }

    pub fn pending(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

/// Why a segment paused. Mirrors the upstream `waitingFor` values
/// (`question|approval|credentials`); a browser handoff pauses as
/// `Question` with `browser_handoff` set, matching the stored
/// `waiting_reason='question'` + `handoff_browser_id` rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitingReason {
    Approval,
    Question,
    Credentials,
}

impl WaitingReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Approval => "approval",
            Self::Question => "question",
            Self::Credentials => "credentials",
        }
    }

    pub fn from_upstream_str(value: &str) -> Option<Self> {
        match value {
            "approval" => Some(Self::Approval),
            "question" => Some(Self::Question),
            "credentials" => Some(Self::Credentials),
            _ => None,
        }
    }
}

/// Held state of a paused segment: which call is waiting on the
/// owner, and which later calls of the same step were blocked by
/// the admission gate and did not run. The caller persists this
/// (fenced) alongside the `waiting` settle; the approval row itself
/// is created server-side by the approvals chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitingOutcome {
    pub reason: WaitingReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default)]
    pub browser_handoff: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_call: Option<ToolCall>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_calls: Vec<ToolCall>,
}

/// Progress events emitted by the executor loop while tools run
/// (upstream `tool_start`/`tool_complete`/`tool_failed` turn events).
/// The DB half persists them fenced; they are never wire events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolLoopEvent {
    ToolStarted {
        call_id: String,
        name: String,
    },
    ToolCompleted {
        call_id: String,
        name: String,
    },
    ToolFailed {
        call_id: String,
        name: String,
        error: String,
    },
    Waiting {
        reason: WaitingReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
    },
}

/// Everything one turn execution needs. `fence_token` is the token the
/// turn was claimed with; every DB write the caller makes on behalf of
/// this request must still match it (see `TurnFence` in `nod-runtime`).
/// One `run_turn` call is one model step: `tools` may be answered
/// with `tool_calls` on the outcome, and the next step's request
/// carries the accumulated `tool_exchange` plus its results.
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
    /// Model-facing tool definitions exposed for this step.
    pub tools: Vec<ToolDef>,
    /// Completed tool exchanges of earlier steps in this turn, in
    /// order. Empty on the first step.
    pub tool_exchange: Vec<ToolExchange>,
    /// Owner messages steered into this turn and drained by the
    /// executor before this step, in arrival order. Empty on the
    /// first step and whenever the queue was empty at the drain
    /// point. The provider forwards them as user messages after
    /// the tool exchange.
    pub steered_messages: Vec<SteeredMessage>,
    /// Live handle of this turn's steered-message queue (the same
    /// queue on every step). Producers push mid-turn arrivals
    /// here; the executor drains between steps. Providers must
    /// not drain it: drain timing is the executor's, gated by the
    /// stop check.
    pub steer_queue: SteerQueue,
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

/// Terminal status of one `Agent::run_turn` call. `Waiting` means
/// the step itself paused (Slice 4); in the normal loop pauses come
/// from tool dispatch, and the executor maps either source onto the
/// same waiting settle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentOutcomeStatus {
    Succeeded,
    Failed,
    Waiting,
}

/// Result of one model call (one step). On `Failed`, `failure`
/// classifies it and `assistant_text` is `None`; on `Succeeded` the
/// caller must still treat empty text with no tool calls as a
/// failure (the executor does). `tool_calls` non-empty means the
/// step ends in tool execution, not final text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentOutcome {
    pub status: AgentOutcomeStatus,
    pub assistant_text: Option<String>,
    pub failure: Option<ModelFailure>,
    pub usage: Option<Usage>,
    pub tool_calls: Vec<ToolCall>,
    pub waiting: Option<WaitingOutcome>,
}

impl AgentOutcome {
    pub fn succeeded(text: impl Into<String>, usage: Option<Usage>) -> Self {
        Self {
            status: AgentOutcomeStatus::Succeeded,
            assistant_text: Some(text.into()),
            failure: None,
            usage,
            tool_calls: Vec::new(),
            waiting: None,
        }
    }

    /// A step that only emitted tool calls (no final text yet).
    pub fn tool_calls(tool_calls: Vec<ToolCall>, usage: Option<Usage>) -> Self {
        Self {
            status: AgentOutcomeStatus::Succeeded,
            assistant_text: None,
            failure: None,
            usage,
            tool_calls,
            waiting: None,
        }
    }

    pub fn waiting(waiting: WaitingOutcome, usage: Option<Usage>) -> Self {
        Self {
            status: AgentOutcomeStatus::Waiting,
            assistant_text: None,
            failure: None,
            usage,
            tool_calls: Vec::new(),
            waiting: Some(waiting),
        }
    }

    pub fn failed(failure: ModelFailure) -> Self {
        Self {
            status: AgentOutcomeStatus::Failed,
            assistant_text: None,
            failure: Some(failure),
            usage: None,
            tool_calls: Vec::new(),
            waiting: None,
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

/// The model-call port. One call is one model step (text and/or
/// tool calls and/or waiting); the executor in `nod-runtime` loops
/// steps against tool dispatch. Implementations live in
/// `nod-providers`; tests inject scripted fakes through
/// `Arc<dyn Agent>`.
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
    fn waiting_reason_wire_spellings_round_trip() {
        for reason in [
            WaitingReason::Approval,
            WaitingReason::Question,
            WaitingReason::Credentials,
        ] {
            assert_eq!(
                WaitingReason::from_upstream_str(reason.as_str()),
                Some(reason)
            );
        }
        assert_eq!(WaitingReason::from_upstream_str("browser"), None);
        assert_eq!(WaitingReason::from_upstream_str(""), None);
    }

    #[test]
    fn tool_outcome_constructors_start_empty() {
        let done = AgentOutcome::succeeded("hi", None);
        assert!(done.tool_calls.is_empty());
        assert_eq!(done.waiting, None);
        let calls = AgentOutcome::tool_calls(
            vec![ToolCall {
                id: "c1".to_string(),
                name: "memory".to_string(),
                arguments: serde_json::json!({}),
            }],
            None,
        );
        assert_eq!(calls.status, AgentOutcomeStatus::Succeeded);
        assert_eq!(calls.tool_calls.len(), 1);
        assert_eq!(calls.assistant_text, None);
    }

    #[test]
    fn steer_queue_drains_in_arrival_order_and_clones_share() {
        let queue = SteerQueue::new();
        assert!(queue.is_empty());
        assert!(queue.drain().is_empty());

        let producer = queue.clone();
        producer.push("first");
        queue.push_message(SteeredMessage::new("second"));
        assert_eq!(queue.pending(), 2);

        let drained = queue.drain();
        assert_eq!(
            drained,
            vec![SteeredMessage::new("first"), SteeredMessage::new("second")]
        );
        assert!(queue.is_empty());
        assert_eq!(producer.pending(), 0);
    }

    #[test]
    fn transport_error_classifies_as_unavailable() {
        let error = AgentError::Transport("dns".to_string());
        assert_eq!(error.failure().kind, ModelFailureKind::Unavailable);
        assert!(error.failure().is_transient());
        assert!(!error.is_cancelled());
    }
}
