//! Turn executor: pure turn logic over the `Agent` port (plan §2.2
//! item 3, §2.3). Given a loaded `TurnContext` and an `Agent`, it runs
//! the turn, races cancellation / lease-loss / the wall clock against
//! the model call, classifies the outcome, and returns a `SettlePlan`.
//! It owns no SQL: the DB halves in `nod-server` apply the plan under
//! the turn fence, insert `started`/terminal `turn_events` rows, and
//! publish `refresh()` after settle (plan §3.2 — Slice 1 is
//! refresh-only; no token streaming exists yet).

use std::time::Duration;

use nod_ports::{
    Agent, AgentOutcomeStatus, HistoryMessage, ModelFailure, ModelFailureKind, TurnRequest, Usage,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::TurnFence;

/// Wall-clock bound for one turn execution (upstream
/// `turnMaxWallClockMs`, plan §2.2 item 5): 30 minutes.
pub const TURN_MAX_WALL_CLOCK: Duration = Duration::from_secs(30 * 60);

/// Slice 1 history cap: last 30 visible messages (plan §2.2 item 5).
pub const HISTORY_LIMIT: usize = 30;

/// Persisted `turn_events` type the DB half inserts (fenced) before
/// calling the executor.
pub const TURN_EVENT_STARTED: &str = "started";

/// Slice 1 system prompt: the minimal static prompt assembled here.
/// TODO(phase4-slice4): replace with the four-layer prompt assembly.
pub const MINIMAL_SYSTEM_PROMPT: &str = "You are Nod, a helpful assistant. Reply helpfully to the user's latest message, \
     using the conversation history for context.";

/// Everything the pure executor needs about the claimed turn. The DB
/// half fills this from Postgres; `history` is chronological and
/// already excludes the source user message, so `user_text` carries
/// that message separately.
#[derive(Debug, Clone)]
pub struct TurnContext {
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub session_id: Uuid,
    pub fence_token: i32,
    pub history: Vec<HistoryMessage>,
    pub user_text: String,
    /// Raw consumed-message count for the turn (duplicates included),
    /// feeding the read-only retry gate.
    pub owner_message_count: usize,
    pub retry_count: i32,
}

/// How a finished execution must be settled by the DB half.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettleStatus {
    /// Persist the assistant reply and settle `succeeded`.
    Succeeded,
    /// Settle `failed` with `failure` classified.
    Failed,
    /// Settle `cancelled` (only if still running and fenced).
    Cancelled,
    /// Lease lost: settle as an interrupted failure, never retried.
    Interrupted,
    /// Do not settle: the transient failure is requeued once via the
    /// existing read-only retry path.
    Retry,
}

/// The executor's verdict. `retryable` is true exactly for `Retry`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlePlan {
    pub status: SettleStatus,
    pub assistant_text: Option<String>,
    pub failure: Option<ModelFailure>,
    pub usage: Option<Usage>,
    pub retryable: bool,
}

impl SettlePlan {
    fn succeeded(text: String, usage: Option<Usage>) -> Self {
        Self {
            status: SettleStatus::Succeeded,
            assistant_text: Some(text),
            failure: None,
            usage,
            retryable: false,
        }
    }

    fn failed(failure: ModelFailure) -> Self {
        Self {
            status: SettleStatus::Failed,
            assistant_text: None,
            failure: Some(failure),
            usage: None,
            retryable: false,
        }
    }

    fn cancelled() -> Self {
        Self {
            status: SettleStatus::Cancelled,
            assistant_text: None,
            failure: None,
            usage: None,
            retryable: false,
        }
    }

    fn interrupted() -> Self {
        Self {
            status: SettleStatus::Interrupted,
            assistant_text: None,
            failure: Some(ModelFailure::simple(ModelFailureKind::Unknown)),
            usage: None,
            retryable: false,
        }
    }

    fn retry(failure: ModelFailure, usage: Option<Usage>) -> Self {
        Self {
            status: SettleStatus::Retry,
            assistant_text: None,
            failure: Some(failure),
            usage,
            retryable: true,
        }
    }
}

/// `(type, summary)` for the terminal `turn_events` row the DB half
/// inserts in the settle transaction, mirroring the existing
/// `('final', <status>)` rows. `Retry` returns `None`: the requeue
/// transaction inserts its own `retry` row. `Interrupted` settles
/// through the existing `fail_turn` path, hence `final/failed`.
pub fn terminal_turn_event(status: SettleStatus) -> Option<(&'static str, &'static str)> {
    match status {
        SettleStatus::Succeeded => Some(("final", "succeeded")),
        SettleStatus::Failed | SettleStatus::Interrupted => Some(("final", "failed")),
        SettleStatus::Cancelled => Some(("final", "cancelled")),
        SettleStatus::Retry => None,
    }
}

/// Cap an already-chronological history to its last `limit` messages,
/// order preserved. Source-message exclusion happens in the caller's
/// query (the `nod-server` loader selects history excluding the
/// turn's source message); this helper only bounds the result.
pub fn select_history(chronological: Vec<HistoryMessage>, limit: usize) -> Vec<HistoryMessage> {
    let skip = chronological.len().saturating_sub(limit);
    chronological.into_iter().skip(skip).collect()
}

/// `select_history` with the Slice 1 cap of 30.
pub fn recent_history(chronological: Vec<HistoryMessage>) -> Vec<HistoryMessage> {
    select_history(chronological, HISTORY_LIMIT)
}

/// Build the port request for a loaded context. The registry token is
/// forwarded into the request so the provider impl can abort its HTTP
/// call; the executor races the same token itself.
pub fn build_turn_request(ctx: &TurnContext, cancel: CancellationToken) -> TurnRequest {
    TurnRequest {
        turn_id: ctx.turn_id,
        thread_id: ctx.thread_id,
        session_id: ctx.session_id,
        fence_token: ctx.fence_token,
        system_prompt: MINIMAL_SYSTEM_PROMPT.to_string(),
        history: ctx.history.clone(),
        user_text: ctx.user_text.clone(),
        cancel,
    }
}

/// Classify an agent failure (plan §2.3 rule 4): a transient kind
/// (`rate_limited|timeout|unavailable`, incl. offline-class transport
/// failures already mapped to `unavailable`) requeues once when the
/// Slice 1 turn is provably side-effect-free — no tools exist yet, so
/// `reply_committed` and `task_started` are both false,
/// `owner_message_count <= 1`, `retry_count < 1`, and no
/// context/output-limit or model-output state applies. This mirrors
/// `read_only_retry_allowed` in `nod-server` with those values; the DB
/// half re-checks the full predicate inside its requeue transaction.
fn classify_failure(failure: ModelFailure, usage: Option<Usage>, ctx: &TurnContext) -> SettlePlan {
    let retry_eligible =
        failure.is_transient() && ctx.owner_message_count <= 1 && ctx.retry_count < 1;
    if retry_eligible {
        SettlePlan::retry(failure, usage)
    } else {
        SettlePlan::failed(failure)
    }
}

/// Pure turn executor. Construct with `TurnExecutor::new(wall_clock)`
/// (production: `TURN_MAX_WALL_CLOCK`) or use `execute_turn`.
#[derive(Debug, Clone, Copy)]
pub struct TurnExecutor {
    wall_clock: Duration,
}

impl Default for TurnExecutor {
    fn default() -> Self {
        Self {
            wall_clock: TURN_MAX_WALL_CLOCK,
        }
    }
}

impl TurnExecutor {
    pub fn new(wall_clock: Duration) -> Self {
        Self { wall_clock }
    }

    pub fn wall_clock(&self) -> Duration {
        self.wall_clock
    }

    /// Run one turn to a `SettlePlan`. `lease_lost`, when supplied, is
    /// cancelled by the DB half's heartbeat task on fence loss; it
    /// classifies ahead of the agent's own answer but behind explicit
    /// user cancellation (plan §2.3 rules 1 and 3).
    pub async fn execute(
        &self,
        agent: &dyn Agent,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
    ) -> SettlePlan {
        // An unstarted turn (zero/negative fence) never calls the model.
        if !TurnFence::new(i64::from(ctx.fence_token)).allows_write(i64::from(ctx.fence_token)) {
            return SettlePlan::failed(ModelFailure::simple(ModelFailureKind::Unknown));
        }
        if cancel.is_cancelled() {
            return SettlePlan::cancelled();
        }
        if lease_lost
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return SettlePlan::interrupted();
        }

        let lease_check = lease_lost.clone();
        let lease_wait = async move {
            match lease_lost {
                Some(token) => token.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        };

        let request = build_turn_request(ctx, cancel.clone());
        let agent_fut = agent.run_turn(request);

        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => return SettlePlan::cancelled(),
            _ = lease_wait => return SettlePlan::interrupted(),
            result = tokio::time::timeout(self.wall_clock, agent_fut) => result,
        };

        // The agent answered; cancellation that landed meanwhile still
        // wins (rules 1 and 3 outrank a late success).
        if cancel.is_cancelled() {
            return SettlePlan::cancelled();
        }
        if lease_check
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return SettlePlan::interrupted();
        }

        match outcome {
            // Rule 2: wall-clock expiry settles failed, never retried,
            // even though `timeout` is a transient kind for rule 4.
            Err(_elapsed) => SettlePlan::failed(ModelFailure::simple(ModelFailureKind::Timeout)),
            Ok(Err(error)) => {
                if error.is_cancelled() {
                    SettlePlan::cancelled()
                } else {
                    classify_failure(error.failure(), None, ctx)
                }
            }
            Ok(Ok(outcome)) => match outcome.status {
                AgentOutcomeStatus::Succeeded => {
                    let text = outcome.assistant_text.unwrap_or_default();
                    if text.trim().is_empty() {
                        // Rule 6: never insert an empty success message.
                        SettlePlan::failed(ModelFailure::simple(ModelFailureKind::Unknown))
                    } else {
                        SettlePlan::succeeded(text, outcome.usage)
                    }
                }
                AgentOutcomeStatus::Failed => {
                    let failure = outcome
                        .failure
                        .unwrap_or_else(|| ModelFailure::simple(ModelFailureKind::Unknown));
                    classify_failure(failure, outcome.usage, ctx)
                }
            },
        }
    }
}

/// Run one turn with the default 30-minute wall clock and no
/// lease-loss signal.
pub async fn execute_turn(
    agent: &dyn Agent,
    ctx: &TurnContext,
    cancel: CancellationToken,
) -> SettlePlan {
    TurnExecutor::default()
        .execute(agent, ctx, cancel, None)
        .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nod_ports::{AgentError, AgentOutcome};

    use super::*;

    fn ctx() -> TurnContext {
        TurnContext {
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            fence_token: 4,
            history: vec![HistoryMessage::assistant("earlier reply")],
            user_text: "hello".to_string(),
            owner_message_count: 1,
            retry_count: 0,
        }
    }

    struct FixedAgent {
        outcome: AgentOutcome,
    }

    #[async_trait::async_trait]
    impl Agent for FixedAgent {
        async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            Ok(self.outcome.clone())
        }
    }

    struct CountingAgent {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Agent for CountingAgent {
        async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(AgentOutcome::succeeded("counted", None))
        }
    }

    struct HangingAgent;

    #[async_trait::async_trait]
    impl Agent for HangingAgent {
        async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            std::future::pending::<()>().await;
            unreachable!("hanging agent never returns")
        }
    }

    struct TransportErrorAgent;

    #[async_trait::async_trait]
    impl Agent for TransportErrorAgent {
        async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            Err(AgentError::Transport("dns failure".to_string()))
        }
    }
    #[tokio::test]
    async fn success_with_text_settles_succeeded_with_usage() {
        let usage = Usage {
            input_tokens: Some(11),
            output_tokens: Some(7),
        };
        let agent = FixedAgent {
            outcome: AgentOutcome::succeeded("real reply", Some(usage)),
        };
        let plan = execute_turn(&agent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("real reply"));
        assert_eq!(plan.usage, Some(usage));
        assert_eq!(plan.failure, None);
        assert!(!plan.retryable);
    }

    #[tokio::test]
    async fn empty_success_text_settles_failed_unknown() {
        let agent = FixedAgent {
            outcome: AgentOutcome::succeeded("   ", None),
        };
        let plan = execute_turn(&agent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::Unknown))
        );
        assert_eq!(plan.assistant_text, None);
    }

    #[tokio::test]
    async fn invalid_fence_never_calls_the_agent() {
        let calls = Arc::new(AtomicUsize::new(0));
        let agent = CountingAgent {
            calls: calls.clone(),
        };
        let mut bad = ctx();
        bad.fence_token = 0;
        let plan = execute_turn(&agent, &bad, CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn pre_cancelled_token_settles_cancelled_without_hanging() {
        let token = CancellationToken::new();
        token.cancel();
        let plan = execute_turn(&HangingAgent, &ctx(), token).await;
        assert_eq!(plan.status, SettleStatus::Cancelled);
        assert_eq!(plan.assistant_text, None);
    }

    #[tokio::test]
    async fn wall_clock_expiry_settles_failed_timeout_not_retryable() {
        let executor = TurnExecutor::new(Duration::from_millis(20));
        let plan = executor
            .execute(&HangingAgent, &ctx(), CancellationToken::new(), None)
            .await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::Timeout))
        );
        assert!(!plan.retryable);
    }

    #[tokio::test]
    async fn lease_lost_settles_interrupted_not_retryable() {
        let lease = CancellationToken::new();
        lease.cancel();
        let plan = TurnExecutor::default()
            .execute(&HangingAgent, &ctx(), CancellationToken::new(), Some(lease))
            .await;
        assert_eq!(plan.status, SettleStatus::Interrupted);
        assert!(!plan.retryable);
        assert_eq!(plan.assistant_text, None);
    }

    #[tokio::test]
    async fn transient_failure_retries_once_when_eligible() {
        let agent = FixedAgent {
            outcome: AgentOutcome::failed(ModelFailure::new(
                ModelFailureKind::RateLimited,
                Some(429),
            )),
        };
        let plan = execute_turn(&agent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Retry);
        assert!(plan.retryable);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::new(ModelFailureKind::RateLimited, Some(429)))
        );
    }

    #[tokio::test]
    async fn transient_failure_does_not_retry_after_one_retry() {
        let agent = FixedAgent {
            outcome: AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unavailable)),
        };
        let mut retried = ctx();
        retried.retry_count = 1;
        let plan = execute_turn(&agent, &retried, CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(!plan.retryable);
    }

    #[tokio::test]
    async fn transient_failure_does_not_retry_with_multiple_owner_messages() {
        let agent = FixedAgent {
            outcome: AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Timeout)),
        };
        let mut multi = ctx();
        multi.owner_message_count = 2;
        let plan = execute_turn(&agent, &multi, CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(!plan.retryable);
    }

    #[tokio::test]
    async fn non_transient_failure_never_retries() {
        let agent = FixedAgent {
            outcome: AgentOutcome::failed(ModelFailure::new(
                ModelFailureKind::Authentication,
                Some(401),
            )),
        };
        let plan = execute_turn(&agent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(!plan.retryable);
    }

    #[tokio::test]
    async fn transport_error_is_transient_offline_class() {
        let plan = execute_turn(&TransportErrorAgent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Retry);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::Unavailable))
        );
    }

    #[tokio::test]
    async fn provider_cancelled_error_settles_cancelled() {
        struct CancelledAgent;
        #[async_trait::async_trait]
        impl Agent for CancelledAgent {
            async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
                Err(AgentError::Cancelled)
            }
        }
        let plan = execute_turn(&CancelledAgent, &ctx(), CancellationToken::new()).await;
        assert_eq!(plan.status, SettleStatus::Cancelled);
    }

    #[test]
    fn history_selection_keeps_chronological_order_and_caps() {
        let messages: Vec<HistoryMessage> = (0..35)
            .map(|n| HistoryMessage::user(format!("m{n}")))
            .collect();
        let selected = recent_history(messages);
        assert_eq!(selected.len(), HISTORY_LIMIT);
        assert_eq!(selected.first().map(|m| m.text.as_str()), Some("m5"));
        assert_eq!(selected.last().map(|m| m.text.as_str()), Some("m34"));

        let short = vec![HistoryMessage::user("a"), HistoryMessage::assistant("b")];
        assert_eq!(select_history(short.clone(), 30), short);
        assert!(select_history(vec![], 30).is_empty());
    }

    #[test]
    fn terminal_event_mapping_matches_existing_final_rows() {
        assert_eq!(TURN_EVENT_STARTED, "started");
        assert_eq!(
            terminal_turn_event(SettleStatus::Succeeded),
            Some(("final", "succeeded"))
        );
        assert_eq!(
            terminal_turn_event(SettleStatus::Failed),
            Some(("final", "failed"))
        );
        assert_eq!(
            terminal_turn_event(SettleStatus::Cancelled),
            Some(("final", "cancelled"))
        );
        assert_eq!(
            terminal_turn_event(SettleStatus::Interrupted),
            Some(("final", "failed"))
        );
        assert_eq!(terminal_turn_event(SettleStatus::Retry), None);
    }

    #[test]
    fn request_carries_context_and_minimal_prompt() {
        let context = ctx();
        let request = build_turn_request(&context, CancellationToken::new());
        assert_eq!(request.turn_id, context.turn_id);
        assert_eq!(request.thread_id, context.thread_id);
        assert_eq!(request.session_id, context.session_id);
        assert_eq!(request.fence_token, context.fence_token);
        assert_eq!(request.system_prompt, MINIMAL_SYSTEM_PROMPT);
        assert_eq!(request.history, context.history);
        assert_eq!(request.user_text, context.user_text);
    }
}
