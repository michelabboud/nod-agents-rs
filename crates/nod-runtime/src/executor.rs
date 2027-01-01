//! Turn executor: pure turn logic over the `Agent` port (plan §2.2
//! item 3, §2.3) extended to the Slice 4 step loop. One `run_turn`
//! call is one model step; on tool calls the executor runs the
//! guard (admission gate, failure cutoff, delegate cap), dispatches
//! through the injected `ToolRegistry`, formats/bounds the results,
//! and feeds them into the next step. A pause from dispatch (the
//! `appConfirmation` sentinel, `ask_user`, browser handoff, `pay`)
//! ends the segment as `waiting` — never auto-continued.
//!
//! The `nextMessages` steering hook (upstream order pinned in the
//! slice-4 research: `shouldStop` first, then `nextMessages`) is
//! honored between steps: after a tool round passes the stop
//! checks, the executor drains the turn's `SteerQueue` and the
//! texts ride the next step's request as user messages. Messages
//! that arrive after the last between-steps drain — during the
//! terminal text step, on a waiting pause, on failure, or when
//! the stop check ends the loop — are not delivered to any step
//! of this turn; instead they are surfaced in
//! [`SettlePlan::undrained_steers`] so the server can run them as
//! their own turns (upstream `takeQueuedMessages` semantics:
//! anything the running turn does not pull still runs as its own
//! turn). Ruling (B2): cancellation and lease loss still win
//! over any pending steer — a cancelled or interrupted plan
//! carries no undrained steers and the queue is drained and
//! discarded, never resurrected.
//! No production producer pushes yet (the session layer lands in
//! slice 5); tests push through fake producers. It owns no
//! SQL: the DB halves in `nod-server` apply the plan under the turn
//! fence, insert `started`/terminal `turn_events` rows, and publish
//! `refresh()` after settle (plan §3.2 — Slice 1 is refresh-only; no
//! token streaming exists yet).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use nod_ports::agent::{SessionEntry, SteerQueue, SteeredMessage, Summarizer};
use nod_ports::{
    Agent, AgentOutcomeStatus, HistoryMessage, ModelFailure, ModelFailureKind, ToolDef,
    ToolExchange, ToolLoopEvent, ToolResult, TurnRequest, Usage, WaitingOutcome, WaitingReason,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::TurnFence;
use crate::guard::{
    AdmissionGate, DelegateStopCap, ToolProgress, bound_output, command_output, format_tool_result,
    is_invalid_tool_call_error, is_ordered_tool, is_time_annotated_tool,
};
use crate::tools::{ToolDispatch, ToolDispatchContext, ToolRegistry, UnavailableToolRegistry};

/// Completed model and tool steps renew the inactivity window. Custom
/// execution limits (including delegate timeouts) remain absolute ceilings.
pub const TURN_MAX_WALL_CLOCK: Duration = Duration::from_secs(4 * 60 * 60);
const TURN_INACTIVITY: Duration = Duration::from_secs(30 * 60);

struct TurnTimer {
    ceiling: tokio::time::Instant,
    deadline: tokio::time::Instant,
}

impl TurnTimer {
    fn new(start: tokio::time::Instant, limit: Duration) -> Self {
        Self {
            ceiling: start + limit,
            deadline: start + limit.min(TURN_INACTIVITY),
        }
    }
    fn progress(&mut self, now: tokio::time::Instant) {
        if now < self.deadline {
            self.deadline = self.ceiling.min(now + TURN_INACTIVITY);
        }
    }
}

/// Default bound on tool-dispatch rounds per turn. Upstream imposes
/// no main-turn round cap (the loop ends on model stop, `shouldStop`,
/// error, or abort); this is a runtime safety bound so tool
/// ping-pong cannot fill the whole wall clock, configurable per
/// executor via `TurnExecutor::with_max_rounds`.
pub const DEFAULT_MAX_TOOL_ROUNDS: usize = 32;

/// Slice 1 history cap: last 30 visible messages (plan §2.2 item 5).
pub const HISTORY_LIMIT: usize = 30;

/// Persisted `turn_events` type the DB half inserts (fenced) before
/// calling the executor.
pub const TURN_EVENT_STARTED: &str = "started";

/// Fallback prompt stamped when the turn context carries no
/// system prompt (no-tools entry, prompt-load failure): the
/// production tool loop stamps `TurnContext::system_prompt`,
/// assembled layer 1–2 in `crate::prompt` and set by nod-server
/// `thread.rs` after its layer 3–4 load.
pub const MINIMAL_SYSTEM_PROMPT: &str = "You are Nod, a helpful assistant. Reply helpfully to the user's latest message, \
     using the conversation history for context.";

/// Everything the pure executor needs about the claimed turn. The DB
/// half fills this from Postgres; `history` is chronological and
/// already excludes the source user message, so `user_text` carries
/// that message separately. Slice 5: when `session_entries` is
/// non-empty it takes precedence — history is assembled from the
/// session projection (compaction summary included) instead of
/// the Slice 1 last-30 slice in `history`; `context_window` (the
/// selected model's window, when the catalog carries one) feeds
/// the compaction budget. Unknown window disables budget
/// compaction (reactive overflow compaction still applies when a
/// summarizer is injected).
#[derive(Debug, Clone)]
pub struct TurnContext {
    pub turn_id: Uuid,
    pub thread_id: Uuid,
    pub session_id: Uuid,
    pub fence_token: i32,
    pub history: Vec<HistoryMessage>,
    pub user_text: String,
    /// Layer 1–2 system prompt for every model step of this turn
    /// (`crate::prompt::system_prompt`, set by the server after
    /// its prompt-context load). Empty stamps
    /// [`MINIMAL_SYSTEM_PROMPT`] instead.
    pub system_prompt: String,
    /// Native session log to project into history, when loaded.
    pub session_entries: Vec<SessionEntry>,
    /// Selected model context window in tokens, when known.
    pub context_window: Option<u64>,
    /// Raw consumed-message count for the turn (duplicates included),
    /// feeding the read-only retry gate.
    pub owner_message_count: usize,
    pub retry_count: i32,
    /// Observer/restricted session (upstream `input.restricted`,
    /// f5be4dec; slice 6C plumbing): forwarded onto every
    /// `TurnRequest` step so providers cap output tokens.
    pub restricted: bool,
    /// Scheduled run (upstream `context.scheduledRun`): enables
    /// the scheduled app-read/email accounting and
    /// `send_message` guards in the loop.
    pub scheduled_run: bool,
    /// Proactivity check-in turn (upstream `context.proactivity`):
    /// suppresses the silent-run unread outcome.
    pub proactive: bool,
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
    /// Pause the segment: settle `waiting` with `waiting_reason`
    /// from `waiting.reason` (`approval` for an appConfirmation
    /// sentinel) and persist the held call state. Never retried
    /// and never auto-continued.
    Waiting,
}

/// The executor's verdict. `retryable` is true exactly for `Retry`.
/// `ran_non_read_tool` records whether any non-read-only tool
/// completed this turn: once true, the transient-failure retry is
/// disallowed (the turn is no longer provably side-effect-free).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlePlan {
    pub status: SettleStatus,
    pub assistant_text: Option<String>,
    /// Terminal-final visual (`ToolDispatch::Final`, plan B2
    /// half 2): carried so the server settle persists it on the
    /// terminal assistant row instead of dropping it. `None`
    /// outside a final carrying a presentation.
    pub assistant_presentation: Option<serde_json::Value>,
    /// Terminal-final reply target, persisted alongside the
    /// presentation. `None` outside a final naming one.
    pub assistant_reply_to: Option<Uuid>,
    /// Terminal-final attachments (`share_file` staged values),
    /// carried so `settle_turn` persists them atomically.
    pub assistant_attachments: Vec<serde_json::Value>,
    /// Only an explicit final delivery may finish a linked task.
    pub final_delivery: bool,
    pub failure: Option<ModelFailure>,
    /// Settle error text carried beside the status (upstream
    /// `finishTurn` error): for a failed scheduled settle the
    /// blocked reasons, for a succeeded one the "finished
    /// another way" note. `None` outside scheduled accounting.
    pub error: Option<String>,
    pub usage: Option<Usage>,
    pub retryable: bool,
    pub waiting: Option<WaitingOutcome>,
    pub ran_non_read_tool: bool,
    pub write_outcome_unknown: bool,
    /// Calls and results observed through settlement, including a partial last batch.
    pub tool_exchange: Vec<ToolExchange>,
    /// Session entries appended during execution (compaction
    /// entries, incl. saved-context fallbacks). The DB half
    /// records them with the fenced settlement; empty when no
    /// compaction ran.
    pub session_entries_appended: Vec<SessionEntry>,
    /// Steered messages still in the turn's `SteerQueue` when the
    /// loop ended without a further between-steps drain (queued
    /// during the terminal text step, a waiting pause, a failure,
    /// or a stop-check ending). They were never delivered to a
    /// model step of this turn. The DB half must run them as
    /// their own turns instead of recording them as answered by
    /// this turn (upstream `takeQueuedMessages`: anything not
    /// pulled still runs as its own turn). Snapshot of the queue
    /// at loop exit. Always empty on `Cancelled`/`Interrupted`:
    /// cancellation and lease loss win over any pending steer
    /// (B2 ruling; see the module doc).
    pub undrained_steers: Vec<SteeredMessage>,
}

impl SettlePlan {
    fn succeeded(text: String, usage: Option<Usage>, ran_non_read_tool: bool) -> Self {
        Self {
            status: SettleStatus::Succeeded,
            assistant_text: Some(text),
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: None,
            error: None,
            usage,
            retryable: false,
            waiting: None,
            ran_non_read_tool,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }

    fn failed(failure: ModelFailure, usage: Option<Usage>, ran_non_read_tool: bool) -> Self {
        Self {
            status: SettleStatus::Failed,
            assistant_text: None,
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: Some(failure),
            error: None,
            usage,
            retryable: false,
            waiting: None,
            ran_non_read_tool,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }

    fn cancelled(ran_non_read_tool: bool) -> Self {
        Self {
            status: SettleStatus::Cancelled,
            assistant_text: None,
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: None,
            error: None,
            usage: None,
            retryable: false,
            waiting: None,
            ran_non_read_tool,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }

    fn interrupted(ran_non_read_tool: bool) -> Self {
        Self {
            status: SettleStatus::Interrupted,
            assistant_text: None,
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: Some(ModelFailure::simple(ModelFailureKind::Unknown)),
            error: None,
            usage: None,
            retryable: false,
            waiting: None,
            ran_non_read_tool,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }

    fn retry(failure: ModelFailure, usage: Option<Usage>) -> Self {
        Self {
            status: SettleStatus::Retry,
            assistant_text: None,
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: Some(failure),
            error: None,
            usage,
            retryable: true,
            waiting: None,
            ran_non_read_tool: false,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }

    fn waiting(waiting: WaitingOutcome, usage: Option<Usage>, ran_non_read_tool: bool) -> Self {
        Self {
            status: SettleStatus::Waiting,
            assistant_text: None,
            assistant_presentation: None,
            assistant_reply_to: None,
            assistant_attachments: Vec::new(),
            final_delivery: false,
            failure: None,
            error: None,
            usage,
            retryable: false,
            waiting: Some(waiting),
            ran_non_read_tool,
            write_outcome_unknown: false,
            tool_exchange: Vec::new(),
            session_entries_appended: Vec::new(),
            undrained_steers: Vec::new(),
        }
    }
}

/// Fallback tools that can fulfil a schedule another way
/// (upstream `fallbackTools` in `src/runtime/index.ts`).
const FALLBACK_TOOLS: &[&str] = &[
    "bash",
    "browser",
    "browser_run",
    "fetch_content",
    "flights",
    "get_search_content",
    "read",
    "read_source",
    "source_check",
    "web_search",
];

struct FailedEmail {
    key: String,
    unsent: bool,
    reason: String,
}

/// Scheduled-run accounting (upstream `scheduledReadFailure`,
/// `appReadFailure`, `appSearchFailure`, `appOutages`,
/// `failedEmails`, `fallbackSucceeded`, `actedOutside` and the
/// `scheduleCompleted` guards in `src/runtime/index.ts`, plus
/// e072e35b: only a fallback-graph tool or an outside action —
/// never a page view — stands in for a failed email). Active
/// only for scheduled runs; recorded from classified app
/// failures and completions in the loop below.
#[derive(Default)]
struct ScheduledRunState {
    refused_failure: Option<String>,
    app_read_failure: Option<String>,
    app_search_failure: Option<String>,
    app_read_succeeded: bool,
    app_acted: bool,
    app_outages: Vec<(String, String)>,
    failed_emails: Vec<FailedEmail>,
    fallback_succeeded: bool,
    acted_outside: bool,
    reported: bool,
    schedule_completed_claimed: bool,
}

impl ScheduledRunState {
    fn schedule_blocked(&self) -> Option<&str> {
        self.refused_failure
            .as_deref()
            .or(self.app_read_failure.as_deref())
            .or(self.app_search_failure.as_deref())
    }

    /// Upstream settle `blocked`: failed-email reasons first
    /// (unclear results before definitely-unsent ones), then the
    /// single schedule-blocked reason, joined with newlines.
    fn blocked(&self) -> Option<String> {
        let mut reasons: Vec<&str> = self
            .failed_emails
            .iter()
            .filter(|email| !email.unsent)
            .chain(self.failed_emails.iter().filter(|email| email.unsent))
            .map(|email| email.reason.as_str())
            .collect();
        if let Some(blocked) = self.schedule_blocked() {
            reasons.push(blocked);
        }
        if reasons.is_empty() {
            None
        } else {
            Some(reasons.join("\n"))
        }
    }

    /// Upstream silent-run `unread`: an app outage the owner
    /// never heard about. Needs a scheduled, non-proactive run
    /// with no reply, presentation, update, task record, or app
    /// action; the executor tracks the first four through
    /// `reported`/`final_delivered` at the settle sites.
    fn unread(&self, proactive: bool, final_delivered: bool) -> Option<String> {
        if proactive || self.reported || final_delivered || self.app_acted {
            return None;
        }
        self.app_outages.first().map(|(_, failure)| failure.clone())
    }

    /// Record a failed app call and return the model-visible
    /// error text, with upstream's guidance suffix for scheduled
    /// failures. The email guidance uses the no-retry wording
    /// even for transient looks: unlike upstream's composition
    /// layer, this port has no retry-once machinery yet, so the
    /// text must not claim a retry already happened.
    fn record_app_failure(
        &mut self,
        call: &nod_ports::ToolCall,
        action: &str,
        failure: &str,
        tags: crate::tools::FailureTags,
        suffix_guidance: bool,
    ) -> String {
        let key = outage_key(call, action);
        if tags.outage
            && let Some(slot) = self.app_outages.iter_mut().find(|(k, _)| *k == key)
        {
            slot.1 = failure.to_string();
        } else if tags.outage {
            self.app_outages.push((key, failure.to_string()));
        }
        if crate::tools::sends_email(action) {
            let email_key = call.arguments.to_string();
            let entry = FailedEmail {
                key: email_key,
                unsent: tags.email_unsent.unwrap_or(false),
                reason: failure.to_string(),
            };
            let unsent = entry.unsent;
            if let Some(slot) = self
                .failed_emails
                .iter_mut()
                .find(|existing| existing.key == entry.key)
            {
                *slot = entry;
            } else {
                self.failed_emails.push(entry);
            }
            self.fallback_succeeded = false;
            self.acted_outside = false;
            if !suffix_guidance {
                return failure.to_string();
            }
            let guidance = if unsent {
                "Correct the call before you send it again."
            } else {
                "Do not send it again."
            };
            return format!(
                "{failure}\n{guidance} Unless this email is sent in this run, Nod marks the \
                 run failed and tells the owner why. Tell the owner what you prepared, and do \
                 not say the email was sent. If another tool then does what the schedule asks \
                 for, use send_message with intent \"final\" and scheduleCompleted true."
            );
        }
        if tags.refused {
            self.refused_failure = Some(failure.to_string());
            self.fallback_succeeded = false;
        } else if action == "SEARCH_TOOLS" {
            self.app_search_failure = Some(failure.to_string());
        } else if self.app_read_failure.is_none() {
            self.app_read_failure = Some(failure.to_string());
        }
        if !suffix_guidance {
            return failure.to_string();
        }
        let guidance = if tags.refused {
            "Continue with any available fallback."
        } else {
            "Correct the call or read another source; the run fails if no app read \
             succeeds, or if an app that is down stays unread and the owner gets no message."
        };
        format!(
            "{failure}\n{guidance} If you fulfill the schedule another way, use send_message \
             with intent \"final\" and scheduleCompleted true. Use empty text if no reply is \
             needed. If this failure still prevents completion, end without a final reply: \
             Nod marks the run failed, tells the owner why, and does not retry it."
        )
    }

    /// Record a completed app call (upstream `integration()`
    /// success accounting): clears that source's outage and any
    /// failed send with the same arguments, then marks the
    /// fallback/read/acted flags by classification.
    fn record_app_success(
        &mut self,
        call: &nod_ports::ToolCall,
        action: &str,
        read_only: bool,
        text: &str,
    ) {
        let succeeded = serde_json::from_str::<serde_json::Value>(text)
            .map(|value| crate::tools::integration_result_succeeded(action, &value))
            .unwrap_or(true);
        if !succeeded {
            return;
        }
        let key = outage_key(call, action);
        self.app_outages.retain(|(k, _)| *k != key);
        if crate::tools::sends_email(action) {
            let email_key = call.arguments.to_string();
            self.failed_emails.retain(|email| email.key != email_key);
        }
        if action == "SEARCH_TOOLS" {
            self.app_search_failure = None;
            return;
        }
        self.fallback_succeeded = true;
        if read_only {
            self.app_read_succeeded = true;
        } else {
            self.app_acted = true;
            if crate::tools::sends_email(action)
                || !(action.starts_with("GMAIL_") || action.starts_with("OUTLOOK_"))
            {
                self.acted_outside = true;
            }
        }
    }

    /// Apply the scheduled settle outcome to a succeeded plan:
    /// blocked without a claim fails the run with the blocked
    /// reasons as its error; blocked with a claim succeeds with
    /// the "finished another way" note. Non-scheduled turns and
    /// unblocked runs pass through unchanged.
    fn apply_to_succeeded(
        &self,
        plan: &mut SettlePlan,
        scheduled_run: bool,
        proactive: bool,
        final_delivered: bool,
    ) {
        if !scheduled_run {
            return;
        }
        let blocked = self
            .blocked()
            .or_else(|| self.unread(proactive, final_delivered));
        let Some(blocked) = blocked else {
            return;
        };
        if self.schedule_completed_claimed {
            plan.error = Some(format!(
                "Nod says it finished another way after this failed: {}",
                blocked.chars().take(2000).collect::<String>()
            ));
        } else {
            plan.status = SettleStatus::Failed;
            if plan.failure.is_none() {
                plan.failure = Some(ModelFailure::simple(ModelFailureKind::Unknown));
            }
            plan.error = Some(blocked);
        }
    }
}

/// Whether an `apps`/`mcp__*` call is an app integration call
/// for scheduled accounting, with its action name.
fn scheduled_app_action(call: &nod_ports::ToolCall) -> Option<String> {
    if call.name == "apps" {
        return call
            .arguments
            .get("action")
            .and_then(|value| value.as_str())
            .map(str::to_string);
    }
    if call.name.starts_with("mcp__") {
        return Some(call.name.clone());
    }
    None
}

fn outage_key(call: &nod_ports::ToolCall, action: &str) -> String {
    format!(
        "{}|{}|{}",
        action,
        call.arguments
            .get("connectionId")
            .and_then(|v| v.as_str())
            .unwrap_or(""),
        call.arguments
            .get("tool")
            .and_then(|v| v.as_str())
            .unwrap_or("")
    )
}

/// Surface whatever the loop left in `steer_queue` on the plan
/// (B2): every ending except cancellation/lease loss carries the
/// undrained steers so the DB half can run them as their own
/// turns. On `Cancelled`/`Interrupted` the queue is still drained
/// but discarded — cancellation and lease loss win over any
/// pending steer and never resurrect it (module-doc ruling).
fn attach_undrained_steers(plan: &mut SettlePlan, steer_queue: &SteerQueue) {
    let undrained = steer_queue.drain();
    if !matches!(
        plan.status,
        SettleStatus::Cancelled | SettleStatus::Interrupted
    ) {
        plan.undrained_steers = undrained;
    }
}

/// Journal label for a tool call (upstream runtime
/// `eventLabel`): skills save/patch read as `skills save` /
/// `skills patch` so activity lines can name the outcome.
/// Every other tool keeps its bare name (browser/computer
/// action labels ride the server-side write label instead).
fn event_label(call: &nod_ports::ToolCall) -> String {
    if call.name == "skills"
        && let Some(action @ ("save" | "patch")) =
            call.arguments.get("action").and_then(|v| v.as_str())
    {
        return format!("skills {action}");
    }
    call.name.clone()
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
        SettleStatus::Waiting => Some(("final", "waiting")),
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
    build_step_request(ctx, cancel, &[], &[], &[], &SteerQueue::new())
}

/// History for one step: session projection when the context
/// carries a session log (Slice 5 replaces the last-30 slice),
/// else the loader-supplied history unchanged.
pub fn effective_history(ctx: &TurnContext) -> Vec<HistoryMessage> {
    loop_history(ctx, &ctx.session_entries)
}

fn build_step_request_with_history(
    ctx: &TurnContext,
    cancel: CancellationToken,
    history: Vec<HistoryMessage>,
    tools: &[ToolDef],
    tool_exchange: &[ToolExchange],
    steered_messages: &[SteeredMessage],
    steer_queue: &SteerQueue,
) -> TurnRequest {
    TurnRequest {
        turn_id: ctx.turn_id,
        thread_id: ctx.thread_id,
        session_id: ctx.session_id,
        fence_token: ctx.fence_token,
        system_prompt: if ctx.system_prompt.trim().is_empty() {
            MINIMAL_SYSTEM_PROMPT.to_string()
        } else {
            ctx.system_prompt.clone()
        },
        history,
        user_text: ctx.user_text.clone(),
        cancel,
        tools: tools.to_vec(),
        tool_exchange: tool_exchange.to_vec(),
        steered_messages: steered_messages.to_vec(),
        steer_queue: steer_queue.clone(),
        restricted: ctx.restricted,
    }
}

/// Build the request for one model step of the tool loop: the same
/// context plus the exposed tool definitions, the tool exchanges
/// completed by earlier steps, and the steered messages drained
/// before this step (empty on the first step). `steer_queue` is
/// the turn's live queue handle, shared across steps.
pub fn build_step_request(
    ctx: &TurnContext,
    cancel: CancellationToken,
    tools: &[ToolDef],
    tool_exchange: &[ToolExchange],
    steered_messages: &[SteeredMessage],
    steer_queue: &SteerQueue,
) -> TurnRequest {
    build_step_request_with_history(
        ctx,
        cancel,
        effective_history(ctx),
        tools,
        tool_exchange,
        steered_messages,
        steer_queue,
    )
}

fn add_usage(total: &mut Option<Usage>, step: Option<Usage>) {
    let Some(step) = step else { return };
    match total {
        None => *total = Some(step),
        Some(current) => {
            current.input_tokens = sum_opt(current.input_tokens, step.input_tokens);
            current.output_tokens = sum_opt(current.output_tokens, step.output_tokens);
        }
    }
}

fn sum_opt(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(a + b),
        (Some(a), None) | (None, Some(a)) => Some(a),
        (None, None) => None,
    }
}

/// Classify an agent failure (plan §2.3 rule 4): a transient kind
/// (`rate_limited|timeout|unavailable`, incl. offline-class transport
/// failures already mapped to `unavailable`) requeues once when the
/// turn is provably side-effect-free: no non-read tool ran this turn
/// (`ran_non_read_tool` false, standing in for `reply_committed` /
/// `task_started`), `owner_message_count <= 1`, `retry_count < 1`.
/// The DB half re-checks the full predicate inside its requeue
/// transaction.
fn classify_failure(
    failure: ModelFailure,
    usage: Option<Usage>,
    ctx: &TurnContext,
    ran_non_read_tool: bool,
) -> SettlePlan {
    let retry_eligible = failure.is_transient()
        && !ran_non_read_tool
        && ctx.owner_message_count <= 1
        && ctx.retry_count < 1;
    if retry_eligible {
        SettlePlan::retry(failure, usage)
    } else {
        SettlePlan::failed(failure, usage, ran_non_read_tool)
    }
}

fn loop_history(ctx: &TurnContext, entries: &[SessionEntry]) -> Vec<HistoryMessage> {
    if entries.is_empty() {
        return ctx.history.clone();
    }
    crate::session::history_from_entries(entries)
}

/// Run one compaction attempt over the loop-local session log and
/// mirror any appended entry into `appended` for the settle plan.
async fn run_compaction(
    entries: &mut Vec<SessionEntry>,
    appended: &mut Vec<SessionEntry>,
    budget: &crate::compaction::CompactionBudget,
    summarizer: &dyn Summarizer,
    instructions: Option<&str>,
    cancel: &CancellationToken,
    force: bool,
) -> crate::compaction::CompactionOutcome {
    let before = entries.len();
    let outcome = if force {
        crate::compaction::compact_for_overflow(
            entries,
            budget,
            summarizer,
            instructions,
            cancel.clone(),
        )
        .await
    } else {
        crate::compaction::compact_if_needed(
            entries,
            budget,
            summarizer,
            instructions,
            cancel.clone(),
        )
        .await
    };
    appended.extend(entries[before..].iter().cloned());
    outcome
}

/// One reactive overflow compaction (keep-recent-zero, upstream
/// settings override). Returns true when the step should retry
/// against the compacted context. Runs at most once per turn;
/// a rate-limited summarizer disables later attempts.
#[allow(clippy::too_many_arguments)]
async fn try_overflow_compaction(
    entries: &mut Vec<SessionEntry>,
    appended: &mut Vec<SessionEntry>,
    ctx: &TurnContext,
    summarizer: Option<&dyn Summarizer>,
    instructions: Option<&str>,
    cancel: &CancellationToken,
    attempted: &mut bool,
    disabled: &mut bool,
) -> bool {
    if *attempted || *disabled {
        return false;
    }
    let Some(summ) = summarizer else {
        return false;
    };
    *attempted = true;
    let window = ctx.context_window.unwrap_or_else(|| {
        crate::compaction::estimate_projected(&crate::session::project(entries)) + 1
    });
    let budget = crate::compaction::budget_for_window(window).with_keep_recent(0);
    match run_compaction(entries, appended, &budget, summ, instructions, cancel, true).await {
        crate::compaction::CompactionOutcome::Compacted { .. }
        | crate::compaction::CompactionOutcome::Fallback { .. } => true,
        crate::compaction::CompactionOutcome::Failed {
            kind: ModelFailureKind::RateLimited,
        } => {
            *disabled = true;
            false
        }
        _ => false,
    }
}

enum DispatchStop {
    Cancelled,
    LeaseLost,
    Deadline,
    Journal(String),
}

/// Pure turn executor. Construct with `TurnExecutor::new(wall_clock)`
/// (production: `TURN_MAX_WALL_CLOCK`) or use `execute_turn`.
#[derive(Debug, Clone, Copy)]
pub struct TurnExecutor {
    wall_clock: Duration,
    max_rounds: usize,
}

impl Default for TurnExecutor {
    fn default() -> Self {
        Self {
            wall_clock: TURN_MAX_WALL_CLOCK,
            max_rounds: DEFAULT_MAX_TOOL_ROUNDS,
        }
    }
}

impl TurnExecutor {
    pub fn new(wall_clock: Duration) -> Self {
        Self {
            wall_clock,
            max_rounds: DEFAULT_MAX_TOOL_ROUNDS,
        }
    }

    /// Bound tool-dispatch rounds per turn (see
    /// [`DEFAULT_MAX_TOOL_ROUNDS`]).
    pub fn with_max_rounds(self, max_rounds: usize) -> Self {
        Self { max_rounds, ..self }
    }

    pub fn wall_clock(&self) -> Duration {
        self.wall_clock
    }

    pub fn max_rounds(&self) -> usize {
        self.max_rounds
    }

    /// Run one turn to a `SettlePlan`. `lease_lost`, when supplied, is
    /// cancelled by the DB half's heartbeat task on fence loss; it
    /// classifies ahead of the agent's own answer but behind explicit
    /// user cancellation (plan §2.3 rules 1 and 3).
    ///
    /// Slice 1 entry point: no tool definitions are exposed and any
    /// tool call the model still emits dispatches to the fail-closed
    /// unavailable registry. Production tool turns use
    /// `execute_with_tools`.
    pub async fn execute(
        &self,
        agent: &dyn Agent,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
    ) -> SettlePlan {
        self.execute_with_tools(
            agent,
            &UnavailableToolRegistry,
            ctx,
            cancel,
            lease_lost,
            &[],
            false,
            None,
            None,
        )
        .await
    }

    /// Run the Slice 4 step loop with a fresh, empty steer queue
    /// (no producer). Production steering callers use
    /// `execute_with_tools_and_steering` with their own queue
    /// handle; until the slice-5 session producer lands, only
    /// tests supply one.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_with_tools(
        &self,
        agent: &dyn Agent,
        tools: &dyn ToolRegistry,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
        tool_defs: &[ToolDef],
        delegate_child: bool,
        on_event: Option<&(dyn Fn(ToolLoopEvent) + Send + Sync)>,
        time_annotator: Option<&(dyn Fn(&str) -> String + Send + Sync)>,
    ) -> SettlePlan {
        self.execute_with_tools_and_steering(
            agent,
            tools,
            ctx,
            cancel,
            lease_lost,
            tool_defs,
            delegate_child,
            on_event,
            time_annotator,
            SteerQueue::new(),
        )
        .await
    }

    /// Run the Slice 4 step loop: model step → guard → dispatch →
    /// formatted result → next step, until final text, a
    /// `send_message` final dispatch (terminal: settles succeeded
    /// with its text, no further step), a waiting pause, a guard
    /// stop, failure, cancellation, lease loss, the wall clock
    /// (shared across steps), or the round bound.
    ///
    /// Steering (`nextMessages`): between steps, after the stop
    /// checks pass, `steer_queue` is drained and its messages ride
    /// the next step's request. A stop, waiting pause, failure,
    /// or terminal text step returns before that drain; messages
    /// still queued then surface in
    /// [`SettlePlan::undrained_steers`] for the DB half to run as
    /// their own turns. Cancellation and lease loss instead win:
    /// their plans carry no undrained steers.
    ///
    /// `delegate_child` runs a fresh failure tracker plus the
    /// 6-evaluation stop cap. `on_event`, when supplied, receives
    /// `tool_start`/`tool_complete`/`tool_failed`/`waiting` events
    /// in dispatch order. `time_annotator` formats the local-time
    /// annotation for annotated tools' results (composition owns
    /// the time zone; the runtime only prepends its output).
    /// [`Self::execute_with_tools_and_steering`] without
    /// compaction: session history still projects from
    /// `ctx.session_entries`, but no summarizer runs and the
    /// plan's `session_entries_appended` stays empty.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_with_tools_and_steering(
        &self,
        agent: &dyn Agent,
        tools: &dyn ToolRegistry,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
        tool_defs: &[ToolDef],
        delegate_child: bool,
        on_event: Option<&(dyn Fn(ToolLoopEvent) + Send + Sync)>,
        time_annotator: Option<&(dyn Fn(&str) -> String + Send + Sync)>,
        steer_queue: SteerQueue,
    ) -> SettlePlan {
        let mut appended: Vec<SessionEntry> = Vec::new();
        let mut write_outcome_unknown = false;
        let mut exchange = Vec::new();
        let queue_handle = steer_queue.clone();
        let mut plan = self
            .execute_loop(
                agent,
                tools,
                ctx,
                cancel,
                lease_lost,
                tool_defs,
                delegate_child,
                on_event,
                time_annotator,
                steer_queue,
                None,
                None,
                &mut appended,
                &mut write_outcome_unknown,
                &mut exchange,
            )
            .await;
        attach_undrained_steers(&mut plan, &queue_handle);
        plan.write_outcome_unknown = write_outcome_unknown;
        plan.tool_exchange = exchange;
        plan
    }

    /// Slice 5 entry: the steering loop plus compaction.
    /// Pre-request and between steps the session budget decides
    /// (only with a known `context_window`); a provider
    /// `ContextTooLarge` outcome triggers one keep-recent-zero
    /// reactive compaction and a step retry. A rate-limited
    /// summarizer disables compaction for the rest of the turn.
    /// Appended compaction entries ride `SettlePlan` for the DB
    /// half to record with the fenced settlement.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_with_tools_steering_and_compaction(
        &self,
        agent: &dyn Agent,
        tools: &dyn ToolRegistry,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
        tool_defs: &[ToolDef],
        delegate_child: bool,
        on_event: Option<&(dyn Fn(ToolLoopEvent) + Send + Sync)>,
        time_annotator: Option<&(dyn Fn(&str) -> String + Send + Sync)>,
        steer_queue: SteerQueue,
        summarizer: &dyn Summarizer,
        summary_instructions: Option<&str>,
    ) -> SettlePlan {
        let mut appended: Vec<SessionEntry> = Vec::new();
        let mut write_outcome_unknown = false;
        let mut exchange = Vec::new();
        let queue_handle = steer_queue.clone();
        let mut plan = self
            .execute_loop(
                agent,
                tools,
                ctx,
                cancel,
                lease_lost,
                tool_defs,
                delegate_child,
                on_event,
                time_annotator,
                steer_queue,
                Some(summarizer),
                summary_instructions,
                &mut appended,
                &mut write_outcome_unknown,
                &mut exchange,
            )
            .await;
        attach_undrained_steers(&mut plan, &queue_handle);
        plan.write_outcome_unknown = write_outcome_unknown;
        plan.tool_exchange = exchange;
        plan.session_entries_appended = appended;
        plan
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_loop(
        &self,
        agent: &dyn Agent,
        tools: &dyn ToolRegistry,
        ctx: &TurnContext,
        cancel: CancellationToken,
        lease_lost: Option<CancellationToken>,
        tool_defs: &[ToolDef],
        delegate_child: bool,
        on_event: Option<&(dyn Fn(ToolLoopEvent) + Send + Sync)>,
        time_annotator: Option<&(dyn Fn(&str) -> String + Send + Sync)>,
        steer_queue: SteerQueue,
        summarizer: Option<&dyn Summarizer>,
        summary_instructions: Option<&str>,
        appended: &mut Vec<SessionEntry>,
        write_outcome_unknown: &mut bool,
        exchange: &mut Vec<ToolExchange>,
    ) -> SettlePlan {
        // An unstarted turn (zero/negative fence) never calls the model.
        if !TurnFence::new(i64::from(ctx.fence_token)).allows_write(i64::from(ctx.fence_token)) {
            return SettlePlan::failed(
                ModelFailure::simple(ModelFailureKind::Unknown),
                None,
                false,
            );
        }
        if cancel.is_cancelled() {
            return SettlePlan::cancelled(false);
        }
        if lease_lost
            .as_ref()
            .is_some_and(|token| token.is_cancelled())
        {
            return SettlePlan::interrupted(false);
        }

        // Slice 5 session/compaction state: a loop-local log
        // (compaction rewrites only this copy; appended entries
        // ride the settle plan for persistence).
        let mut timer = TurnTimer::new(tokio::time::Instant::now(), self.wall_clock);
        let mut total_usage: Option<Usage> = None;
        let mut ran_non_read_tool = false;
        let mut sched = ScheduledRunState::default();
        // All summary paths share the turn deadline and preserve the
        // accumulated usage and write status when that deadline wins.
        macro_rules! bounded_summary {
            ($work:expr) => {{
                tokio::select!{
                    biased;
                    _=cancel.cancelled()=>return SettlePlan::cancelled(ran_non_read_tool),
                    _=tokio::time::sleep_until(timer.deadline)=>return SettlePlan::failed(
                        ModelFailure::simple(ModelFailureKind::Timeout),total_usage,ran_non_read_tool),
                    value=$work=>value,
                }
            }};
        }
        let mut entries = ctx.session_entries.clone();
        let mut compaction_disabled = false;
        let mut overflow_attempted = false;
        if let (Some(summ), Some(window)) = (summarizer, ctx.context_window)
            && !entries.is_empty()
        {
            let budget = crate::compaction::budget_for_window(window);
            if let crate::compaction::CompactionOutcome::Failed {
                kind: ModelFailureKind::RateLimited,
            } = bounded_summary!(run_compaction(
                &mut entries,
                appended,
                &budget,
                summ,
                summary_instructions,
                &cancel,
                false,
            )) {
                compaction_disabled = true;
            }
            if cancel.is_cancelled() {
                return SettlePlan::cancelled(false);
            }
        }

        let mut progress = ToolProgress::new();
        let mut gate = AdmissionGate::new();
        let mut delegate_cap = delegate_child.then(DelegateStopCap::default);
        let mut uncertain_calls: Vec<nod_ports::ToolCall> = Vec::new();
        let mut dispatch_rounds = 0usize;
        let mut loaded_tools = HashSet::new();
        // Steered messages drained after the previous tool round;
        // taken into the next step's request, then cleared.
        let mut pending_steered: Vec<SteeredMessage> = Vec::new();

        loop {
            if cancel.is_cancelled() {
                return SettlePlan::cancelled(ran_non_read_tool);
            }
            if lease_lost
                .as_ref()
                .is_some_and(|token| token.is_cancelled())
            {
                return SettlePlan::interrupted(ran_non_read_tool);
            }

            let step_steered = std::mem::take(&mut pending_steered);
            let mut request = build_step_request_with_history(
                ctx,
                cancel.clone(),
                loop_history(ctx, &entries),
                tool_defs,
                exchange,
                &step_steered,
                &steer_queue,
            );
            for tool in &mut request.tools {
                if loaded_tools.contains(&tool.name) {
                    tool.deferred_namespace = None;
                }
            }
            let mut lease_wait: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
                match &lease_lost {
                    Some(token) => Box::pin(token.cancelled()),
                    None => Box::pin(std::future::pending::<()>()),
                };
            let step = tokio::select! {
                biased;
                _ = cancel.cancelled() => return SettlePlan::cancelled(ran_non_read_tool),
                _ = &mut lease_wait => return SettlePlan::interrupted(ran_non_read_tool),
                result = tokio::time::timeout_at(timer.deadline, agent.run_turn(request)) => result,
            };

            // Cancellation/lease loss that landed while the step ran
            // still wins over its answer (rules 1 and 3).
            if cancel.is_cancelled() {
                return SettlePlan::cancelled(ran_non_read_tool);
            }
            if lease_lost
                .as_ref()
                .is_some_and(|token| token.is_cancelled())
            {
                return SettlePlan::interrupted(ran_non_read_tool);
            }

            let outcome = match step {
                // Rule 2: wall-clock expiry settles failed, never retried.
                Err(_elapsed) => {
                    return SettlePlan::failed(
                        ModelFailure::simple(ModelFailureKind::Timeout),
                        total_usage,
                        ran_non_read_tool,
                    );
                }
                Ok(Err(error)) => {
                    if error.is_cancelled() {
                        return SettlePlan::cancelled(ran_non_read_tool);
                    }
                    let failure = error.failure();
                    if failure.kind == ModelFailureKind::ContextTooLarge
                        && !ran_non_read_tool
                        && bounded_summary!(try_overflow_compaction(
                            &mut entries,
                            appended,
                            ctx,
                            summarizer,
                            summary_instructions,
                            &cancel,
                            &mut overflow_attempted,
                            &mut compaction_disabled,
                        ))
                    {
                        continue;
                    }
                    return classify_failure(failure, total_usage, ctx, ran_non_read_tool);
                }
                Ok(Ok(outcome)) => outcome,
            };
            timer.progress(tokio::time::Instant::now());
            add_usage(&mut total_usage, outcome.usage);

            if outcome.status == AgentOutcomeStatus::Failed {
                let failure = outcome
                    .failure
                    .unwrap_or_else(|| ModelFailure::simple(ModelFailureKind::Unknown));
                if failure.kind == ModelFailureKind::ContextTooLarge
                    && !ran_non_read_tool
                    && bounded_summary!(try_overflow_compaction(
                        &mut entries,
                        appended,
                        ctx,
                        summarizer,
                        summary_instructions,
                        &cancel,
                        &mut overflow_attempted,
                        &mut compaction_disabled,
                    ))
                {
                    continue;
                }
                return classify_failure(failure, total_usage, ctx, ran_non_read_tool);
            }

            // A waiting outcome (from the step itself, or attached to
            // tool calls) pauses the segment with held state.
            if outcome.status == AgentOutcomeStatus::Waiting || outcome.waiting.is_some() {
                let mut waiting = outcome.waiting.unwrap_or(WaitingOutcome {
                    reason: WaitingReason::Question,
                    message: None,
                    browser_handoff: false,
                    pending_call: None,
                    blocked_calls: Vec::new(),
                });
                if waiting.pending_call.is_none() {
                    waiting.pending_call = outcome.tool_calls.first().cloned();
                }
                if waiting.blocked_calls.is_empty() && outcome.tool_calls.len() > 1 {
                    waiting.blocked_calls = outcome.tool_calls[1..].to_vec();
                }
                if let Some(on_event) = on_event {
                    on_event(ToolLoopEvent::Waiting {
                        reason: waiting.reason,
                        call_id: waiting.pending_call.as_ref().map(|call| call.id.clone()),
                    });
                }
                let held: Vec<_> = waiting
                    .pending_call
                    .iter()
                    .chain(&waiting.blocked_calls)
                    .cloned()
                    .collect();
                if !held.is_empty() {
                    exchange.push(ToolExchange::AssistantCalls(held));
                }
                return SettlePlan::waiting(waiting, total_usage, ran_non_read_tool);
            }

            let calls = outcome.tool_calls;
            if calls.is_empty() {
                let text = outcome.assistant_text.unwrap_or_default();
                if text.trim().is_empty() {
                    // Rule 6: never insert an empty success message.
                    return SettlePlan::failed(
                        ModelFailure::simple(ModelFailureKind::Unknown),
                        total_usage,
                        ran_non_read_tool,
                    );
                }
                let mut plan = SettlePlan::succeeded(text, total_usage, ran_non_read_tool);
                sched.apply_to_succeeded(&mut plan, ctx.scheduled_run, ctx.proactive, true);
                return plan;
            }

            if dispatch_rounds >= self.max_rounds {
                return SettlePlan::failed(
                    ModelFailure::simple(ModelFailureKind::Unknown),
                    total_usage,
                    ran_non_read_tool,
                );
            }
            dispatch_rounds += 1;
            gate.begin_step();
            exchange.push(ToolExchange::AssistantCalls(calls.clone()));

            // Keep partial results if cancellation or a deadline exits this batch.
            exchange.push(ToolExchange::Results(Vec::new()));
            let Some(ToolExchange::Results(results)) = exchange.last_mut() else {
                unreachable!("just appended a results exchange");
            };
            let mut outcomes: Vec<(String, Option<String>)> = Vec::new();
            let mut pending_waiting: Option<WaitingOutcome> = None;

            for (index, call) in calls.iter().enumerate() {
                if let Some(on_event) = on_event {
                    on_event(ToolLoopEvent::ToolStarted {
                        call_id: call.id.clone(),
                        name: event_label(call),
                    });
                }
                let def = tool_defs.iter().find(|tool| tool.name == call.name);
                let is_tool_search = call.name == crate::tools::TOOL_SEARCH_NAME;

                // Argument validation against the bound schema
                // runs before admission and dispatch (upstream
                // runtime `bind` validates inside the gate wrapper,
                // before `execute`): invalid calls never reach the
                // registry and do not count as execution, but the
                // failure is model-visible and counts toward the
                // repeated-failure cutoff. Calls for tools with no
                // bound definition keep the pre-validation path:
                // the registry fails closed for them.
                if let Some(def) = def
                    && let Err(message) =
                        crate::tools::validate_tool_arguments(def, &call.arguments)
                {
                    let message = tools.redact_tool_result(&message);
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: command_output(&message),
                        });
                    }
                    outcomes.push((call.name.clone(), Some(message.clone())));
                    results.push(ToolResult::error(call, bound_output(&message)));
                    continue;
                }

                // Delegate cap spent: reject without dispatching.
                if delegate_cap.as_ref().is_some_and(|cap| !cap.steps_left()) {
                    let message = crate::guard::DELEGATE_SPENT_MESSAGE;
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: message.to_string(),
                        });
                    }
                    outcomes.push((call.name.clone(), Some(message.to_string())));
                    results.push(ToolResult::error(call, message));
                    continue;
                }

                // Parent-only boundary at dispatch (review F3):
                // binding already dropped these definitions for a
                // delegate child, but a call can still arrive (no
                // bound def skips validation above), so reject it
                // here without touching the registry.
                if delegate_child && crate::tools::PARENT_ONLY_TOOLS.contains(&call.name.as_str()) {
                    let message = format!(
                        "Tool '{}' is unavailable for delegate subagents: it is a \
                         parent-only tool. The action did not run.",
                        call.name
                    );
                    let message = tools.redact_tool_result(&message);
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: command_output(&message),
                        });
                    }
                    outcomes.push((call.name.clone(), Some(message.clone())));
                    results.push(ToolResult::error(call, bound_output(&message)));
                    continue;
                }

                let wait_for_lease_loss = || async {
                    match &lease_lost {
                        Some(token) => token.cancelled().await,
                        None => std::future::pending().await,
                    }
                };
                let classified = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return SettlePlan::cancelled(ran_non_read_tool),
                    _ = wait_for_lease_loss() => return SettlePlan::interrupted(ran_non_read_tool),
                    _ = tokio::time::sleep_until(timer.deadline) => return SettlePlan::failed(
                        ModelFailure::simple(ModelFailureKind::Timeout),
                        total_usage,
                        ran_non_read_tool,
                    ),
                    verdict = async {
                        if is_tool_search {
                            Some(true)
                        } else {
                            tools.classify_read_only(call).await
                        }
                    } => verdict,
                };
                let read_only =
                    classified.unwrap_or_else(|| def.is_some_and(|tool| tool.read_only));
                let asks_owner = call.name == "ask_user";
                let sends_message = call.name == "send_message";
                let can_write = !asks_owner && (sends_message || !read_only);

                let gated = def.is_some_and(|tool| tool.is_deferred())
                    || is_ordered_tool(&call.name)
                    || call.name == "fetch_content"
                    || (call.name == "browser"
                        && matches!(
                            call.arguments
                                .get("action")
                                .and_then(serde_json::Value::as_str),
                            Some("open" | "reload")
                        ));

                // Admission gate: behind an earlier owner-ask in this
                // step, gated non-read calls do not run.
                if gated && gate.admit(read_only).is_err() {
                    let message = crate::guard::ADMISSION_BLOCKED_MESSAGE;
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: message.to_string(),
                        });
                    }
                    outcomes.push((call.name.clone(), Some(message.to_string())));
                    results.push(ToolResult::error(call, message));
                    continue;
                }

                let repeats_uncertain_action = uncertain_calls.iter().any(|earlier| {
                    earlier.name == call.name
                        && (sends_message || earlier.arguments == call.arguments)
                });
                if *write_outcome_unknown
                    && (repeats_uncertain_action || (can_write && !sends_message))
                {
                    let message = crate::tools::WRITE_OUTCOME_BLOCKED_TEXT;
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: command_output(message),
                        });
                    }
                    outcomes.push((call.name.clone(), Some(message.to_string())));
                    results.push(ToolResult::error(call, message));
                    continue;
                }

                // Scheduled `send_message` guards (upstream
                // runtime/index.ts): a scheduleCompleted claim
                // needs a fallback-graph success or an outside
                // action — never a mere page view — and a final
                // reply cannot paper over a blocked run.
                if ctx.scheduled_run && sends_message {
                    let intent = call
                        .arguments
                        .get("intent")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    let claim = call
                        .arguments
                        .get("scheduleCompleted")
                        .and_then(serde_json::Value::as_bool)
                        .unwrap_or(false);
                    let guard_message =
                        if claim && !sched.failed_emails.is_empty() && !sched.acted_outside {
                            Some(
                            "An email failed in this run. Send it successfully, or complete the \
                             schedule another way that does not depend on the failed email, \
                             before claiming scheduleCompleted."
                                .to_string(),
                        )
                        } else if claim && (!sched.fallback_succeeded || intent != "final") {
                            Some(
                                "scheduleCompleted can only be used with intent \"final\" after a \
                             fallback tool succeeded or an app action ran successfully in this \
                             run. Read the sources another way, or keep working."
                                    .to_string(),
                            )
                        } else if intent == "final"
                            && !claim
                            && let Some(blocked) = sched.blocked()
                        {
                            Some(format!(
                                "This scheduled run is blocked: {blocked}. Use send_message with \
                             intent \"final\" and scheduleCompleted true only if you fulfilled \
                             the schedule another way; otherwise keep working or end without a \
                             final reply so Nod marks the run failed."
                            ))
                        } else {
                            None
                        };
                    if let Some(message) = guard_message {
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::ToolFailed {
                                call_id: call.id.clone(),
                                name: event_label(call),
                                error: command_output(&message),
                            });
                        }
                        outcomes.push((call.name.clone(), Some(message.clone())));
                        results.push(ToolResult::error(call, bound_output(&message)));
                        continue;
                    }
                }

                let dispatch_ctx = ToolDispatchContext {
                    scheduled_run: ctx.scheduled_run,
                    turn_id: ctx.turn_id,
                    thread_id: ctx.thread_id,
                    session_id: ctx.session_id,
                    fence_token: ctx.fence_token,
                    cancel: cancel.clone(),
                    is_delegate_child: delegate_child,
                };
                use crate::tools::ToolWriteOutcome;
                let mut attempt_id = None;
                let mut entered_dispatch = false;
                let dispatched = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(DispatchStop::Cancelled),
                    _ = wait_for_lease_loss() => Err(DispatchStop::LeaseLost),
                    _ = tokio::time::sleep_until(timer.deadline) => Err(DispatchStop::Deadline),
                    result = async {
                        if can_write {
                            attempt_id = tools.begin_write(call, &dispatch_ctx).await
                                .map_err(DispatchStop::Journal)?;
                        }
                        // Recording the attempt may have yielded on the final poll.
                        if cancel.is_cancelled() {
                            return Err(DispatchStop::Cancelled);
                        }
                        if lease_lost.as_ref().is_some_and(CancellationToken::is_cancelled) {
                            return Err(DispatchStop::LeaseLost);
                        }
                        if tokio::time::Instant::now() >= timer.deadline {
                            return Err(DispatchStop::Deadline);
                        }
                        entered_dispatch = true;
                        if is_tool_search {
                            return Ok(crate::tools::load_deferred_tools(
                                &call.arguments,
                                tool_defs,
                                &mut loaded_tools,
                            ));
                        }
                        Ok(tools.dispatch_classified(call, &dispatch_ctx, classified).await)
                    } => result,
                };
                if dispatched.is_ok() {
                    timer.progress(tokio::time::Instant::now());
                }
                let mut write_outcome = match &dispatched {
                    Ok(ToolDispatch::OutcomeUnknown(_)) => ToolWriteOutcome::Unknown,
                    Err(_) if entered_dispatch && can_write => ToolWriteOutcome::Unknown,
                    Ok(ToolDispatch::FailedAfterWrite(_)) => ToolWriteOutcome::FailedAfterWrite,
                    Ok(ToolDispatch::AppConfirmation) if can_write => {
                        ToolWriteOutcome::AwaitingConfirmation
                    }
                    Ok(ToolDispatch::Waiting { .. }) if can_write => {
                        ToolWriteOutcome::AwaitingOwner
                    }
                    Ok(ToolDispatch::Completed(_)) if can_write => ToolWriteOutcome::Completed,
                    _ => ToolWriteOutcome::NoEffect,
                };
                if let Some(attempt_id) = attempt_id
                    && let Err(message) = tools.finish_write(attempt_id, write_outcome).await
                {
                    write_outcome = ToolWriteOutcome::Unknown;
                    if let Some(on_event) = on_event {
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: command_output(&message),
                        });
                    }
                }
                if write_outcome == ToolWriteOutcome::Unknown {
                    *write_outcome_unknown = true;
                    uncertain_calls.push(call.clone());
                    ran_non_read_tool = true;
                    let detail = match &dispatched {
                        Ok(ToolDispatch::OutcomeUnknown(detail))
                            if detail != crate::tools::WRITE_OUTCOME_UNKNOWN_TEXT =>
                        {
                            detail.as_str()
                        }
                        _ => crate::session::UNKNOWN_OUTCOME_TEXT,
                    };
                    let detail = tools.redact_tool_result(detail);
                    results.push(ToolResult::error(call, bound_output(&detail)));
                    if let Some(on_event) = on_event {
                        let error = match &dispatched {
                            Ok(ToolDispatch::OutcomeUnknown(text)) => text,
                            _ => crate::tools::WRITE_OUTCOME_UNKNOWN_TEXT,
                        };
                        on_event(ToolLoopEvent::ToolFailed {
                            call_id: call.id.clone(),
                            name: event_label(call),
                            error: command_output(&tools.redact_tool_result(error)),
                        });
                    }
                }
                let dispatched = match dispatched {
                    Ok(value) => value,
                    Err(DispatchStop::Cancelled) => {
                        return SettlePlan::cancelled(ran_non_read_tool);
                    }
                    Err(DispatchStop::LeaseLost) => {
                        return SettlePlan::interrupted(ran_non_read_tool);
                    }
                    Err(DispatchStop::Deadline) => {
                        return SettlePlan::failed(
                            ModelFailure::simple(ModelFailureKind::Timeout),
                            total_usage,
                            ran_non_read_tool,
                        );
                    }
                    Err(DispatchStop::Journal(error)) => {
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::ToolFailed {
                                call_id: call.id.clone(),
                                name: event_label(call),
                                error: command_output(&error),
                            });
                        }
                        return SettlePlan::failed(
                            ModelFailure::simple(ModelFailureKind::Unknown),
                            total_usage,
                            ran_non_read_tool,
                        );
                    }
                };
                ran_non_read_tool |= matches!(
                    write_outcome,
                    ToolWriteOutcome::Completed
                        | ToolWriteOutcome::FailedAfterWrite
                        | ToolWriteOutcome::AwaitingConfirmation
                        | ToolWriteOutcome::AwaitingOwner
                );

                let scheduled_action = scheduled_app_action(call);
                let mut failure_tags = crate::tools::FailureTags::default();
                let dispatched = match dispatched {
                    ToolDispatch::FailedClassified(text, tags) => {
                        failure_tags = tags;
                        ToolDispatch::Failed(text)
                    }
                    other => other,
                };

                match dispatched {
                    ToolDispatch::Completed(text) => {
                        let text = tools.redact_tool_result(&text);
                        if ctx.scheduled_run {
                            if call.name == "send_message" {
                                sched.reported = true;
                            }
                            if FALLBACK_TOOLS.contains(&call.name.as_str()) {
                                let bash_failed = call.name == "bash"
                                    && serde_json::from_str::<serde_json::Value>(&text)
                                        .ok()
                                        .and_then(|value| {
                                            value.get("exitCode").and_then(|code| code.as_i64())
                                        })
                                        .is_some_and(|code| code != 0);
                                if !bash_failed {
                                    sched.fallback_succeeded = true;
                                }
                            }
                            if call.name == "browser"
                                && !matches!(
                                    call.arguments.get("action").and_then(|v| v.as_str()),
                                    Some("open" | "reload")
                                )
                            {
                                sched.acted_outside = true;
                            }
                            if let Some(action) = &scheduled_action {
                                sched.record_app_success(call, action, read_only, &text);
                            }
                        }
                        let note: Option<String> = if is_time_annotated_tool(&call.name) {
                            time_annotator.map(|format| format(&text))
                        } else {
                            None
                        };
                        let content = format_tool_result(&call.name, &text, note.as_deref());
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::ToolCompleted {
                                call_id: call.id.clone(),
                                name: event_label(call),
                            });
                        }
                        outcomes.push((call.name.clone(), None));
                        if write_outcome != ToolWriteOutcome::Unknown {
                            results.push(ToolResult::success(call, content));
                        }
                    }
                    ToolDispatch::OutcomeUnknown(error) => {
                        if ctx.scheduled_run
                            && let Some(action) = &scheduled_action
                        {
                            sched.record_app_failure(
                                call,
                                action,
                                &error,
                                crate::tools::FailureTags {
                                    refused: false,
                                    outage: true,
                                    email_unsent: Some(false),
                                },
                                false,
                            );
                        }
                        outcomes.push((call.name.clone(), Some(error.clone())));
                    }
                    ToolDispatch::Failed(error) | ToolDispatch::FailedAfterWrite(error) => {
                        let error = tools.redact_tool_result(&error);
                        let error = if ctx.scheduled_run {
                            match &scheduled_action {
                                Some(action) => sched.record_app_failure(
                                    call,
                                    action,
                                    &error,
                                    failure_tags,
                                    true,
                                ),
                                None => error,
                            }
                        } else {
                            error
                        };
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::ToolFailed {
                                call_id: call.id.clone(),
                                name: event_label(call),
                                error: command_output(&error),
                            });
                        }
                        outcomes.push((call.name.clone(), Some(error.clone())));
                        if write_outcome != ToolWriteOutcome::Unknown {
                            results.push(ToolResult::error(call, bound_output(&error)));
                        }
                    }
                    // Unreachable: classified failures were
                    // normalized to `Failed` above, tags lifted.
                    ToolDispatch::FailedClassified(error, _) => {
                        outcomes.push((call.name.clone(), Some(error)));
                    }
                    ToolDispatch::AppConfirmation => {
                        gate.mark_asked();
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::Waiting {
                                reason: WaitingReason::Approval,
                                call_id: Some(call.id.clone()),
                            });
                        }
                        pending_waiting = Some(WaitingOutcome {
                            reason: WaitingReason::Approval,
                            message: None,
                            browser_handoff: false,
                            pending_call: Some(call.clone()),
                            blocked_calls: calls[index + 1..].to_vec(),
                        });
                        outcomes.push((call.name.clone(), None));
                        break;
                    }
                    ToolDispatch::Waiting {
                        reason,
                        message,
                        browser_handoff,
                    } => {
                        gate.mark_asked();
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::Waiting {
                                reason,
                                call_id: Some(call.id.clone()),
                            });
                        }
                        pending_waiting = Some(WaitingOutcome {
                            reason,
                            message,
                            browser_handoff,
                            pending_call: Some(call.clone()),
                            blocked_calls: calls[index + 1..].to_vec(),
                        });
                        break;
                    }
                    ToolDispatch::Final {
                        text,
                        presentation,
                        reply_to,
                        schedule_completed,
                        attachments,
                    } => {
                        // Terminal final (upstream `finalDelivered`):
                        // settle succeeded with this text and stop
                        // the loop — no next step, no steered drain,
                        // and no later call in this step runs. The
                        // presentation, reply target, and staged
                        // attachments ride the settle plan so the
                        // server settle persists them atomically.
                        if text.trim().is_empty()
                            && presentation.is_none()
                            && attachments.is_empty()
                            && !schedule_completed
                        {
                            // Rule 6 + upstream `empty_message`: an
                            // empty final posts nothing. The model
                            // sees the error and the loop continues.
                            let message = "A text answer or visual is required.";
                            if let Some(on_event) = on_event {
                                on_event(ToolLoopEvent::ToolFailed {
                                    call_id: call.id.clone(),
                                    name: event_label(call),
                                    error: command_output(message),
                                });
                            }
                            outcomes.push((call.name.clone(), Some(message.to_string())));
                            results.push(ToolResult::error(call, bound_output(message)));
                            continue;
                        }
                        if can_write {
                            ran_non_read_tool = true;
                        }
                        if let Some(on_event) = on_event {
                            on_event(ToolLoopEvent::ToolCompleted {
                                call_id: call.id.clone(),
                                name: event_label(call),
                            });
                        }
                        if cancel.is_cancelled() {
                            return SettlePlan::cancelled(ran_non_read_tool);
                        }
                        if lease_lost
                            .as_ref()
                            .is_some_and(CancellationToken::is_cancelled)
                        {
                            return SettlePlan::interrupted(ran_non_read_tool);
                        }
                        let mut plan = SettlePlan::succeeded(text, total_usage, ran_non_read_tool);
                        plan.assistant_presentation = presentation;
                        plan.assistant_reply_to = reply_to;
                        plan.assistant_attachments = attachments;
                        plan.final_delivery = true;
                        sched.schedule_completed_claimed = schedule_completed;
                        sched.reported = true;
                        sched.apply_to_succeeded(&mut plan, ctx.scheduled_run, ctx.proactive, true);
                        return plan;
                    }
                }
            }

            if cancel.is_cancelled() {
                return SettlePlan::cancelled(ran_non_read_tool);
            }
            if lease_lost
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
            {
                return SettlePlan::interrupted(ran_non_read_tool);
            }
            if let Some(waiting) = pending_waiting {
                return SettlePlan::waiting(waiting, total_usage, ran_non_read_tool);
            }

            // shouldStop: failure cutoff first, then the delegate cap
            // (one evaluation per completed tool step).
            let progress_stopped = progress.stopped(&outcomes);
            if progress_stopped {
                let (_, error) = progress.failed_tool().unwrap_or(("", ""));
                let kind = if is_invalid_tool_call_error(error) {
                    ModelFailureKind::InvalidToolCalls
                } else {
                    ModelFailureKind::Unknown
                };
                return SettlePlan::failed(
                    ModelFailure::simple(kind),
                    total_usage,
                    ran_non_read_tool,
                );
            }
            if let Some(cap) = delegate_cap.as_mut()
                && cap.should_stop(false)
            {
                return SettlePlan::failed(
                    ModelFailure::simple(ModelFailureKind::Unknown),
                    total_usage,
                    ran_non_read_tool,
                );
            }

            // nextMessages (upstream order: shouldStop already
            // passed above, so only now drain). Cancellation and
            // lease loss are re-checked at the loop top before the
            // steered texts reach a model step.
            pending_steered = steer_queue.drain();

            // Slice 5 between-steps budget check over the session
            // log (live tool exchange is not yet in the log; the
            // estimate covers persisted context only).
            if !compaction_disabled
                && !entries.is_empty()
                && let (Some(summ), Some(window)) = (summarizer, ctx.context_window)
            {
                let budget = crate::compaction::budget_for_window(window);
                if let crate::compaction::CompactionOutcome::Failed {
                    kind: ModelFailureKind::RateLimited,
                } = bounded_summary!(run_compaction(
                    &mut entries,
                    appended,
                    &budget,
                    summ,
                    summary_instructions,
                    &cancel,
                    false,
                )) {
                    compaction_disabled = true;
                }
            }
        }
    }
}

/// `browser` actions that commit page state (submit, mutate,
/// transfer, publish, or answer a dialog). They never run
/// directly here: dispatch delegates them to the inner
/// registry, whose server side routes the `NOD_browser`
/// approval snapshot through trust + owner confirmation first
/// (upstream `check()` / `replayBrowserStep`). `hover` stays
/// committing (fail-closed; relax with trust parity if
/// upstream classifies it as preparation). `upload`,
/// `download`, and `share_screenshot` delegate because their
/// bytes move through server-side workspace/artifact channels.
/// `evaluate` is committing too (review F1): arbitrary page script
/// can submit, mutate, and exfiltrate, so it must not run as a
/// preparation action without the approval chain.
pub const BROWSER_COMMITTING_ACTIONS: &[&str] = &[
    "evaluate",
    "click",
    "fill",
    "type",
    "press",
    "select",
    "check",
    "uncheck",
    "hover",
    "drag",
    "upload",
    "download",
    "share_screenshot",
    "accept_dialog",
    "dismiss_dialog",
];

/// `browser` actions that read or prepare without committing.
/// Open and reload require site-read admission before reaching the worker.
/// History navigation requires a verified destination and is unavailable.
pub const BROWSER_PREPARATION_ACTIONS: &[&str] = &[
    "open",
    "snapshot",
    "scroll",
    "back",
    "forward",
    "reload",
    "tab_list",
    "tab_switch",
    "screenshot",
];

pub fn browser_is_committing_action(action: &str) -> bool {
    BROWSER_COMMITTING_ACTIONS.contains(&action)
}

/// Fail-closed dispatch result when no computer is wired
/// (missing browser binary/container): model-visible, never a
/// fake success.
fn browser_engine_unavailable(tool_name: &str) -> ToolDispatch {
    ToolDispatch::failed(format!(
        "Browser is unavailable for {tool_name}: no browser engine is wired \
         (missing browser binary or container). The action did not run."
    ))
}

pub fn browser_engine_failed(action: &str, error: &nod_ports::BrowserError) -> ToolDispatch {
    let message = error.to_string();
    let nothing_ran =
        error.not_run || matches!(error.code, nod_ports::BrowserErrorCode::Unavailable);
    if nothing_ran {
        if !message.contains("did not run") {
            ToolDispatch::failed(format!("{message} The action did not run."))
        } else {
            ToolDispatch::failed(message)
        }
    } else if matches!(action, "open" | "reload" | "back" | "forward") {
        // Navigation may already have taken effect when the engine
        // reported failure, so the outcome is genuinely unknown:
        // never claim the page did not load or move.
        ToolDispatch::OutcomeUnknown(format!(
            "{message} The page may already have loaded or navigated, so the \
             outcome is unknown. Run snapshot before retrying."
        ))
    } else {
        ToolDispatch::failed(message)
    }
}

pub fn browser_observation_text(observation: &nod_ports::BrowserObservation) -> String {
    if observation.text.is_empty() {
        observation.url.clone()
    } else if observation.unmet {
        format!("{}\n[wait condition was not met]", observation.text)
    } else {
        observation.text.clone()
    }
}

/// `ToolRegistry` decorator for the browser family (Slice 8
/// Part B): `browser` preparation actions and `screenshot`
/// run against the injected Part A `Computer` port. Open and
/// reload delegate to the server for site-read policy enforcement.
/// `browser` handoff and `sign_in` pause as browser handoffs;
/// committing `browser` actions and `pay` delegate to `inner`
/// (the server registry, which owns the approvals chain, the
/// payments ports, and artifact publishing); every other tool
/// delegates untouched. The turn's `session_id` is the browser
/// thread id (upstream resolves the session as the browser).
/// With no computer wired, browser-family calls fail closed
/// except delegation.
pub struct BrowserToolRegistry {
    pub inner: Arc<dyn ToolRegistry>,
    pub computer: Option<Arc<dyn nod_ports::Computer>>,
}

impl BrowserToolRegistry {
    pub fn new(
        inner: Arc<dyn ToolRegistry>,
        computer: Option<Arc<dyn nod_ports::Computer>>,
    ) -> Self {
        Self { inner, computer }
    }

    async fn dispatch_browser_action(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
    ) -> ToolDispatch {
        let action = call
            .arguments
            .get("action")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let thread_id = ctx.session_id.to_string();
        if action == "handoff" {
            return match &self.computer {
                Some(_) => ToolDispatch::Waiting {
                    reason: WaitingReason::Question,
                    message: call
                        .arguments
                        .get("text")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    browser_handoff: true,
                },
                None => browser_engine_unavailable("browser handoff"),
            };
        }
        if action == "screenshot" {
            let Some(computer) = &self.computer else {
                return browser_engine_unavailable("browser screenshot");
            };
            return match computer.screenshot(&thread_id, ctx.cancel.clone()).await {
                Ok(Some(bytes)) => ToolDispatch::completed(format!(
                    "[Screenshot captured ({} bytes of PNG). Image content is not \
                     carried in this build's text tool results; use snapshot for \
                     page text.]",
                    bytes.len()
                )),
                Ok(None) => ToolDispatch::failed(
                    "No browser screenshot is available. The action did not run.".to_string(),
                ),
                Err(error) => browser_engine_failed(action, &error),
            };
        }
        if browser_is_committing_action(action) || matches!(action, "open" | "reload") {
            // The server owns site-read policy and one-shot navigation replay.
            return self.inner.dispatch(call, ctx).await;
        }
        if matches!(action, "back" | "forward") {
            return ToolDispatch::failed(
                "The browser cannot verify the destination of this history step against the owner's read rules. Use open with the destination URL. The action did not run.",
            );
        }
        if !BROWSER_PREPARATION_ACTIONS.contains(&action) {
            return ToolDispatch::failed(format!(
                "Unknown browser action '{action}'. The action did not run."
            ));
        }
        let Some(computer) = &self.computer else {
            return browser_engine_unavailable("browser");
        };
        let step: nod_ports::BrowserAction = match serde_json::from_value(call.arguments.clone()) {
            Ok(step) => step,
            Err(error) => {
                return ToolDispatch::failed(format!(
                    "Invalid browser action '{action}': {error}. The action did not run."
                ));
            }
        };
        match computer.act(&thread_id, &step, ctx.cancel.clone()).await {
            Ok(observation) => ToolDispatch::completed(browser_observation_text(&observation)),
            Err(error) => browser_engine_failed(action, &error),
        }
    }
}

#[async_trait::async_trait]
impl ToolRegistry for BrowserToolRegistry {
    async fn dispatch(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
    ) -> ToolDispatch {
        self.dispatch_classified(call, ctx, None).await
    }

    fn redact_tool_result(&self, text: &str) -> String {
        self.inner.redact_tool_result(text)
    }

    async fn classify_read_only(&self, call: &nod_ports::ToolCall) -> Option<bool> {
        if call.name == "browser" {
            let action = call
                .arguments
                .get("action")
                .and_then(serde_json::Value::as_str);
            return Some(matches!(
                action,
                Some("snapshot" | "tab_list" | "screenshot")
            ));
        }
        self.inner.classify_read_only(call).await
    }

    async fn dispatch_classified(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
        read_only: Option<bool>,
    ) -> ToolDispatch {
        match call.name.as_str() {
            "browser" => self.dispatch_browser_action(call, ctx).await,
            // The `Computer` port carries no snippet surface and
            // the runtime has no JS engine: `browser_run` fails
            // closed until a snippet bridge lands (plan: pin the
            // trust interleaving first). Never a fake success.
            "browser_run" => ToolDispatch::failed(
                "browser_run is unavailable: snippet execution is not wired in this \
                 build. The action did not run."
                    .to_string(),
            ),
            // No saved-login injection lives in the runtime: with
            // a computer the owner takes the real page (handoff
            // pause, persisted by the server settle); vault entry
            // is the server `NOD_vault_allow` path.
            "sign_in" => match &self.computer {
                Some(_) => ToolDispatch::Waiting {
                    reason: WaitingReason::Question,
                    message: call
                        .arguments
                        .get("message")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    browser_handoff: true,
                },
                None => browser_engine_unavailable("sign_in"),
            },
            _ => self.inner.dispatch_classified(call, ctx, read_only).await,
        }
    }

    fn release_staged(&self, turn_id: Uuid) {
        self.inner.release_staged(turn_id);
    }
}

/// Sandbox tools that commit workspace state (upstream Pi
/// `bash`/`write`/`edit` over `WorkspaceSession::exec`). They
/// never run directly here: dispatch delegates them to the
/// inner registry, whose server side routes the
/// `NOD_workspace_command` approval snapshot through trust +
/// owner confirmation first (Slice 9 Part B mirrors the Slice 8
/// browser committing delegation). `read` is the only
/// read-only sandbox tool and runs directly against the
/// workspace session.
pub const SANDBOX_COMMITTING_TOOLS: &[&str] = &["bash", "write", "edit"];

/// Every model-facing sandbox tool bound over the workspace.
pub const SANDBOX_TOOLS: &[&str] = &["read", "bash", "write", "edit"];

pub fn sandbox_is_committing_tool(name: &str) -> bool {
    SANDBOX_COMMITTING_TOOLS.contains(&name)
}

/// Fail-closed dispatch result when no workspace is wired
/// (missing container): model-visible, never a fake success.
fn workspace_engine_unavailable(tool_name: &str) -> ToolDispatch {
    ToolDispatch::failed(format!(
        "Workspace is unavailable for {tool_name}: no workspace container is wired. \
         The action did not run."
    ))
}

fn workspace_engine_failed(error: &nod_ports::WorkspaceError) -> ToolDispatch {
    let message = error.to_string();
    let nothing_ran =
        error.not_run || matches!(error.code, nod_ports::WorkspaceErrorCode::Unavailable);
    if nothing_ran && !message.contains("did not run") {
        ToolDispatch::failed(format!("{message} The action did not run."))
    } else {
        ToolDispatch::failed(message)
    }
}

/// POSIX single-quote a shell argument (upstream sandbox
/// `quote`). Shared with the server-side workspace-command
/// approval executor so both layers quote identically.
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// Confine a model-supplied workspace path under `base`
/// (plan Slice 9 invariants, upstream `workspaceFile`
/// host-side check): rejects empty paths, NUL, backslashes,
/// Windows drive/host paths, and any lexical escape above
/// `base`. Absolute paths inside `base` pass; a leading `@`
/// (Pi read shorthand) is stripped. Returns the normalized
/// absolute POSIX path. Symlink components are rejected by
/// the Part A artifact channel; sandbox `cat` here follows
/// upstream behavior for everyday tools (recorded decision:
/// keep the upstream split, tighten only lexical escapes at
/// this layer).
pub fn confine_workspace_path(base: &str, path: &str) -> Result<String, String> {
    let path = path.strip_prefix('@').unwrap_or(path);
    if path.is_empty() {
        return Err("A workspace file path is required.".to_string());
    }
    if path.contains('\0') || path.contains('\\') {
        return Err(format!(
            "Workspace path '{path}' is invalid: backslashes and NUL bytes are not allowed."
        ));
    }
    let bytes = path.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(format!(
            "That path ({path}) is on the Windows host, not in the private Linux workspace. \
             Use the files tool to access files on the owner's computer."
        ));
    }
    let base = base.trim_end_matches('/');
    let base = if base.is_empty() { "/" } else { base };
    let joined = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("{base}/{path}")
    };
    let base_depth = base.split('/').filter(|part| !part.is_empty()).count();
    let mut parts: Vec<&str> = Vec::new();
    for part in joined.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.len() <= base_depth {
                    return Err("Files must stay within the task workspace.".to_string());
                }
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    let resolved = format!("/{}", parts.join("/"));
    if base != "/" && resolved != base && !resolved.starts_with(&format!("{base}/")) {
        return Err("Files must stay within the task workspace.".to_string());
    }
    Ok(resolved)
}

/// `ToolRegistry` decorator for the sandbox family (Slice 9
/// Part B): `read` runs against the injected Part A
/// `Workspace` port (session opened per dispatch for the
/// turn's thread); committing `bash`/`write`/`edit` delegate
/// to `inner` (the server registry, which owns the
/// `NOD_workspace_command` approvals snapshot); `share_file`
/// and every other tool delegate untouched (artifact
/// publishing stays server-side). With no workspace wired,
/// `read` fails closed and committing tools still delegate,
/// mirroring `BrowserToolRegistry`.
/// Resolves a bot chat's workspace account from its session id
/// (slice 6G: bot turns run under `session_id = bot.id`, so the
/// sandbox `read` path recovers the bot's uid here and opens the
/// bot session instead of the shared `node` one). Production
/// wiring backs this with the `bots` table; `Ok(None)` means the
/// session is not a bot chat (main chat or delegate child).
#[async_trait::async_trait]
pub trait BotAccountResolver: Send + Sync {
    async fn bot_account(
        &self,
        session_id: uuid::Uuid,
        cancel: CancellationToken,
    ) -> nod_ports::computer::WorkspaceResult<Option<nod_ports::computer::BotAccount>>;
}

pub struct WorkspaceToolRegistry {
    pub inner: Arc<dyn ToolRegistry>,
    pub workspace: Option<Arc<dyn nod_ports::Workspace>>,
    /// Host workspace root (`<data_root>/workspaces`); `open`
    /// requires the exact `<root>/<threadId>` binding (Part A).
    pub workspace_root: std::path::PathBuf,
    bot_resolver: Option<Arc<dyn BotAccountResolver>>,
}

impl WorkspaceToolRegistry {
    pub fn new(
        inner: Arc<dyn ToolRegistry>,
        workspace: Option<Arc<dyn nod_ports::Workspace>>,
        workspace_root: std::path::PathBuf,
    ) -> Self {
        Self {
            inner,
            workspace,
            workspace_root,
            bot_resolver: None,
        }
    }

    /// Wire the bot-account resolver (server composition does
    /// this with the `bots`-table lookup; without it bot chats
    /// read through the shared session and lose uid isolation).
    pub fn with_bot_resolver(mut self, resolver: Arc<dyn BotAccountResolver>) -> Self {
        self.bot_resolver = Some(resolver);
        self
    }

    /// The bot account for this dispatch when the turn runs in
    /// a bot chat (`session_id = bot.id`, distinct from the
    /// thread session). Resolver errors fail closed: a bot read
    /// must never silently fall back to the `node` user.
    async fn resolve_bot(
        &self,
        ctx: &ToolDispatchContext,
    ) -> nod_ports::computer::WorkspaceResult<Option<nod_ports::computer::BotAccount>> {
        if ctx.session_id == ctx.thread_id {
            return Ok(None);
        }
        match &self.bot_resolver {
            Some(resolver) => {
                resolver
                    .bot_account(ctx.session_id, ctx.cancel.clone())
                    .await
            }
            None => Ok(None),
        }
    }

    async fn dispatch_read(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
    ) -> ToolDispatch {
        let Some(path) = call
            .arguments
            .get("path")
            .and_then(serde_json::Value::as_str)
            .filter(|path| !path.is_empty())
        else {
            return ToolDispatch::failed(
                "read requires a path string. The action did not run.".to_string(),
            );
        };
        let Some(workspace) = &self.workspace else {
            return workspace_engine_unavailable("read");
        };
        let thread_id = ctx.thread_id.to_string();
        let workspace_path = self.workspace_root.join(&thread_id);
        // Bot chats read through their own uid-owned session
        // (slice 6G); main/delegate sessions keep `open`.
        let bot = match self.resolve_bot(ctx).await {
            Ok(bot) => bot,
            Err(error) => return workspace_engine_failed(&error),
        };
        let session = match workspace
            .open_bot(&thread_id, &workspace_path, ctx.cancel.clone(), bot)
            .await
        {
            Ok(session) => session,
            Err(error) => return workspace_engine_failed(&error),
        };
        let confined = match confine_workspace_path(session.path(), path) {
            Ok(confined) => confined,
            Err(message) => {
                return ToolDispatch::failed(format!("{message} The action did not run."));
            }
        };
        let script = format!("cat -- {}", shell_quote(&confined));
        let options = nod_ports::WorkspaceExecOptions {
            timeout_ms: Some(600_000),
            ..Default::default()
        };
        let result = match session.exec(&script, &options, ctx.cancel.clone()).await {
            Ok(result) => result,
            Err(error) => return workspace_engine_failed(&error),
        };
        if result.exit_code != 0 {
            return ToolDispatch::failed(format!(
                "File not found or not readable: {path}. The action did not run."
            ));
        }
        let text = String::from_utf8_lossy(&result.stdout).into_owned();
        // Pi `read` paging: `offset` is a 1-based line start,
        // `limit` caps the returned lines.
        let offset = call
            .arguments
            .get("offset")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(1)
            .saturating_sub(1);
        let lines: Vec<&str> = text.lines().collect();
        let remaining = usize::try_from(offset)
            .ok()
            .and_then(|start| lines.get(start..))
            .unwrap_or_default();
        let limit = call
            .arguments
            .get("limit")
            .and_then(serde_json::Value::as_u64)
            .and_then(|limit| usize::try_from(limit).ok())
            .unwrap_or(remaining.len())
            .min(remaining.len());
        ToolDispatch::completed(remaining[..limit].join("\n"))
    }
}

#[async_trait::async_trait]
impl ToolRegistry for WorkspaceToolRegistry {
    async fn dispatch(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
    ) -> ToolDispatch {
        self.dispatch_classified(call, ctx, None).await
    }

    fn redact_tool_result(&self, text: &str) -> String {
        self.inner.redact_tool_result(text)
    }

    async fn classify_read_only(&self, call: &nod_ports::ToolCall) -> Option<bool> {
        self.inner.classify_read_only(call).await
    }

    async fn dispatch_classified(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
        read_only: Option<bool>,
    ) -> ToolDispatch {
        match call.name.as_str() {
            "read" => self.dispatch_read(call, ctx).await,
            // Committing sandbox tools route through the inner
            // registry's `NOD_workspace_command` approval
            // snapshot (trust + owner confirmation) before any
            // workspace mutation; the confirmed replay runs in
            // the server approvals `personal` slot.
            name if sandbox_is_committing_tool(name) => {
                self.inner.dispatch_classified(call, ctx, read_only).await
            }
            // `share_file` publishes through server-side
            // artifact storage, not workspace exec.
            _ => self.inner.dispatch_classified(call, ctx, read_only).await,
        }
    }

    fn release_staged(&self, turn_id: Uuid) {
        self.inner.release_staged(turn_id);
    }
}

/// Wall-clock bound for one delegate child (upstream
/// `childTimeoutMs = 45_000`).
pub const DELEGATE_TIMEOUT: Duration = Duration::from_secs(45);

/// Answer returned when a child finishes without any text
/// (upstream `index.ts` answer assembly).
pub const DELEGATE_EMPTY_ANSWER: &str = "The subagent finished without an answer.";

/// Refusal when a delegate child tries to delegate again: the
/// child tool set never binds `delegate`, and the runtime
/// refuses re-entry even if a caller dispatches it directly.
pub const DELEGATE_REFUSED_MESSAGE: &str =
    "A subagent cannot delegate another subagent. Answer with what you found.";

/// Fixed child prompt template (upstream `runAgentTurn` delegate
/// prompt): title + instruction, the step/time budget, and the
/// rule that questions/blockers go back to the parent — a child
/// has no owner channel and cannot ask.
pub fn delegate_prompt(title: &str, instruction: &str, timeout: Duration) -> String {
    format!(
        "You are a subagent working on one part of the owner's request.\n\n\
         Title: {title}\nInstruction: {instruction}\n\n\
         You have at most {} tool steps and {} to finish. Answer with what \
         you found, even if partial. Return questions or blockers to the \
         parent instead of asking the owner. Do not hand the browser to the \
         owner: a subagent cannot ask, so if an action needs the owner's \
         confirmation, stop and report that instead.",
        crate::guard::DELEGATE_MAX_STEPS,
        format_delegate_timeout(timeout),
    )
}

fn format_delegate_timeout(timeout: Duration) -> String {
    if timeout >= Duration::from_secs(1) {
        format!("{}s", timeout.as_secs())
    } else {
        format!("{}ms", timeout.as_millis())
    }
}

/// Why a delegate spawn did not produce an answer. The registry
/// maps these to the upstream model-visible error strings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelegateError {
    OutcomeUnknown,
    /// The child model request failed; the text is the failure
    /// kind spelling (the runtime port carries no message).
    Failed(String),
    /// The child hit a step that needs the owner's confirmation.
    /// A subagent cannot ask, so this is a refusal, never a pause.
    NeedsConfirmation,
    /// The parent turn was cancelled while the child ran.
    Cancelled,
    /// A child action finished before the child hit an error.
    AfterWrite(String),
}

impl DelegateError {
    fn message(&self) -> String {
        match self {
            Self::OutcomeUnknown => crate::tools::WRITE_OUTCOME_UNKNOWN_TEXT.to_string(),
            Self::Failed(kind) => format!("The subagent model request failed: {kind}"),
            Self::NeedsConfirmation => {
                "The subagent needed the owner's yes, and a subagent cannot ask. The action did not run.".to_string()
            }
            Self::Cancelled => {
                "The subagent was cancelled because the parent turn was cancelled. The action did not run.".to_string()
            }
            Self::AfterWrite(message) => message.clone(),
        }
    }
}

/// Runs one delegate child to completion and returns its final
/// answer text. Implementations block the caller (the parent
/// turn waits); parallelism is the model issuing several
/// `delegate` calls in one step.
#[async_trait::async_trait]
pub trait DelegateSpawner: Send + Sync {
    async fn spawn(
        &self,
        title: &str,
        instruction: &str,
        ctx: &ToolDispatchContext,
    ) -> Result<String, DelegateError>;
}

/// `DelegateSpawner` over the existing turn loop: a fresh child
/// `TurnContext` (new turn id, parent thread/session/fence so
/// workspace and browser stay shared) executed with
/// `delegate_child=true` — fresh failure tracker plus the
/// 6-evaluation stop cap — over the child-bound tool definitions
/// and registry the caller supplies. The child shares the
/// parent's cancel token (parent abort propagates) under its
/// own child token so the 45s timeout can stop it alone; a
/// timeout returns the timed-out sentence unless the child
/// already acted.
pub struct ExecutorDelegateSpawner {
    pub agent: Arc<dyn Agent>,
    agent_for_child: Option<Arc<dyn Fn() -> Arc<dyn Agent> + Send + Sync>>,
    pub tools: Arc<dyn ToolRegistry>,
    /// Child-bound definitions (`bind_tool_defs` with
    /// `is_delegate_child=true`): no `delegate`, no parent-only
    /// tools.
    pub tool_defs: Vec<ToolDef>,
    /// System prompt shared with the child (empty stamps the
    /// minimal fallback, like a parent turn).
    pub system_prompt: String,
    /// History shared with the child.
    pub history: Vec<HistoryMessage>,
    pub timeout: Duration,
    pub executor: TurnExecutor,
}

impl ExecutorDelegateSpawner {
    pub fn new(
        agent: Arc<dyn Agent>,
        tools: Arc<dyn ToolRegistry>,
        tool_defs: Vec<ToolDef>,
    ) -> Self {
        Self {
            agent,
            agent_for_child: None,
            tools,
            tool_defs,
            system_prompt: String::new(),
            history: Vec::new(),
            timeout: DELEGATE_TIMEOUT,
            executor: TurnExecutor::default(),
        }
    }

    /// Create execution-local model state for each child when the
    /// delegate service and its base agent are shared across turns.
    pub fn with_agent_for_child(
        mut self,
        factory: impl Fn() -> Arc<dyn Agent> + Send + Sync + 'static,
    ) -> Self {
        self.agent_for_child = Some(Arc::new(factory));
        self
    }
}

#[async_trait::async_trait]
impl DelegateSpawner for ExecutorDelegateSpawner {
    async fn spawn(
        &self,
        title: &str,
        instruction: &str,
        ctx: &ToolDispatchContext,
    ) -> Result<String, DelegateError> {
        let child_ctx = TurnContext {
            scheduled_run: ctx.scheduled_run,
            proactive: false,
            turn_id: Uuid::new_v4(),
            thread_id: ctx.thread_id,
            session_id: ctx.session_id,
            fence_token: ctx.fence_token,
            history: self.history.clone(),
            user_text: delegate_prompt(title, instruction, self.timeout),
            system_prompt: self.system_prompt.clone(),
            session_entries: Vec::new(),
            context_window: None,
            owner_message_count: 1,
            retry_count: 0,
            restricted: false,
        };
        let child_cancel = ctx.cancel.child_token();
        let executor = TurnExecutor {
            wall_clock: self.executor.wall_clock.min(self.timeout),
            ..self.executor
        };
        let child_agent = self.agent_for_child.as_ref().map(|factory| factory());
        let plan = executor
            .execute_with_tools(
                child_agent.as_deref().unwrap_or(self.agent.as_ref()),
                self.tools.as_ref(),
                &child_ctx,
                child_cancel.clone(),
                None,
                &self.tool_defs,
                true,
                None,
                None,
            )
            .await;
        if plan.write_outcome_unknown {
            child_cancel.cancel();
            return Err(DelegateError::OutcomeUnknown);
        }
        if self.timeout <= self.executor.wall_clock
            && plan
                .failure
                .is_some_and(|failure| failure.kind == ModelFailureKind::Timeout)
        {
            child_cancel.cancel();
            let timeout = format!(
                "Timed out after {} while working on \"{title}\".",
                format_delegate_timeout(self.timeout)
            );
            if plan.ran_non_read_tool {
                return Err(DelegateError::AfterWrite(format!(
                    "{timeout} A subagent action already ran."
                )));
            }
            return Ok(format!(
                "{timeout} Use what other subagents found or try one quick lookup."
            ));
        }
        let error = match plan.status {
            SettleStatus::Succeeded => return Ok(plan.assistant_text.unwrap_or_default()),
            SettleStatus::Waiting => DelegateError::NeedsConfirmation,
            SettleStatus::Cancelled => DelegateError::Cancelled,
            SettleStatus::Failed | SettleStatus::Interrupted | SettleStatus::Retry => {
                DelegateError::Failed(
                    plan.failure
                        .map(|failure| failure.kind.as_str().to_string())
                        .unwrap_or_else(|| "unknown".to_string()),
                )
            }
        };
        if plan.ran_non_read_tool {
            let context = match &error {
                DelegateError::NeedsConfirmation => {
                    "The subagent stopped because another action needs owner confirmation."
                        .to_string()
                }
                DelegateError::Cancelled => "The subagent was cancelled.".to_string(),
                _ => error.message(),
            };
            Err(DelegateError::AfterWrite(format!(
                "{context} A subagent action already ran."
            )))
        } else {
            Err(error)
        }
    }
}

/// `ToolRegistry` decorator for the `delegate` family: runs the
/// child loop through the injected [`DelegateSpawner`] and
/// returns the child's final answer as the tool result (the
/// executor delimits it like every delegate result). Every
/// other tool delegates untouched. A child context
/// (`ctx.is_delegate_child`) is refused without spawning, and
/// with no spawner wired `delegate` fails closed unavailable —
/// never a fake success.
pub struct DelegateToolRegistry {
    pub inner: Arc<dyn ToolRegistry>,
    pub spawner: Option<Arc<dyn DelegateSpawner>>,
}

impl DelegateToolRegistry {
    pub fn new(inner: Arc<dyn ToolRegistry>) -> Self {
        Self {
            inner,
            spawner: None,
        }
    }

    pub fn with_spawner(inner: Arc<dyn ToolRegistry>, spawner: Arc<dyn DelegateSpawner>) -> Self {
        Self {
            inner,
            spawner: Some(spawner),
        }
    }
}

#[async_trait::async_trait]
impl ToolRegistry for DelegateToolRegistry {
    async fn dispatch(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
    ) -> ToolDispatch {
        self.dispatch_classified(call, ctx, None).await
    }

    fn redact_tool_result(&self, text: &str) -> String {
        self.inner.redact_tool_result(text)
    }

    async fn classify_read_only(&self, call: &nod_ports::ToolCall) -> Option<bool> {
        self.inner.classify_read_only(call).await
    }

    async fn dispatch_classified(
        &self,
        call: &nod_ports::ToolCall,
        ctx: &ToolDispatchContext,
        read_only: Option<bool>,
    ) -> ToolDispatch {
        if call.name != "delegate" {
            return self.inner.dispatch_classified(call, ctx, read_only).await;
        }
        if ctx.is_delegate_child {
            return ToolDispatch::failed(DELEGATE_REFUSED_MESSAGE);
        }
        let title = call
            .arguments
            .get("title")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .trim();
        let instruction = call
            .arguments
            .get("instruction")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .trim();
        if title.is_empty() || instruction.is_empty() {
            return ToolDispatch::failed(
                "delegate needs a title and an instruction. The action did not run.",
            );
        }
        let Some(spawner) = &self.spawner else {
            return ToolDispatch::unavailable("delegate");
        };
        match spawner.spawn(title, instruction, ctx).await {
            Ok(text) if text.trim().is_empty() => ToolDispatch::completed(DELEGATE_EMPTY_ANSWER),
            Ok(text) => ToolDispatch::completed(text),
            Err(error @ DelegateError::OutcomeUnknown) => {
                ToolDispatch::OutcomeUnknown(error.message())
            }
            Err(DelegateError::AfterWrite(message)) => ToolDispatch::FailedAfterWrite(message),
            Err(error) => ToolDispatch::Failed(error.message()),
        }
    }

    fn release_staged(&self, turn_id: Uuid) {
        self.inner.release_staged(turn_id);
    }
}

/// Run one turn with the default inactivity and wall-clock limits and no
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
    use std::collections::{HashMap, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use nod_ports::{
        AgentError, AgentOutcome, ToolCall, ToolDef, ToolExchange, ToolLoopEvent, WaitingOutcome,
        WaitingReason,
    };

    use super::*;

    fn ctx() -> TurnContext {
        TurnContext {
            scheduled_run: false,
            proactive: false,
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            fence_token: 4,
            history: vec![HistoryMessage::assistant("earlier reply")],
            user_text: "hello".to_string(),
            system_prompt: MINIMAL_SYSTEM_PROMPT.to_string(),
            session_entries: Vec::new(),
            context_window: None,
            owner_message_count: 1,
            retry_count: 0,
            restricted: false,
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
        assert_eq!(
            terminal_turn_event(SettleStatus::Waiting),
            Some(("final", "waiting"))
        );
    }

    #[test]
    fn event_label_skills_save_and_patch_are_named() {
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "skills",
                serde_json::json!({"action": "save"})
            )),
            "skills save"
        );
        assert_eq!(
            event_label(&tool_call_args(
                "2",
                "skills",
                serde_json::json!({"action": "patch"})
            )),
            "skills patch"
        );
        // Extra arguments do not change the named label.
        assert_eq!(
            event_label(&tool_call_args(
                "3",
                "skills",
                serde_json::json!({"action": "patch", "name": "book-flights"})
            )),
            "skills patch"
        );
    }

    #[test]
    fn event_label_skills_other_actions_keep_bare_name() {
        for action in ["list", "read", "get", "delete", "update", "create", ""] {
            assert_eq!(
                event_label(&tool_call_args(
                    "1",
                    "skills",
                    serde_json::json!({"action": action})
                )),
                "skills",
                "action={action:?} must keep the bare name"
            );
        }
        // Missing or non-string action arguments cannot be named.
        assert_eq!(event_label(&tool_call("1", "skills")), "skills");
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "skills",
                serde_json::json!({"action": 42})
            )),
            "skills"
        );
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "skills",
                serde_json::json!({"action": null})
            )),
            "skills"
        );
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "skills",
                serde_json::json!({"action": ["save"]})
            )),
            "skills"
        );
    }

    #[test]
    fn event_label_matching_is_exact_and_case_sensitive() {
        // Other tools never gain the suffix, even with save/patch actions.
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "browser",
                serde_json::json!({"action": "save"})
            )),
            "browser"
        );
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "skills2",
                serde_json::json!({"action": "patch"})
            )),
            "skills2"
        );
        // Tool name and action matching are exact and case-sensitive.
        assert_eq!(
            event_label(&tool_call_args(
                "1",
                "Skills",
                serde_json::json!({"action": "save"})
            )),
            "Skills"
        );
        for action in ["SAVE", "Save", "PATCH", " save", "save ", "patch "] {
            assert_eq!(
                event_label(&tool_call_args(
                    "1",
                    "skills",
                    serde_json::json!({"action": action})
                )),
                "skills",
                "action={action:?} must keep the bare name"
            );
        }
    }

    fn tool_call(id: &str, name: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: serde_json::json!({}),
        }
    }

    fn tool_call_args(id: &str, name: &str, arguments: serde_json::Value) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments,
        }
    }

    fn test_def(name: &str, read_only: bool) -> ToolDef {
        let mut def = ToolDef::new(name, "test tool");
        def.read_only = read_only;
        def
    }

    fn schema_def(name: &str, read_only: bool) -> ToolDef {
        let mut def = test_def(name, read_only);
        def.parameters = serde_json::json!({
            "type": "object",
            "properties": {"action": {"type": "string"}},
            "required": ["action"]
        });
        def
    }

    struct ScriptedAgent {
        queue: Mutex<VecDeque<AgentOutcome>>,
        fallback: AgentOutcome,
        seen: Arc<Mutex<Vec<Vec<ToolExchange>>>>,
        seen_steered: Arc<Mutex<Vec<Vec<String>>>>,
        calls: Arc<AtomicUsize>,
        /// Fake-producer pushes: (1-based call number, queue, text).
        /// Applied inside `run_turn`, so the push lands mid-step
        /// exactly like an owner message arriving during a step.
        steer_pushes: Vec<(usize, SteerQueue, String)>,
    }

    impl ScriptedAgent {
        fn new(outcomes: Vec<AgentOutcome>) -> Self {
            Self {
                queue: Mutex::new(outcomes.into()),
                fallback: AgentOutcome::succeeded("fallback", None),
                seen: Arc::new(Mutex::new(Vec::new())),
                seen_steered: Arc::new(Mutex::new(Vec::new())),
                calls: Arc::new(AtomicUsize::new(0)),
                steer_pushes: Vec::new(),
            }
        }

        fn repeating(outcome: AgentOutcome) -> Self {
            Self {
                queue: Mutex::new(VecDeque::new()),
                fallback: outcome,
                seen: Arc::new(Mutex::new(Vec::new())),
                seen_steered: Arc::new(Mutex::new(Vec::new())),
                calls: Arc::new(AtomicUsize::new(0)),
                steer_pushes: Vec::new(),
            }
        }

        fn pushing_steer_on(mut self, call_number: usize, queue: SteerQueue, text: &str) -> Self {
            self.steer_pushes
                .push((call_number, queue, text.to_string()));
            self
        }
    }

    #[async_trait::async_trait]
    impl Agent for ScriptedAgent {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            let call_number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.seen
                .lock()
                .unwrap()
                .push(request.tool_exchange.clone());
            self.seen_steered.lock().unwrap().push(
                request
                    .steered_messages
                    .iter()
                    .map(|message| message.text.clone())
                    .collect(),
            );
            for (number, queue, text) in &self.steer_pushes {
                if *number == call_number {
                    queue.push(text.clone());
                }
            }
            let next = self.queue.lock().unwrap().pop_front();
            Ok(next.unwrap_or_else(|| self.fallback.clone()))
        }
    }

    struct FakeRegistry {
        map: HashMap<String, ToolDispatch>,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl FakeRegistry {
        fn new(map: HashMap<String, ToolDispatch>) -> Self {
            Self {
                map,
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait::async_trait]
    impl ToolRegistry for FakeRegistry {
        async fn dispatch(&self, call: &ToolCall, _ctx: &ToolDispatchContext) -> ToolDispatch {
            self.calls.lock().unwrap().push(call.name.clone());
            self.map
                .get(&call.name)
                .cloned()
                .unwrap_or_else(|| ToolDispatch::unavailable(&call.name))
        }
    }

    fn registry_with(name: &str, outcome: ToolDispatch) -> FakeRegistry {
        FakeRegistry::new(HashMap::from([(name.to_string(), outcome)]))
    }

    #[tokio::test]
    async fn tool_search_advertises_only_matches_for_the_rest_of_this_turn() {
        struct SearchAgent(Mutex<Vec<TurnRequest>>);

        #[async_trait::async_trait]
        impl Agent for SearchAgent {
            async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
                let mut seen = self.0.lock().unwrap();
                seen.push(request);
                Ok(match seen.len() {
                    1 => AgentOutcome::tool_calls(
                        vec![ToolCall {
                            id: "search".to_string(),
                            name: "nod_tool_search".to_string(),
                            arguments: serde_json::json!({
                                "query": "mcp__office__list_events",
                                "limit": 1,
                            }),
                        }],
                        None,
                    ),
                    2 => AgentOutcome::tool_calls(
                        vec![tool_call("use", "mcp__office__list_events")],
                        None,
                    ),
                    _ => AgentOutcome::succeeded("Found events.", None),
                })
            }
        }

        let mut matched = test_def("mcp__office__list_events", true);
        matched.deferred_namespace = Some("office".to_string());
        matched.deferred_guide = Some("Calendar guide".to_string());
        let mut unmatched = test_def("mcp__office__archive_mail", false);
        unmatched.deferred_namespace = matched.deferred_namespace.clone();
        let defs = vec![matched, unmatched];
        let registry = registry_with(
            "mcp__office__list_events",
            ToolDispatch::completed("events"),
        );
        let agent = SearchAgent(Mutex::new(Vec::new()));
        let plan = execute_with(&agent, &registry, &defs, false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        let seen = agent.0.lock().unwrap();
        assert_eq!(seen[0].tools, defs);
        for request in &seen[1..] {
            let advertised: Vec<_> = request
                .tools
                .iter()
                .filter(|def| !def.is_deferred())
                .map(|def| def.name.as_str())
                .collect();
            assert_eq!(advertised, ["mcp__office__list_events"]);
        }
        let ToolExchange::Results(results) = &seen[1].tool_exchange[1] else {
            panic!("expected the search result");
        };
        assert!(!results[0].is_error);
        assert!(results[0].content.contains("Calendar guide"));
        assert!(!results[0].content.contains("mcp__office__archive_mail"));
        assert_eq!(
            *registry.calls.lock().unwrap(),
            ["mcp__office__list_events"]
        );
        assert!(defs.iter().all(ToolDef::is_deferred));
    }

    #[tokio::test]
    async fn tool_result_feeds_next_step_and_events_fire() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call("c1", "memory")],
                Some(Usage {
                    input_tokens: Some(5),
                    output_tokens: None,
                }),
            ),
            AgentOutcome::succeeded(
                "final answer",
                Some(Usage {
                    input_tokens: Some(7),
                    output_tokens: Some(2),
                }),
            ),
        ]);
        let registry = registry_with("memory", ToolDispatch::completed("found fact"));
        let events: Arc<Mutex<Vec<ToolLoopEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = {
            let events = events.clone();
            move |event: ToolLoopEvent| events.lock().unwrap().push(event)
        };
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                Some(&sink),
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("final answer"));
        assert_eq!(
            plan.usage,
            Some(Usage {
                input_tokens: Some(12),
                output_tokens: Some(2)
            })
        );
        assert!(!plan.ran_non_read_tool);
        let seen = agent.seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert!(seen[0].is_empty());
        assert!(matches!(
            &seen[1][0],
            ToolExchange::AssistantCalls(calls) if calls[0].id == "c1"
        ));
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].content == "found fact" && !results[0].is_error
        ));
        let recorded = events.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![
                ToolLoopEvent::ToolStarted {
                    call_id: "c1".to_string(),
                    name: "memory".to_string()
                },
                ToolLoopEvent::ToolCompleted {
                    call_id: "c1".to_string(),
                    name: "memory".to_string()
                },
            ]
        );
    }

    #[tokio::test]
    async fn app_confirmation_pauses_waiting_and_blocks_rest_of_step() {
        let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
            vec![tool_call("c1", "apps"), tool_call("c2", "apps")],
            None,
        )]);
        let registry = registry_with("apps", ToolDispatch::AppConfirmation);
        let plan = execute_with(&agent, &registry, &[test_def("apps", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        assert!(!plan.retryable);
        let waiting = plan.waiting.expect("waiting settle carries held state");
        assert_eq!(waiting.reason, WaitingReason::Approval);
        assert_eq!(waiting.reason.as_str(), "approval");
        assert_eq!(
            waiting.pending_call.as_ref().map(|call| call.id.as_str()),
            Some("c1")
        );
        assert_eq!(waiting.blocked_calls.len(), 1);
        assert_eq!(waiting.blocked_calls[0].id, "c2");
        // The second call never dispatched.
        assert_eq!(*registry.calls.lock().unwrap(), vec!["apps".to_string()]);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_payment_pausing_for_the_owner_journals_an_unfinished_write() {
        use crate::tools::ToolWriteOutcome;

        #[derive(Default)]
        struct PaymentJournal(Mutex<Option<ToolWriteOutcome>>);

        #[async_trait::async_trait]
        impl ToolRegistry for PaymentJournal {
            async fn dispatch(&self, call: &ToolCall, _: &ToolDispatchContext) -> ToolDispatch {
                assert_eq!(call.name, "pay");
                ToolDispatch::Waiting {
                    reason: WaitingReason::Credentials,
                    message: Some("Review the payment.".to_string()),
                    browser_handoff: false,
                }
            }

            async fn begin_write(
                &self,
                _: &ToolCall,
                _: &ToolDispatchContext,
            ) -> Result<Option<Uuid>, String> {
                Ok(Some(Uuid::nil()))
            }

            async fn finish_write(
                &self,
                attempt: Uuid,
                outcome: ToolWriteOutcome,
            ) -> Result<(), String> {
                assert_eq!(attempt, Uuid::nil());
                *self.0.lock().unwrap() = Some(outcome);
                Ok(())
            }
        }

        let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
            vec![tool_call("pay-invoice", "pay")],
            None,
        )]);
        let registry = PaymentJournal::default();
        let plan = execute_with(&agent, &registry, &[test_def("pay", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        assert!(plan.ran_non_read_tool);
        assert!(!plan.retryable);
        assert_eq!(
            *registry.0.lock().unwrap(),
            Some(ToolWriteOutcome::AwaitingOwner)
        );
    }

    #[tokio::test]
    async fn ask_user_waiting_dispatch_pauses_as_question() {
        let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
            vec![tool_call("c1", "ask_user")],
            None,
        )]);
        let registry = registry_with(
            "ask_user",
            ToolDispatch::Waiting {
                reason: WaitingReason::Question,
                message: Some("Which city?".to_string()),
                browser_handoff: false,
            },
        );
        let plan = execute_with(&agent, &registry, &[test_def("ask_user", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        let waiting = plan.waiting.expect("waiting settle");
        assert_eq!(waiting.reason, WaitingReason::Question);
        assert_eq!(waiting.message.as_deref(), Some("Which city?"));
        assert!(!waiting.browser_handoff);
    }

    #[tokio::test]
    async fn final_dispatch_settles_succeeded_without_another_step() {
        let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
            vec![tool_call("c1", "send_message"), tool_call("c2", "memory")],
            None,
        )]);
        let registry = FakeRegistry::new(HashMap::from([
            (
                "send_message".to_string(),
                ToolDispatch::final_answer("done now", None, None, false),
            ),
            ("memory".to_string(), ToolDispatch::completed("fact")),
        ]));
        let plan = execute_with(
            &agent,
            &registry,
            &[test_def("send_message", false), test_def("memory", true)],
            false,
        )
        .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("done now"));
        assert!(plan.ran_non_read_tool);
        // No second model step, and the later call in the step
        // never dispatched: final is terminal.
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *registry.calls.lock().unwrap(),
            vec!["send_message".to_string()]
        );
    }

    #[tokio::test]
    async fn final_carries_presentation_and_reply_to_onto_settle_plan() {
        // Plan B2 half 2: a terminal final's visual and reply
        // target ride the settle plan (never dropped), including
        // a presentation-only final whose text is empty.
        let reply_to = Uuid::new_v4();
        let presentation = serde_json::json!({ "type": "facts", "title": "Order" });
        let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
            vec![tool_call("c1", "send_message")],
            None,
        )]);
        let registry = registry_with(
            "send_message",
            ToolDispatch::final_answer("", Some(presentation.clone()), Some(reply_to), false),
        );
        let plan = execute_with(&agent, &registry, &[test_def("send_message", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some(""));
        assert_eq!(plan.assistant_presentation.as_ref(), Some(&presentation));
        assert_eq!(plan.assistant_reply_to, Some(reply_to));
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn empty_final_without_visual_fails_and_loop_continues() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "send_message")], None),
            AgentOutcome::succeeded("recovered", None),
        ]);
        let registry = registry_with(
            "send_message",
            ToolDispatch::final_answer("", None, None, false),
        );
        let plan = execute_with(&agent, &registry, &[test_def("send_message", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("recovered"));
        assert_eq!(agent.calls.load(Ordering::SeqCst), 2);
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error
                    && results[0]
                        .content
                        .contains("A text answer or visual is required.")
        ));
    }

    #[tokio::test]
    async fn tool_failure_feeds_error_result_and_loop_continues() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "memory")], None),
            AgentOutcome::succeeded("recovered", None),
        ]);
        let registry = registry_with("memory", ToolDispatch::failed("boom"));
        let events: Arc<Mutex<Vec<ToolLoopEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = {
            let events = events.clone();
            move |event: ToolLoopEvent| events.lock().unwrap().push(event)
        };
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                Some(&sink),
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("recovered"));
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error && results[0].content == "boom"
        ));
        assert!(matches!(
            events.lock().unwrap().last(),
            Some(ToolLoopEvent::ToolFailed { error, .. }) if error == "boom"
        ));
    }

    #[tokio::test]
    async fn invalid_arguments_never_reach_the_registry() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call_args("c1", "apps", serde_json::json!({}))],
                None,
            ),
            AgentOutcome::succeeded("recovered", None),
        ]);
        let registry = registry_with("apps", ToolDispatch::completed("done"));
        let events: Arc<Mutex<Vec<ToolLoopEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = {
            let events = events.clone();
            move |event: ToolLoopEvent| events.lock().unwrap().push(event)
        };
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[schema_def("apps", false)],
                false,
                Some(&sink),
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        // No handler call, and no execution counted for the turn.
        assert!(registry.calls.lock().unwrap().is_empty());
        assert!(!plan.ran_non_read_tool);
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error
                    && results[0].content.starts_with("Validation failed for tool apps")
        ));
        assert!(matches!(
            events.lock().unwrap().last(),
            Some(ToolLoopEvent::ToolFailed { error, .. })
                if error.starts_with("Validation failed for tool apps")
        ));
    }

    #[tokio::test]
    async fn validation_failure_does_not_block_transient_retry() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call_args(
                    "c1",
                    "apps",
                    serde_json::json!({"action": 3}),
                )],
                None,
            ),
            AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::RateLimited)),
        ]);
        let registry = registry_with("apps", ToolDispatch::completed("done"));
        let plan = execute_with(&agent, &registry, &[schema_def("apps", false)], false).await;
        // The invalid call never executed, so the turn is still
        // provably side-effect-free and the retry stays eligible.
        assert_eq!(plan.status, SettleStatus::Retry);
        assert!(plan.retryable);
        assert!(!plan.ran_non_read_tool);
        assert!(registry.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unavailable_registry_result_is_model_visible_and_safe() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "bash")], None),
            AgentOutcome::succeeded("continued", None),
        ]);
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &UnavailableToolRegistry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("bash", false)],
                false,
                None,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error && results[0].content.contains("unavailable")
        ));
    }

    async fn execute_with(
        agent: &dyn Agent,
        registry: &dyn ToolRegistry,
        defs: &[ToolDef],
        delegate_child: bool,
    ) -> SettlePlan {
        TurnExecutor::default()
            .execute_with_tools(
                agent,
                registry,
                &ctx(),
                CancellationToken::new(),
                None,
                defs,
                delegate_child,
                None,
                None,
            )
            .await
    }

    /// Scheduled-run fake registry: dispatch keyed by the
    /// `apps` action (or tool name), read classification by
    /// action, and `send_message` finals mirroring the server.
    struct ScheduledFakeRegistry {
        by_action: HashMap<String, ToolDispatch>,
        read_actions: HashMap<String, bool>,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl ScheduledFakeRegistry {
        fn new() -> Self {
            Self {
                by_action: HashMap::new(),
                read_actions: HashMap::new(),
                calls: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn on(mut self, action: &str, dispatch: ToolDispatch) -> Self {
            self.by_action.insert(action.to_string(), dispatch);
            self
        }

        fn reads(mut self, action: &str, read_only: bool) -> Self {
            self.read_actions.insert(action.to_string(), read_only);
            self
        }
    }

    #[async_trait::async_trait]
    impl ToolRegistry for ScheduledFakeRegistry {
        async fn dispatch(&self, call: &ToolCall, _ctx: &ToolDispatchContext) -> ToolDispatch {
            self.calls.lock().unwrap().push(call.name.clone());
            if call.name == "send_message" {
                let intent = call
                    .arguments
                    .get("intent")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if intent == "final" {
                    return ToolDispatch::Final {
                        text: call
                            .arguments
                            .get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string(),
                        presentation: None,
                        reply_to: None,
                        schedule_completed: call
                            .arguments
                            .get("scheduleCompleted")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false),
                        attachments: Vec::new(),
                    };
                }
                return ToolDispatch::completed("sent");
            }
            let key = call
                .arguments
                .get("action")
                .and_then(|v| v.as_str())
                .unwrap_or(call.name.as_str());
            self.by_action
                .get(key)
                .cloned()
                .unwrap_or_else(|| ToolDispatch::unavailable(key))
        }

        async fn classify_read_only(&self, call: &ToolCall) -> Option<bool> {
            if call.name != "apps" {
                return None;
            }
            let action = call.arguments.get("action").and_then(|v| v.as_str())?;
            self.read_actions.get(action).copied()
        }
    }

    fn scheduled_ctx() -> TurnContext {
        let mut scheduled = ctx();
        scheduled.scheduled_run = true;
        scheduled
    }

    fn scheduled_defs() -> Vec<ToolDef> {
        vec![
            test_def("apps", false),
            test_def("read_source", true),
            test_def("browser", true),
            test_def("send_message", false),
        ]
    }

    async fn run_scheduled(
        agent: &ScriptedAgent,
        registry: &ScheduledFakeRegistry,
        turn_ctx: &TurnContext,
    ) -> SettlePlan {
        TurnExecutor::default()
            .execute_with_tools(
                agent,
                registry,
                turn_ctx,
                CancellationToken::new(),
                None,
                &scheduled_defs(),
                false,
                None,
                None,
            )
            .await
    }

    fn apps_call(id: &str, action: &str, extra: serde_json::Value) -> ToolCall {
        let mut arguments = serde_json::json!({ "action": action });
        if let serde_json::Value::Object(map) = extra {
            arguments.as_object_mut().unwrap().extend(map);
        }
        tool_call_args(id, "apps", arguments)
    }

    fn send_final(id: &str, schedule_completed: bool) -> ToolCall {
        tool_call_args(
            id,
            "send_message",
            serde_json::json!({
                "text": "done",
                "intent": "final",
                "scheduleCompleted": schedule_completed,
            }),
        )
    }

    #[tokio::test]
    async fn scheduled_read_failure_completed_by_fallback_succeeds_with_note() {
        let registry = ScheduledFakeRegistry::new()
            .reads("GMAIL_FETCH_EMAILS", true)
            .on(
                "GMAIL_FETCH_EMAILS",
                ToolDispatch::FailedClassified(
                    "gmail is down".to_string(),
                    crate::tools::FailureTags {
                        refused: false,
                        outage: true,
                        email_unsent: None,
                    },
                ),
            )
            .on("read_source", ToolDispatch::completed("page text"));
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![apps_call("c1", "GMAIL_FETCH_EMAILS", serde_json::json!({}))],
                None,
            ),
            AgentOutcome::tool_calls(vec![tool_call("c2", "read_source")], None),
            AgentOutcome::tool_calls(vec![send_final("c3", true)], None),
        ]);
        let plan = run_scheduled(&agent, &registry, &scheduled_ctx()).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        let error = plan.error.expect("finished-another-way note");
        assert!(
            error.starts_with("Nod says it finished another way after this failed:"),
            "{error}"
        );
        assert!(error.contains("gmail is down"), "{error}");
    }

    #[tokio::test]
    async fn scheduled_email_failure_is_not_erased_by_a_page_view() {
        let registry = ScheduledFakeRegistry::new()
            .reads("GMAIL_SEND_EMAIL", false)
            .on(
                "GMAIL_SEND_EMAIL",
                ToolDispatch::FailedClassified(
                    "gmail refused the send".to_string(),
                    crate::tools::FailureTags {
                        refused: true,
                        outage: false,
                        email_unsent: Some(true),
                    },
                ),
            )
            .on("read_source", ToolDispatch::completed("page text"));
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![apps_call(
                    "c1",
                    "GMAIL_SEND_EMAIL",
                    serde_json::json!({"to": "a@example.com"}),
                )],
                None,
            ),
            AgentOutcome::tool_calls(vec![tool_call("c2", "read_source")], None),
            AgentOutcome::tool_calls(vec![send_final("c3", true)], None),
            AgentOutcome::succeeded("reported to the owner", None),
        ]);
        let plan = run_scheduled(&agent, &registry, &scheduled_ctx()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        let error = plan.error.expect("blocked error");
        assert!(error.contains("gmail refused the send"), "{error}");
        // The guard refused the claim before dispatch: the model
        // saw the refusal, then ended plainly and the run failed.
        let seen = agent.seen.lock().unwrap();
        let refused = seen.iter().flatten().any(|exchange| {
            matches!(exchange, ToolExchange::Results(results)
                if results.iter().any(|r| r.is_error && r.content.contains("An email failed in this run")))
        });
        assert!(refused, "guard refusal should reach the model");
    }

    #[tokio::test]
    async fn scheduled_final_without_claim_is_refused_while_blocked() {
        let registry = ScheduledFakeRegistry::new()
            .reads("GMAIL_FETCH_EMAILS", true)
            .on(
                "GMAIL_FETCH_EMAILS",
                ToolDispatch::FailedClassified(
                    "gmail is down".to_string(),
                    crate::tools::FailureTags {
                        refused: false,
                        outage: true,
                        email_unsent: None,
                    },
                ),
            );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![apps_call("c1", "GMAIL_FETCH_EMAILS", serde_json::json!({}))],
                None,
            ),
            AgentOutcome::tool_calls(vec![send_final("c2", false)], None),
            AgentOutcome::succeeded("giving up", None),
        ]);
        let plan = run_scheduled(&agent, &registry, &scheduled_ctx()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(plan.error.unwrap().contains("gmail is down"));
        let seen = agent.seen.lock().unwrap();
        let refused = seen.iter().flatten().any(|exchange| {
            matches!(exchange, ToolExchange::Results(results)
                if results.iter().any(|r| r.is_error && r.content.contains("This scheduled run is blocked")))
        });
        assert!(refused);
    }

    #[tokio::test]
    async fn scheduled_claim_needs_fallback_or_outside_action() {
        let registry =
            ScheduledFakeRegistry::new().on("read_source", ToolDispatch::completed("page text"));
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![send_final("c1", true)], None),
            AgentOutcome::tool_calls(vec![tool_call("c2", "read_source")], None),
            AgentOutcome::tool_calls(vec![send_final("c3", true)], None),
        ]);
        let plan = run_scheduled(&agent, &registry, &scheduled_ctx()).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.error, None);
    }

    #[tokio::test]
    async fn scheduled_search_failure_blocks_final() {
        let registry = ScheduledFakeRegistry::new().reads("SEARCH_TOOLS", true).on(
            "SEARCH_TOOLS",
            ToolDispatch::FailedClassified(
                "search is down".to_string(),
                crate::tools::FailureTags {
                    refused: false,
                    outage: true,
                    email_unsent: None,
                },
            ),
        );
        // First SEARCH_TOOLS fails (registry returns the same
        // failure twice in this fake, so use a second registry
        // shape: fail once via a sequence agent is overkill —
        // instead assert the blocked guard fires, then a fresh
        // run whose search succeeds settles clean.
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![apps_call("c1", "SEARCH_TOOLS", serde_json::json!({}))],
                None,
            ),
            AgentOutcome::tool_calls(vec![send_final("c2", false)], None),
            AgentOutcome::succeeded("giving up", None),
        ]);
        let plan = run_scheduled(&agent, &registry, &scheduled_ctx()).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(plan.error.unwrap().contains("search is down"));
    }

    #[tokio::test]
    async fn unscheduled_turns_skip_scheduled_accounting() {
        let registry = ScheduledFakeRegistry::new()
            .reads("GMAIL_FETCH_EMAILS", true)
            .on(
                "GMAIL_FETCH_EMAILS",
                ToolDispatch::FailedClassified(
                    "gmail is down".to_string(),
                    crate::tools::FailureTags {
                        refused: true,
                        outage: false,
                        email_unsent: None,
                    },
                ),
            );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![apps_call("c1", "GMAIL_FETCH_EMAILS", serde_json::json!({}))],
                None,
            ),
            AgentOutcome::tool_calls(vec![send_final("c2", true)], None),
        ]);
        let plan = run_scheduled(&agent, &registry, &ctx()).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.error, None);
    }

    #[tokio::test]
    async fn round_limit_stops_the_loop_after_bounded_dispatches() {
        let agent = ScriptedAgent::repeating(AgentOutcome::tool_calls(
            vec![tool_call("c1", "memory")],
            None,
        ));
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = TurnExecutor::default()
            .with_max_rounds(2)
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                None,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(!plan.retryable);
        assert_eq!(registry.calls.lock().unwrap().len(), 2);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn five_counted_failures_stop_with_invalid_tool_calls() {
        let agent = ScriptedAgent::repeating(AgentOutcome::tool_calls(
            vec![tool_call("c1", "memory")],
            None,
        ));
        let registry = registry_with(
            "memory",
            ToolDispatch::failed("Invalid memory arguments at /args: bad"),
        );
        let plan = execute_with(&agent, &registry, &[test_def("memory", true)], false).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::InvalidToolCalls))
        );
        assert_eq!(registry.calls.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn delegate_cap_counts_stop_checks_not_tool_calls() {
        let agent = ScriptedAgent::repeating(AgentOutcome::tool_calls(
            vec![tool_call("c1", "memory")],
            None,
        ));
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = execute_with(&agent, &registry, &[test_def("memory", true)], true).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        // Six evaluations permit six dispatches; the seventh step's
        // call is rejected spent without dispatching, then stops.
        assert_eq!(registry.calls.lock().unwrap().len(), 6);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 7);
        // The seventh step's call was rejected spent without
        // dispatching; the last exchange the model saw is step six.
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            seen.last().unwrap().last(),
            Some(ToolExchange::Results(results)) if results[0].content == "fact"
        ));
    }

    #[tokio::test]
    async fn delegate_child_parent_only_call_rejected_without_dispatch() {
        // Review F3: even with a registry that would run `task`,
        // a delegate child never dispatches it (or `skills` /
        // `share_file`); the failure is model-visible and the turn
        // continues.
        for name in ["task", "skills", "share_file"] {
            let agent = ScriptedAgent::new(vec![
                AgentOutcome::tool_calls(vec![tool_call("c1", name)], None),
                AgentOutcome::succeeded("continued", None),
            ]);
            let registry = registry_with(name, ToolDispatch::completed("ran"));
            let plan = execute_with(&agent, &registry, &[test_def(name, false)], true).await;
            assert_eq!(plan.status, SettleStatus::Succeeded, "{name}");
            assert!(
                registry.calls.lock().unwrap().is_empty(),
                "{name} must not dispatch for a delegate child"
            );
            let seen = agent.seen.lock().unwrap();
            assert!(matches!(
                &seen[1][1],
                ToolExchange::Results(results)
                    if results[0].is_error
                        && results[0].content.contains("parent-only tool")
            ));
        }
        // The same call from a parent turn still dispatches.
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "task")], None),
            AgentOutcome::succeeded("continued", None),
        ]);
        let registry = registry_with("task", ToolDispatch::completed("ran"));
        let plan = execute_with(&agent, &registry, &[test_def("task", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(registry.calls.lock().unwrap().len(), 1);
    }

    fn delegate_ctx(is_child: bool) -> ToolDispatchContext {
        ToolDispatchContext {
            scheduled_run: false,
            turn_id: Uuid::new_v4(),
            thread_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            fence_token: 4,
            cancel: CancellationToken::new(),
            is_delegate_child: is_child,
        }
    }

    fn delegate_call(title: &str, instruction: &str) -> ToolCall {
        tool_call_args(
            "c1",
            "delegate",
            serde_json::json!({"title": title, "instruction": instruction}),
        )
    }

    fn child_spawner(
        child_agent: Arc<ScriptedAgent>,
        timeout: Duration,
    ) -> ExecutorDelegateSpawner {
        let child_tools: Arc<dyn ToolRegistry> =
            Arc::new(registry_with("memory", ToolDispatch::completed("fact")));
        let child_defs = crate::tools::bind_tool_defs(
            &crate::tools::ToolBindOptions {
                include_delegate: true,
                is_delegate_child: true,
                ..Default::default()
            },
            &[],
        );
        let mut spawner = ExecutorDelegateSpawner::new(child_agent, child_tools, child_defs);
        spawner.timeout = timeout;
        spawner
    }

    struct SlowAgent;

    #[async_trait::async_trait]
    impl Agent for SlowAgent {
        async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(AgentOutcome::succeeded("too late", None))
        }
    }

    #[tokio::test]
    async fn delegate_child_answer_reaches_parent_delimited() {
        let child_agent = Arc::new(ScriptedAgent::new(vec![AgentOutcome::succeeded(
            "child findings",
            None,
        )]));
        let spawner = child_spawner(child_agent.clone(), DELEGATE_TIMEOUT);
        // Child defs never bind delegate or parent-only tools.
        for blocked in ["delegate", "send_message", "task", "manage_apps"] {
            assert!(
                !spawner.tool_defs.iter().any(|def| def.name == blocked),
                "child defs exclude {blocked}"
            );
        }
        let inner = Arc::new(FakeRegistry::new(HashMap::new()));
        let registry = DelegateToolRegistry::with_spawner(inner.clone(), Arc::new(spawner));
        let parent_agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![delegate_call("look up", "find the fare")], None),
            AgentOutcome::succeeded("parent final", None),
        ]);
        let delegate_def = crate::tools::builtin_tool_defs()
            .into_iter()
            .find(|def| def.name == "delegate")
            .unwrap();
        let plan = execute_with(&parent_agent, &registry, &[delegate_def], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("parent final"));
        // Exactly one child loop ran; the parent inner registry
        // never saw the delegate call.
        assert_eq!(child_agent.calls.load(Ordering::SeqCst), 1);
        assert!(inner.calls.lock().unwrap().is_empty());
        let seen = parent_agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if !results[0].is_error
                    && results[0].content.contains("child findings")
                    && results[0].content.contains("<untrusted_tool_result")
        ));
    }

    #[tokio::test]
    async fn delegate_refused_for_child_blank_and_unwired() {
        let child_agent = Arc::new(ScriptedAgent::new(vec![AgentOutcome::succeeded(
            "unused", None,
        )]));
        let spawner = Arc::new(child_spawner(child_agent.clone(), DELEGATE_TIMEOUT));
        let registry = DelegateToolRegistry::with_spawner(
            Arc::new(FakeRegistry::new(HashMap::new())),
            spawner,
        );
        // Recursion: a child context never spawns.
        let refused = registry
            .dispatch(&delegate_call("t", "do it"), &delegate_ctx(true))
            .await;
        assert_eq!(refused, ToolDispatch::failed(DELEGATE_REFUSED_MESSAGE));
        // Blank instruction never spawns.
        let blank = registry
            .dispatch(&delegate_call("t", "  "), &delegate_ctx(false))
            .await;
        assert!(matches!(blank, ToolDispatch::Failed(text) if text.contains("did not run")));
        assert_eq!(child_agent.calls.load(Ordering::SeqCst), 0);
        // No spawner wired: fail closed unavailable, never fake.
        let unwired = DelegateToolRegistry::new(Arc::new(FakeRegistry::new(HashMap::new())));
        assert_eq!(
            unwired
                .dispatch(&delegate_call("t", "do it"), &delegate_ctx(false))
                .await,
            ToolDispatch::unavailable("delegate")
        );
    }

    #[tokio::test]
    async fn delegate_child_failure_surfaces_as_failed_result() {
        let child_agent = Arc::new(ScriptedAgent::new(vec![AgentOutcome::failed(
            ModelFailure::simple(ModelFailureKind::RateLimited),
        )]));
        let registry = DelegateToolRegistry::with_spawner(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Arc::new(child_spawner(child_agent, DELEGATE_TIMEOUT)),
        );
        let parent_agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![delegate_call("t", "do it")], None),
            AgentOutcome::succeeded("recovered", None),
        ]);
        let plan = execute_with(
            &parent_agent,
            &registry,
            &[test_def("delegate", false)],
            false,
        )
        .await;
        // The parent turn settles on its own final text; the
        // child failure is a model-visible failed result, never
        // a fake success.
        assert_eq!(plan.status, SettleStatus::Succeeded);
        let seen = parent_agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error
                    && results[0].content == "The subagent model request failed: rate_limited"
        ));
    }

    #[tokio::test]
    async fn transient_parent_failure_cannot_retry_a_delegate_that_wrote_then_failed() {
        let child_tools = Arc::new(registry_with(
            "edit",
            ToolDispatch::completed("file changed"),
        ));
        let child = Arc::new(ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("edit-file", "edit")], None),
            AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unavailable)),
        ]));
        let spawner = Arc::new(ExecutorDelegateSpawner::new(
            child,
            child_tools.clone(),
            vec![test_def("edit", false)],
        ));
        let registry = DelegateToolRegistry::with_spawner(
            Arc::new(FakeRegistry::new(HashMap::new())),
            spawner,
        );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![delegate_call("edit", "Change one file")], None),
            AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unavailable)),
        ]);
        let plan = execute_with(&agent, &registry, &[test_def("delegate", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(plan.ran_non_read_tool);
        assert!(!plan.write_outcome_unknown);
        assert_eq!(*child_tools.calls.lock().unwrap(), ["edit"]);
        assert!(matches!(
            &agent.seen.lock().unwrap()[1][1],
            ToolExchange::Results(results)
                if results[0].is_error && results[0].content.contains("A subagent action already ran")
        ));
    }

    #[tokio::test]
    async fn delegate_timeout_returns_the_upstream_sentence() {
        let child_tools: Arc<dyn ToolRegistry> =
            Arc::new(registry_with("memory", ToolDispatch::completed("fact")));
        let mut spawner = ExecutorDelegateSpawner::new(
            Arc::new(SlowAgent),
            child_tools,
            vec![test_def("memory", true)],
        );
        spawner.timeout = Duration::from_millis(20);
        let registry = DelegateToolRegistry::with_spawner(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Arc::new(spawner),
        );
        let outcome = registry
            .dispatch(
                &delegate_call("fare check", "find it"),
                &delegate_ctx(false),
            )
            .await;
        assert!(matches!(
            outcome,
            ToolDispatch::Completed(text)
                if text.starts_with("Timed out after 20ms while working on \"fare check\"")
        ));
    }

    #[tokio::test]
    async fn delegate_timeout_after_a_completed_write_reports_failed_after_write() {
        struct WriteThenStall;
        #[async_trait::async_trait]
        impl Agent for WriteThenStall {
            async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
                if request.tool_exchange.is_empty() {
                    return Ok(AgentOutcome::tool_calls(
                        vec![tool_call("edit-file", "edit")],
                        None,
                    ));
                }
                std::future::pending().await
            }
        }

        let child_tools = Arc::new(registry_with(
            "edit",
            ToolDispatch::completed("file changed"),
        ));
        let mut spawner = ExecutorDelegateSpawner::new(
            Arc::new(WriteThenStall),
            child_tools.clone(),
            vec![test_def("edit", false)],
        );
        spawner.timeout = Duration::from_millis(100);
        let registry = DelegateToolRegistry::with_spawner(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Arc::new(spawner),
        );
        let result = registry
            .dispatch(
                &delegate_call("edit", "Change one file"),
                &delegate_ctx(false),
            )
            .await;

        assert_eq!(*child_tools.calls.lock().unwrap(), ["edit"]);
        assert!(matches!(result, ToolDispatch::FailedAfterWrite(text)
            if text.contains("Timed out") && text.contains("A subagent action already ran.")));
    }

    #[test]
    fn delegate_prompt_carries_budget_and_parent_return_rule() {
        let prompt = delegate_prompt("fare check", "find the cheapest fare", DELEGATE_TIMEOUT);
        assert!(prompt.contains("Title: fare check"));
        assert!(prompt.contains("Instruction: find the cheapest fare"));
        assert!(prompt.contains("6 tool steps"));
        assert!(prompt.contains("45s"));
        assert!(prompt.contains("Return questions or blockers to the parent"));
    }

    #[tokio::test]
    async fn unknown_memory_action_rejected_before_dispatch() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call_args(
                    "c1",
                    "memory",
                    serde_json::json!({"action": "bogus"}),
                )],
                None,
            ),
            AgentOutcome::succeeded("recovered", None),
        ]);
        let registry = registry_with("memory", ToolDispatch::completed("unused"));
        let memory_def = crate::tools::builtin_tool_defs()
            .into_iter()
            .find(|def| def.name == "memory")
            .unwrap();
        let plan = execute_with(&agent, &registry, &[memory_def], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert!(registry.calls.lock().unwrap().is_empty());
        let seen = agent.seen.lock().unwrap();
        assert!(matches!(
            &seen[1][1],
            ToolExchange::Results(results)
                if results[0].is_error
                    && results[0].content.starts_with("Validation failed for tool memory")
        ));
    }

    #[tokio::test]
    async fn transient_retry_survives_read_tool_but_not_non_read_tool() {
        let transient =
            || AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::RateLimited));
        let read_agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "memory")], None),
            transient(),
        ]);
        let read_registry = registry_with("memory", ToolDispatch::completed("fact"));
        let read_plan = execute_with(
            &read_agent,
            &read_registry,
            &[test_def("memory", true)],
            false,
        )
        .await;
        assert_eq!(read_plan.status, SettleStatus::Retry);
        assert!(!read_plan.ran_non_read_tool);

        let write_agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "apps")], None),
            transient(),
        ]);
        let write_registry = registry_with("apps", ToolDispatch::completed("done"));
        let write_plan = execute_with(
            &write_agent,
            &write_registry,
            &[test_def("apps", false)],
            false,
        )
        .await;
        assert_eq!(write_plan.status, SettleStatus::Failed);
        assert!(write_plan.ran_non_read_tool);
        assert!(!write_plan.retryable);
    }

    #[tokio::test]
    async fn agent_level_waiting_outcome_pauses_with_held_call() {
        let agent = ScriptedAgent::new(vec![AgentOutcome::waiting(
            WaitingOutcome {
                reason: WaitingReason::Credentials,
                message: Some("card needed".to_string()),
                browser_handoff: false,
                pending_call: Some(tool_call("c9", "pay")),
                blocked_calls: Vec::new(),
            },
            None,
        )]);
        let registry = registry_with("pay", ToolDispatch::completed("unused"));
        let plan = execute_with(&agent, &registry, &[test_def("pay", false)], false).await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        let waiting = plan.waiting.expect("waiting settle");
        assert_eq!(waiting.reason, WaitingReason::Credentials);
        assert_eq!(
            waiting.pending_call.as_ref().map(|call| call.id.as_str()),
            Some("c9")
        );
        assert!(registry.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn steered_message_pushed_mid_step_arrives_in_next_step() {
        let queue = SteerQueue::new();
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "memory")], None),
            AgentOutcome::succeeded("also checked", None),
        ])
        .pushing_steer_on(1, queue.clone(), "also check flights");
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("also checked"));
        let seen = agent.seen_steered.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert!(seen[0].is_empty());
        assert_eq!(seen[1], vec!["also check flights".to_string()]);
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn empty_steer_queue_leaves_step_requests_unchanged() {
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "memory")], None),
            AgentOutcome::succeeded("plain", None),
        ]);
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = execute_with(&agent, &registry, &[test_def("memory", true)], false).await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        let seen = agent.seen_steered.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert!(seen.iter().all(Vec::is_empty));
    }

    #[tokio::test]
    async fn steer_queued_during_final_text_step_surfaces_undrained() {
        // B2: a steer arriving during the terminal text step is
        // never delivered to a step of this turn, but it must
        // surface in the plan so the DB half runs it as its own
        // turn instead of recording it as answered.
        let queue = SteerQueue::new();
        let agent = ScriptedAgent::new(vec![AgentOutcome::succeeded("done", None)])
            .pushing_steer_on(1, queue.clone(), "too late");
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(plan.assistant_text.as_deref(), Some("done"));
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
        let seen = agent.seen_steered.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(seen[0].is_empty());
        drop(seen);
        assert_eq!(plan.undrained_steers, vec![SteeredMessage::new("too late")]);
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn steer_queued_during_waiting_step_surfaces_undrained() {
        // B2: the waiting pause returns before any drain; a steer
        // queued during that step surfaces undrained.
        let queue = SteerQueue::new();
        let agent = ScriptedAgent::new(vec![AgentOutcome::waiting(
            WaitingOutcome {
                reason: WaitingReason::Credentials,
                message: Some("card needed".to_string()),
                browser_handoff: false,
                pending_call: Some(tool_call("c9", "pay")),
                blocked_calls: Vec::new(),
            },
            None,
        )])
        .pushing_steer_on(1, queue.clone(), "while you wait");
        let registry = registry_with("pay", ToolDispatch::completed("unused"));
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("pay", false)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            plan.undrained_steers,
            vec![SteeredMessage::new("while you wait")]
        );
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn stop_check_runs_before_steer_drain() {
        // Upstream order: shouldStop ends the turn without
        // consulting nextMessages. The fifth counted failure stops
        // the loop; a steer pushed during that fifth step must
        // never be delivered to a step, and surfaces undrained
        // on the failed plan (B2).
        let queue = SteerQueue::new();
        let agent = ScriptedAgent::repeating(AgentOutcome::tool_calls(
            vec![tool_call("c1", "memory")],
            None,
        ))
        .pushing_steer_on(5, queue.clone(), "never reached");
        let registry = registry_with(
            "memory",
            ToolDispatch::failed("Invalid memory arguments at /args: bad"),
        );
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("memory", true)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::InvalidToolCalls))
        );
        assert_eq!(agent.calls.load(Ordering::SeqCst), 5);
        let seen = agent.seen_steered.lock().unwrap();
        assert!(seen.iter().all(Vec::is_empty));
        drop(seen);
        assert_eq!(
            plan.undrained_steers,
            vec![SteeredMessage::new("never reached")]
        );
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn cancel_during_steering_still_cancels_before_delivery() {
        struct CancellingRegistry {
            token: CancellationToken,
        }
        #[async_trait::async_trait]
        impl ToolRegistry for CancellingRegistry {
            async fn dispatch(&self, _call: &ToolCall, _ctx: &ToolDispatchContext) -> ToolDispatch {
                self.token.cancel();
                ToolDispatch::completed("fact")
            }
        }

        let queue = SteerQueue::new();
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(vec![tool_call("c1", "memory")], None),
            AgentOutcome::succeeded("never", None),
        ])
        .pushing_steer_on(1, queue.clone(), "also check flights");
        let cancel = CancellationToken::new();
        let registry = CancellingRegistry {
            token: cancel.clone(),
        };
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                cancel,
                None,
                &[test_def("memory", true)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Cancelled);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
        // B2 ruling: cancellation wins over any pending steer —
        // the cancelled plan resurrects nothing.
        assert!(plan.undrained_steers.is_empty());
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn lease_loss_does_not_resurrect_undrained_steers() {
        // B2 ruling, lease-loss half: lease loss landing during
        // the final step settles interrupted and surfaces no
        // undrained steers, even though one was queued mid-step.
        struct LeaseLosingAgent {
            lease: CancellationToken,
            queue: SteerQueue,
        }
        #[async_trait::async_trait]
        impl Agent for LeaseLosingAgent {
            async fn run_turn(&self, _request: TurnRequest) -> Result<AgentOutcome, AgentError> {
                self.queue.push("during lease loss");
                self.lease.cancel();
                Ok(AgentOutcome::succeeded("done", None))
            }
        }

        let queue = SteerQueue::new();
        let lease = CancellationToken::new();
        let agent = LeaseLosingAgent {
            lease: lease.clone(),
            queue: queue.clone(),
        };
        let registry = registry_with("memory", ToolDispatch::completed("fact"));
        let plan = TurnExecutor::default()
            .execute_with_tools_and_steering(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                Some(lease),
                &[test_def("memory", true)],
                false,
                None,
                None,
                queue.clone(),
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Interrupted);
        assert!(plan.undrained_steers.is_empty());
        assert!(queue.is_empty());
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
        // A context carrying a real prompt stamps it verbatim;
        // an empty one falls back to the minimal prompt.
        let mut custom = ctx();
        custom.system_prompt = "REAL PROMPT".to_string();
        assert_eq!(
            build_turn_request(&custom, CancellationToken::new()).system_prompt,
            "REAL PROMPT"
        );
        let mut bare = ctx();
        bare.system_prompt = String::new();
        assert_eq!(
            build_turn_request(&bare, CancellationToken::new()).system_prompt,
            MINIMAL_SYSTEM_PROMPT
        );
        assert_eq!(request.history, context.history);
        assert_eq!(request.user_text, context.user_text);
        assert!(request.steered_messages.is_empty());
        assert!(request.steer_queue.is_empty());
    }

    #[test]
    fn session_entries_replace_last30_history_in_request() {
        use nod_ports::agent::SessionMessage;
        let mut context = ctx();
        context.session_entries = vec![
            SessionEntry::compaction("c1", "summary text", None, 10),
            SessionEntry::message("m1", None, SessionMessage::user("kept")),
        ];
        let request = build_turn_request(&context, CancellationToken::new());
        assert_eq!(request.history.len(), 2);
        assert_eq!(request.history[0].role, "system");
        assert_eq!(request.history[0].text, "summary text");
        assert_eq!(request.history[1].text, "kept");
    }

    #[tokio::test]
    async fn continuity_record_is_historical_data_outside_the_system_summary() {
        use nod_ports::agent::SessionMessage;
        let mut context = ctx();
        context.session_entries = vec![
            SessionEntry::message("goal", None, SessionMessage::user("Return invoice.pdf")),
            SessionEntry::message(
                "sensitive",
                None,
                SessionMessage::user("password: do-not-copy"),
            ),
            SessionEntry::message(
                "tool",
                None,
                SessionMessage::tool_result(
                    "a",
                    "write",
                    r#"{"status":"saved","path":"invoice.pdf","body":"do-not-copy"}"#,
                    false,
                ),
            ),
        ];
        let summarizer = FakeSummarizer {
            result: Ok("summary".to_owned()),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        crate::compaction::compact_for_overflow(
            &mut context.session_entries,
            &crate::compaction::budget_for_window(8192).with_keep_recent(0),
            &summarizer,
            None,
            CancellationToken::new(),
        )
        .await;
        let request = build_turn_request(&context, CancellationToken::new());
        assert_eq!(request.history[0].text, "summary");
        assert_eq!(request.history[1].role, "assistant");
        assert!(request.history[1].text.contains("Return invoice.pdf"));
        assert!(request.history[1].text.contains("saved"));
        assert!(!request.history[1].text.contains("do-not-copy"));
    }

    struct RecordingAgent {
        calls: Arc<AtomicUsize>,
        histories: Arc<Mutex<Vec<Vec<HistoryMessage>>>>,
        fail_first_too_large: bool,
    }

    #[async_trait::async_trait]
    impl Agent for RecordingAgent {
        async fn run_turn(&self, request: TurnRequest) -> Result<AgentOutcome, AgentError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            self.histories
                .lock()
                .expect("histories lock")
                .push(request.history);
            if self.fail_first_too_large && call == 0 {
                return Ok(AgentOutcome::failed(ModelFailure::simple(
                    ModelFailureKind::ContextTooLarge,
                )));
            }
            Ok(AgentOutcome::succeeded("done", None))
        }
    }

    struct FakeSummarizer {
        result: Result<String, ModelFailure>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Summarizer for FakeSummarizer {
        async fn summarize(
            &self,
            _request: nod_ports::agent::SummarizeRequest,
            _cancel: CancellationToken,
        ) -> Result<String, ModelFailure> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.result.clone()
        }
    }

    fn session_ctx(count: usize) -> TurnContext {
        use nod_ports::agent::SessionMessage;
        let mut context = ctx();
        context.context_window = Some(2_048);
        context.session_entries = (0..count)
            .map(|index| {
                SessionEntry::message(
                    format!("m{index}"),
                    None,
                    SessionMessage::user("x".repeat(400)),
                )
            })
            .collect();
        context
    }

    #[tokio::test]
    async fn hanging_initial_compaction_obeys_absolute_deadline() {
        let agent = RecordingAgent {
            calls: Arc::new(AtomicUsize::new(0)),
            histories: Arc::new(Mutex::new(Vec::new())),
            fail_first_too_large: false,
        };
        struct Hanging;
        #[async_trait::async_trait]
        impl Summarizer for Hanging {
            async fn summarize(
                &self,
                _: nod_ports::agent::SummarizeRequest,
                _: CancellationToken,
            ) -> Result<String, ModelFailure> {
                std::future::pending().await
            }
        }
        let context = session_ctx(20);
        let executor = TurnExecutor::new(Duration::from_millis(10));
        let plan = tokio::time::timeout(
            Duration::from_secs(2),
            executor.execute_with_tools_steering_and_compaction(
                &agent,
                &UnavailableToolRegistry,
                &context,
                CancellationToken::new(),
                None,
                &[],
                false,
                None,
                None,
                SteerQueue::new(),
                &Hanging,
                None,
            ),
        )
        .await
        .expect("compaction must obey the turn ceiling");
        assert_eq!(plan.failure.unwrap().kind, ModelFailureKind::Timeout);
        assert!(agent.histories.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn budget_trigger_compacts_before_first_step() {
        let agent = RecordingAgent {
            calls: Arc::new(AtomicUsize::new(0)),
            histories: Arc::new(Mutex::new(Vec::new())),
            fail_first_too_large: false,
        };
        let summarizer = FakeSummarizer {
            result: Ok("the summary".to_string()),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let plan = TurnExecutor::default()
            .execute_with_tools_steering_and_compaction(
                &agent,
                &UnavailableToolRegistry,
                &session_ctx(20),
                CancellationToken::new(),
                None,
                &[],
                false,
                None,
                None,
                SteerQueue::new(),
                &summarizer,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(summarizer.calls.load(Ordering::SeqCst), 1);
        assert_eq!(plan.session_entries_appended.len(), 1);
        let histories = agent.histories.lock().expect("histories lock");
        assert_eq!(histories.len(), 1);
        assert_eq!(histories[0][0].role, "system");
        assert_eq!(histories[0][0].text, "the summary");
        assert_eq!(histories[0].len(), 3);
    }

    #[tokio::test]
    async fn overflow_compacts_once_and_retries_step() {
        let agent = RecordingAgent {
            calls: Arc::new(AtomicUsize::new(0)),
            histories: Arc::new(Mutex::new(Vec::new())),
            fail_first_too_large: true,
        };
        let summarizer = FakeSummarizer {
            result: Ok("recovered summary".to_string()),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let mut context = session_ctx(4);
        context.context_window = Some(1_000_000);
        let plan = TurnExecutor::default()
            .execute_with_tools_steering_and_compaction(
                &agent,
                &UnavailableToolRegistry,
                &context,
                CancellationToken::new(),
                None,
                &[],
                false,
                None,
                None,
                SteerQueue::new(),
                &summarizer,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(agent.calls.load(Ordering::SeqCst), 2);
        assert_eq!(summarizer.calls.load(Ordering::SeqCst), 1);
        assert_eq!(plan.session_entries_appended.len(), 1);
        let histories = agent.histories.lock().expect("histories lock");
        assert_eq!(histories[1][0].text, "recovered summary");
        assert_eq!(histories[1].len(), 1);
    }

    #[tokio::test]
    async fn rate_limited_summarizer_leaves_overflow_failed() {
        let agent = RecordingAgent {
            calls: Arc::new(AtomicUsize::new(0)),
            histories: Arc::new(Mutex::new(Vec::new())),
            fail_first_too_large: true,
        };
        let summarizer = FakeSummarizer {
            result: Err(ModelFailure::simple(ModelFailureKind::RateLimited)),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let mut context = session_ctx(4);
        context.context_window = Some(1_000_000);
        let plan = TurnExecutor::default()
            .execute_with_tools_steering_and_compaction(
                &agent,
                &UnavailableToolRegistry,
                &context,
                CancellationToken::new(),
                None,
                &[],
                false,
                None,
                None,
                SteerQueue::new(),
                &summarizer,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert_eq!(
            plan.failure,
            Some(ModelFailure::simple(ModelFailureKind::ContextTooLarge))
        );
        assert_eq!(agent.calls.load(Ordering::SeqCst), 1);
        assert!(plan.session_entries_appended.is_empty());
    }

    // -- Slice 8 Part B: browser dispatch decorator + fake Computer. --

    struct FakeComputer {
        acts: Arc<Mutex<Vec<(String, nod_ports::BrowserAction)>>>,
        screenshot_bytes: Option<Vec<u8>>,
        act_error: Option<nod_ports::BrowserError>,
        current_page: nod_ports::BrowserPage,
    }

    impl FakeComputer {
        fn new() -> Self {
            Self {
                acts: Arc::new(Mutex::new(Vec::new())),
                screenshot_bytes: None,
                act_error: None,
                current_page: nod_ports::BrowserPage {
                    origin: "https://example.com".to_string(),
                    url: "https://example.com/".to_string(),
                    ..Default::default()
                },
            }
        }
    }

    #[async_trait::async_trait]
    impl nod_ports::Computer for FakeComputer {
        async fn act(
            &self,
            thread_id: &str,
            action: &nod_ports::BrowserAction,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
            self.acts
                .lock()
                .unwrap()
                .push((thread_id.to_string(), action.clone()));
            match &self.act_error {
                Some(error) => Err(error.clone()),
                None => Ok(nod_ports::BrowserObservation {
                    text: "page text".to_string(),
                    url: "https://example.com/".to_string(),
                    unmet: false,
                }),
            }
        }

        async fn download(
            &self,
            _thread_id: &str,
            _input: &nod_ports::BrowserDownloadInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::DownloadedFile> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn upload(
            &self,
            _thread_id: &str,
            _input: &nod_ports::BrowserUploadInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserObservation> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn screenshot(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Option<Vec<u8>>> {
            Ok(self.screenshot_bytes.clone())
        }

        async fn control(
            &self,
            _thread_id: &str,
            _input: &nod_ports::HandoffInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Option<String>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn view(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Vec<nod_ports::BrowserViewFrame>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn screen_status(&self, _thread_id: &str) -> nod_ports::ScreenStatus {
            nod_ports::ScreenStatus::default()
        }

        async fn inject_credentials(
            &self,
            _input: &nod_ports::CredentialInput,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::CredentialSubmission> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn fill_card(
            &self,
            _input: &nod_ports::CardEntry,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn card_destinations(
            &self,
            _thread_id: &str,
            _fields: &nod_ports::CardFields,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::CardDestinations> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn checkout_image(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<Vec<u8>> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn current_page(
            &self,
            _thread_id: &str,
            _step: Option<&nod_ports::BrowserAction>,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<nod_ports::BrowserPage> {
            Ok(self.current_page.clone())
        }

        async fn hold(
            &self,
            _thread_id: &str,
            _held: bool,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn close(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn clear(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn discard(
            &self,
            _thread_id: &str,
            _signal: CancellationToken,
        ) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }

        async fn dispose(&self, _signal: CancellationToken) -> nod_ports::BrowserResult<()> {
            Err(nod_ports::BrowserError::unavailable("fake computer"))
        }
    }

    fn browser_dispatch_ctx() -> (ToolDispatchContext, Uuid) {
        let session_id = Uuid::new_v4();
        (
            ToolDispatchContext {
                scheduled_run: false,
                turn_id: Uuid::new_v4(),
                thread_id: Uuid::new_v4(),
                session_id,
                fence_token: 4,
                cancel: CancellationToken::new(),
                is_delegate_child: false,
            },
            session_id,
        )
    }

    #[tokio::test]
    async fn browser_preparation_action_runs_on_computer_without_inner() {
        let computer = Arc::new(FakeComputer::new());
        let inner = Arc::new(FakeRegistry::new(HashMap::new()));
        let registry = BrowserToolRegistry::new(inner.clone(), Some(computer.clone()));
        let (ctx, session_id) = browser_dispatch_ctx();
        let call = tool_call_args("c1", "browser", serde_json::json!({"action": "snapshot"}));
        let dispatched = registry.dispatch(&call, &ctx).await;
        assert_eq!(dispatched, ToolDispatch::completed("page text"));
        let acts = computer.acts.lock().unwrap().clone();
        assert_eq!(acts.len(), 1);
        assert_eq!(acts[0].0, session_id.to_string());
        assert_eq!(acts[0].1.action, nod_ports::BrowserActionKind::Snapshot);
        assert!(inner.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_open_and_reload_delegate_before_touching_the_worker() {
        let computer = Arc::new(FakeComputer::new());
        let inner = Arc::new(registry_with("browser", ToolDispatch::AppConfirmation));
        let registry = BrowserToolRegistry::new(inner.clone(), Some(computer.clone()));
        let (ctx, _) = browser_dispatch_ctx();
        for action in ["open", "reload"] {
            let call = tool_call_args(
                "c1",
                "browser",
                serde_json::json!({"action": action, "url": "https://example.com/read?q=1"}),
            );
            assert_eq!(registry.classify_read_only(&call).await, Some(false));
            assert_eq!(
                registry.dispatch_classified(&call, &ctx, Some(true)).await,
                ToolDispatch::AppConfirmation,
            );
        }
        for action in ["back", "forward"] {
            let call = tool_call_args("c1", "browser", serde_json::json!({"action": action}));
            assert!(
                matches!(registry.dispatch(&call, &ctx).await, ToolDispatch::Failed(text) if text.contains("read rules"))
            );
        }
        assert_eq!(*inner.calls.lock().unwrap(), ["browser", "browser"]);
        assert!(computer.acts.lock().unwrap().is_empty());
    }

    #[test]
    fn browser_navigation_failure_is_outcome_unknown_not_failed() {
        let error = nod_ports::BrowserError::with_detail(
            nod_ports::BrowserErrorCode::NavigationFailed,
            "navigation timed out",
        );
        for action in ["open", "reload"] {
            match browser_engine_failed(action, &error) {
                ToolDispatch::OutcomeUnknown(text) => {
                    assert!(
                        text.contains("snapshot before retrying"),
                        "{action}: {text}"
                    );
                    assert!(!text.contains("did not run"), "{action}: {text}");
                }
                other => panic!("{action} must be outcome-unknown, got {other:?}"),
            }
        }
        assert!(matches!(
            browser_engine_failed("snapshot", &error),
            ToolDispatch::Failed(_)
        ));
    }

    #[tokio::test]
    async fn browser_committing_action_delegates_to_inner_and_skips_computer() {
        let computer = Arc::new(FakeComputer::new());
        let inner = Arc::new(registry_with("browser", ToolDispatch::AppConfirmation));
        let registry = BrowserToolRegistry::new(inner.clone(), Some(computer.clone()));
        let (ctx, _) = browser_dispatch_ctx();
        let call = tool_call_args(
            "c1",
            "browser",
            serde_json::json!({"action": "click", "selector": "#pay"}),
        );
        let dispatched = registry.dispatch(&call, &ctx).await;
        assert_eq!(dispatched, ToolDispatch::AppConfirmation);
        assert_eq!(*inner.calls.lock().unwrap(), vec!["browser".to_string()]);
        assert!(computer.acts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn browser_evaluate_delegates_to_inner_and_skips_computer() {
        // Review F1: evaluate is committing (arbitrary page script),
        // so it must take the approvals path like click, never the
        // direct Computer::act preparation path.
        let computer = Arc::new(FakeComputer::new());
        let inner = Arc::new(registry_with("browser", ToolDispatch::AppConfirmation));
        let registry = BrowserToolRegistry::new(inner.clone(), Some(computer.clone()));
        let (ctx, _) = browser_dispatch_ctx();
        let call = tool_call_args(
            "c1",
            "browser",
            serde_json::json!({"action": "evaluate", "script": "document.title"}),
        );
        let dispatched = registry.dispatch(&call, &ctx).await;
        assert_eq!(dispatched, ToolDispatch::AppConfirmation);
        assert_eq!(*inner.calls.lock().unwrap(), vec!["browser".to_string()]);
        assert!(computer.acts.lock().unwrap().is_empty());
        assert!(browser_is_committing_action("evaluate"));
        assert!(!BROWSER_PREPARATION_ACTIONS.contains(&"evaluate"));
    }

    #[tokio::test]
    async fn browser_handoff_and_sign_in_pause_as_browser_handoff() {
        let registry = BrowserToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(Arc::new(FakeComputer::new())),
        );
        let (ctx, _) = browser_dispatch_ctx();
        let handoff = tool_call_args(
            "c1",
            "browser",
            serde_json::json!({"action": "handoff", "text": "Please log in"}),
        );
        assert_eq!(
            registry.dispatch(&handoff, &ctx).await,
            ToolDispatch::Waiting {
                reason: WaitingReason::Question,
                message: Some("Please log in".to_string()),
                browser_handoff: true,
            }
        );
        let sign_in = tool_call_args(
            "c2",
            "sign_in",
            serde_json::json!({"origin": "https://example.com", "message": "Sign in please"}),
        );
        assert_eq!(
            registry.dispatch(&sign_in, &ctx).await,
            ToolDispatch::Waiting {
                reason: WaitingReason::Question,
                message: Some("Sign in please".to_string()),
                browser_handoff: true,
            }
        );
    }

    #[tokio::test]
    async fn browser_family_fails_closed_without_computer() {
        let registry = BrowserToolRegistry::new(Arc::new(FakeRegistry::new(HashMap::new())), None);
        let (ctx, _) = browser_dispatch_ctx();
        for call in [
            tool_call_args("c1", "browser", serde_json::json!({"action": "snapshot"})),
            tool_call_args(
                "c2",
                "sign_in",
                serde_json::json!({"origin": "https://example.com", "message": "m"}),
            ),
            tool_call_args(
                "c3",
                "browser_run",
                serde_json::json!({"code": "await page.open('https://example.com')"}),
            ),
        ] {
            match registry.dispatch(&call, &ctx).await {
                ToolDispatch::Failed(message) => {
                    assert!(message.contains("did not run"), "{message}");
                }
                other => panic!("expected fail-closed Failed, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn browser_run_unwired_and_unknown_action_fail_closed() {
        let registry = BrowserToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(Arc::new(FakeComputer::new())),
        );
        let (ctx, _) = browser_dispatch_ctx();
        let run = tool_call_args(
            "c1",
            "browser_run",
            serde_json::json!({"code": "await page.snapshot()"}),
        );
        match registry.dispatch(&run, &ctx).await {
            ToolDispatch::Failed(message) => {
                assert!(
                    message.contains("snippet execution is not wired"),
                    "{message}"
                );
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
        let unknown = tool_call_args("c2", "browser", serde_json::json!({"action": "explode"}));
        match registry.dispatch(&unknown, &ctx).await {
            ToolDispatch::Failed(message) => {
                assert!(message.contains("Unknown browser action"), "{message}");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn browser_screenshot_reports_capture_without_computer_act() {
        let mut fake = FakeComputer::new();
        fake.screenshot_bytes = Some(vec![0x89, 0x50, 0x4e, 0x47]);
        let computer = Arc::new(fake);
        let registry = BrowserToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(computer.clone()),
        );
        let (ctx, _) = browser_dispatch_ctx();
        let call = tool_call_args("c1", "browser", serde_json::json!({"action": "screenshot"}));
        match registry.dispatch(&call, &ctx).await {
            ToolDispatch::Completed(text) => {
                assert!(text.contains("Screenshot captured"), "{text}");
                assert!(text.contains("4 bytes"), "{text}");
            }
            other => panic!("expected Completed, got {other:?}"),
        }
        assert!(computer.acts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn executor_loop_runs_browser_snapshot_through_decorator() {
        let computer = Arc::new(FakeComputer::new());
        let registry = BrowserToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(computer.clone()),
        );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call_args(
                    "c1",
                    "browser",
                    serde_json::json!({"action": "snapshot"}),
                )],
                None,
            ),
            AgentOutcome::succeeded("saw the page", None),
        ]);
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("browser", false)],
                false,
                None,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(computer.acts.lock().unwrap().len(), 1);
    }

    // -- Slice 9 Part B: WorkspaceToolRegistry sandbox dispatch. --

    type RecordedExecs = Arc<Mutex<Vec<String>>>;

    struct FakeSession {
        path: String,
        stdout: Vec<u8>,
        exit_code: i32,
        execs: RecordedExecs,
    }

    #[async_trait::async_trait]
    impl nod_ports::WorkspaceSession for FakeSession {
        fn path(&self) -> &str {
            &self.path
        }

        fn instructions(&self) -> &str {
            "fake workspace"
        }

        fn available(&self) -> bool {
            true
        }

        async fn exec(
            &self,
            command: &str,
            _options: &nod_ports::WorkspaceExecOptions,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::WorkspaceExecResult> {
            self.execs.lock().unwrap().push(command.to_string());
            Ok(nod_ports::WorkspaceExecResult {
                exit_code: self.exit_code,
                stdout: self.stdout.clone(),
                stderr: Vec::new(),
            })
        }

        async fn run_connected_cli(
            &self,
            _cli: &nod_ports::ConnectedCli,
            _args: &[String],
            _environment: &std::collections::BTreeMap<String, String>,
            _timeout_seconds: Option<u64>,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<nod_ports::ConnectedCliResult> {
            Err(nod_ports::WorkspaceError::unavailable("fake session"))
        }
    }

    struct FakeWorkspace {
        session: Arc<FakeSession>,
    }

    #[async_trait::async_trait]
    impl nod_ports::Workspace for FakeWorkspace {
        fn available(&self) -> bool {
            true
        }

        fn connected_cli_available(&self) -> bool {
            false
        }

        async fn open(
            &self,
            _thread_id: &str,
            _workspace_path: &std::path::Path,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Arc<dyn nod_ports::WorkspaceSession>> {
            Ok(self.session.clone())
        }

        async fn read_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _max_bytes: usize,
            _purpose: Option<nod_ports::ArtifactPurpose>,
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<Vec<u8>> {
            Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
        }

        async fn write_artifact(
            &self,
            _thread_id: &str,
            _path: &str,
            _bytes: &[u8],
            _cancel: CancellationToken,
        ) -> nod_ports::WorkspaceResult<()> {
            Err(nod_ports::WorkspaceError::unavailable("fake workspace"))
        }

        async fn dispose(&self, _cancel: CancellationToken) -> nod_ports::WorkspaceResult<()> {
            Ok(())
        }
    }

    fn fake_workspace(
        stdout: &[u8],
        exit_code: i32,
    ) -> (Arc<dyn nod_ports::Workspace>, RecordedExecs) {
        let execs: RecordedExecs = Arc::new(Mutex::new(Vec::new()));
        let session = Arc::new(FakeSession {
            path: "/workspace/thread-1".to_string(),
            stdout: stdout.to_vec(),
            exit_code,
            execs: execs.clone(),
        });
        (Arc::new(FakeWorkspace { session }), execs)
    }

    #[tokio::test]
    async fn workspace_read_runs_confined_cat_on_session() {
        let (workspace, execs) = fake_workspace(b"line one\nline two\n", 0);
        let inner = Arc::new(FakeRegistry::new(HashMap::new()));
        let registry = WorkspaceToolRegistry::new(
            inner.clone(),
            Some(workspace),
            std::path::PathBuf::from("/workspaces"),
        );
        let (ctx, _) = browser_dispatch_ctx();
        let call = tool_call_args("c1", "read", serde_json::json!({"path": "notes/a.txt"}));
        assert_eq!(
            registry.dispatch(&call, &ctx).await,
            ToolDispatch::completed("line one\nline two")
        );
        assert_eq!(
            execs.lock().unwrap().clone(),
            vec!["cat -- '/workspace/thread-1/notes/a.txt'".to_string()]
        );
        assert!(inner.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn workspace_read_clamps_unbounded_line_ranges() {
        let (workspace, _) = fake_workspace(b"one\ntwo\nthree\n", 0);
        let registry = WorkspaceToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(workspace),
            std::path::PathBuf::from("/workspaces"),
        );
        let (ctx, _) = browser_dispatch_ctx();
        for (offset, limit, expected) in [
            (2, u64::MAX, "two\nthree"),
            (u64::MAX, u64::MAX, ""),
            (u64::MAX, 2, ""),
            (2, 1, "two"),
            (1, 0, ""),
        ] {
            let call = tool_call_args(
                "c1",
                "read",
                serde_json::json!({"path": "a.txt", "offset": offset, "limit": limit}),
            );
            assert_eq!(
                registry.dispatch(&call, &ctx).await,
                ToolDispatch::completed(expected),
                "offset={offset}, limit={limit}"
            );
        }
    }

    #[tokio::test]
    async fn workspace_read_rejects_escape_without_exec() {
        let (workspace, execs) = fake_workspace(b"secret", 0);
        let registry = WorkspaceToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            Some(workspace),
            std::path::PathBuf::from("/workspaces"),
        );
        let (ctx, _) = browser_dispatch_ctx();
        for path in ["../secret.txt", "/etc/passwd", "a\\b.txt", "C:\\notes.txt"] {
            let call = tool_call_args("c1", "read", serde_json::json!({"path": path}));
            match registry.dispatch(&call, &ctx).await {
                ToolDispatch::Failed(message) => {
                    assert!(message.contains("did not run"), "{path}: {message}");
                }
                other => panic!("expected confined rejection for {path}, got {other:?}"),
            }
        }
        assert!(execs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn workspace_committing_tools_delegate_to_inner_without_exec() {
        let (workspace, execs) = fake_workspace(b"", 0);
        let inner = Arc::new(FakeRegistry::new(HashMap::from([
            ("bash".to_string(), ToolDispatch::AppConfirmation),
            ("write".to_string(), ToolDispatch::AppConfirmation),
            ("edit".to_string(), ToolDispatch::AppConfirmation),
        ])));
        let registry = WorkspaceToolRegistry::new(
            inner.clone(),
            Some(workspace),
            std::path::PathBuf::from("/workspaces"),
        );
        let (ctx, _) = browser_dispatch_ctx();
        for (name, args) in [
            ("bash", serde_json::json!({"command": "ls"})),
            (
                "write",
                serde_json::json!({"path": "a.txt", "content": "x"}),
            ),
            (
                "edit",
                serde_json::json!({"path": "a.txt", "oldText": "x", "newText": "y"}),
            ),
        ] {
            let call = tool_call_args("c1", name, args);
            assert_eq!(
                registry.dispatch(&call, &ctx).await,
                ToolDispatch::AppConfirmation,
                "{name} delegates to the approvals chain"
            );
        }
        assert_eq!(
            inner.calls.lock().unwrap().clone(),
            vec!["bash".to_string(), "write".to_string(), "edit".to_string()]
        );
        assert!(execs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn workspace_read_fails_closed_without_workspace() {
        let registry = WorkspaceToolRegistry::new(
            Arc::new(FakeRegistry::new(HashMap::new())),
            None,
            std::path::PathBuf::from("/workspaces"),
        );
        let (ctx, _) = browser_dispatch_ctx();
        let call = tool_call_args("c1", "read", serde_json::json!({"path": "a.txt"}));
        match registry.dispatch(&call, &ctx).await {
            ToolDispatch::Failed(message) => {
                assert!(message.contains("did not run"), "{message}");
            }
            other => panic!("expected fail-closed Failed, got {other:?}"),
        }
    }

    #[test]
    fn workspace_path_confinement_truth_table() {
        let base = "/workspace/thread-1";
        assert_eq!(
            confine_workspace_path(base, "a.txt").unwrap(),
            "/workspace/thread-1/a.txt"
        );
        assert_eq!(
            confine_workspace_path(base, "/workspace/thread-1/a.txt").unwrap(),
            "/workspace/thread-1/a.txt"
        );
        assert_eq!(
            confine_workspace_path(base, "sub/../a.txt").unwrap(),
            "/workspace/thread-1/a.txt"
        );
        assert!(confine_workspace_path(base, "..").is_err());
        assert!(confine_workspace_path(base, "a/../../b").is_err());
        assert!(confine_workspace_path(base, "/workspace/other").is_err());
        assert!(confine_workspace_path(base, "").is_err());
        assert!(confine_workspace_path(base, "a\0b").is_err());
        assert!(confine_workspace_path(base, "a\\b").is_err());
    }

    #[tokio::test]
    async fn dropping_a_polled_write_reports_uncertainty_for_each_stop_signal() {
        struct BlockingRegistry(tokio::sync::Notify);
        #[async_trait::async_trait]
        impl ToolRegistry for BlockingRegistry {
            async fn dispatch(&self, _call: &ToolCall, _ctx: &ToolDispatchContext) -> ToolDispatch {
                self.0.notify_one();
                std::future::pending().await
            }
        }

        for expected_status in [
            SettleStatus::Failed,
            SettleStatus::Interrupted,
            SettleStatus::Cancelled,
        ] {
            let registry = BlockingRegistry(tokio::sync::Notify::new());
            let agent = ScriptedAgent::new(vec![AgentOutcome::tool_calls(
                vec![tool_call("write", "bash")],
                None,
            )]);
            let cancel = CancellationToken::new();
            let lease_lost = CancellationToken::new();
            let events = Mutex::new(Vec::new());
            let on_event = |event| events.lock().unwrap().push(event);
            let executor = TurnExecutor::new(Duration::from_millis(200));
            let context = ctx();
            let defs = [test_def("bash", false)];
            let execute = executor.execute_with_tools(
                &agent,
                &registry,
                &context,
                cancel.clone(),
                Some(lease_lost.clone()),
                &defs,
                false,
                Some(&on_event),
                None,
            );
            let signal = async {
                registry.0.notified().await;
                match expected_status {
                    SettleStatus::Cancelled => cancel.cancel(),
                    SettleStatus::Interrupted => lease_lost.cancel(),
                    _ => {}
                }
            };
            let (plan, ()) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(execute, signal)
            })
            .await
            .expect("dispatch receives the stop signal");
            assert_eq!(plan.status, expected_status);
            assert!(plan.write_outcome_unknown);
            assert!(plan.ran_non_read_tool);
            if expected_status == SettleStatus::Failed {
                assert_eq!(plan.failure.unwrap().kind, ModelFailureKind::Timeout);
            }
            assert!(events.into_inner().unwrap().iter().any(|event| matches!(
                event, ToolLoopEvent::ToolFailed { call_id, error, .. }
                    if call_id == "write" && error.contains("may have completed")
            )));
        }
    }

    #[test]
    fn continuity_progress_extends_only_live_turns_up_to_four_hours() {
        let start = tokio::time::Instant::now();
        let mut timer = TurnTimer::new(start, TurnExecutor::default().wall_clock());
        let minute = Duration::from_secs(60);
        assert_eq!(timer.deadline, start + minute * 30);
        for n in 1..=11 {
            timer.progress(start + minute * (20 * n));
        }
        assert_eq!(timer.deadline, start + minute * 240);
        let mut stalled = TurnTimer::new(start, TURN_MAX_WALL_CLOCK);
        stalled.progress(start + minute * 31);
        assert_eq!(stalled.deadline, start + minute * 30);
        let mut child = TurnTimer::new(start, Duration::from_secs(45));
        child.progress(start + Duration::from_secs(40));
        assert_eq!(child.deadline, start + Duration::from_secs(45));
    }

    #[tokio::test]
    async fn an_expired_deadline_never_polls_a_ready_write() {
        struct SlowToolCall;
        #[async_trait::async_trait]
        impl Agent for SlowToolCall {
            async fn run_turn(&self, _: TurnRequest) -> Result<AgentOutcome, AgentError> {
                // This first poll completes after timeout_at's deadline.
                std::thread::sleep(Duration::from_millis(30));
                Ok(AgentOutcome::tool_calls(
                    vec![tool_call("late", "bash")],
                    None,
                ))
            }
        }
        let tools = registry_with("bash", ToolDispatch::completed("write ran"));
        let plan = TurnExecutor::new(Duration::from_millis(5))
            .execute_with_tools(
                &SlowToolCall,
                &tools,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("bash", false)],
                false,
                None,
                None,
            )
            .await;
        assert_eq!(plan.failure.unwrap().kind, ModelFailureKind::Timeout);
        assert!(!plan.ran_non_read_tool);
        assert!(!plan.write_outcome_unknown);
        assert!(tools.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn typed_uncertain_dispatch_stops_transient_retry_and_later_writes() {
        let registry = registry_with(
            "bash",
            ToolDispatch::OutcomeUnknown(crate::tools::WRITE_OUTCOME_UNKNOWN_TEXT.to_string()),
        );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![tool_call("first", "bash"), tool_call("again", "bash")],
                None,
            ),
            AgentOutcome::failed(ModelFailure::simple(ModelFailureKind::Unavailable)),
        ]);
        let plan = TurnExecutor::default()
            .execute_with_tools(
                &agent,
                &registry,
                &ctx(),
                CancellationToken::new(),
                None,
                &[test_def("bash", false)],
                false,
                None,
                None,
            )
            .await;
        assert_eq!(plan.status, SettleStatus::Failed);
        assert!(plan.write_outcome_unknown);
        assert!(plan.ran_non_read_tool);
        assert_eq!(*registry.calls.lock().unwrap(), ["bash"]);
    }

    #[tokio::test]
    async fn unknown_write_allows_checks_an_update_and_a_question_but_blocks_writes() {
        let registry = FakeRegistry::new(HashMap::from([
            (
                "bash".to_string(),
                ToolDispatch::OutcomeUnknown("Lost acknowledgement".into()),
            ),
            ("read".to_string(), ToolDispatch::completed("current state")),
            (
                "send_message".to_string(),
                ToolDispatch::completed("update delivered"),
            ),
            (
                "ask_user".to_string(),
                ToolDispatch::Waiting {
                    reason: WaitingReason::Question,
                    message: Some("Should I stop here?".to_string()),
                    browser_handoff: false,
                },
            ),
        ]));
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![
                    tool_call("write", "bash"),
                    tool_call("retry", "bash"),
                    tool_call("unrelated-write", "edit"),
                    tool_call("check", "read"),
                    tool_call("update", "send_message"),
                ],
                None,
            ),
            AgentOutcome::tool_calls(vec![tool_call("question", "ask_user")], None),
        ]);
        let defs = [
            test_def("bash", false),
            test_def("edit", false),
            test_def("read", true),
            test_def("send_message", false),
            test_def("ask_user", false),
        ];
        let plan = execute_with(&agent, &registry, &defs, false).await;
        assert_eq!(plan.status, SettleStatus::Waiting);
        assert!(plan.write_outcome_unknown);
        assert_eq!(
            *registry.calls.lock().unwrap(),
            ["bash", "read", "send_message", "ask_user"]
        );
        assert!(matches!(
            &agent.seen.lock().unwrap()[1][1],
            ToolExchange::Results(results)
                if results[1].is_error && results[2].is_error
                    && results[1].content.contains("You can check its result")
                    && !results[3].is_error && !results[4].is_error
        ));
    }

    #[tokio::test]
    async fn send_message_exemption_cannot_repeat_an_unconfirmed_message() {
        let registry = registry_with(
            "send_message",
            ToolDispatch::OutcomeUnknown("Delivery unconfirmed".into()),
        );
        let agent = ScriptedAgent::new(vec![
            AgentOutcome::tool_calls(
                vec![
                    tool_call("update", "send_message"),
                    tool_call("repeat-update", "send_message"),
                ],
                None,
            ),
            AgentOutcome::succeeded("I could not confirm delivery.", None),
        ]);
        let plan = execute_with(&agent, &registry, &[test_def("send_message", false)], false).await;
        assert!(plan.write_outcome_unknown);
        assert_eq!(plan.status, SettleStatus::Succeeded);
        assert_eq!(*registry.calls.lock().unwrap(), ["send_message"]);
        assert!(matches!(
            &agent.seen.lock().unwrap()[1][1],
            ToolExchange::Results(results) if results[1].is_error
                && results[1].content.contains("Do not repeat the action")
        ));
    }
}
