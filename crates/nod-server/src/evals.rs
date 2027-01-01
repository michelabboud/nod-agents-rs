//! Deterministic eval harness core (Phase 6 slice 1 Part A).
//!
//! A scenario is a JSON file on disk: the turn context (history,
//! session log, user text), the tool definitions exposed to the
//! model, a scripted registry mapping tool names to canned
//! dispatches, the recorded model steps to replay, optional steer
//! pushes, an optional scripted summarizer, and the expectations
//! the settled outcome must meet. [`run_scenario`] replays a
//! scenario through the real `nod-runtime` turn executor
//! in-process — no database, no network, and no live model call:
//! [`RecordedAgent`] implements the `Agent` port from the recorded
//! steps alone, so this module never constructs a provider client
//! and cannot reach a live model by construction.
//!
//! The runner is the executor-level half of the pipeline (the
//! same loop `nod-server` thread execution drives, minus the
//! Postgres settle halves). A DB-backed scenario level through
//! the claimed-turn path stays a later, Tier 2 slice; see the
//! fixture README in `evals/fixtures/` for the file format.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use nod_ports::agent::{SessionEntry, SessionEntryKind, SummarizeRequest, Summarizer};
use nod_ports::{
    Agent, AgentError, AgentOutcome, HistoryMessage, ModelFailure, SteerQueue, ToolCall, ToolDef,
    ToolExchange, ToolLoopEvent, Usage, WaitingOutcome, WaitingReason,
};
use nod_runtime::{
    SettlePlan, SettleStatus, ToolDispatch, ToolDispatchContext, ToolRegistry, TurnContext,
    TurnExecutor,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// The only scenario schema version this harness reads.
pub const SCENARIO_VERSION: u32 = 1;

/// Wall-clock bound for one replayed scenario turn. The
/// production bound is 30 minutes; recorded steps return
/// immediately, so a short bound keeps a wedged fixture from
/// hanging a suite (and keeps runs comparable).
pub const SCENARIO_WALL_CLOCK: Duration = Duration::from_secs(5);

/// Process exit code when every scenario in a suite passed.
pub const EXIT_PASS: i32 = 0;
/// Process exit code when at least one scenario failed.
pub const EXIT_FAIL: i32 = 1;
/// Process exit code for fixture/usage errors (no report).
pub const EXIT_ERROR: i32 = 2;

/// Parse, validation, and loading failures for scenarios. The
/// scenario id (validation) or source path (parse/io) always
/// rides along so a bad fixture names itself in the error.
#[derive(Debug, Error)]
pub enum ScenarioError {
    /// Schema validation failed for the named scenario.
    #[error("scenario {scenario_id}: {message}")]
    Invalid {
        scenario_id: String,
        message: String,
    },
    /// The scenario JSON did not parse.
    #[error("failed to parse scenario from {source_path}: {message}")]
    Parse {
        source_path: String,
        message: String,
    },
    /// A scenario file or directory could not be read.
    #[error("failed to read scenarios at {path}: {message}")]
    Io { path: String, message: String },
}

impl ScenarioError {
    fn invalid(scenario_id: &str, message: impl Into<String>) -> Self {
        Self::Invalid {
            scenario_id: scenario_id.to_string(),
            message: message.into(),
        }
    }
}

/// One recorded scenario: context, scripted world, recorded
/// model steps, and expectations. Serialized as versioned JSON
/// (`version` must equal [`SCENARIO_VERSION`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub version: u32,
    pub id: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub context: ScenarioContext,
    /// Tool definitions exposed to the recorded model steps.
    #[serde(default)]
    pub tool_defs: Vec<ToolDef>,
    /// Scripted dispatch per tool name.
    #[serde(default)]
    pub tools: Vec<ScriptedTool>,
    /// Recorded model steps, replayed in order.
    #[serde(default)]
    pub steps: Vec<ScriptedStep>,
    /// Owner messages pushed onto the turn's steer queue during
    /// the named (1-based) model step.
    #[serde(default)]
    pub steer_pushes: Vec<SteerPush>,
    /// Scripted compaction summarizer; absent disables
    /// compaction for the run.
    #[serde(default)]
    pub summarizer: Option<ScriptedSummarizer>,
    #[serde(default)]
    pub expect: Expectation,
}

/// The claimed-turn inputs a scenario pins down. Ids and the
/// fence token are normalized by the runner (`fence_token <= 0`
/// becomes 1; turn/thread/session ids are fixed constants), so
/// recordings never carry run-specific values.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScenarioContext {
    #[serde(default)]
    pub history: Vec<HistoryMessage>,
    #[serde(default)]
    pub user_text: String,
    #[serde(default)]
    pub system_prompt: String,
    /// Native session log; when non-empty it takes precedence
    /// over `history` (the executor projects it, compaction
    /// summary included).
    #[serde(default)]
    pub session_entries: Vec<SessionEntry>,
    /// Selected model context window; feeds the compaction
    /// budget. Absent disables budget compaction.
    #[serde(default)]
    pub context_window: Option<u64>,
    /// Raw consumed-message count feeding the retry gate.
    #[serde(default)]
    pub owner_message_count: usize,
    #[serde(default)]
    pub retry_count: i32,
    /// Normalized to 1 when zero or absent.
    #[serde(default)]
    pub fence_token: i32,
    /// Run the turn as a delegate child (fresh failure tracker,
    /// step cap applies).
    #[serde(default)]
    pub delegate_child: bool,
}

/// One scripted registry entry: dispatches for `name` always
/// return `outcome`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScriptedTool {
    pub name: String,
    #[serde(flatten)]
    pub outcome: ScriptedDispatch,
}

/// The canned dispatch one scripted tool returns. Mirrors the
/// `ToolDispatch` variants the executor understands; `final`
/// carries no reply target (run-specific ids stay out of
/// recordings).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScriptedDispatch {
    Completed {
        text: String,
    },
    Failed {
        text: String,
    },
    AppConfirmation,
    Waiting {
        reason: WaitingReason,
        #[serde(default)]
        message: Option<String>,
        #[serde(default)]
        browser_handoff: bool,
    },
    Final {
        text: String,
        #[serde(default)]
        presentation: Option<serde_json::Value>,
        #[serde(default)]
        schedule_completed: bool,
    },
}

impl ScriptedDispatch {
    fn to_dispatch(&self) -> ToolDispatch {
        match self {
            Self::Completed { text } => ToolDispatch::completed(text.clone()),
            Self::Failed { text } => ToolDispatch::failed(text.clone()),
            Self::AppConfirmation => ToolDispatch::AppConfirmation,
            Self::Waiting {
                reason,
                message,
                browser_handoff,
            } => ToolDispatch::Waiting {
                reason: *reason,
                message: message.clone(),
                browser_handoff: *browser_handoff,
            },
            Self::Final {
                text,
                presentation,
                schedule_completed,
            } => ToolDispatch::final_answer(
                text.clone(),
                presentation.clone(),
                None,
                *schedule_completed,
            ),
        }
    }
}

/// One recorded model step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScriptedStep {
    pub outcome: StepOutcome,
}

/// What the recorded model returned on one step. `transport_error`
/// and `cancelled` replay as `AgentError`s; the rest replay as
/// `AgentOutcome`s.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StepOutcome {
    Text {
        text: String,
        #[serde(default)]
        usage: Option<Usage>,
    },
    ToolCalls {
        calls: Vec<ToolCall>,
        #[serde(default)]
        usage: Option<Usage>,
    },
    Failed {
        failure: ModelFailure,
        #[serde(default)]
        usage: Option<Usage>,
    },
    Waiting {
        waiting: WaitingOutcome,
        #[serde(default)]
        usage: Option<Usage>,
    },
    TransportError {
        message: String,
    },
    Cancelled,
}

/// One owner message pushed onto the turn's steer queue while
/// the model is on step `on_step` (1-based), mirroring an owner
/// message arriving mid-turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SteerPush {
    pub on_step: usize,
    pub text: String,
}

/// The scripted compaction summarizer: either a fixed summary
/// or a fixed classified failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScriptedSummarizer {
    Returns { summary: String },
    Fails { failure: ModelFailure },
}

/// How the settled assistant text must match. `regex` uses the
/// `regex` crate syntax and must compile (validation checks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum TextExpectation {
    Exact { text: String },
    Contains { text: String },
    Regex { pattern: String },
}

/// Expected token usage. Only fields present in the fixture
/// are checked; a checked field must equal the settled total
/// (absent settled usage fails).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageExpectation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

/// Expected compaction trace on the settle plan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactionExpectation {
    /// Exact number of session entries appended by the run.
    #[serde(default)]
    pub entries_appended: Option<usize>,
    /// Substring at least one appended compaction summary must
    /// contain.
    #[serde(default)]
    pub summary_contains: Option<String>,
}

/// Everything a scenario asserts about its run. Absent fields
/// are not checked.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expectation {
    /// One of `succeeded`, `failed`, `cancelled`, `interrupted`,
    /// `retry`, `waiting`.
    #[serde(default)]
    pub settle: Option<String>,
    #[serde(default)]
    pub assistant_text: Option<TextExpectation>,
    /// `ModelFailureKind` wire spelling (e.g. `rate_limited`).
    #[serde(default)]
    pub failure_kind: Option<String>,
    /// `WaitingReason` wire spelling (`approval`, `question`,
    /// `credentials`).
    #[serde(default)]
    pub waiting_reason: Option<String>,
    /// Dispatched tool names, in dispatch order.
    #[serde(default)]
    pub tool_calls: Option<Vec<String>>,
    /// Number of model steps the executor took.
    #[serde(default)]
    pub model_steps: Option<usize>,
    /// Steered texts the model saw, flattened across steps in
    /// arrival order.
    #[serde(default)]
    pub steered_seen: Option<Vec<String>>,
    #[serde(default)]
    pub usage: Option<UsageExpectation>,
    #[serde(default)]
    pub ran_non_read_tool: Option<bool>,
    #[serde(default)]
    pub compaction: Option<CompactionExpectation>,
    /// Substrings that must each appear in some history message
    /// of the last captured step (post-compaction when the run
    /// compacted before or between steps).
    #[serde(default)]
    pub history_contains: Option<Vec<String>>,
    /// Substrings that must appear in no history message of the
    /// last captured step.
    #[serde(default)]
    pub history_not_contains: Option<Vec<String>>,
    /// Substrings that must each appear in some tool result fed
    /// back to the model.
    #[serde(default)]
    pub tool_results_seen: Option<Vec<String>>,
    #[serde(default)]
    pub summarizer_calls: Option<usize>,
}

impl Expectation {
    pub fn is_empty(&self) -> bool {
        self.settle.is_none()
            && self.assistant_text.is_none()
            && self.failure_kind.is_none()
            && self.waiting_reason.is_none()
            && self.tool_calls.is_none()
            && self.model_steps.is_none()
            && self.steered_seen.is_none()
            && !self
                .usage
                .as_ref()
                .is_some_and(|usage| usage.input_tokens.is_some() || usage.output_tokens.is_some())
            && self.ran_non_read_tool.is_none()
            && !self.compaction.as_ref().is_some_and(|compaction| {
                compaction.entries_appended.is_some() || compaction.summary_contains.is_some()
            })
            && self.history_contains.is_none()
            && self.history_not_contains.is_none()
            && self.tool_results_seen.is_none()
            && self.summarizer_calls.is_none()
    }

    fn validate_text_checks(&self, scenario: &str) -> Result<(), ScenarioError> {
        for (field, needles) in [
            ("history_contains", &self.history_contains),
            ("history_not_contains", &self.history_not_contains),
            ("tool_results_seen", &self.tool_results_seen),
        ] {
            if needles
                .as_ref()
                .is_some_and(|items| items.is_empty() || items.iter().any(String::is_empty))
            {
                return Err(ScenarioError::invalid(
                    scenario,
                    format!("{field} must contain one or more non-empty strings"),
                ));
            }
        }
        // An empty exact list asserts that no tools ran or no steered text arrived.
        for (field, expected) in [
            ("tool_calls", &self.tool_calls),
            ("steered_seen", &self.steered_seen),
        ] {
            if expected
                .as_ref()
                .is_some_and(|items| items.iter().any(String::is_empty))
            {
                return Err(ScenarioError::invalid(
                    scenario,
                    format!("{field} must not contain empty strings"),
                ));
            }
        }
        if matches!(&self.assistant_text, Some(TextExpectation::Contains { text }) if text.is_empty())
        {
            return Err(ScenarioError::invalid(
                scenario,
                "assistant_text.text must be a non-empty substring",
            ));
        }
        if let Some(TextExpectation::Regex { pattern }) = &self.assistant_text {
            if pattern.is_empty() {
                return Err(ScenarioError::invalid(
                    scenario,
                    "assistant_text.pattern must be non-empty",
                ));
            }
            if let Err(error) = regex::Regex::new(pattern) {
                return Err(ScenarioError::invalid(
                    scenario,
                    format!("assistant_text regex does not compile: {error}"),
                ));
            }
        }
        if self
            .compaction
            .as_ref()
            .and_then(|compaction| compaction.summary_contains.as_ref())
            .is_some_and(String::is_empty)
        {
            return Err(ScenarioError::invalid(
                scenario,
                "compaction.summary_contains must be a non-empty substring",
            ));
        }
        Ok(())
    }
}

impl Scenario {
    /// Schema checks that parsing alone cannot express. Every
    /// error names the scenario id.
    pub fn validate(&self) -> Result<(), ScenarioError> {
        if self.version != SCENARIO_VERSION {
            return Err(ScenarioError::invalid(
                &self.id,
                format!(
                    "unsupported scenario version {} (expected {SCENARIO_VERSION})",
                    self.version
                ),
            ));
        }
        if self.id.trim().is_empty() {
            return Err(ScenarioError::invalid(
                &self.id,
                "scenario id must not be empty",
            ));
        }
        if self.steps.is_empty() {
            return Err(ScenarioError::invalid(
                &self.id,
                "scenario must record at least one model step",
            ));
        }
        if self.context.fence_token < 0 {
            return Err(ScenarioError::invalid(
                &self.id,
                "fence_token must be >= 0 (0 or absent normalizes to 1)",
            ));
        }
        for push in &self.steer_pushes {
            if push.on_step == 0 {
                return Err(ScenarioError::invalid(
                    &self.id,
                    "steer_pushes.on_step is 1-based and must be >= 1",
                ));
            }
        }
        let mut tool_names = BTreeSet::new();
        for tool in &self.tools {
            if !tool_names.insert(tool.name.clone()) {
                return Err(ScenarioError::invalid(
                    &self.id,
                    format!("duplicate scripted tool {:?}", tool.name),
                ));
            }
        }
        let mut def_names = BTreeSet::new();
        for def in &self.tool_defs {
            if !def_names.insert(def.name.clone()) {
                return Err(ScenarioError::invalid(
                    &self.id,
                    format!("duplicate tool_def {:?}", def.name),
                ));
            }
        }
        self.expect.validate_text_checks(&self.id)?;
        if self.expect.is_empty() {
            return Err(ScenarioError::invalid(
                &self.id,
                "scenario must declare at least one expectation",
            ));
        }
        Ok(())
    }
}

/// Parse and validate one scenario from JSON text. `source`
/// names the fixture (usually its path) in parse errors.
pub fn parse_scenario(source: &str, json: &str) -> Result<Scenario, ScenarioError> {
    let scenario: Scenario = serde_json::from_str(json).map_err(|error| ScenarioError::Parse {
        source_path: source.to_string(),
        message: error.to_string(),
    })?;
    scenario.validate()?;
    Ok(scenario)
}

/// Read, parse, and validate one scenario file.
pub fn load_scenario(path: &Path) -> Result<Scenario, ScenarioError> {
    let text = std::fs::read_to_string(path).map_err(|error| ScenarioError::Io {
        path: path.display().to_string(),
        message: error.to_string(),
    })?;
    parse_scenario(&path.display().to_string(), &text)
}

/// Load every `*.json` scenario in `dir`, sorted by path so
/// suite order (and therefore report order) is stable.
pub fn load_scenarios(dir: &Path) -> Result<Vec<Scenario>, ScenarioError> {
    let read_dir = std::fs::read_dir(dir).map_err(|error| ScenarioError::Io {
        path: dir.display().to_string(),
        message: error.to_string(),
    })?;
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in read_dir {
        let entry = entry.map_err(|error| ScenarioError::Io {
            path: dir.display().to_string(),
            message: error.to_string(),
        })?;
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "json") {
            paths.push(path);
        }
    }
    paths.sort();
    if paths.is_empty() {
        return Err(ScenarioError::invalid(
            &dir.display().to_string(),
            "scenario directory contains no .json fixtures",
        ));
    }
    let mut scenarios = Vec::with_capacity(paths.len());
    let mut seen_ids = BTreeSet::new();
    for path in &paths {
        let scenario = load_scenario(path)?;
        if !seen_ids.insert(scenario.id.clone()) {
            return Err(ScenarioError::invalid(
                &scenario.id,
                format!("duplicate scenario id in {}", path.display()),
            ));
        }
        scenarios.push(scenario);
    }
    Ok(scenarios)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One step's outcome in replayable form (`AgentError` is not
/// cloneable, so transport/cancelled steps keep their payload).
#[derive(Debug, Clone)]
enum RecordedStep {
    Outcome(Box<AgentOutcome>),
    Transport(String),
    Cancelled,
}

impl RecordedStep {
    fn from_outcome(outcome: &StepOutcome) -> Self {
        match outcome {
            StepOutcome::Text { text, usage } => {
                Self::Outcome(Box::new(AgentOutcome::succeeded(text.clone(), *usage)))
            }
            StepOutcome::ToolCalls { calls, usage } => {
                Self::Outcome(Box::new(AgentOutcome::tool_calls(calls.clone(), *usage)))
            }
            StepOutcome::Failed { failure, usage } => {
                let mut recorded = AgentOutcome::failed(*failure);
                // The executor sums usage before classifying a
                // failed step, so recorded usage rides along.
                recorded.usage = *usage;
                Self::Outcome(Box::new(recorded))
            }
            StepOutcome::Waiting { waiting, usage } => {
                Self::Outcome(Box::new(AgentOutcome::waiting(waiting.clone(), *usage)))
            }
            StepOutcome::TransportError { message } => Self::Transport(message.clone()),
            StepOutcome::Cancelled => Self::Cancelled,
        }
    }
}

/// What one replayed model step saw: the history it was handed
/// (post-compaction when compaction ran), the steered texts
/// drained for it, and the tool exchange accumulated before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedStep {
    pub history: Vec<HistoryMessage>,
    pub steered_messages: Vec<String>,
    pub tool_exchange: Vec<ToolExchange>,
}

/// The recorded-fixture model double: an [`Agent`] that replays
/// a scenario's recorded steps in order and captures every
/// request. It fails loudly on fixture exhaustion (an
/// `Unknown` provider failure plus the [`Self::exhausted`]
/// flag, which the scorer turns into a failed check) instead
/// of silently falling back to a canned success.
pub struct RecordedAgent {
    steps: Mutex<VecDeque<RecordedStep>>,
    steer_pushes: Vec<(usize, SteerQueue, String)>,
    captured: Arc<Mutex<Vec<CapturedStep>>>,
    calls: Arc<AtomicUsize>,
    exhausted: Arc<AtomicBool>,
}

impl RecordedAgent {
    /// Replay `steps` in order; `steer_pushes` (with the turn's
    /// shared `steer_queue`) fire inside the named 1-based call,
    /// like an owner message arriving mid-step.
    pub fn new(
        steps: &[ScriptedStep],
        steer_pushes: &[SteerPush],
        steer_queue: SteerQueue,
    ) -> Self {
        Self {
            steps: Mutex::new(
                steps
                    .iter()
                    .map(|step| RecordedStep::from_outcome(&step.outcome))
                    .collect(),
            ),
            steer_pushes: steer_pushes
                .iter()
                .map(|push| (push.on_step, steer_queue.clone(), push.text.clone()))
                .collect(),
            captured: Arc::new(Mutex::new(Vec::new())),
            calls: Arc::new(AtomicUsize::new(0)),
            exhausted: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Every captured request, in step order.
    pub fn captured_steps(&self) -> Vec<CapturedStep> {
        lock(&self.captured).clone()
    }

    /// Number of `run_turn` calls taken so far.
    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Whether the executor ever asked for a step the fixture
    /// did not record.
    pub fn exhausted(&self) -> bool {
        self.exhausted.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Agent for RecordedAgent {
    async fn run_turn(&self, request: nod_ports::TurnRequest) -> Result<AgentOutcome, AgentError> {
        let call_number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        lock(&self.captured).push(CapturedStep {
            history: request.history.clone(),
            steered_messages: request
                .steered_messages
                .iter()
                .map(|message| message.text.clone())
                .collect(),
            tool_exchange: request.tool_exchange.clone(),
        });
        for (number, queue, text) in &self.steer_pushes {
            if *number == call_number {
                queue.push(text.clone());
            }
        }
        match lock(&self.steps).pop_front() {
            Some(RecordedStep::Outcome(outcome)) => Ok(*outcome),
            Some(RecordedStep::Transport(message)) => Err(AgentError::Transport(message)),
            Some(RecordedStep::Cancelled) => Err(AgentError::Cancelled),
            None => {
                self.exhausted.store(true, Ordering::SeqCst);
                Err(AgentError::Provider(ModelFailure::simple(
                    nod_ports::ModelFailureKind::Unknown,
                )))
            }
        }
    }
}

/// Fixture-driven [`ToolRegistry`]: tool name to canned
/// dispatch, recording every dispatched call name in order.
/// Unscripted tools fail closed (unavailable), exactly like
/// the executor test doubles this shape is promoted from.
pub struct ScriptedRegistry {
    dispatches: BTreeMap<String, ToolDispatch>,
    calls: Arc<Mutex<Vec<String>>>,
}

impl ScriptedRegistry {
    pub fn from_scenario(scenario: &Scenario) -> Self {
        Self {
            dispatches: scenario
                .tools
                .iter()
                .map(|tool| (tool.name.clone(), tool.outcome.to_dispatch()))
                .collect(),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Dispatched tool names, in dispatch order.
    pub fn calls(&self) -> Vec<String> {
        lock(&self.calls).clone()
    }
}

#[async_trait]
impl ToolRegistry for ScriptedRegistry {
    async fn dispatch(&self, call: &ToolCall, _ctx: &ToolDispatchContext) -> ToolDispatch {
        lock(&self.calls).push(call.name.clone());
        self.dispatches
            .get(&call.name)
            .cloned()
            .unwrap_or_else(|| ToolDispatch::unavailable(&call.name))
    }
}

/// Scripted [`Summarizer`] that records the message texts of
/// every summarization request it receives.
pub struct RecordedSummarizer {
    script: ScriptedSummarizer,
    calls: Arc<Mutex<Vec<Vec<String>>>>,
}

impl RecordedSummarizer {
    pub fn new(script: ScriptedSummarizer) -> Self {
        Self {
            script,
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Message texts seen per summarization call, in order.
    pub fn calls(&self) -> Vec<Vec<String>> {
        lock(&self.calls).clone()
    }

    pub fn call_count(&self) -> usize {
        lock(&self.calls).len()
    }
}

#[async_trait]
impl Summarizer for RecordedSummarizer {
    async fn summarize(
        &self,
        request: SummarizeRequest,
        _cancel: CancellationToken,
    ) -> Result<String, ModelFailure> {
        lock(&self.calls).push(
            request
                .messages
                .iter()
                .map(|message| message.text.clone())
                .collect(),
        );
        match &self.script {
            ScriptedSummarizer::Returns { summary } => Ok(summary.clone()),
            ScriptedSummarizer::Fails { failure } => Err(*failure),
        }
    }
}

impl ScenarioContext {
    /// The executor context for one replay. Turn/thread/session
    /// ids are fixed constants and a zero fence token normalizes
    /// to 1, so recordings carry no run-specific values.
    fn to_turn_context(&self) -> TurnContext {
        TurnContext {
            scheduled_run: false,
            proactive: false,
            turn_id: Uuid::from_u128(1),
            thread_id: Uuid::from_u128(2),
            session_id: Uuid::from_u128(3),
            fence_token: if self.fence_token > 0 {
                self.fence_token
            } else {
                1
            },
            history: self.history.clone(),
            user_text: self.user_text.clone(),
            system_prompt: self.system_prompt.clone(),
            session_entries: self.session_entries.clone(),
            context_window: self.context_window,
            owner_message_count: self.owner_message_count,
            retry_count: self.retry_count,
            restricted: false,
        }
    }
}

/// Everything one replay produced: the executor's settle plan
/// plus the captured model-facing trace the scorer checks.
#[derive(Debug, Clone)]
pub struct RunObservation {
    pub plan: SettlePlan,
    pub steps: Vec<CapturedStep>,
    pub dispatched_tools: Vec<String>,
    pub events: Vec<ToolLoopEvent>,
    pub summarizer_calls: usize,
    /// True when the executor asked for more steps than the
    /// fixture recorded (the scorer fails the scenario on it).
    pub fixture_exhausted: bool,
}

/// Replay one scenario through the real turn executor
/// in-process and return what happened. No database, no
/// network, no live model: the recorded agent, scripted
/// registry, and scripted summarizer are the only world.
pub async fn run_scenario(scenario: &Scenario) -> Result<RunObservation, ScenarioError> {
    scenario.validate()?;
    let steer_queue = SteerQueue::new();
    let agent = RecordedAgent::new(&scenario.steps, &scenario.steer_pushes, steer_queue.clone());
    let registry = ScriptedRegistry::from_scenario(scenario);
    let summarizer = scenario
        .summarizer
        .as_ref()
        .map(|script| RecordedSummarizer::new(script.clone()));
    let events: Arc<Mutex<Vec<ToolLoopEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let event_sink = events.clone();
    let on_event = move |event: ToolLoopEvent| lock(&event_sink).push(event);
    let context = scenario.context.to_turn_context();
    let executor = TurnExecutor::new(SCENARIO_WALL_CLOCK);
    let cancel = CancellationToken::new();
    let plan = match &summarizer {
        Some(summarizer) => {
            executor
                .execute_with_tools_steering_and_compaction(
                    &agent,
                    &registry,
                    &context,
                    cancel,
                    None,
                    &scenario.tool_defs,
                    scenario.context.delegate_child,
                    Some(&on_event),
                    None,
                    steer_queue,
                    summarizer,
                    None,
                )
                .await
        }
        None => {
            executor
                .execute_with_tools_and_steering(
                    &agent,
                    &registry,
                    &context,
                    cancel,
                    None,
                    &scenario.tool_defs,
                    scenario.context.delegate_child,
                    Some(&on_event),
                    None,
                    steer_queue,
                )
                .await
        }
    };
    Ok(RunObservation {
        fixture_exhausted: agent.exhausted(),
        summarizer_calls: summarizer.map_or(0, |summarizer| summarizer.call_count()),
        dispatched_tools: registry.calls(),
        steps: agent.captured_steps(),
        events: lock(&events).clone(),
        plan,
    })
}

/// Wire spelling of a settle status, as recorded in scenario
/// expectations.
pub fn settle_name(status: SettleStatus) -> &'static str {
    match status {
        SettleStatus::Succeeded => "succeeded",
        SettleStatus::Failed => "failed",
        SettleStatus::Cancelled => "cancelled",
        SettleStatus::Interrupted => "interrupted",
        SettleStatus::Retry => "retry",
        SettleStatus::Waiting => "waiting",
    }
}

/// One named assertion outcome. `detail` always states the
/// expected and actual values on failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

impl CheckResult {
    fn pass(name: &str, detail: impl Into<String>) -> Self {
        Self {
            name: name.to_string(),
            passed: true,
            detail: detail.into(),
        }
    }

    fn fail(name: &str, detail: impl Into<String>) -> Self {
        Self {
            name: name.to_string(),
            passed: false,
            detail: detail.into(),
        }
    }
}

/// Per-scenario verdict: passed exactly when every check (and
/// the fixture-exhaustion guard) passed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScenarioReport {
    pub id: String,
    pub passed: bool,
    pub checks: Vec<CheckResult>,
}

/// A whole suite run, in input (loaded) order. Carries no
/// timestamps or run-specific ids, so the JSON report is
/// byte-identical across repeated runs of the same fixtures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuiteReport {
    pub total: usize,
    pub passed: usize,
    pub failed: usize,
    pub results: Vec<ScenarioReport>,
}

impl SuiteReport {
    pub fn new(results: Vec<ScenarioReport>) -> Self {
        let passed = results.iter().filter(|result| result.passed).count();
        let total = results.len();
        Self {
            total,
            passed,
            failed: total - passed,
            results,
        }
    }

    pub fn all_passed(&self) -> bool {
        self.failed == 0
    }
}

/// Process exit code for a finished suite: [`EXIT_PASS`] when
/// all passed, [`EXIT_FAIL`] otherwise. Load/parse errors never
/// reach a report; callers map those to [`EXIT_ERROR`].
pub fn exit_code(report: &SuiteReport) -> i32 {
    if report.all_passed() {
        EXIT_PASS
    } else {
        EXIT_FAIL
    }
}

/// Serialize a suite report as pretty JSON (stable field order,
/// no timestamps: repeated runs produce identical bytes).
pub fn suite_report_json(report: &SuiteReport) -> Result<String, ScenarioError> {
    serde_json::to_string_pretty(report).map_err(|error| ScenarioError::Parse {
        source_path: "suite report".to_string(),
        message: error.to_string(),
    })
}

// ---------------------------------------------------------------------
// Recorded-harness CLI surface (desktop/packaging/evals row E7).
// The `nod-evals` binary (`src/bin/nod-evals.rs`) exposes ONLY
// the recorded surface: `run`, `report`, `markdown`. Upstream's
// live commands (doctor/models/refs/compare/gate/merge/runs/
// tiers/judge/…) stay E2–E6 SEAM-EXTERNAL owner-run surface and
// are refused by name — never stub-run against a live model.
// Hard rule preserved from docs/evals.md: recorded output never
// implies a live result, so every rendering carries that line.
// ---------------------------------------------------------------------

/// Live-tier command names the recorded CLI refuses by name
/// (upstream E2–E6 surface: doctor-with-fix, tiers, judge,
/// gate statistics, LongMemEval/WhisperBench runners).
pub const LIVE_EVAL_COMMANDS: &[&str] = &[
    "doctor",
    "models",
    "refs",
    "compare",
    "gate",
    "merge",
    "runs",
    "proactivity-report",
    "tiers",
    "tier",
    "judge",
    "live",
    "canary",
    "pr",
    "full",
    "release",
];

/// Refusal text for a live-tier command name, or `None` when
/// the name is not a refused live command. The message names
/// the seam so an operator never mistakes refusal for a stub.
pub fn refused_live_command(name: &str) -> Option<String> {
    if LIVE_EVAL_COMMANDS.contains(&name) {
        Some(format!(
            "'{name}' is part of the owner-run live eval surface (E2-E6, \
             SEAM-EXTERNAL) and is not implemented in the recorded harness; \
             recorded output never implies a live result"
        ))
    } else {
        None
    }
}

fn html_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

/// CI-summary markdown rendering of a saved suite report (E7
/// `markdown` command): totals, one row per scenario, and the
/// failed checks inline. Deterministic: input order, no
/// timestamps.
pub fn render_report_markdown(report: &SuiteReport) -> String {
    let mut out = String::new();
    out.push_str("# Nod recorded evals\n\n");
    out.push_str(&format!(
        "{} passed, {} failed, {} total.\n\n",
        report.passed, report.failed, report.total
    ));
    out.push_str(
        "Recorded harness output — not a live-model result. \
         Live-model evals are owner-run only (E2-E6).\n\n",
    );
    out.push_str("| Scenario | Result | Failed checks |\n");
    out.push_str("|---|---|---|\n");
    for result in &report.results {
        let verdict = if result.passed { "PASS" } else { "FAIL" };
        let failed: Vec<String> = result
            .checks
            .iter()
            .filter(|check| !check.passed)
            .map(|check| format!("{}: {}", check.name, check.detail))
            .collect();
        out.push_str(&format!(
            "| {} | {} | {} |\n",
            result.id,
            verdict,
            failed.join("; ").replace('|', "\\|")
        ));
    }
    out
}

/// Self-contained HTML rendering of a saved suite report (E7
/// `report` command): one file, inline SVG bars, no external
/// scripts or stylesheets. Scenario ids and check details are
/// HTML-escaped (fixtures are authored data, not trusted HTML).
pub fn render_report_html(report: &SuiteReport) -> String {
    let total = report.total.max(1) as f64;
    let pass_pct = (report.passed as f64 / total * 100.0).round();
    let fail_pct = (report.failed as f64 / total * 100.0).round();
    let mut rows = String::new();
    for result in &report.results {
        let verdict = if result.passed { "PASS" } else { "FAIL" };
        let verdict_class = if result.passed { "pass" } else { "fail" };
        let mut failed_items = String::new();
        for check in result.checks.iter().filter(|check| !check.passed) {
            failed_items.push_str(&format!(
                "<li><code>{}</code>: {}</li>",
                html_escape(&check.name),
                html_escape(&check.detail)
            ));
        }
        let failed_block = if failed_items.is_empty() {
            String::new()
        } else {
            format!("<ul>{failed_items}</ul>")
        };
        rows.push_str(&format!(
            "<tr><td><code>{}</code></td><td class=\"{}\">{}</td><td>{}</td></tr>\n",
            html_escape(&result.id),
            verdict_class,
            verdict,
            failed_block
        ));
    }
    format!(
        "<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <title>Nod recorded evals</title>\n\
         <style>body{{font-family:system-ui,sans-serif;margin:2rem}}\
         .pass{{color:#1a7f37}}.fail{{color:#cf222e}}\
         table{{border-collapse:collapse}}td,th{{border:1px solid #d0d7de;padding:.35rem .6rem}}</style>\n\
         </head>\n<body>\n<h1>Nod recorded evals</h1>\n\
         <p>{passed} passed, {failed} failed, {total} total.</p>\n\
         <p>Recorded harness output — not a live-model result. \
         Live-model evals are owner-run only (E2-E6).</p>\n\
         <svg width=\"480\" height=\"24\" role=\"img\" aria-label=\"pass and fail counts\">\n\
         <rect x=\"0\" y=\"4\" width=\"{pass_w}\" height=\"16\" fill=\"#1a7f37\"/>\n\
         <rect x=\"{pass_w}\" y=\"4\" width=\"{fail_w}\" height=\"16\" fill=\"#cf222e\"/>\n\
         </svg>\n\
         <p>Passed {pass_pct}% · Failed {fail_pct}%</p>\n\
         <table>\n<thead><tr><th>Scenario</th><th>Result</th><th>Failed checks</th></tr></thead>\n\
         <tbody>\n{rows}</tbody>\n</table>\n</body>\n</html>\n",
        passed = report.passed,
        failed = report.failed,
        total = report.total,
        pass_w = pass_pct * 4.8,
        fail_w = fail_pct * 4.8,
        pass_pct = pass_pct,
        fail_pct = fail_pct,
        rows = rows,
    )
}

fn expect_eq<T: PartialEq + std::fmt::Debug>(
    checks: &mut Vec<CheckResult>,
    name: &str,
    expected: &T,
    actual: &T,
    pass_detail: String,
) {
    if expected == actual {
        checks.push(CheckResult::pass(name, pass_detail));
    } else {
        checks.push(CheckResult::fail(
            name,
            format!("expected {expected:?}, got {actual:?}"),
        ));
    }
}

fn check_assistant_text(
    checks: &mut Vec<CheckResult>,
    expectation: &TextExpectation,
    actual: Option<&str>,
) {
    let name = "assistant_text";
    let Some(actual) = actual else {
        checks.push(CheckResult::fail(
            name,
            format!("expected assistant text ({expectation:?}), got none"),
        ));
        return;
    };
    let (matched, expected_desc) = match expectation {
        TextExpectation::Exact { text } => (actual == text, format!("exact {text:?}")),
        TextExpectation::Contains { text } => (
            actual.contains(text.as_str()),
            format!("containing {text:?}"),
        ),
        TextExpectation::Regex { pattern } => match regex::Regex::new(pattern) {
            Ok(compiled) => (compiled.is_match(actual), format!("matching /{pattern}/")),
            Err(error) => {
                checks.push(CheckResult::fail(
                    name,
                    format!("regex /{pattern}/ does not compile: {error}"),
                ));
                return;
            }
        },
    };
    if matched {
        checks.push(CheckResult::pass(
            name,
            format!("assistant text {expected_desc}"),
        ));
    } else {
        checks.push(CheckResult::fail(
            name,
            format!("expected assistant text {expected_desc}, got {actual:?}"),
        ));
    }
}

fn compaction_summaries(observation: &RunObservation) -> Vec<String> {
    observation
        .plan
        .session_entries_appended
        .iter()
        .filter_map(|entry| match &entry.kind {
            SessionEntryKind::Compaction { summary, .. } => Some(summary.clone()),
            _ => None,
        })
        .collect()
}

/// Score one replay against its scenario's expectations. Every
/// present expectation becomes one named check (usage fields
/// become one check each); fixture exhaustion always fails the
/// scenario when it happened, even if every recorded
/// expectation matches.
pub fn score_scenario(scenario: &Scenario, observation: &RunObservation) -> ScenarioReport {
    let expect = &scenario.expect;
    let plan = &observation.plan;
    let mut checks: Vec<CheckResult> = Vec::new();

    if let Some(expected) = &expect.settle {
        let actual = settle_name(plan.status);
        if expected.as_str() == actual {
            checks.push(CheckResult::pass(
                "settle",
                format!("settle is \"{actual}\""),
            ));
        } else {
            checks.push(CheckResult::fail(
                "settle",
                format!("expected settle \"{expected}\", got \"{actual}\""),
            ));
        }
    }
    if let Some(expectation) = &expect.assistant_text {
        check_assistant_text(&mut checks, expectation, plan.assistant_text.as_deref());
    }
    if let Some(expected) = &expect.failure_kind {
        let actual = plan
            .failure
            .map(|failure| failure.kind.as_str().to_string());
        if actual.as_deref() == Some(expected.as_str()) {
            checks.push(CheckResult::pass(
                "failure_kind",
                format!("failure kind is \"{expected}\""),
            ));
        } else {
            checks.push(CheckResult::fail(
                "failure_kind",
                format!(
                    "expected failure kind \"{expected}\", got {}",
                    actual
                        .as_deref()
                        .map(|kind| format!("\"{kind}\""))
                        .unwrap_or_else(|| "none".to_string())
                ),
            ));
        }
    }
    if let Some(expected) = &expect.waiting_reason {
        let actual = plan
            .waiting
            .as_ref()
            .map(|waiting| waiting.reason.as_str().to_string());
        let matched = actual.as_deref() == Some(expected.as_str());
        if matched {
            checks.push(CheckResult::pass(
                "waiting_reason",
                format!("waiting reason is \"{expected}\""),
            ));
        } else {
            checks.push(CheckResult::fail(
                "waiting_reason",
                format!(
                    "expected waiting reason \"{expected}\", got {}",
                    actual
                        .as_deref()
                        .map(|reason| format!("\"{reason}\""))
                        .unwrap_or_else(|| "none".to_string())
                ),
            ));
        }
    }
    if let Some(expected) = &expect.tool_calls {
        expect_eq(
            &mut checks,
            "tool_calls",
            expected,
            &observation.dispatched_tools,
            format!("dispatched tools {:?}", observation.dispatched_tools),
        );
    }
    if let Some(expected) = expect.model_steps {
        expect_eq(
            &mut checks,
            "model_steps",
            &expected,
            &observation.steps.len(),
            format!("{} model step(s)", observation.steps.len()),
        );
    }
    if let Some(expected) = &expect.steered_seen {
        let actual: Vec<String> = observation
            .steps
            .iter()
            .flat_map(|step| step.steered_messages.iter().cloned())
            .collect();
        expect_eq(
            &mut checks,
            "steered_seen",
            expected,
            &actual,
            "steered messages match".to_string(),
        );
    }
    if let Some(usage) = &expect.usage {
        if let Some(expected) = usage.input_tokens {
            let actual = plan.usage.and_then(|usage| usage.input_tokens);
            let name = "usage.input_tokens";
            if actual == Some(expected) {
                checks.push(CheckResult::pass(
                    name,
                    format!("input_tokens is {expected}"),
                ));
            } else {
                checks.push(CheckResult::fail(
                    name,
                    format!("expected input_tokens {expected}, got {actual:?}"),
                ));
            }
        }
        if let Some(expected) = usage.output_tokens {
            let actual = plan.usage.and_then(|usage| usage.output_tokens);
            let name = "usage.output_tokens";
            if actual == Some(expected) {
                checks.push(CheckResult::pass(
                    name,
                    format!("output_tokens is {expected}"),
                ));
            } else {
                checks.push(CheckResult::fail(
                    name,
                    format!("expected output_tokens {expected}, got {actual:?}"),
                ));
            }
        }
    }
    if let Some(expected) = expect.ran_non_read_tool {
        expect_eq(
            &mut checks,
            "ran_non_read_tool",
            &expected,
            &plan.ran_non_read_tool,
            format!("ran_non_read_tool is {}", plan.ran_non_read_tool),
        );
    }
    if let Some(compaction) = &expect.compaction {
        if let Some(expected) = compaction.entries_appended {
            expect_eq(
                &mut checks,
                "compaction_entries",
                &expected,
                &plan.session_entries_appended.len(),
                format!(
                    "{} session entr(ies) appended",
                    plan.session_entries_appended.len()
                ),
            );
        }
        if let Some(needle) = &compaction.summary_contains {
            let summaries = compaction_summaries(observation);
            if summaries
                .iter()
                .any(|summary| summary.contains(needle.as_str()))
            {
                checks.push(CheckResult::pass(
                    "compaction_summary",
                    format!("a compaction summary contains {needle:?}"),
                ));
            } else {
                checks.push(CheckResult::fail(
                    "compaction_summary",
                    format!(
                        "expected a compaction summary containing {needle:?}, got {summaries:?}"
                    ),
                ));
            }
        }
    }
    if expect.history_contains.is_some() || expect.history_not_contains.is_some() {
        match observation.steps.last() {
            Some(last) => {
                if let Some(needles) = &expect.history_contains {
                    for needle in needles {
                        let name = "history_contains";
                        if last
                            .history
                            .iter()
                            .any(|m| m.text.contains(needle.as_str()))
                        {
                            checks.push(CheckResult::pass(
                                name,
                                format!("last-step history contains {needle:?}"),
                            ));
                        } else {
                            checks.push(CheckResult::fail(
                                name,
                                format!("expected last-step history to contain {needle:?}"),
                            ));
                        }
                    }
                }
                if let Some(needles) = &expect.history_not_contains {
                    for needle in needles {
                        let name = "history_not_contains";
                        if last
                            .history
                            .iter()
                            .any(|m| m.text.contains(needle.as_str()))
                        {
                            checks.push(CheckResult::fail(
                                name,
                                format!("expected last-step history to omit {needle:?}"),
                            ));
                        } else {
                            checks.push(CheckResult::pass(
                                name,
                                format!("last-step history omits {needle:?}"),
                            ));
                        }
                    }
                }
            }
            None => {
                checks.push(CheckResult::fail(
                    "history_contains",
                    "expected a captured model step, got none",
                ));
            }
        }
    }
    if let Some(needles) = &expect.tool_results_seen {
        let results: Vec<String> = observation
            .steps
            .iter()
            .flat_map(|step| step.tool_exchange.iter())
            .flat_map(|exchange| match exchange {
                ToolExchange::Results(results) => {
                    results.iter().map(|r| r.content.clone()).collect()
                }
                ToolExchange::AssistantCalls(_) => Vec::new(),
            })
            .collect();
        for needle in needles {
            let name = "tool_results_seen";
            if results
                .iter()
                .any(|content| content.contains(needle.as_str()))
            {
                checks.push(CheckResult::pass(
                    name,
                    format!("a tool result contains {needle:?}"),
                ));
            } else {
                checks.push(CheckResult::fail(
                    name,
                    format!("expected a tool result containing {needle:?}, got {results:?}"),
                ));
            }
        }
    }
    if let Some(expected) = expect.summarizer_calls {
        expect_eq(
            &mut checks,
            "summarizer_calls",
            &expected,
            &observation.summarizer_calls,
            format!("{} summarizer call(s)", observation.summarizer_calls),
        );
    }
    if observation.fixture_exhausted {
        checks.push(CheckResult::fail(
            "fixture_exhausted",
            "executor asked for more model steps than the fixture recorded".to_string(),
        ));
    }

    ScenarioReport {
        id: scenario.id.clone(),
        passed: checks.iter().all(|check| check.passed),
        checks,
    }
}

/// Replay and score one scenario.
pub async fn evaluate_scenario(scenario: &Scenario) -> Result<ScenarioReport, ScenarioError> {
    let observation = run_scenario(scenario).await?;
    Ok(score_scenario(scenario, &observation))
}

/// Replay and score every scenario, in input order. A scenario
/// that fails validation becomes a failed report (one `error`
/// check) so one bad fixture does not abort the suite; parse
/// errors are the loader's job and stay `Err` there.
pub async fn run_suite(scenarios: &[Scenario]) -> SuiteReport {
    let mut results = Vec::with_capacity(scenarios.len());
    for scenario in scenarios {
        match evaluate_scenario(scenario).await {
            Ok(report) => results.push(report),
            Err(error) => results.push(ScenarioReport {
                id: scenario.id.clone(),
                passed: false,
                checks: vec![CheckResult::fail("error", error.to_string())],
            }),
        }
    }
    SuiteReport::new(results)
}

/// Load every scenario in `dir` and run the suite. Load and
/// parse failures return `Err` (callers map them to
/// [`EXIT_ERROR`]); scenario failures land in the report.
pub async fn load_and_run_suite(dir: &Path) -> Result<SuiteReport, ScenarioError> {
    let scenarios = load_scenarios(dir)?;
    Ok(run_suite(&scenarios).await)
}

#[cfg(test)]
mod tests {
    use nod_ports::agent::{ModelFailureKind, SessionMessage};

    use super::*;

    fn tool_call(id: &str, name: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: serde_json::json!({}),
        }
    }

    fn schema_def(name: &str, read_only: bool) -> ToolDef {
        let mut def = ToolDef::new(name, "test tool");
        def.read_only = read_only;
        def.parameters = serde_json::json!({
            "type": "object",
            "properties": {"action": {"type": "string"}},
            "required": ["action"]
        });
        def
    }

    fn base_scenario(id: &str) -> Scenario {
        Scenario {
            version: SCENARIO_VERSION,
            id: id.to_string(),
            description: String::new(),
            context: ScenarioContext {
                user_text: "hello".to_string(),
                owner_message_count: 1,
                ..ScenarioContext::default()
            },
            tool_defs: Vec::new(),
            tools: Vec::new(),
            steps: Vec::new(),
            steer_pushes: Vec::new(),
            summarizer: None,
            expect: Expectation::default(),
        }
    }

    fn text_step(text: &str) -> ScriptedStep {
        ScriptedStep {
            outcome: StepOutcome::Text {
                text: text.to_string(),
                usage: None,
            },
        }
    }

    fn failed_step(kind: ModelFailureKind, status: Option<u16>) -> ScriptedStep {
        ScriptedStep {
            outcome: StepOutcome::Failed {
                failure: ModelFailure::new(kind, status),
                usage: None,
            },
        }
    }

    fn simple_scenario() -> Scenario {
        let mut scenario = base_scenario("simple");
        scenario.steps = vec![text_step("Hello!")];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            assistant_text: Some(TextExpectation::Exact {
                text: "Hello!".to_string(),
            }),
            model_steps: Some(1),
            ..Expectation::default()
        };
        scenario
    }

    fn approval_scenario() -> Scenario {
        let mut scenario = base_scenario("approval-gate");
        scenario.tool_defs = vec![schema_def("apps", false)];
        scenario.tools = vec![ScriptedTool {
            name: "apps".to_string(),
            outcome: ScriptedDispatch::AppConfirmation,
        }];
        let mut call = tool_call("c1", "apps");
        call.arguments = serde_json::json!({ "action": "send" });
        scenario.steps = vec![ScriptedStep {
            outcome: StepOutcome::ToolCalls {
                calls: vec![call],
                usage: None,
            },
        }];
        scenario.expect = Expectation {
            settle: Some("waiting".to_string()),
            waiting_reason: Some("approval".to_string()),
            tool_calls: Some(vec!["apps".to_string()]),
            model_steps: Some(1),
            ..Expectation::default()
        };
        scenario
    }

    fn check_named<'a>(report: &'a ScenarioReport, name: &str) -> &'a CheckResult {
        report
            .checks
            .iter()
            .find(|check| check.name == name)
            .unwrap_or_else(|| panic!("no check named {name} in {report:?}"))
    }

    #[test]
    fn schema_validation_names_the_scenario() {
        let ok = parse_scenario(
            "fixture",
            r#"{"version":1,"id":"ok","steps":[{"outcome":{"kind":"text","text":"hi"}}],"expect":{"settle":"succeeded"}}"#,
        )
        .expect("valid scenario parses");
        assert_eq!(ok.id, "ok");
        assert_eq!(ok.steps.len(), 1);

        let wrong_version = parse_scenario(
            "fixture",
            r#"{"version":2,"id":"bad-version","steps":[{"outcome":{"kind":"text","text":"hi"}}]}"#,
        )
        .expect_err("unknown version rejected");
        assert!(
            matches!(
                &wrong_version,
                ScenarioError::Invalid { scenario_id, .. } if scenario_id == "bad-version"
            ),
            "{wrong_version:?}"
        );
        assert!(wrong_version.to_string().contains("version"));

        let malformed = parse_scenario("fixture.json", "{").expect_err("malformed JSON rejected");
        assert!(
            matches!(&malformed, ScenarioError::Parse { source_path, .. } if source_path == "fixture.json"),
            "{malformed:?}"
        );

        let no_steps = parse_scenario("fixture", r#"{"version":1,"id":"empty","steps":[]}"#)
            .expect_err("scenario without steps rejected");
        assert!(no_steps.to_string().contains("empty"), "{no_steps}");

        let mut duplicate = base_scenario("dup-tools");
        duplicate.steps = vec![text_step("hi")];
        let tool = ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "fact".to_string(),
            },
        };
        duplicate.tools = vec![tool.clone(), tool];
        let error = duplicate.validate().expect_err("duplicate tools rejected");
        assert!(error.to_string().contains("dup-tools"), "{error}");
        assert!(error.to_string().contains("memory"), "{error}");
    }

    #[tokio::test]
    async fn simple_reply_settles_succeeded_with_exact_text() {
        let scenario = simple_scenario();
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Succeeded);
        assert_eq!(observation.plan.assistant_text.as_deref(), Some("Hello!"));
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
        assert!(report.checks.iter().all(|check| check.passed));
    }

    #[tokio::test]
    async fn scorer_text_modes_and_mismatch_detail() {
        let mut scenario = base_scenario("text-answer");
        scenario.steps = vec![text_step("Answer is 42.")];
        scenario.expect.assistant_text = Some(TextExpectation::Contains {
            text: "42".to_string(),
        });
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert!(check_named(&score_scenario(&scenario, &observation), "assistant_text").passed);

        scenario.expect.assistant_text = Some(TextExpectation::Regex {
            pattern: r"^Answer is [0-9]+\.$".to_string(),
        });
        assert!(score_scenario(&scenario, &observation).passed);

        scenario.expect.assistant_text = Some(TextExpectation::Exact {
            text: "Answer is 41.".to_string(),
        });
        let report = score_scenario(&scenario, &observation);
        assert!(!report.passed);
        let detail = &check_named(&report, "assistant_text").detail;
        assert!(detail.contains("41"), "{detail}");
        assert!(detail.contains("42"), "{detail}");
    }

    #[tokio::test]
    async fn tool_loop_feeds_result_to_next_step() {
        let mut scenario = base_scenario("tool-loop");
        scenario.tool_defs = vec![schema_def("memory", true)];
        scenario.tools = vec![ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "found fact".to_string(),
            },
        }];
        let mut call = tool_call("c1", "memory");
        call.arguments = serde_json::json!({ "action": "find" });
        scenario.steps = vec![
            ScriptedStep {
                outcome: StepOutcome::ToolCalls {
                    calls: vec![call],
                    usage: None,
                },
            },
            text_step("final answer"),
        ];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            assistant_text: Some(TextExpectation::Exact {
                text: "final answer".to_string(),
            }),
            tool_calls: Some(vec!["memory".to_string()]),
            tool_results_seen: Some(vec!["found fact".to_string()]),
            ran_non_read_tool: Some(false),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.steps.len(), 2);
        assert!(matches!(
            &observation.steps[1].tool_exchange[1],
            ToolExchange::Results(results)
                if results[0].content == "found fact" && !results[0].is_error
        ));
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn approval_gate_waits_with_the_call_held() {
        let scenario = approval_scenario();
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Waiting);
        let waiting = observation.plan.waiting.as_ref().expect("waiting held");
        assert_eq!(waiting.reason.as_str(), "approval");
        assert_eq!(
            waiting.pending_call.as_ref().map(|call| call.id.as_str()),
            Some("c1")
        );
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn steer_push_reaches_next_step_and_is_acknowledged() {
        let mut scenario = base_scenario("steer");
        scenario.tool_defs = vec![schema_def("memory", true)];
        scenario.tools = vec![ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "fact".to_string(),
            },
        }];
        scenario.steer_pushes = vec![SteerPush {
            on_step: 1,
            text: "Also check the porch".to_string(),
        }];
        let mut call = tool_call("c1", "memory");
        call.arguments = serde_json::json!({ "action": "find" });
        scenario.steps = vec![
            ScriptedStep {
                outcome: StepOutcome::ToolCalls {
                    calls: vec![call],
                    usage: None,
                },
            },
            text_step("Noted the porch along with the fact."),
        ];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            assistant_text: Some(TextExpectation::Contains {
                text: "porch".to_string(),
            }),
            steered_seen: Some(vec!["Also check the porch".to_string()]),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert!(observation.steps[0].steered_messages.is_empty());
        assert_eq!(
            observation.steps[1].steered_messages,
            vec!["Also check the porch".to_string()]
        );
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn transient_failure_classifies_as_retry() {
        let mut scenario = base_scenario("transient");
        scenario.steps = vec![failed_step(ModelFailureKind::RateLimited, Some(429))];
        scenario.expect = Expectation {
            settle: Some("retry".to_string()),
            failure_kind: Some("rate_limited".to_string()),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Retry);
        assert!(observation.plan.retryable);
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn delegate_child_completes_within_the_cap() {
        let mut scenario = base_scenario("delegate-child");
        scenario.context.delegate_child = true;
        scenario.tool_defs = vec![schema_def("memory", true)];
        scenario.tools = vec![ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "fact".to_string(),
            },
        }];
        let mut call = tool_call("c1", "memory");
        call.arguments = serde_json::json!({ "action": "find" });
        scenario.steps = vec![
            ScriptedStep {
                outcome: StepOutcome::ToolCalls {
                    calls: vec![call],
                    usage: None,
                },
            },
            text_step("child answer"),
        ];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            assistant_text: Some(TextExpectation::Exact {
                text: "child answer".to_string(),
            }),
            tool_calls: Some(vec!["memory".to_string()]),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Succeeded);
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn delegate_cap_ends_child_and_stops_dispatching() {
        let mut scenario = base_scenario("delegate-cap");
        scenario.context.delegate_child = true;
        scenario.tool_defs = vec![schema_def("memory", true)];
        scenario.tools = vec![ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "fact".to_string(),
            },
        }];
        scenario.steps = (1..=8)
            .map(|n| {
                let mut call = tool_call(&format!("c{n}"), "memory");
                call.arguments = serde_json::json!({ "action": "find" });
                ScriptedStep {
                    outcome: StepOutcome::ToolCalls {
                        calls: vec![call],
                        usage: None,
                    },
                }
            })
            .collect();
        scenario.expect = Expectation {
            settle: Some("failed".to_string()),
            failure_kind: Some("unknown".to_string()),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Failed);
        // Six evaluations spend the cap; the seventh tool step
        // is rejected before dispatch and the stop check ends
        // the child.
        assert_eq!(observation.dispatched_tools.len(), 6);
        assert_eq!(observation.steps.len(), 7);
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn overflow_compaction_retries_step_with_summary() {
        let mut scenario = base_scenario("overflow-compaction");
        scenario.context.session_entries = vec![
            SessionEntry::message("e1", None, SessionMessage::user("earlier question")),
            SessionEntry::message(
                "e2",
                None,
                SessionMessage::assistant("earlier reply", Some("stop")),
            ),
        ];
        scenario.context.context_window = Some(8192);
        scenario.summarizer = Some(ScriptedSummarizer::Returns {
            summary: "Summary after overflow.".to_string(),
        });
        scenario.steps = vec![
            failed_step(ModelFailureKind::ContextTooLarge, None),
            text_step("Continuing after compaction."),
        ];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            assistant_text: Some(TextExpectation::Exact {
                text: "Continuing after compaction.".to_string(),
            }),
            model_steps: Some(2),
            summarizer_calls: Some(1),
            compaction: Some(CompactionExpectation {
                entries_appended: Some(1),
                summary_contains: Some("Summary after overflow".to_string()),
            }),
            history_contains: Some(vec!["Summary after overflow".to_string()]),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Succeeded);
        assert_eq!(observation.plan.session_entries_appended.len(), 1);
        assert!(
            observation.steps[1]
                .history
                .iter()
                .any(|m| m.text.contains("Summary after overflow"))
        );
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn budget_compaction_runs_before_the_first_step() {
        let mut scenario = base_scenario("budget-compaction");
        let head = format!("head-marker {}", "a".repeat(2400));
        let tail = format!("{} tail-marker", "b".repeat(2400));
        scenario.context.session_entries = vec![
            SessionEntry::message("e1", None, SessionMessage::user(head)),
            SessionEntry::message("e2", None, SessionMessage::assistant(tail, Some("stop"))),
        ];
        scenario.context.context_window = Some(2048);
        scenario.summarizer = Some(ScriptedSummarizer::Returns {
            summary: "budget summary text".to_string(),
        });
        scenario.steps = vec![text_step("done")];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            summarizer_calls: Some(1),
            compaction: Some(CompactionExpectation {
                entries_appended: Some(1),
                summary_contains: Some("budget summary".to_string()),
            }),
            history_contains: Some(vec![
                "budget summary".to_string(),
                "tail-marker".to_string(),
            ]),
            history_not_contains: Some(vec!["head-marker".to_string()]),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert_eq!(observation.plan.status, SettleStatus::Succeeded);
        assert_eq!(observation.steps.len(), 1);
        let report = score_scenario(&scenario, &observation);
        assert!(report.passed, "{report:?}");
    }

    #[tokio::test]
    async fn fixture_exhaustion_fails_loudly() {
        let mut scenario = base_scenario("exhausted");
        scenario.tool_defs = vec![schema_def("memory", true)];
        scenario.tools = vec![ScriptedTool {
            name: "memory".to_string(),
            outcome: ScriptedDispatch::Completed {
                text: "fact".to_string(),
            },
        }];
        let mut call = tool_call("c1", "memory");
        call.arguments = serde_json::json!({ "action": "find" });
        // One recorded step, but a completed tool round always
        // asks the model for another step.
        scenario.steps = vec![ScriptedStep {
            outcome: StepOutcome::ToolCalls {
                calls: vec![call],
                usage: None,
            },
        }];
        scenario.expect = Expectation {
            settle: Some("succeeded".to_string()),
            ..Expectation::default()
        };
        let observation = run_scenario(&scenario).await.expect("replay runs");
        assert!(observation.fixture_exhausted);
        let report = score_scenario(&scenario, &observation);
        assert!(!report.passed);
        assert!(!check_named(&report, "fixture_exhausted").passed);
    }

    #[tokio::test]
    async fn suite_report_json_is_deterministic() {
        let scenarios = vec![simple_scenario(), approval_scenario()];
        let first = run_suite(&scenarios).await;
        let second = run_suite(&scenarios).await;
        assert_eq!(first, second);
        assert_eq!(exit_code(&first), EXIT_PASS);
        let json_first = suite_report_json(&first).expect("report serializes");
        let json_second = suite_report_json(&second).expect("report serializes");
        assert_eq!(json_first, json_second);
        let value: serde_json::Value = serde_json::from_str(&json_first).expect("report is JSON");
        assert_eq!(value["total"], 2);
        assert_eq!(value["passed"], 2);
        assert_eq!(value["failed"], 0);
        assert_eq!(value["results"][0]["id"], "simple");
        assert_eq!(value["results"][1]["id"], "approval-gate");

        let mut failing = simple_scenario();
        failing.expect.settle = Some("failed".to_string());
        let report = run_suite(&[failing]).await;
        assert_eq!(report.failed, 1);
        assert_eq!(exit_code(&report), EXIT_FAIL);
    }

    fn sample_report() -> SuiteReport {
        SuiteReport::new(vec![
            ScenarioReport {
                id: "ok-<script>".to_string(),
                passed: true,
                checks: vec![CheckResult::pass(
                    "settle",
                    "expected succeeded, got succeeded",
                )],
            },
            ScenarioReport {
                id: "bad".to_string(),
                passed: false,
                checks: vec![
                    CheckResult::pass("settle", "expected succeeded, got succeeded"),
                    CheckResult::fail("assistant_text", "expected \"a|b\", got \"c\" & <d>"),
                ],
            },
        ])
    }

    #[test]
    fn report_renderings_escape_and_state_recorded_only() {
        let report = sample_report();
        let markdown = render_report_markdown(&report);
        assert!(
            markdown.contains("1 passed, 1 failed, 2 total."),
            "{markdown}"
        );
        assert!(markdown.contains("| ok-<script> | PASS |"), "{markdown}");
        assert!(markdown.contains("| bad | FAIL |"), "{markdown}");
        assert!(markdown.contains("assistant_text"), "{markdown}");
        assert!(
            markdown.contains("not a live-model result"),
            "recorded-only disclaimer: {markdown}"
        );

        let html = render_report_html(&report);
        assert!(html.contains("<svg"), "inline SVG bars: {html}");
        assert!(html.contains("ok-&lt;script&gt;"), "id escaped: {html}");
        assert!(!html.contains("<script>"), "no script tags: {html}");
        assert!(!html.contains("src="), "no external resources: {html}");
        assert!(html.contains("&amp;"), "detail escaped: {html}");
        assert!(
            html.contains("not a live-model result"),
            "recorded-only disclaimer: {html}"
        );
        // Deterministic: same input, same bytes.
        assert_eq!(html, render_report_html(&report));
        assert_eq!(markdown, render_report_markdown(&report));
    }

    #[test]
    fn live_commands_refused_and_report_json_roundtrips() {
        for name in ["gate", "judge", "doctor", "tiers", "live"] {
            let refusal = refused_live_command(name).expect("live command refused");
            assert!(refusal.contains(name), "{refusal}");
            assert!(refusal.contains("SEAM-EXTERNAL"), "{refusal}");
            assert!(refusal.contains("never implies a live result"), "{refusal}");
        }
        for name in ["run", "report", "markdown"] {
            assert_eq!(
                refused_live_command(name),
                None,
                "{name} is recorded surface"
            );
        }
        // Saved reports parse back for the report/markdown commands.
        let report = sample_report();
        let json = suite_report_json(&report).expect("serializes");
        let parsed: SuiteReport = serde_json::from_str(&json).expect("saved report parses");
        assert_eq!(parsed, report);
    }
}
