//! Agent runtime: turn loop, tools, prompt assembly.
//!
//! Native agent runtime (Phase 4): turn loop, tools, prompt assembly
//! and sessions over the `Agent` port. Every write from a turn goes
//! through the fenced `TurnFence` rule every later module must obey,
//! ported from the upstream invariant: every write from a turn goes
//! through `withTurnLock`, fenced by a turn lease and a monotonic
//! `fence_token`, so a Stop or an expired lease refuses the write.

pub mod compaction;
pub mod executor;
pub mod guard;
pub mod prompt;
pub mod registry;
pub mod session;
pub mod tools;

pub use compaction::{
    COMPACT_WINDOW_THRESHOLD, CompactionBudget, CompactionOutcome, EARLIER_TOOL_RESULT_CHARS,
    KeepRecentSplit, ROUTED_FREE_WINDOW, bounding_edits, budget_for_window, compact_for_overflow,
    compact_if_needed, effective_window, estimate_message_tokens, estimate_projected,
    estimate_tokens_text, prune_older_tool_results, serialize_context, should_compact,
    split_keep_recent,
};
pub use executor::{
    BROWSER_COMMITTING_ACTIONS, BROWSER_PREPARATION_ACTIONS, BrowserToolRegistry,
    DEFAULT_MAX_TOOL_ROUNDS, HISTORY_LIMIT, MINIMAL_SYSTEM_PROMPT, SettlePlan, SettleStatus,
    TURN_EVENT_STARTED, TURN_MAX_WALL_CLOCK, TurnContext, TurnExecutor,
    browser_is_committing_action, build_step_request, build_turn_request, effective_history,
    execute_turn, recent_history, select_history, terminal_turn_event,
};
pub use guard::{
    ADMISSION_BLOCKED_MESSAGE, AdmissionGate, COMMAND_OUTPUT_CHARS, DELEGATE_MAX_STEPS,
    DELEGATE_SPENT_MESSAGE, DELIMITED_TOOLS, DelegateStopCap, FAILURE_CUTOFF, ORDERED_TOOLS,
    TIME_ANNOTATED_TOOLS, TOOL_OUTPUT_INLINE_CHARS, TOOL_OUTPUT_SPILL_PREVIEW_CHARS, ToolProgress,
    bound_output, command_output, delimit_untrusted, format_tool_result, is_counted_failure,
    is_delimited_tool, is_invalid_tool_call_error, is_ordered_tool, is_repeated_tool_failure,
    is_time_annotated_tool, neutralise_untrusted,
};
pub use prompt::{CORE_SKILLS, SystemPromptOptions, guides_line, system_prompt, tool_guidelines};
pub use registry::{RegisteredTurn, TurnRegistry};
pub use session::{
    AUDIO_CUSTOM_TYPE, KEPT_TOOL_IMAGES, MAX_SESSION_BYTES, ProjectedMessage, REBASE_AT_BYTES,
    RECOVERY_CONTEXT, REMOVED_IMAGE_TEXT, RepairReport, SessionTooLarge, UNKNOWN_OUTCOME_TEXT,
    check_session_size, close_interrupted_calls, drop_failed_input, ensure_context_restart,
    has_context, history_from_entries, needs_rebase, project, rebase, repair_on_load,
    serialized_len,
};
pub use tools::{
    CONFIRMATION_NOTICE, EARLY_TOOLS, McpServerDef, McpToolDef, PARALLEL_TOOLS, PARENT_ONLY_TOOLS,
    PROACTIVITY_MEMORY_ACTIONS, PROACTIVITY_TOOLS, ToolBindOptions, ToolDispatch,
    ToolDispatchContext, ToolRegistry, UnavailableToolRegistry, bind_tool_defs, builtin_tool_defs,
    mcp_namespaces, mcp_tool_defs, mcp_tool_names, parse_mcp_tool_name, schema_validation_errors,
    validate_tool_arguments, without_schema_patterns,
};

/// The fence token a running turn carries. A write is allowed only while
/// the turn's current token still equals the token it started with;
/// stopping the turn or letting its lease expire advances the stored
/// token, which permanently fences the stale turn out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnFence {
    token: i64,
}

impl TurnFence {
    pub fn new(token: i64) -> Self {
        Self { token }
    }

    pub fn token(&self) -> i64 {
        self.token
    }

    /// Whether a write attempted under this fence may proceed, given the
    /// token currently stored for the turn. Zero/negative tokens are
    /// never valid (the upstream schema defaults `fence_token` to 0 for
    /// turns that have not started).
    pub fn allows_write(&self, stored_token: i64) -> bool {
        self.token > 0 && stored_token == self.token
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matching_positive_token_allows_write() {
        assert!(TurnFence::new(7).allows_write(7));
    }

    #[test]
    fn advanced_token_after_stop_refuses_write() {
        assert!(!TurnFence::new(7).allows_write(8));
    }

    #[test]
    fn unstarted_turn_never_allows_write() {
        assert!(!TurnFence::new(0).allows_write(0));
        assert!(!TurnFence::new(-1).allows_write(-1));
    }
}
