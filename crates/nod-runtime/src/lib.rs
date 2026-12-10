//! Agent runtime: turn loop, tools, prompt assembly.
//!
//! Phases 1–3 drive the original Pi harness through a sidecar behind the
//! `Agent` port (see `docs/05-migration-plan.md`). The native harness on
//! `genai` lands in Phase 4. What exists now is the turn-fence rule every
//! later module must obey, ported from the upstream invariant: every
//! write from a turn goes through `withTurnLock`, fenced by a turn lease
//! and a monotonic `fence_token`, so a Stop or an expired lease refuses
//! the write.

pub mod executor;
pub mod registry;

pub use executor::{
    HISTORY_LIMIT, MINIMAL_SYSTEM_PROMPT, SettlePlan, SettleStatus, TURN_EVENT_STARTED,
    TURN_MAX_WALL_CLOCK, TurnContext, TurnExecutor, build_turn_request, execute_turn,
    recent_history, select_history, terminal_turn_event,
};
pub use registry::{RegisteredTurn, TurnRegistry};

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
