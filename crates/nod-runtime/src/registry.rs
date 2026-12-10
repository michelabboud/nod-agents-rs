//! In-process registry of running turns (plan §2.2 item 4).
//!
//! One `CancellationToken` per running turn. The DB halves in
//! `nod-server` register a turn when it is claimed, cancel its token
//! on stop, and unregister it after settle. The lease sweep snapshots
//! `live_fences()` instead of today's always-empty map, so a turn that
//! is genuinely executing in this process renews its lease instead of
//! being failed as expired.
//!
//! Registration is fence-aware: re-registering a turn cancels the
//! previous token (the stale executor must abort), and `unregister`
//! with a stale fence refuses to remove a newer registration.

use std::collections::HashMap;
use std::sync::Mutex;

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// A live turn's registration: the fence it claimed with, its thread
/// (for thread-scoped stop), and its cancellation token.
#[derive(Debug, Clone)]
pub struct RegisteredTurn {
    fence_token: i32,
    thread_id: Uuid,
    cancel: CancellationToken,
}

impl RegisteredTurn {
    pub fn fence_token(&self) -> i32 {
        self.fence_token
    }

    pub fn thread_id(&self) -> Uuid {
        self.thread_id
    }

    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }
}

/// `Mutex<HashMap<Uuid, RegisteredTurn>>` behind the register/cancel
/// surface. Cheap to clone via `Arc<TurnRegistry>` at call sites.
#[derive(Debug, Default)]
pub struct TurnRegistry {
    inner: Mutex<HashMap<Uuid, RegisteredTurn>>,
}

impl TurnRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<Uuid, RegisteredTurn>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Register a claimed turn and return its fresh cancellation
    /// token. Any previous registration for the same turn is replaced
    /// and its token cancelled, so a superseded executor aborts.
    pub fn register(&self, turn_id: Uuid, thread_id: Uuid, fence_token: i32) -> CancellationToken {
        let token = CancellationToken::new();
        let previous = self.lock().insert(
            turn_id,
            RegisteredTurn {
                fence_token,
                thread_id,
                cancel: token.clone(),
            },
        );
        if let Some(previous) = previous {
            previous.cancel.cancel();
        }
        token
    }

    /// Cancel one turn's token. Returns `false` when the turn is not
    /// registered (already settled, or never started here).
    pub fn cancel(&self, turn_id: Uuid) -> bool {
        match self.lock().get(&turn_id) {
            Some(registered) => {
                registered.cancel.cancel();
                true
            }
            None => false,
        }
    }

    /// Cancel every registered turn of one thread (the registry half
    /// of `stop_thread`). Returns how many tokens were cancelled.
    pub fn cancel_thread(&self, thread_id: Uuid) -> usize {
        let mut cancelled = 0;
        for registered in self.lock().values() {
            if registered.thread_id == thread_id {
                registered.cancel.cancel();
                cancelled += 1;
            }
        }
        cancelled
    }

    /// Cancel all registered turns (process shutdown). Registrations
    /// stay until each executor unregisters after its settle.
    pub fn cancel_all(&self) {
        for registered in self.lock().values() {
            registered.cancel.cancel();
        }
    }

    /// Remove a settled turn. Refuses when the stored fence differs
    /// from `fence_token`: a stale executor finishing late must not
    /// unregister the registration that superseded it. Returns whether
    /// an entry was removed.
    pub fn unregister(&self, turn_id: Uuid, fence_token: i32) -> bool {
        let mut guard = self.lock();
        match guard.get(&turn_id) {
            Some(registered) if registered.fence_token == fence_token => {
                guard.remove(&turn_id);
                true
            }
            _ => false,
        }
    }

    /// The live token for a turn, if registered.
    pub fn token(&self, turn_id: Uuid) -> Option<CancellationToken> {
        self.lock()
            .get(&turn_id)
            .map(|registered| registered.cancel.clone())
    }

    /// Snapshot of `turn_id -> fence_token` for the lease sweep
    /// (`sweep_expired_turns` keeps its `&HashMap<Uuid, i32>` shape).
    pub fn live_fences(&self) -> HashMap<Uuid, i32> {
        self.lock()
            .iter()
            .map(|(turn_id, registered)| (*turn_id, registered.fence_token))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids() -> (Uuid, Uuid, Uuid) {
        (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4())
    }

    #[test]
    fn register_returns_live_token_and_snapshot_shows_fence() {
        let registry = TurnRegistry::new();
        let (turn, thread, _) = ids();
        let token = registry.register(turn, thread, 7);
        assert!(!token.is_cancelled());
        assert!(
            registry
                .token(turn)
                .is_some_and(|stored| !stored.is_cancelled())
        );
        assert_eq!(registry.live_fences(), HashMap::from([(turn, 7)]));
        assert_eq!(registry.len(), 1);
    }

    #[test]
    fn cancel_cancels_only_that_turn() {
        let registry = TurnRegistry::new();
        let (turn_a, thread, _) = ids();
        let turn_b = Uuid::new_v4();
        let token_a = registry.register(turn_a, thread, 1);
        let token_b = registry.register(turn_b, thread, 1);
        assert!(registry.cancel(turn_a));
        assert!(token_a.is_cancelled());
        assert!(!token_b.is_cancelled());
        assert!(!registry.cancel(Uuid::new_v4()));
    }

    #[test]
    fn cancel_thread_cancels_only_that_thread() {
        let registry = TurnRegistry::new();
        let (turn_a, thread_a, thread_b) = ids();
        let turn_b = Uuid::new_v4();
        let token_a = registry.register(turn_a, thread_a, 1);
        let token_b = registry.register(turn_b, thread_b, 1);
        assert_eq!(registry.cancel_thread(thread_a), 1);
        assert!(token_a.is_cancelled());
        assert!(!token_b.is_cancelled());
    }

    #[test]
    fn cancel_all_cancels_every_registered_turn() {
        let registry = TurnRegistry::new();
        let (turn_a, thread, _) = ids();
        let turn_b = Uuid::new_v4();
        let token_a = registry.register(turn_a, thread, 1);
        let token_b = registry.register(turn_b, thread, 2);
        registry.cancel_all();
        assert!(token_a.is_cancelled());
        assert!(token_b.is_cancelled());
    }

    #[test]
    fn unregister_with_matching_fence_removes_entry() {
        let registry = TurnRegistry::new();
        let (turn, thread, _) = ids();
        registry.register(turn, thread, 3);
        assert!(registry.unregister(turn, 3));
        assert!(registry.is_empty());
        assert!(!registry.unregister(turn, 3));
    }

    #[test]
    fn unregister_with_stale_fence_refuses_and_keeps_entry() {
        let registry = TurnRegistry::new();
        let (turn, thread, _) = ids();
        registry.register(turn, thread, 9);
        assert!(!registry.unregister(turn, 8));
        assert_eq!(registry.live_fences(), HashMap::from([(turn, 9)]));
    }

    #[test]
    fn reregister_cancels_previous_token() {
        let registry = TurnRegistry::new();
        let (turn, thread, _) = ids();
        let first = registry.register(turn, thread, 1);
        let second = registry.register(turn, thread, 2);
        assert!(first.is_cancelled());
        assert!(!second.is_cancelled());
        // The stale executor cannot unregister the new registration.
        assert!(!registry.unregister(turn, 1));
        assert!(registry.unregister(turn, 2));
    }
}
