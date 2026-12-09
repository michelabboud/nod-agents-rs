//! Server event bus behind `GET /api/events` (port of `src/server/events.ts`).
//!
//! Upstream semantics preserved: `refresh` is always forwarded, owner
//! `activity`/`trace` events forward only to that owner, `delta` only
//! for web-channel turns, and `working` events are dropped at the SSE
//! boundary (clients rely on saved state, not the working stream).

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerEvent {
    Refresh,
    Working { owner_id: String },
    Delta { owner_id: String, channel: String },
    Activity { owner_id: String },
    Trace { owner_id: String },
}

impl ServerEvent {
    /// SSE event name for this event as seen by `owner_id`, or `None`
    /// when the stream must drop it (upstream forwarding filter).
    pub fn forward_name(&self, owner_id: &str) -> Option<&'static str> {
        match self {
            ServerEvent::Refresh => Some("refresh"),
            ServerEvent::Working { .. } => None,
            ServerEvent::Delta {
                owner_id: event_owner,
                channel,
            } => (event_owner == owner_id && channel == "web").then_some("delta"),
            ServerEvent::Activity {
                owner_id: event_owner,
            } => (event_owner == owner_id).then_some("activity"),
            ServerEvent::Trace {
                owner_id: event_owner,
            } => (event_owner == owner_id).then_some("trace"),
        }
    }
}

/// Fan-out bus with a bounded queue per subscriber. A subscriber that
/// cannot keep up is dropped (its SSE stream ends) rather than growing
/// memory without bound; SSE clients reconnect automatically.
#[derive(Clone)]
pub struct EventBus {
    subscribers: Arc<Mutex<Vec<mpsc::Sender<ServerEvent>>>>,
}

const SUBSCRIBER_QUEUE: usize = 256;

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    pub fn new() -> Self {
        Self {
            subscribers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn subscribe(&self) -> mpsc::Receiver<ServerEvent> {
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_QUEUE);
        self.subscribers
            .lock()
            .expect("event bus lock")
            .push(sender);
        receiver
    }

    pub fn publish(&self, event: ServerEvent) {
        let mut subscribers = self.subscribers.lock().expect("event bus lock");
        subscribers.retain(|sender| sender.try_send(event.clone()).is_ok());
    }

    pub fn refresh(&self) {
        self.publish(ServerEvent::Refresh);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_always_forwards_and_working_never_does() {
        assert_eq!(ServerEvent::Refresh.forward_name("anyone"), Some("refresh"));
        assert_eq!(
            ServerEvent::Working {
                owner_id: "o1".into()
            }
            .forward_name("o1"),
            None
        );
    }

    #[test]
    fn owner_scoped_events_forward_only_to_their_owner() {
        let activity = ServerEvent::Activity {
            owner_id: "o1".into(),
        };
        assert_eq!(activity.forward_name("o1"), Some("activity"));
        assert_eq!(activity.forward_name("o2"), None);

        let delta = ServerEvent::Delta {
            owner_id: "o1".into(),
            channel: "web".into(),
        };
        assert_eq!(delta.forward_name("o1"), Some("delta"));

        let channel_delta = ServerEvent::Delta {
            owner_id: "o1".into(),
            channel: "telegram".into(),
        };
        assert_eq!(channel_delta.forward_name("o1"), None);
    }
}
