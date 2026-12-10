//! PostHog product analytics client (port of upstream
//! `src/providers/posthog/analytics.ts` + `src/ports/analytics.ts`
//! over the public PostHog HTTP API that `posthog-node` speaks).
//!
//! Captures queue in memory and flush as batches every 10s to
//! `{host}/batch/`; person properties go to `{host}/i/v0/e/` as
//! `$set`/`$unset`. delivery failures are dropped (upstream uses
//! zero fetch retries and a 3s request timeout), matching the
//! fire-and-forget posture of the original.

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Upstream's public PostHog project (src/shared/posthog-host.json).
pub const POSTHOG_HOST: &str = "https://eu.i.posthog.com";
pub const POSTHOG_KEY: &str = "phc_tLmmvBasQMKWVJ2BiwhEzVVDD3Rh9qDq2VTmw3qTm6EV";

const FLUSH_INTERVAL: Duration = Duration::from_secs(10);
const QUEUE_CAP: usize = 100_000;
const BATCH_SIZE: usize = 100;

#[derive(Debug, Clone)]
pub struct CapturedEvent {
    pub distinct_id: String,
    pub event: String,
    pub properties: Map<String, Value>,
    pub uuid: Option<String>,
    pub timestamp: Option<String>,
}

#[async_trait]
pub trait ProductAnalytics: Send + Sync {
    fn capture(&self, event: CapturedEvent);
    async fn set_person_properties(
        &self,
        distinct_id: &str,
        properties: Map<String, Value>,
        unset: &[String],
    ) -> bool;
    async fn shutdown(&self);
}

pub struct PostHogAnalytics {
    http: reqwest::Client,
    host: String,
    key: String,
    queue: Arc<Mutex<Vec<CapturedEvent>>>,
    flush_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl PostHogAnalytics {
    pub fn new(host: &str, key: &str) -> Arc<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_default();
        let analytics = Arc::new(Self {
            http,
            host: host.trim_end_matches('/').to_string(),
            key: key.to_string(),
            queue: Arc::new(Mutex::new(Vec::new())),
            flush_handle: Mutex::new(None),
        });
        let worker = analytics.clone();
        let handle = tokio::spawn(async move {
            let mut tick = tokio::time::interval(FLUSH_INTERVAL);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                worker.flush_now().await;
            }
        });
        *analytics.flush_handle.lock().expect("flush handle lock") = Some(handle);
        analytics
    }

    async fn flush_now(&self) {
        let batch: Vec<CapturedEvent> = {
            let mut queue = self.queue.lock().expect("analytics queue lock");
            if queue.is_empty() {
                return;
            }
            std::mem::take(&mut *queue)
        };
        for chunk in batch.chunks(BATCH_SIZE) {
            let events: Vec<Value> = chunk
                .iter()
                .map(|event| {
                    let mut properties = event.properties.clone();
                    properties.insert("$process_person_profile".to_string(), Value::Bool(false));
                    let mut item = json!({
                        "event": event.event,
                        "distinct_id": event.distinct_id,
                        "properties": Value::Object(properties),
                    });
                    if let Some(uuid) = &event.uuid {
                        item["uuid"] = json!(uuid);
                    }
                    if let Some(timestamp) = &event.timestamp {
                        item["timestamp"] = json!(timestamp);
                    }
                    item
                })
                .collect();
            let body = json!({ "api_key": self.key, "batch": events });
            let _ = self
                .http
                .post(format!("{}/batch/", self.host))
                .header("content-type", "application/json")
                .json(&body)
                .send()
                .await;
        }
    }
}

#[async_trait]
impl ProductAnalytics for PostHogAnalytics {
    fn capture(&self, event: CapturedEvent) {
        let mut queue = self.queue.lock().expect("analytics queue lock");
        if queue.len() < QUEUE_CAP {
            queue.push(event);
        }
    }

    async fn set_person_properties(
        &self,
        distinct_id: &str,
        properties: Map<String, Value>,
        unset: &[String],
    ) -> bool {
        if distinct_id.is_empty() || properties.is_empty() {
            return false;
        }
        let mut person = json!({ "$set": Value::Object(properties) });
        if !unset.is_empty() {
            person["$unset"] = json!(unset);
        }
        let body = json!({
            "api_key": self.key,
            "event": "$set",
            "distinct_id": distinct_id,
            "properties": person,
        });
        match self
            .http
            .post(format!("{}/i/v0/e/", self.host))
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await
        {
            Ok(response) => response.status().is_success(),
            Err(_) => false,
        }
    }

    async fn shutdown(&self) {
        if let Some(handle) = self.flush_handle.lock().expect("flush handle lock").take() {
            handle.abort();
        }
        let _ = tokio::time::timeout(Duration::from_secs(3), self.flush_now()).await;
    }
}

/// No-op analytics for disabled environments (upstream constructs
/// no provider at all; the service gates capture before this).
pub struct NoopProductAnalytics;

#[async_trait]
impl ProductAnalytics for NoopProductAnalytics {
    fn capture(&self, _event: CapturedEvent) {}

    async fn set_person_properties(
        &self,
        _distinct_id: &str,
        _properties: Map<String, Value>,
        _unset: &[String],
    ) -> bool {
        false
    }

    async fn shutdown(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn serve_bodies(bodies: Arc<Mutex<Vec<String>>>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = vec![0u8; 16384];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                bodies
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..read]).into_owned());
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
                let _ = socket.shutdown().await;
            }
        });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn captures_flush_as_posthog_batches() {
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let host = serve_bodies(bodies.clone()).await;
        let analytics = PostHogAnalytics::new(&host, "phc_test_key");
        let mut properties = Map::new();
        properties.insert("kind".to_string(), json!("note"));
        analytics.capture(CapturedEvent {
            distinct_id: "local:abc".to_string(),
            event: "memory_changed".to_string(),
            properties,
            uuid: Some("11111111-2222-3333-4444-555555555555".to_string()),
            timestamp: None,
        });
        analytics.shutdown().await;
        let recorded = bodies.lock().unwrap();
        assert!(
            recorded
                .iter()
                .any(|body| body.contains("\"memory_changed\"")
                    && body.contains("\"$process_person_profile\":false")
                    && body.contains("\"phc_test_key\"")),
            "{recorded:?}"
        );
    }

    #[tokio::test]
    async fn person_properties_post_to_ingestion_endpoint() {
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let host = serve_bodies(bodies.clone()).await;
        let analytics: Arc<dyn ProductAnalytics> = PostHogAnalytics::new(&host, "phc_test_key");
        let mut properties = Map::new();
        properties.insert("plan".to_string(), json!("pro"));
        assert!(
            analytics
                .set_person_properties("local:abc", properties, &["old".to_string()])
                .await
        );
        let recorded = bodies.lock().unwrap();
        assert!(
            recorded.iter().any(|body| body.contains("\"$set\"")
                && body.contains("\"event\":\"$set\"")
                && body.contains("\"$unset\"")),
            "{recorded:?}"
        );
    }
}
