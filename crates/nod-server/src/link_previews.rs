//! Link-preview server edges (ports of upstream
//! `src/server/link-previews.ts` + the `cachedIcons` wrapper in
//! `src/providers/public-web/link-preview.ts`): the 24h/10min
//! site-icon cache and the `POST /api/link-preview/opened`
//! analytics route.

use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use nod_providers::public_web::{PublicLinkPreview, SiteIcon};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) const OPENED_BODY_LIMIT: usize = 16 * 1024;
const ICON_CACHE_LIMIT: usize = 128;
const ICON_MAX_BYTES: usize = 128 * 1024;

struct IconCache {
    order: VecDeque<String>,
    entries: HashMap<String, (Instant, Option<SiteIcon>)>,
}

/// Site-icon fetching port (upstream `LinkPreviewProvider.icon`).
#[async_trait::async_trait]
pub trait SiteIconSource: Send + Sync {
    async fn icon(&self, origin: &str) -> Option<SiteIcon>;
}

#[async_trait::async_trait]
impl SiteIconSource for PublicLinkPreview {
    async fn icon(&self, origin: &str) -> Option<SiteIcon> {
        self.icon(origin).await
    }
}

/// Text-file fetching for skill import (upstream
/// `LinkPreviewProvider.text`): a pinned download that refuses
/// HTML and oversized or non-UTF-8 bodies.
#[async_trait::async_trait]
pub trait SkillTextSource: Send + Sync {
    async fn text(&self, url: &str) -> Result<String, String>;
}

#[async_trait::async_trait]
impl SkillTextSource for PublicLinkPreview {
    async fn text(&self, url: &str) -> Result<String, String> {
        self.text(url, &|| false).await
    }
}

/// Cached site-icon source (upstream `cachedIcons`). Completed
/// results are cached (success 24h, failure 10min); concurrent
/// duplicate fetches are not coalesced.
pub struct CachedIcons {
    provider: Arc<dyn SiteIconSource>,
    cache: Mutex<IconCache>,
}

impl CachedIcons {
    pub fn new(provider: Arc<dyn SiteIconSource>) -> Self {
        Self {
            provider,
            cache: Mutex::new(IconCache {
                order: VecDeque::new(),
                entries: HashMap::new(),
            }),
        }
    }

    pub async fn icon(&self, origin: &str) -> Option<SiteIcon> {
        {
            let cache = self.cache.lock().expect("icon cache lock");
            if let Some((expires, value)) = cache.entries.get(origin)
                && *expires > Instant::now()
            {
                return value.clone();
            }
        }
        let fetched = self.provider.icon(origin).await;
        let valid = fetched.as_ref().is_some_and(|icon| {
            icon.bytes.len() <= ICON_MAX_BYTES
                && matches!(
                    icon.mime_type.as_str(),
                    "image/png" | "image/jpeg" | "image/webp" | "image/x-icon"
                )
        });
        let (value, ttl) = if valid {
            (fetched, Duration::from_secs(86_400))
        } else {
            (None, Duration::from_secs(600))
        };
        {
            let mut cache = self.cache.lock().expect("icon cache lock");
            cache
                .entries
                .insert(origin.to_string(), (Instant::now() + ttl, value.clone()));
            cache.order.push_back(origin.to_string());
            while cache.entries.len() > ICON_CACHE_LIMIT {
                let Some(oldest) = cache.order.pop_front() else {
                    break;
                };
                cache.entries.remove(&oldest);
            }
        }
        value
    }
}

fn bad_request() -> Response {
    (
        StatusCode::BAD_REQUEST,
        axum::Json(json!({ "error": "Check the supplied values." })),
    )
        .into_response()
}

use axum::response::IntoResponse;

/// `POST /api/link-preview/opened`: records the client analytics
/// event for a link the owner opened (upstream
/// `registerLinkOpened`).
pub async fn opened_handler(
    State(state): State<crate::AppState>,
    body: axum::body::Bytes,
) -> Response {
    let snapshot = state
        .analytics
        .as_ref()
        .map(|service| service.snapshot_capture(&state.owner_id.clone()));
    let parsed: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return bad_request(),
    };
    let Some(map) = parsed.as_object() else {
        return bad_request();
    };
    if map
        .keys()
        .any(|key| !matches!(key.as_str(), "url" | "source" | "position"))
    {
        return bad_request();
    }
    let url_ok = map
        .get("url")
        .and_then(Value::as_str)
        .is_some_and(|url| !url.is_empty() && url.chars().count() <= 2048);
    let source = map
        .get("source")
        .and_then(Value::as_str)
        .filter(|source| matches!(*source, "text" | "preview" | "tooltip" | "player"));
    let position_ok = match map.get("position") {
        None => true,
        Some(value) => value.as_i64().is_some_and(|n| (1..=100).contains(&n)),
    };
    let Some(source) = source.filter(|_| url_ok && position_ok) else {
        return bad_request();
    };
    if matches!(source, "text" | "tooltip")
        && let Some(snapshot) = snapshot
    {
        let mut properties = Map::new();
        properties.insert("source".to_string(), json!(source));
        if let Some(position) = map
            .get("position")
            .and_then(Value::as_i64)
            .filter(|n| *n <= 20)
        {
            properties.insert("position".to_string(), json!(position));
        }
        snapshot("link_opened", &Value::Object(properties));
    }
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .expect("204 response")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use nod_providers::public_web::SystemResolver;
    use std::path::PathBuf;

    fn test_state() -> crate::AppState {
        crate::AppState::new(
            None,
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        )
    }

    #[tokio::test]
    async fn opened_route_validates_strictly() {
        let state = test_state();
        let ok = opened_handler(
            State(state.clone()),
            axum::body::Bytes::from_static(
                br#"{"url":"https://x.co/a","source":"text","position":3}"#,
            ),
        )
        .await;
        assert_eq!(ok.status(), StatusCode::NO_CONTENT);
        for body in [
            &br#"{"url":"https://x.co","source":"banner"}"#[..],
            &br#"{"url":"","source":"text"}"#[..],
            &br#"{"url":"https://x.co","source":"text","position":0}"#[..],
            &br#"{"url":"https://x.co","source":"text","extra":1}"#[..],
        ] {
            let response =
                opened_handler(State(state.clone()), axum::body::Bytes::from(body.to_vec())).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let _ = to_bytes;
        let _ = SystemResolver;
    }
}
