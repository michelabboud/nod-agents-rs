//! OTLP usage telemetry (upstream `src/providers/otlp/telemetry.ts`,
//! Gap-4 row 14): hand-rolled exporter, no OTEL SDK. HMAC-salted
//! trace ids, 256-span queue, 5 s flush, POST `{endpoint}/v1/traces`
//! JSON, endpoint validation no-creds/no-query/no-fragment. Built at
//! boot from `OTEL_EXPORTER_OTLP_ENDPOINT` (absent -> no-op sink,
//! upstream-shaped) and recorded beside every ledger `record_usage`
//! (the single production writer, `nod-server` `ledger.rs`).

use std::collections::VecDeque;
use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Env var carrying the OTLP endpoint (upstream `composition.ts:534`).
pub const ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";

/// Upstream endpoint rejection text, verbatim.
pub const ENDPOINT_ERROR: &str =
    "The OTLP endpoint must use HTTP or HTTPS without credentials, queries or fragments.";

const QUEUE_CAP: usize = 256;
const FLUSH_INTERVAL: Duration = Duration::from_secs(5);
const POST_TIMEOUT: Duration = Duration::from_secs(5);

/// One usage observation handed to the exporter (upstream
/// `UsageTelemetry.record(usage)`, `ports/provider-usage.ts`).
#[derive(Debug, Clone, Default)]
pub struct UsageTelemetryRecord {
    pub id: String,
    pub turn_id: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub category: Option<String>,
    pub operation: Option<String>,
    pub status: Option<String>,
    pub duration_ms: f64,
    pub input_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub estimate_usd: Option<f64>,
    pub pricing: Option<String>,
}

/// Build the traces URL (upstream validation + `/v1/traces` append):
/// HTTP/HTTPS only, no credentials, query, or fragment; one trailing
/// slash stripped from the pathname before appending.
pub fn traces_url(endpoint: &str) -> Result<String, &'static str> {
    let url = reqwest::Url::parse(endpoint.trim()).map_err(|_| ENDPOINT_ERROR)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ENDPOINT_ERROR);
    }
    let path = url.path().strip_suffix('/').unwrap_or(url.path());
    let authority = match (url.host_str(), url.port()) {
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
        (None, _) => return Err(ENDPOINT_ERROR),
    };
    Ok(format!("{}://{authority}{path}/v1/traces", url.scheme()))
}

fn attribute_string(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value.chars().take(256).collect::<String>() } })
}

fn attribute_int(key: &str, value: Option<u64>) -> Option<Value> {
    value.map(|v| json!({ "key": key, "value": { "intValue": v.to_string() } }))
}

fn attribute_double(key: &str, value: Option<f64>) -> Option<Value> {
    value
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| json!({ "key": key, "value": { "doubleValue": v } }))
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn random_bytes(len: usize) -> Vec<u8> {
    let mut buf = vec![0u8; len];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom")
        && file.read_exact(&mut buf).is_ok()
    {
        return buf;
    }
    // Fallback entropy (no urandom): time/pid/counter stirred through
    // SHA-256. Trace/span ids only need salted uniqueness here.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    use sha2::Digest;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::SeqCst);
    let mut hasher = Sha256::new();
    hasher.update(stamp.to_le_bytes());
    hasher.update(std::process::id().to_le_bytes());
    hasher.update(counter.to_le_bytes());
    buf.copy_from_slice(&hasher.finalize()[..len.min(32)]);
    buf
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// The in-process OTLP exporter. `record` is synchronous and
/// bounded (drops beyond the 256-span queue, upstream-shaped); the
/// flush task POSTs drained spans every 5 s and `shutdown` flushes
/// once more before returning.
pub struct UsageTelemetry {
    url: String,
    salt: Vec<u8>,
    queue: Mutex<VecDeque<Value>>,
    client: reqwest::Client,
    closed: AtomicBool,
    flush_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl UsageTelemetry {
    /// Construct from an endpoint (upstream `createOtlpTelemetry`):
    /// blank/absent -> `Ok(None)` (no-op sink); invalid -> upstream
    /// rejection text.
    pub fn new(endpoint: Option<&str>) -> Result<Option<Arc<Self>>, &'static str> {
        let Some(endpoint) = endpoint.map(str::trim).filter(|v| !v.is_empty()) else {
            return Ok(None);
        };
        let url = traces_url(endpoint)?;
        let telemetry = Arc::new(Self {
            url,
            salt: random_bytes(32),
            queue: Mutex::new(VecDeque::new()),
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            closed: AtomicBool::new(false),
            flush_handle: Mutex::new(None),
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let worker = telemetry.clone();
            let spawned = handle.spawn(async move {
                loop {
                    tokio::time::sleep(FLUSH_INTERVAL).await;
                    if worker.closed.load(Ordering::SeqCst) {
                        break;
                    }
                    worker.flush_once().await;
                }
            });
            *telemetry
                .flush_handle
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(spawned);
        }
        Ok(Some(telemetry))
    }

    fn trace_id(&self, usage: &UsageTelemetryRecord) -> String {
        let key = usage.turn_id.as_deref().unwrap_or(&usage.id);
        let mut mac = HmacSha256::new_from_slice(&self.salt).expect("hmac accepts any key len");
        mac.update(key.as_bytes());
        hex_lower(&mac.finalize().into_bytes())[..32].to_string()
    }

    fn span_for(&self, usage: &UsageTelemetryRecord) -> Value {
        let end_ms = now_millis();
        let duration = (usage.duration_ms.round() as i64).clamp(0, end_ms.max(0));
        let start_ms = end_ms - duration;
        let mut attributes: Vec<Value> = vec![
            Some(attribute_string("gen_ai.operation.name", "chat")),
            attribute_string_opt("gen_ai.provider.name", usage.provider.as_deref()),
            attribute_string_opt("gen_ai.request.model", usage.model.as_deref()),
            attribute_string_opt("nod.category", usage.category.as_deref()),
            attribute_string_opt("nod.operation", usage.operation.as_deref()),
            attribute_string_opt("nod.status", usage.status.as_deref()),
            attribute_string_opt("nod.usage.pricing", usage.pricing.as_deref()),
        ]
        .into_iter()
        .flatten()
        .collect();
        let input_total = match (
            usage.input_tokens,
            usage.cache_read_tokens,
            usage.cache_write_tokens,
        ) {
            (None, None, None) => None,
            (a, b, c) => Some(a.unwrap_or(0) + b.unwrap_or(0) + c.unwrap_or(0)),
        };
        attributes.extend(attribute_int("gen_ai.usage.input_tokens", input_total));
        attributes.extend(attribute_int(
            "gen_ai.usage.output_tokens",
            usage.output_tokens,
        ));
        attributes.extend(attribute_int(
            "gen_ai.usage.cache_read.input_tokens",
            usage.cache_read_tokens,
        ));
        attributes.extend(attribute_int(
            "gen_ai.usage.cache_creation.input_tokens",
            usage.cache_write_tokens,
        ));
        attributes.extend(attribute_double("nod.usage.cost_usd", usage.cost_usd));
        attributes.extend(attribute_double(
            "nod.usage.estimated_cost_usd",
            usage.estimate_usd,
        ));
        json!({
            "traceId": self.trace_id(usage),
            "spanId": hex_lower(&random_bytes(8)),
            "name": "chat",
            "kind": 3,
            "startTimeUnixNano": (start_ms as i128 * 1_000_000).to_string(),
            "endTimeUnixNano": (end_ms as i128 * 1_000_000).to_string(),
            "status": { "code": if usage.status.as_deref() == Some("failed") { 2 } else { 0 } },
            "attributes": attributes,
        })
    }

    /// Queue one span (dropped when closed or at the 256 cap).
    pub fn record(&self, usage: &UsageTelemetryRecord) {
        if self.closed.load(Ordering::SeqCst) {
            return;
        }
        let span = self.span_for(usage);
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        if queue.len() >= QUEUE_CAP {
            return;
        }
        queue.push_back(span);
    }

    async fn flush_once(&self) {
        let spans: Vec<Value> = {
            let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
            queue.drain(..).collect()
        };
        if spans.is_empty() {
            return;
        }
        let body = json!({
            "resourceSpans": [{
                "resource": { "attributes": [attribute_string("service.name", "nod")] },
                "scopeSpans": [{ "scope": { "name": "nod.model" }, "spans": spans }],
            }],
        });
        let _ = self
            .client
            .post(&self.url)
            .timeout(POST_TIMEOUT)
            .json(&body)
            .send()
            .await;
    }

    /// Stop the flush task and flush once (upstream `shutdown`).
    pub async fn shutdown(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(handle) = self
            .flush_handle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            handle.abort();
        }
        self.flush_once().await;
    }
}

fn attribute_string_opt(key: &str, value: Option<&str>) -> Option<Value> {
    value.map(|v| attribute_string(key, v))
}

/// Map one decision usage report onto a telemetry record (the
/// decisions sink in `main.rs` feeds both ledgers from this shape).
pub fn record_from_decision_report(
    report: &crate::decisions::DecisionUsageReport,
) -> UsageTelemetryRecord {
    UsageTelemetryRecord {
        id: report.id.clone(),
        turn_id: None,
        provider: Some(report.provider.clone()),
        model: Some(report.model.clone()),
        category: Some(report.category.to_string()),
        operation: Some(report.operation.to_string()),
        status: Some(report.status.to_string()),
        duration_ms: report.duration_ms as f64,
        input_tokens: report.input_tokens,
        cache_read_tokens: report.cache_read_tokens,
        cache_write_tokens: report.cache_write_tokens,
        output_tokens: report.output_tokens,
        cost_usd: report.cost_usd,
        estimate_usd: None,
        pricing: Some(report.pricing.to_string()),
    }
}

fn detail_string(details: &Value, key: &str) -> Option<String> {
    details.get(key).and_then(Value::as_str).map(str::to_string)
}

fn detail_u64(details: &Value, key: &str) -> Option<u64> {
    details.get(key).and_then(Value::as_u64)
}

fn detail_f64(details: &Value, key: &str) -> Option<f64> {
    details.get(key).and_then(Value::as_f64)
}

/// Map one ledger usage row (id + details bag + sanitized cost) onto
/// a telemetry record. Details keys mirror the writers in
/// `speech.rs`/`curator.rs`/`main.rs` (`provider`, `model`,
/// `category`, `operation`, `status`, `durationMs`, token counts,
/// `pricing`, `estimateUsd`).
pub fn record_from_details(
    id: &str,
    turn_id: Option<&str>,
    details: &Value,
    cost_usd: Option<f64>,
) -> UsageTelemetryRecord {
    UsageTelemetryRecord {
        id: id.to_string(),
        turn_id: turn_id.map(str::to_string),
        provider: detail_string(details, "provider"),
        model: detail_string(details, "model"),
        category: detail_string(details, "category"),
        operation: detail_string(details, "operation"),
        status: detail_string(details, "status"),
        duration_ms: detail_f64(details, "durationMs").unwrap_or(0.0),
        input_tokens: detail_u64(details, "inputTokens"),
        cache_read_tokens: detail_u64(details, "cacheReadTokens"),
        cache_write_tokens: detail_u64(details, "cacheWriteTokens"),
        output_tokens: detail_u64(details, "outputTokens"),
        cost_usd: cost_usd.or_else(|| detail_f64(details, "costUsd")),
        estimate_usd: detail_f64(details, "estimateUsd"),
        pricing: detail_string(details, "pricing"),
    }
}

static GLOBAL: OnceLock<Option<Arc<UsageTelemetry>>> = OnceLock::new();

/// Install the process-global exporter from
/// `OTEL_EXPORTER_OTLP_ENDPOINT` (composition boot). Calling twice
/// keeps the first sink (upstream constructs exactly one).
pub fn init_from_env() -> Result<Option<Arc<UsageTelemetry>>, &'static str> {
    let endpoint = std::env::var(ENDPOINT_ENV).ok();
    let sink = UsageTelemetry::new(endpoint.as_deref())?;
    let installed = GLOBAL.get_or_init(|| sink);
    Ok(installed.clone())
}

/// Record beside a ledger write; a no-op when no endpoint is set.
pub fn global_record(record: &UsageTelemetryRecord) {
    if let Some(Some(telemetry)) = GLOBAL.get() {
        telemetry.record(record);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_validation_matches_upstream() {
        assert_eq!(
            traces_url("http://localhost:4318").expect("http"),
            "http://localhost:4318/v1/traces"
        );
        assert_eq!(
            traces_url("https://collector.example/otlp/").expect("trailing"),
            "https://collector.example/otlp/v1/traces"
        );
        for bad in [
            "ftp://collector.example",
            "http://user:pass@collector.example",
            "http://collector.example?x=1",
            "http://collector.example#frag",
            "not a url",
        ] {
            assert_eq!(traces_url(bad), Err(ENDPOINT_ERROR), "{bad}");
        }
        assert!(UsageTelemetry::new(None).expect("none").is_none());
        assert!(UsageTelemetry::new(Some("  ")).expect("blank").is_none());
        assert_eq!(
            UsageTelemetry::new(Some("http://u:p@h")).err(),
            Some(ENDPOINT_ERROR)
        );
    }

    #[test]
    fn span_shape_and_queue_cap() {
        let telemetry = UsageTelemetry::new(Some("http://127.0.0.1:4318"))
            .expect("cfg")
            .expect("sink");
        telemetry.record(&UsageTelemetryRecord {
            id: "u1".to_string(),
            provider: Some("openai".to_string()),
            model: Some("gpt".to_string()),
            category: Some("chat".to_string()),
            operation: Some("complete".to_string()),
            status: Some("succeeded".to_string()),
            duration_ms: 12.0,
            input_tokens: Some(10),
            cache_read_tokens: Some(3),
            cache_write_tokens: None,
            output_tokens: Some(5),
            cost_usd: Some(0.5),
            estimate_usd: None,
            pricing: Some("fixed".to_string()),
            ..Default::default()
        });
        {
            let queue = telemetry.queue.lock().expect("lock");
            assert_eq!(queue.len(), 1);
            let span = &queue[0];
            assert_eq!(span["name"], "chat");
            assert_eq!(span["kind"], 3);
            assert_eq!(span["traceId"].as_str().expect("trace").len(), 32);
            assert_eq!(span["spanId"].as_str().expect("span").len(), 16);
            assert_eq!(span["status"]["code"], 0);
            let attrs = span["attributes"].as_array().expect("attrs");
            let find = |key: &str| attrs.iter().find(|a| a["key"] == key).cloned();
            assert_eq!(
                find("gen_ai.usage.input_tokens").expect("input")["value"]["intValue"],
                "13"
            );
            assert_eq!(
                find("gen_ai.usage.output_tokens").expect("out")["value"]["intValue"],
                "5"
            );
            assert_eq!(
                find("nod.usage.cost_usd").expect("cost")["value"]["doubleValue"],
                0.5
            );
            assert!(find("nod.usage.estimated_cost_usd").is_none());
        }
        for index in 0..300 {
            telemetry.record(&UsageTelemetryRecord {
                id: format!("u{index}"),
                ..Default::default()
            });
        }
        assert_eq!(telemetry.queue.lock().expect("lock").len(), QUEUE_CAP);
    }

    #[test]
    fn details_mapping_reads_ledger_bag() {
        let details = json!({
            "provider": "openai", "model": "m", "status": "failed",
            "durationMs": 99.0, "inputTokens": 7, "pricing": "fixed",
            "estimateUsd": 0.25,
        });
        let record = record_from_details("id1", Some("turn1"), &details, None);
        assert_eq!(record.provider.as_deref(), Some("openai"));
        assert_eq!(record.status.as_deref(), Some("failed"));
        assert_eq!(record.duration_ms, 99.0);
        assert_eq!(record.input_tokens, Some(7));
        assert_eq!(record.estimate_usd, Some(0.25));
        assert_eq!(record.turn_id.as_deref(), Some("turn1"));
    }
}
