//! Feedback service (port of upstream `src/server/feedback.ts` +
//! `feedback-context.ts` + shared `feedback-activity.ts`, with
//! the diagnostic report builder of `bug-report.ts` and an
//! in-memory diagnostic log standing in for `feedback-log.ts`'s
//! file ring — recording points land with the Phase 4 runtime).
//!
//! Submission lifecycle is ported 1:1: request-hash idempotency,
//! attempt-fenced receipt saves, partial-repair retention, and
//! the unknown-status confirmation window.

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, State};
use axum::http::HeaderValue;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::personal_data::{PersonalProfile, PersonalRedactor};
use crate::redaction::TextRedactor;
use crate::schedules::ServiceError;

const TEXT_LIMIT: usize = 12_000;
const ATTACHMENT_LIMIT: usize = 3;
const ATTACHMENT_BYTES_LIMIT: usize = 2 * 1024 * 1024;
const TOTAL_ATTACHMENT_BYTES: usize = 4 * 1024 * 1024;
const REPORT_BYTES_LIMIT: usize = 512 * 1024;
pub(crate) const REQUEST_BYTES_LIMIT: usize = 7 * 1024 * 1024;
pub(crate) const REPORT_BODY_LIMIT: usize = 262_144;
const ATTACHMENT_MIME_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/webp",
    "application/pdf",
    "text/plain",
    "application/json",
    "text/csv",
];
const INTEGRATION_IDS: &[&str] = &[
    "gmail",
    "googlecalendar",
    "googledrive",
    "googlesheets",
    "googledocs",
    "slack",
    "notion",
    "linear",
    "n8n",
    "outlook",
];

fn fail(status: u16, message: &str) -> ServiceError {
    ServiceError {
        status,
        message: message.to_string(),
        code: None,
        not_run: true,
        extra: None,
    }
}

fn bad(message: &str) -> ServiceError {
    ServiceError::bad_request(message)
}

fn sha256_hex(value: &str) -> String {
    hex(&Sha256::digest(value.as_bytes()))
}

fn sha256_hex_bytes(value: &[u8]) -> String {
    hex(&Sha256::digest(value))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn uuid_v4(value: &str) -> Option<String> {
    let parsed = Uuid::parse_str(value).ok()?;
    if parsed.get_version_num() != 4 {
        return None;
    }
    Some(parsed.to_string())
}

/// Binds a uuid column: sqlx encodes `&str` as TEXT, which
/// Postgres rejects against uuid columns (`uuid = text` has no
/// operator), so ids must bind as typed `Uuid` values.
fn uuid_param(value: &str) -> Result<Uuid, ServiceError> {
    Uuid::parse_str(value).map_err(|error| ServiceError::internal(&error.to_string()))
}

fn now_ms() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp_nanos() as i64 / 1_000_000
}

fn iso_now() -> String {
    crate::memory::now_iso()
}

// ---- Technical context (feedback-context.ts) ------------------------------

#[derive(Debug, Clone, Default)]
pub struct TechnicalContext {
    pub app_version: Option<String>,
    pub app_release: Option<String>,
    pub platform: Option<String>,
    pub development: bool,
    pub source: String,
    pub app_modified: Option<bool>,
}

impl TechnicalContext {
    pub fn new() -> Self {
        Self {
            source: "local-web".to_string(),
            ..Self::default()
        }
    }

    pub fn to_value(&self) -> Value {
        json!({
            "appVersion": self.app_version,
            "appRelease": self.app_release,
            "platform": self.platform,
            "development": self.development,
            "source": self.source,
            "appModified": self.app_modified,
        })
    }
}

fn version_ok(value: &str) -> bool {
    // ^\d{1,6}\.\d{1,6}\.\d{1,6}(?:-(?:alpha|beta|rc|canary|dev)(?:[.-]\d{1,6})?)?$
    let (core, suffix) = match value.split_once('-') {
        Some((core, suffix)) => (core, Some(suffix)),
        None => (value, None),
    };
    let part_ok = |part: &str| {
        !part.is_empty() && part.len() <= 6 && part.bytes().all(|b| b.is_ascii_digit())
    };
    let parts: Vec<&str> = core.split('.').collect();
    if parts.len() != 3 || !parts.iter().all(|p| part_ok(p)) {
        return false;
    }
    match suffix {
        None => true,
        Some(suffix) => {
            let (word, tail) = match suffix.split_once(['.', '-']) {
                Some((word, tail)) => (word, Some(tail)),
                None => (suffix, None),
            };
            matches!(word, "alpha" | "beta" | "rc" | "canary" | "dev") && tail.is_none_or(part_ok)
        }
    }
}

/// Port of `feedbackTechnicalContext` sanitization.
pub fn sanitize_technical_context(input: &TechnicalContext) -> TechnicalContext {
    let app_version = input
        .app_version
        .as_deref()
        .filter(|value| version_ok(value))
        .map(str::to_string);
    let app_release = input.app_release.as_deref().and_then(|value| {
        let commit = value.len() >= 7
            && value.len() <= 64
            && value
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
        if commit || version_ok(value) {
            Some(value.to_string())
        } else {
            None
        }
    });
    let platform = input.platform.as_deref().and_then(|value| {
        let valid = matches!(value, "darwin" | "linux" | "win32")
            || ["darwin-", "linux-", "win32-"].iter().any(|prefix| {
                value
                    .strip_prefix(prefix)
                    .is_some_and(|arch| matches!(arch, "arm64" | "x64" | "ia32" | "arm"))
            });
        if valid { Some(value.to_string()) } else { None }
    });
    TechnicalContext {
        app_version,
        app_release,
        platform,
        development: input.development,
        source: if input.source == "desktop" {
            "desktop".to_string()
        } else {
            "local-web".to_string()
        },
        app_modified: input.app_modified,
    }
}

/// `git status --porcelain=v2 --branch` with a 1s budget (kills the
/// child on expiry), mirroring upstream's `execFile` timeout.
fn git_status_probe(cwd: &std::path::Path) -> Option<String> {
    let mut child = std::process::Command::new("git")
        .args([
            "status",
            "--porcelain=v2",
            "--branch",
            "--untracked-files=normal",
        ])
        .current_dir(cwd)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_status)) => break,
            Ok(None) => {
                if start.elapsed() > Duration::from_secs(1) {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => return None,
        }
    }
    let output = child.wait_with_output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Port of `feedbackContext` (env read + `git status` probe when
/// no release is configured outside desktop mode).
pub async fn feedback_context_from_env(
    get: &dyn Fn(&str) -> Option<String>,
    cwd: &std::path::Path,
) -> TechnicalContext {
    let development = get("NODE_ENV").as_deref() != Some("production");
    let mut app_release = get("NOD_APP_RELEASE").and_then(|v| {
        let trimmed = v.trim().to_string();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    });
    let mut app_modified = match get("NOD_APP_MODIFIED").as_deref() {
        Some("true") => Some(true),
        Some("false") => Some(false),
        _ => None,
    };
    if app_release.is_none() && get("NOD_DESKTOP").as_deref() != Some("true") {
        let cwd = cwd.to_path_buf();
        let probe = tokio::task::spawn_blocking(move || git_status_probe(&cwd)).await;
        if let Ok(Some(stdout)) = probe {
            let stdout = &stdout[..stdout.len().min(512 * 1024)];
            let head = stdout
                .lines()
                .find_map(|line| line.strip_prefix("# branch.oid "))
                .unwrap_or("");
            let commit_ok = (40..=64).contains(&head.len())
                && head
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
            if commit_ok {
                app_release = Some(head.to_string());
                app_modified = Some(
                    stdout
                        .lines()
                        .any(|line| !line.is_empty() && !line.starts_with('#')),
                );
            }
        }
    }
    let platform = format!(
        "{}-{}",
        match std::env::consts::OS {
            "macos" => "darwin",
            "windows" => "win32",
            other => other,
        },
        match std::env::consts::ARCH {
            "x86_64" => "x64",
            "aarch64" => "arm64",
            other => other,
        }
    );
    sanitize_technical_context(&TechnicalContext {
        app_version: get("NOD_APP_VERSION")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty()),
        app_release,
        platform: Some(platform),
        development,
        source: if get("NOD_DESKTOP").as_deref() == Some("true") {
            "desktop".to_string()
        } else {
            "local-web".to_string()
        },
        app_modified,
    })
}

// ---- Feedback activity (shared/feedback-activity.ts) ----------------------

#[derive(Debug, Clone)]
pub struct FeedbackActivity {
    pub source: String,
    pub age_ms: i64,
    pub event: String,
    pub properties: Map<String, Value>,
}

const ACTIVITY_AREAS: &[&str] = &[
    "application",
    "onboarding",
    "chat",
    "settings",
    "apps",
    "models",
    "browser",
    "channels",
    "tasks",
    "usage",
    "vault",
    "feedback",
    "other",
];
const ACTIVITY_ACTIONS: &[&str] = &[
    "load",
    "save",
    "send",
    "connect",
    "disconnect",
    "prepare",
    "stop",
    "render",
];
const ACTIVITY_FAILURES: &[&str] = &[
    "authentication",
    "permission",
    "rate_limited",
    "timeout",
    "unavailable",
    "invalid_request",
    "cancelled",
    "unknown",
    "invalid_configuration",
    "authorization_failed",
    "verification_failed",
];

fn activity_field_allowed(event: &str, key: &str, value: &Value) -> Option<Value> {
    let enum_values: &[&str] = match (event, key) {
        ("screen", "screen") => &[
            "/",
            "/onboarding",
            "/apps",
            "/channels",
            "/tasks",
            "/usage",
            "/vault",
            "/artifacts",
            "/settings",
            "/browser",
            "/payments",
            "/not-found",
        ],
        ("request_failed", "area") | ("ui_error", "area") => ACTIVITY_AREAS,
        ("request_failed", "method") => &["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "other"],
        ("request_failed", "reason") => &["http", "network", "timeout", "invalid_response"],
        ("ui_error", "action") => ACTIVITY_ACTIONS,
        ("connection_changed", "connection_method") => {
            &["managed_app", "browser", "http", "mcp", "cli"]
        }
        ("connection_changed", "status") => &["started", "connected", "failed", "disconnected"],
        ("connection_changed", "failure_reason") => ACTIVITY_FAILURES,
        ("model_connection_changed", "provider") => &[
            "openai",
            "anthropic",
            "openrouter",
            "amazon-bedrock",
            "google-vertex",
            "azure",
            "compatible",
            "bifrost",
            "other",
        ],
        ("model_connection_changed", "method") => &["api_key", "subscription", "oauth"],
        ("model_connection_changed", "status") => {
            &["started", "connected", "failed", "disconnected"]
        }
        ("service_used", "connection_method") => &["managed_app", "browser", "http", "mcp", "cli"],
        ("service_used", "outcome") => &["succeeded", "failed", "cancelled"],
        ("service_used", "failure_reason") => ACTIVITY_FAILURES,
        _ => &[],
    };
    if !enum_values.is_empty() {
        return value
            .as_str()
            .filter(|candidate| enum_values.contains(candidate))
            .map(Value::from);
    }
    match (event, key) {
        ("connection_changed", "app") | ("service_used", "app") => {
            let text = value.as_str()?;
            if INTEGRATION_IDS.contains(&text) {
                Some(Value::from(text))
            } else {
                Some(Value::from("custom"))
            }
        }
        ("request_failed", "status") => int_within(value, 599),
        ("service_used", "duration_ms") => int_within(value, 86_400_000),
        _ => None,
    }
}

fn int_within(value: &Value, max: i64) -> Option<Value> {
    let n = value.as_i64()?;
    if value.as_f64().is_some_and(|f| f.fract() != 0.0) {
        return None;
    }
    (0..=max).contains(&n).then(|| Value::from(n))
}

fn activity_properties(event: &str, value: &Value) -> Option<Map<String, Value>> {
    if !matches!(
        event,
        "screen"
            | "request_failed"
            | "ui_error"
            | "connection_changed"
            | "model_connection_changed"
            | "service_used"
    ) {
        return None;
    }
    let input = value.as_object()?;
    let keys: &[&str] = match event {
        "screen" => &["screen"],
        "request_failed" => &["area", "method", "status", "reason"],
        "ui_error" => &["area", "action"],
        "connection_changed" => &["app", "connection_method", "status", "failure_reason"],
        "model_connection_changed" => &["provider", "method", "status"],
        _ => &[
            "app",
            "connection_method",
            "outcome",
            "duration_ms",
            "failure_reason",
        ],
    };
    let mut output = Map::new();
    for key in keys {
        if let Some(item) = input.get(*key)
            && let Some(clean) = activity_field_allowed(event, key, item)
        {
            output.insert(key.to_string(), clean);
        }
    }
    if output.is_empty() {
        None
    } else {
        Some(output)
    }
}

/// Port of `parseFeedbackActivity`.
pub fn parse_feedback_activity(value: &Value) -> Vec<FeedbackActivity> {
    let Some(items) = value.as_array() else {
        return Vec::new();
    };
    let mut result = Vec::new();
    for item in items.iter().rev().take(100).rev() {
        let Some(row) = item.as_object() else {
            continue;
        };
        let Some(event) = row.get("event").and_then(Value::as_str) else {
            continue;
        };
        let Some(properties) = row
            .get("properties")
            .and_then(|props| activity_properties(event, props))
        else {
            continue;
        };
        let Some(source) = row
            .get("source")
            .and_then(Value::as_str)
            .filter(|source| matches!(*source, "app" | "runtime"))
        else {
            continue;
        };
        let Some(age) = row.get("ageMs").and_then(Value::as_f64) else {
            continue;
        };
        if !age.is_finite() || !(0.0..=1_800_000.0).contains(&age) {
            continue;
        }
        result.push(FeedbackActivity {
            source: source.to_string(),
            age_ms: ((age as i64) / 1000) * 1000,
            event: event.to_string(),
            properties,
        });
    }
    result
}

/// Client-side activity ring (upstream `createFeedbackActivity`).
pub struct FeedbackActivityLog {
    entries: Vec<(i64, String, Map<String, Value>)>,
    last_screen: Option<(i64, String)>,
    source: String,
}

impl FeedbackActivityLog {
    pub fn new(source: &str) -> Self {
        Self {
            entries: Vec::new(),
            last_screen: None,
            source: source.to_string(),
        }
    }

    pub fn record(&mut self, event: &str, value: &Value) {
        let Some(clean) = activity_properties(event, value) else {
            return;
        };
        let at = now_ms();
        if event == "screen"
            && let Some(screen) = clean.get("screen").and_then(Value::as_str)
            && self
                .last_screen
                .as_ref()
                .is_some_and(|(last_at, last)| last == screen && at - last_at <= 1_800_000)
        {
            return;
        }
        if event == "screen"
            && let Some(screen) = clean.get("screen").and_then(Value::as_str)
        {
            self.last_screen = Some((at, screen.to_string()));
        }
        self.entries.push((at, event.to_string(), clean));
        if self.entries.len() > 100 {
            self.entries.remove(0);
        }
    }

    pub fn snapshot(&self) -> Vec<FeedbackActivity> {
        let now = now_ms();
        let rows: Vec<Value> = self
            .entries
            .iter()
            .map(|(at, event, properties)| {
                json!({
                    "source": self.source,
                    "ageMs": now - at,
                    "event": event,
                    "properties": Value::Object(properties.clone()),
                })
            })
            .collect();
        parse_feedback_activity(&Value::Array(rows))
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.last_screen = None;
    }
}

// ---- Diagnostic log (in-memory stand-in for feedback-log.ts) --------------

#[derive(Debug, Clone)]
pub struct LogScope {
    pub turn_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub call_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub event: String,
    pub at_ms: i64,
    pub data: Value,
    pub scope: LogScope,
}

struct LogState {
    entries: VecDeque<LogEntry>,
    dropped: u64,
    truncated: bool,
}

const LOG_CAP: usize = 2000;
const LOG_RETENTION_MS: i64 = 86_400_000;

/// In-memory diagnostic log. Upstream persists a sanitized ring
/// to disk so reports survive restarts; recording points set in
/// `record()` already sanitize, and file persistence can land
/// with the runtime events that feed it.
pub struct FeedbackLog {
    state: Mutex<LogState>,
    secrets: Vec<String>,
}

impl FeedbackLog {
    pub fn new(secrets: Vec<String>) -> Self {
        Self {
            state: Mutex::new(LogState {
                entries: VecDeque::new(),
                dropped: 0,
                truncated: false,
            }),
            secrets,
        }
    }

    pub fn record(&self, event: &str, data: &Value, scope: LogScope) {
        if !matches!(event, "tool_start" | "tool_end" | "failure" | "activity") {
            return;
        }
        let sanitized = crate::redaction::redact_value_with_limits(
            data,
            &self.secrets,
            Some(32_000),
            Some(160_000),
        );
        let mut state = self.state.lock().expect("feedback log lock");
        while state
            .entries
            .front()
            .is_some_and(|entry| entry.at_ms < now_ms() - LOG_RETENTION_MS)
        {
            state.entries.pop_front();
            state.dropped += 1;
        }
        if state.entries.len() >= LOG_CAP {
            state.entries.pop_front();
            state.dropped += 1;
            state.truncated = true;
        }
        state.entries.push_back(LogEntry {
            event: event.to_string(),
            at_ms: now_ms(),
            data: sanitized,
            scope,
        });
    }

    pub fn snapshot(&self) -> (Vec<LogEntry>, Value) {
        let state = self.state.lock().expect("feedback log lock");
        let coverage = json!({
            "hours": 24,
            "dropped": state.dropped,
            "truncated": state.truncated,
            "unavailable": false,
        });
        (state.entries.iter().cloned().collect(), coverage)
    }
}

// ---- Delivery port + factory -----------------------------------------------

#[async_trait::async_trait]
pub trait FeedbackDeliveryPort: Send + Sync {
    fn configured(&self) -> bool;
    fn recipient(&self) -> Option<String>;
    async fn submit(&self, envelope: &Value) -> Value;
    async fn status(&self, submission_id: &str, payload_hash: &str) -> Value;
}

/// Upstream composition fallback when no feedback provider is
/// constructed: everything is rejected.
pub struct UnconfiguredFeedbackDelivery;

#[async_trait::async_trait]
impl FeedbackDeliveryPort for UnconfiguredFeedbackDelivery {
    fn configured(&self) -> bool {
        false
    }

    fn recipient(&self) -> Option<String> {
        None
    }

    async fn submit(&self, envelope: &Value) -> Value {
        json!({
            "submissionId": envelope.get("submissionId"),
            "status": "rejected",
        })
    }

    async fn status(&self, submission_id: &str, _payload_hash: &str) -> Value {
        json!({ "submissionId": submission_id, "status": "rejected" })
    }
}

#[async_trait::async_trait]
impl FeedbackDeliveryPort for nod_providers::N8nFeedback {
    fn configured(&self) -> bool {
        self.configured()
    }

    fn recipient(&self) -> Option<String> {
        self.recipient().map(str::to_string)
    }

    async fn submit(&self, envelope: &Value) -> Value {
        self.submit(envelope).await
    }

    async fn status(&self, submission_id: &str, payload_hash: &str) -> Value {
        self.status(submission_id, payload_hash).await
    }
}

pub const DEFAULT_FEEDBACK_URL: &str = "https://internal.users.n8n.cloud/webhook/nod/feedback";

/// Port of `createFeedbackDelivery`.
pub fn create_feedback_delivery(
    get: &dyn Fn(&str) -> Option<String>,
) -> Result<Arc<dyn FeedbackDeliveryPort>, String> {
    let url = get("NOD_FEEDBACK_URL")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_FEEDBACK_URL.to_string());
    // Drafts stay local and new submissions are unavailable in this build.
    let enabled = false;
    let prefix = get("NOD_FEEDBACK_RECEIPT_URL_PREFIX").filter(|v| !v.is_empty());
    if enabled && url != DEFAULT_FEEDBACK_URL && prefix.is_none() {
        return Err(
            "Set NOD_FEEDBACK_RECEIPT_URL_PREFIX when using a custom feedback intake.".to_string(),
        );
    }
    let is_default = url == DEFAULT_FEEDBACK_URL;
    let client = nod_providers::N8nFeedback::new(
        enabled,
        Some(&url),
        get("NOD_FEEDBACK_TOKEN").filter(|v| !v.is_empty()),
        if is_default { None } else { prefix.as_deref() },
        if is_default {
            Some("n8n".to_string())
        } else {
            None
        },
    )
    .map_err(|error| error.to_string())?;
    Ok(Arc::new(client))
}

// ---- Submission validation + attachments -----------------------------------

#[derive(Debug, Clone)]
pub struct AttachmentInput {
    pub name: String,
    pub mime_type: String,
    pub data: String,
}

#[derive(Debug, Clone)]
pub struct SubmissionInput {
    pub submission_id: String,
    pub category: String,
    pub feedback: String,
    pub tech: TechnicalContext,
    pub report_id: Option<String>,
    pub attachments: Vec<AttachmentInput>,
}

fn strict_keys(map: &Map<String, Value>, allowed: &[&str]) -> bool {
    map.keys().all(|key| allowed.contains(&key.as_str()))
}

fn trimmed_string(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key)
        .and_then(Value::as_str)
        .map(|value| value.trim().to_string())
}

fn parse_submission(body: &Value) -> Result<SubmissionInput, ServiceError> {
    let invalid = || bad("Check the supplied values.");
    let map = body.as_object().ok_or_else(invalid)?;
    if !strict_keys(
        map,
        &[
            "submissionId",
            "category",
            "feedback",
            "appVersion",
            "appRelease",
            "platform",
            "development",
            "source",
            "appModified",
            "reportId",
            "attachments",
        ],
    ) {
        return Err(invalid());
    }
    let submission_id = map
        .get("submissionId")
        .and_then(Value::as_str)
        .and_then(uuid_v4)
        .ok_or_else(invalid)?;
    let category = map
        .get("category")
        .and_then(Value::as_str)
        .filter(|value| matches!(*value, "bug" | "feature" | "other"))
        .ok_or_else(invalid)?
        .to_string();
    let feedback = trimmed_string(map, "feedback")
        .filter(|value| !value.is_empty() && value.chars().count() <= TEXT_LIMIT)
        .ok_or_else(invalid)?;
    let nullable_text =
        |key: &str, max: usize, min: usize| -> Result<Option<String>, ServiceError> {
            match map.get(key) {
                None => Err(invalid()),
                Some(Value::Null) => Ok(None),
                Some(Value::String(text)) => {
                    let trimmed = text.trim().to_string();
                    if trimmed.chars().count() < min || trimmed.chars().count() > max {
                        Err(invalid())
                    } else {
                        Ok(Some(trimmed))
                    }
                }
                Some(_) => Err(invalid()),
            }
        };
    let development = map
        .get("development")
        .and_then(Value::as_bool)
        .ok_or_else(invalid)?;
    let source = map
        .get("source")
        .and_then(Value::as_str)
        .filter(|value| matches!(*value, "desktop" | "local-web"))
        .ok_or_else(invalid)?
        .to_string();
    let app_modified = match map.get("appModified") {
        Some(Value::Null) | None => {
            if map.get("appModified").is_none() {
                return Err(invalid());
            }
            None
        }
        Some(Value::Bool(flag)) => Some(*flag),
        Some(_) => return Err(invalid()),
    };
    let report_id = match map.get("reportId") {
        Some(Value::Null) => None,
        Some(Value::String(text)) => Some(uuid_v4(text).ok_or_else(invalid)?),
        _ => return Err(invalid()),
    };
    let mut attachments = Vec::new();
    let raw_attachments = map
        .get("attachments")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    if raw_attachments.len() > ATTACHMENT_LIMIT {
        return Err(invalid());
    }
    let data_limit = (ATTACHMENT_BYTES_LIMIT / 3 + 1) * 4;
    for item in raw_attachments {
        let Some(item_map) = item.as_object() else {
            return Err(invalid());
        };
        if !strict_keys(item_map, &["name", "mimeType", "data"]) {
            return Err(invalid());
        }
        let name = trimmed_string(item_map, "name")
            .filter(|name| {
                !name.is_empty()
                    && name.chars().count() <= 160
                    && !name
                        .chars()
                        .any(|c| c == '/' || c == '\\' || (c as u32) < 0x20)
            })
            .ok_or_else(invalid)?;
        let mime_type = item_map
            .get("mimeType")
            .and_then(Value::as_str)
            .filter(|mime| ATTACHMENT_MIME_TYPES.contains(mime))
            .ok_or_else(invalid)?
            .to_string();
        let data = item_map
            .get("data")
            .and_then(Value::as_str)
            .filter(|data| data.chars().count() <= data_limit)
            .ok_or_else(invalid)?
            .to_string();
        attachments.push(AttachmentInput {
            name,
            mime_type,
            data,
        });
    }
    Ok(SubmissionInput {
        submission_id,
        category,
        feedback,
        tech: TechnicalContext {
            app_version: nullable_text("appVersion", 100, 1)?,
            app_release: nullable_text("appRelease", 200, 0)?,
            platform: nullable_text("platform", 100, 0)?,
            development,
            source,
            app_modified,
        },
        report_id,
        attachments,
    })
}

fn submission_request_value(input: &SubmissionInput) -> Value {
    json!({
        "submissionId": input.submission_id,
        "category": input.category,
        "feedback": input.feedback,
        "appVersion": input.tech.app_version,
        "appRelease": input.tech.app_release,
        "platform": input.tech.platform,
        "development": input.tech.development,
        "source": input.tech.source,
        "appModified": input.tech.app_modified,
        "reportId": input.report_id,
        "attachments": input.attachments.iter().map(|a| json!({
            "name": a.name,
            "mimeType": a.mime_type,
            "data": a.data,
        })).collect::<Vec<_>>(),
    })
}

fn validate_attachment(file: &AttachmentInput) -> Result<Value, ServiceError> {
    use base64::Engine;
    let engine = base64::engine::general_purpose::STANDARD;
    let bytes = engine
        .decode(&file.data)
        .map_err(|_| fail(400, "Choose a supported attachment up to 2 MB."))?;
    if bytes.is_empty()
        || bytes.len() > ATTACHMENT_BYTES_LIMIT
        || engine.encode(&bytes) != file.data
    {
        return Err(fail(400, "Choose a supported attachment up to 2 MB."));
    }
    let matches = match file.mime_type.as_str() {
        "image/png" => bytes.starts_with(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
        "image/jpeg" => bytes.starts_with(&[0xff, 0xd8, 0xff]),
        "image/webp" => bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        "application/pdf" => bytes.starts_with(b"%PDF-"),
        "text/plain" | "text/csv" | "application/json" => {
            let Ok(content) = std::str::from_utf8(&bytes) else {
                return Err(fail(400, "The attachment does not match its file type."));
            };
            if content.contains('\0') {
                false
            } else if file.mime_type == "application/json" {
                serde_json::from_str::<Value>(content.trim_start_matches('\u{feff}')).is_ok()
            } else {
                true
            }
        }
        _ => false,
    };
    if !matches {
        return Err(fail(400, "The attachment does not match its file type."));
    }
    Ok(json!({
        "name": file.name,
        "mimeType": file.mime_type,
        "data": file.data,
        "sha256": sha256_hex_bytes(&bytes),
    }))
}

// ---- Service -----------------------------------------------------------------

type SubmissionRow = (
    String,
    String,
    Option<String>,
    String,
    String,
    i64,
    time::OffsetDateTime,
);

const ROW_COLUMNS: &str =
    "id::text,status,issue_url,request_hash,payload_hash,attempt::bigint,created_at";

fn row_receipt(
    id: &str,
    status: &str,
    issue_url: &Option<String>,
    repairs: &HashMap<String, Repair>,
) -> Value {
    let mut receipt = json!({ "submissionId": id, "status": status });
    if let Some(issue_url) = issue_url {
        receipt["issueUrl"] = json!(issue_url);
    }
    if status == "partial" {
        receipt["canRetryAttachments"] = json!(repairs.contains_key(id));
    }
    receipt
}

struct StoredReport {
    content: String,
    expires_ms: i64,
}

struct ReportStore {
    order: VecDeque<String>,
    map: HashMap<String, StoredReport>,
}

struct Repair {
    envelope: Value,
    expires_ms: i64,
}

/// Feedback service (upstream `registerFeedback`): owns the
/// submissions table lifecycle, in-memory report snapshots (1h,
/// max 5) and partial-repair envelopes (1h, max 5).
pub struct FeedbackService {
    pool: PgPool,
    owner_id: String,
    delivery: Arc<dyn FeedbackDeliveryPort>,
    context: TechnicalContext,
    analytics: Option<Arc<crate::analytics::AnalyticsService>>,
    activity: Arc<Mutex<FeedbackActivityLog>>,
    log: Arc<FeedbackLog>,
    secrets: Vec<String>,
    profile: Arc<dyn Fn() -> PersonalProfile + Send + Sync>,
    provider: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    model: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    trust_model: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    data_root: Option<std::path::PathBuf>,
    reports: Mutex<ReportStore>,
    repairs: Mutex<HashMap<String, Repair>>,
    pending: Mutex<HashSet<String>>,
}

impl FeedbackService {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        delivery: Arc<dyn FeedbackDeliveryPort>,
        context: TechnicalContext,
    ) -> Self {
        let secrets = crate::redaction::environment_secrets_from_process();
        Self {
            pool,
            owner_id,
            delivery,
            context: sanitize_technical_context(&context),
            analytics: None,
            activity: Arc::new(Mutex::new(FeedbackActivityLog::new("runtime"))),
            log: Arc::new(FeedbackLog::new(secrets.clone())),
            secrets,
            profile: Arc::new(PersonalProfile::default),
            provider: Arc::new(|| None),
            model: Arc::new(|| None),
            trust_model: Arc::new(|| None),
            data_root: None,
            reports: Mutex::new(ReportStore {
                order: VecDeque::new(),
                map: HashMap::new(),
            }),
            repairs: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashSet::new()),
        }
    }

    pub fn with_analytics(mut self, analytics: Arc<crate::analytics::AnalyticsService>) -> Self {
        self.analytics = Some(analytics);
        self
    }

    pub fn with_runtime(
        mut self,
        provider: Option<String>,
        model: Option<String>,
        trust_model: Option<String>,
    ) -> Self {
        self.provider = Arc::new(move || provider.clone());
        self.model = Arc::new(move || model.clone());
        self.trust_model = Arc::new(move || trust_model.clone());
        self
    }

    /// Live runtime getters (Phase 4 Slice 6): each report asks
    /// the current model selection, so a selection change is
    /// reflected without a restart.
    pub fn with_runtime_getters(
        mut self,
        provider: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        model: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        trust_model: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    ) -> Self {
        self.provider = provider;
        self.model = model;
        self.trust_model = trust_model;
        self
    }

    pub fn with_data_root(mut self, root: std::path::PathBuf) -> Self {
        self.data_root = Some(root);
        self
    }

    pub fn log(&self) -> Arc<FeedbackLog> {
        self.log.clone()
    }

    pub fn available(&self) -> bool {
        self.delivery.configured()
    }

    pub fn activity(&self) -> Arc<Mutex<FeedbackActivityLog>> {
        self.activity.clone()
    }

    pub fn configured(&self) -> bool {
        self.delivery.configured()
    }

    pub fn recipient(&self) -> Option<String> {
        self.delivery.recipient()
    }

    /// Upstream `GET /api/feedback/context` payload.
    pub fn context_value(&self) -> Value {
        let mut value = self.context.to_value();
        value["enabled"] = json!(self.configured());
        value["recipient"] = json!(self.recipient());
        value
    }

    pub async fn initialize(&self) -> Result<(), ServiceError> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS feedback_submissions (
               owner_id text NOT NULL, id uuid NOT NULL, request_hash text NOT NULL,
               payload_hash text NOT NULL, status text NOT NULL, issue_url text,
               created_at timestamptz NOT NULL DEFAULT now(),
               updated_at timestamptz NOT NULL DEFAULT now(),
               PRIMARY KEY(owner_id,id))",
        )
        .execute(&self.pool)
        .await
        .map_err(|e| ServiceError::internal(&e.to_string()))?;
        sqlx::query(
            "ALTER TABLE feedback_submissions ADD COLUMN IF NOT EXISTS attempt integer NOT NULL DEFAULT 0",
        )
        .execute(&self.pool)
        .await
        .map_err(|e| ServiceError::internal(&e.to_string()))?;
        Ok(())
    }

    fn sweep(&self) {
        let now = now_ms();
        let mut reports = self.reports.lock().expect("reports lock");
        let expired_reports: Vec<String> = reports
            .map
            .iter()
            .filter(|(_, report)| report.expires_ms <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired_reports {
            reports.map.remove(&id);
        }
        let valid: Vec<String> = reports
            .order
            .iter()
            .filter(|id| reports.map.contains_key(*id))
            .cloned()
            .collect();
        reports.order = valid.into_iter().collect();
        let mut repairs = self.repairs.lock().expect("repairs lock");
        repairs.retain(|_, repair| repair.expires_ms > now);
    }

    async fn select_row(&self, id: &str) -> Result<Option<SubmissionRow>, ServiceError> {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {ROW_COLUMNS} FROM feedback_submissions WHERE owner_id=$1 AND id=$2"
        )))
        .bind(&self.owner_id)
        .bind(uuid_param(id)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| ServiceError::internal(&e.to_string()))
    }

    fn rejection_claim(row: &SubmissionRow) -> bool {
        row.1 == "rejected" && row.3.is_empty() && row.4.is_empty()
    }

    async fn save(&self, receipt: &Value, attempt: i64) -> Result<Value, ServiceError> {
        let submission_id = receipt
            .get("submissionId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let status = receipt
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let issue_url = receipt
            .get("issueUrl")
            .and_then(Value::as_str)
            .map(str::to_string);
        let updated: Option<(String, String, Option<String>)> = sqlx::query_as(
            "UPDATE feedback_submissions SET status=CASE WHEN status='partial' AND $3<>'submitted' THEN 'partial' ELSE $3 END, issue_url=COALESCE($4,issue_url),updated_at=now() WHERE owner_id=$1 AND id=$2 AND attempt=$5 AND status<>'submitted' RETURNING id::text,status,issue_url",
        )
        .bind(&self.owner_id)
        .bind(uuid_param(&submission_id)?)
        .bind(&status)
        .bind(&issue_url)
        .bind(attempt)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| ServiceError::internal(&e.to_string()))?;
        if let Some((id, new_status, stored_issue)) = updated {
            if matches!(new_status.as_str(), "submitted" | "rejected") {
                self.repairs.lock().expect("repairs lock").remove(&id);
            }
            let repairs = self.repairs.lock().expect("repairs lock");
            let mut result = row_receipt(&id, &new_status, &stored_issue, &repairs);
            if let Some(message) = receipt.get("message") {
                result["message"] = message.clone();
            }
            return Ok(result);
        }
        let stored = self.select_row(&submission_id).await?;
        match stored {
            Some(row) => {
                let repairs = self.repairs.lock().expect("repairs lock");
                Ok(row_receipt(&row.0, &row.1, &row.2, &repairs))
            }
            None => Ok(json!({
                "submissionId": submission_id,
                "status": "unknown",
            })),
        }
    }

    /// Upstream `deliver`.
    pub async fn deliver(
        &self,
        input: SubmissionInput,
        started: Instant,
        retry: bool,
    ) -> Result<Value, ServiceError> {
        if !self.delivery.configured() {
            return Err(fail(503, "Feedback sending is not configured yet."));
        }
        let request_hash = sha256_hex(&submission_request_value(&input).to_string());
        if let Some(row) = self.select_row(&input.submission_id).await?
            && !(retry && row.1 == "rejected")
        {
            if row.3 != request_hash && !Self::rejection_claim(&row) {
                return Err(fail(409, "This submission already has different content."));
            }
            let repairs = self.repairs.lock().expect("repairs lock");
            return Ok(row_receipt(&row.0, &row.1, &row.2, &repairs));
        }
        self.sweep();
        let report_snapshot = match &input.report_id {
            Some(report_id) => {
                let reports = self.reports.lock().expect("reports lock");
                reports.map.get(report_id).map(|r| r.content.clone())
            }
            None => None,
        };
        if input.report_id.is_some() && report_snapshot.is_none() {
            return Err(fail(410, "Refresh the diagnostic report before sending."));
        }
        let mut attachments: Vec<Value> = Vec::new();
        let mut total_bytes = 0usize;
        for file in &input.attachments {
            let validated = validate_attachment(file)?;
            let data_len = validated["data"]
                .as_str()
                .map(|data| data.len() * 3 / 4)
                .unwrap_or(0);
            total_bytes += data_len;
            attachments.push(validated);
        }
        if total_bytes > TOTAL_ATTACHMENT_BYTES {
            return Err(fail(413, "Attachments must total no more than 4 MB."));
        }
        let report_file: Option<Value> = report_snapshot.map(|content| {
            json!({
                "name": "nod-diagnostic-report.json",
                "mimeType": "application/json",
                "data": base64_encode(content.as_bytes()),
                "sha256": sha256_hex(&content),
            })
        });
        let tech = sanitize_technical_context(&input.tech);
        let canonical = json!({
            "schemaVersion": 1,
            "submissionId": input.submission_id,
            "category": input.category,
            "feedback": input.feedback,
            "computerName": Value::Null,
            "appVersion": tech.app_version,
            "appRelease": tech.app_release,
            "platform": tech.platform,
            "development": tech.development,
            "source": tech.source,
            "appModified": tech.app_modified,
            "report": report_file,
            "attachments": attachments,
        });
        let payload_hash = sha256_hex(&canonical.to_string());
        let mut envelope = canonical.clone();
        envelope["payloadHash"] = json!(payload_hash);

        let inserted: Option<(i64,)> = if retry {
            sqlx::query_as(
                "INSERT INTO feedback_submissions(owner_id,id,request_hash,payload_hash,status) VALUES($1,$2,$3,$4,'unknown') ON CONFLICT(owner_id,id) DO UPDATE SET request_hash=EXCLUDED.request_hash, payload_hash=EXCLUDED.payload_hash,status='unknown',issue_url=NULL, attempt=feedback_submissions.attempt+1,created_at=now(),updated_at=now() WHERE feedback_submissions.status='rejected' RETURNING attempt::bigint",
            )
            .bind(&self.owner_id)
            .bind(uuid_param(&input.submission_id)?)
            .bind(&request_hash)
            .bind(&payload_hash)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ServiceError::internal(&e.to_string()))?
        } else {
            sqlx::query_as(
                "INSERT INTO feedback_submissions(owner_id,id,request_hash,payload_hash,status) VALUES($1,$2,$3,$4,'unknown') ON CONFLICT(owner_id,id) DO NOTHING RETURNING attempt::bigint",
            )
            .bind(&self.owner_id)
            .bind(uuid_param(&input.submission_id)?)
            .bind(&request_hash)
            .bind(&payload_hash)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ServiceError::internal(&e.to_string()))?
        };
        let Some((attempt,)) = inserted else {
            let winner = self.select_row(&input.submission_id).await?;
            let Some(winner) = winner else {
                return Err(ServiceError::internal("feedback submission vanished"));
            };
            if winner.3 != request_hash && !Self::rejection_claim(&winner) {
                return Err(fail(409, "This submission already has different content."));
            }
            let repairs = self.repairs.lock().expect("repairs lock");
            return Ok(row_receipt(&winner.0, &winner.1, &winner.2, &repairs));
        };
        self.pending
            .lock()
            .expect("pending lock")
            .insert(input.submission_id.clone());
        {
            let mut repairs = self.repairs.lock().expect("repairs lock");
            if repairs.len() >= 5
                && !repairs.contains_key(&input.submission_id)
                && let Some(oldest) = repairs.keys().next().cloned()
            {
                repairs.remove(&oldest);
            }
            repairs.insert(
                input.submission_id.clone(),
                Repair {
                    envelope: envelope.clone(),
                    expires_ms: now_ms() + 3_600_000,
                },
            );
        }
        let outcome = async {
            if started.elapsed() > Duration::from_secs(60) {
                return self
                    .save(
                        &json!({
                            "submissionId": input.submission_id,
                            "status": "rejected",
                        }),
                        attempt,
                    )
                    .await;
            }
            let delivered = self.delivery.submit(&envelope).await;
            let saved = self.save(&delivered, attempt).await;
            if let Ok(saved) = &saved
                && matches!(
                    saved.get("status").and_then(Value::as_str),
                    Some("submitted" | "partial")
                )
                && let Some(analytics) = &self.analytics
            {
                analytics.capture(
                    &self.owner_id,
                    "feedback_sent",
                    &json!({
                        "category": input.category,
                        "has_attachments": !input.attachments.is_empty(),
                        "has_report": input.report_id.is_some(),
                    }),
                    crate::analytics::Delivery::default(),
                );
            }
            saved
        }
        .await;
        self.pending
            .lock()
            .expect("pending lock")
            .remove(&input.submission_id);
        outcome
    }

    async fn sent_receipt(&self, id: &str) -> Result<Option<Value>, ServiceError> {
        let Some(row) = self.select_row(id).await? else {
            return Ok(None);
        };
        if row.1 == "rejected" {
            return Ok(None);
        }
        let repairs = self.repairs.lock().expect("repairs lock");
        Ok(Some(row_receipt(&row.0, &row.1, &row.2, &repairs)))
    }

    async fn draft_summary(&self, id: &str) -> Result<Option<String>, ServiceError> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT summary FROM feedback_drafts WHERE owner_id=$1 AND id=$2")
                .bind(&self.owner_id)
                .bind(uuid_param(id)?)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| ServiceError::internal(&e.to_string()))?;
        Ok(row.map(|(summary,)| summary))
    }

    /// Upstream `sendDraft`.
    pub async fn send_draft(
        &self,
        id: &str,
        report_id: Option<String>,
        started: Instant,
    ) -> Result<Value, ServiceError> {
        let Some(summary) = self.draft_summary(id).await? else {
            return Err(fail(404, "This bug report is no longer available."));
        };
        if let Some(sent) = self.sent_receipt(id).await? {
            return Ok(sent);
        }
        self.deliver(
            SubmissionInput {
                submission_id: id.to_string(),
                category: "bug".to_string(),
                feedback: summary,
                tech: self.context.clone(),
                report_id,
                attachments: Vec::new(),
            },
            started,
            true,
        )
        .await
    }

    /// Upstream `draftFor` (bug-report composer lookup).
    pub async fn draft_for(
        &self,
        thread_id: &str,
        source_message_id: Option<&str>,
    ) -> Result<Option<Value>, ServiceError> {
        let replied: Option<String> = match source_message_id {
            Some(source) => {
                let row: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT r.presentation->>'draftId' AS id FROM messages m JOIN messages r ON r.id=m.reply_to_message_id AND r.owner_id=m.owner_id WHERE m.owner_id=$1 AND m.id=$2 AND r.presentation->>'type'='bug-report'",
                )
                .bind(&self.owner_id)
                .bind(uuid_param(source)?)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| ServiceError::internal(&e.to_string()))?;
                row.and_then(|(id,)| id)
            }
            None => None,
        };
        let row: Option<(String, String)> = if let Some(draft_id) = &replied {
            sqlx::query_as(
                "SELECT id::text,summary FROM feedback_drafts WHERE owner_id=$1 AND thread_id=$2 AND id=$3",
            )
            .bind(&self.owner_id)
            .bind(uuid_param(thread_id)?)
            .bind(uuid_param(draft_id)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ServiceError::internal(&e.to_string()))?
        } else {
            sqlx::query_as(
                "SELECT d.id::text,d.summary FROM feedback_drafts d WHERE d.owner_id=$1 AND d.thread_id=$2 AND d.created_at > now() - interval '1 day' AND NOT EXISTS (SELECT 1 FROM feedback_submissions s WHERE s.owner_id=$1 AND s.id=d.id AND s.status<>'rejected') ORDER BY d.created_at DESC LIMIT 1",
            )
            .bind(&self.owner_id)
            .bind(uuid_param(thread_id)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| ServiceError::internal(&e.to_string()))?
        };
        let Some((id, summary)) = row else {
            return Ok(None);
        };
        let sent = self.sent_receipt(&id).await?;
        Ok(Some(json!({ "id": id, "summary": summary, "sent": sent })))
    }

    /// Upstream `GET /api/feedback/:id` flow.
    pub async fn status(&self, id: &str) -> Result<Value, ServiceError> {
        sqlx::query(
            "INSERT INTO feedback_submissions(owner_id,id,request_hash,payload_hash,status) VALUES($1,$2,'','','rejected') ON CONFLICT DO NOTHING",
        )
        .bind(&self.owner_id)
        .bind(uuid_param(id)?)
        .execute(&self.pool)
        .await
        .map_err(|e| ServiceError::internal(&e.to_string()))?;
        let Some(row) = self.select_row(id).await? else {
            return Err(ServiceError::internal("feedback submission vanished"));
        };
        self.sweep();
        let receipt = {
            let repairs = self.repairs.lock().expect("repairs lock");
            row_receipt(&row.0, &row.1, &row.2, &repairs)
        };
        let pending = self.pending.lock().expect("pending lock").contains(id);
        if matches!(row.1.as_str(), "submitted" | "rejected") || pending {
            return Ok(receipt);
        }
        let age_ms = now_ms() - row.6.unix_timestamp_nanos() as i64 / 1_000_000;
        if row.1 == "unknown" && age_ms < 300_000 {
            let mut with_message = receipt;
            with_message["message"] =
                json!("Delivery is still being confirmed. Check again in a few minutes.");
            return Ok(with_message);
        }
        if !self.delivery.configured() {
            return Ok(receipt);
        }
        let confirmed = self.delivery.status(id, &row.4).await;
        match self.save(&confirmed, row.5).await {
            Ok(saved) => Ok(saved),
            Err(_) => Ok(receipt),
        }
    }

    /// Upstream `POST /api/feedback/:id/retry` flow.
    pub async fn retry(&self, id: &str) -> Result<Value, ServiceError> {
        self.sweep();
        let Some(row) = self.select_row(id).await? else {
            return Err(fail(
                409,
                "Check the original submission before retrying attachments.",
            ));
        };
        if row.1 != "partial" {
            return Err(fail(
                409,
                "Check the original submission before retrying attachments.",
            ));
        }
        if self.pending.lock().expect("pending lock").contains(id) {
            let repairs = self.repairs.lock().expect("repairs lock");
            return Ok(row_receipt(&row.0, &row.1, &row.2, &repairs));
        }
        let repair = self
            .repairs
            .lock()
            .expect("repairs lock")
            .get(id)
            .cloned_envelope();
        let Some(mut envelope) = repair else {
            return Err(fail(
                410,
                "The original attachments are no longer available. Open the feedback to add them.",
            ));
        };
        if !self.delivery.configured() {
            return Err(fail(503, "Feedback sending is not configured yet."));
        }
        envelope["action"] = json!("repair");
        self.pending
            .lock()
            .expect("pending lock")
            .insert(id.to_string());
        let outcome = self.delivery.submit(&envelope).await;
        let result = match self.save(&outcome, row.5).await {
            Ok(saved) => saved,
            Err(_) => {
                let repairs = self.repairs.lock().expect("repairs lock");
                row_receipt(&row.0, &row.1, &row.2, &repairs)
            }
        };
        self.pending.lock().expect("pending lock").remove(id);
        Ok(result)
    }

    /// Builds the diagnostic report (merging the runtime activity
    /// ring with caller-supplied app activity, as upstream's
    /// `buildReport` closure does), enforces the report size cap,
    /// and stores the snapshot for a later submission.
    pub async fn create_report(
        &self,
        activity: Vec<FeedbackActivity>,
        errors: Vec<ClientErrorInput>,
        errors_available: bool,
        client: Option<Value>,
    ) -> Result<Value, ServiceError> {
        let mut merged = self.activity.lock().expect("activity lock").snapshot();
        merged.extend(activity);
        merged.sort_by_key(|a| std::cmp::Reverse(a.age_ms));
        let content = self
            .build_report(merged, errors, errors_available, client)
            .await?;
        if content.len() > REPORT_BYTES_LIMIT {
            return Err(fail(413, "The diagnostic report is too large."));
        }
        self.sweep();
        let id = Uuid::new_v4().to_string();
        let expires_ms = now_ms() + 3_600_000;
        {
            let mut reports = self.reports.lock().expect("reports lock");
            if reports.order.len() >= 5
                && let Some(oldest) = reports.order.pop_front()
            {
                reports.map.remove(&oldest);
            }
            reports.order.push_back(id.clone());
            reports.map.insert(
                id.clone(),
                StoredReport {
                    content: content.clone(),
                    expires_ms,
                },
            );
        }
        let expires =
            time::OffsetDateTime::from_unix_timestamp_nanos((expires_ms as i128) * 1_000_000)
                .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
        Ok(json!({
            "id": id,
            "content": content,
            "expiresAt": crate::memory::format_iso_ms(expires),
        }))
    }
}

trait RepairEnvelope {
    fn cloned_envelope(&self) -> Option<Value>;
}

impl RepairEnvelope for Option<&Repair> {
    fn cloned_envelope(&self) -> Option<Value> {
        self.map(|repair| repair.envelope.clone())
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

// ---- Diagnostic report builder (bug-report.ts) -----------------------------
//
// Upstream redacts through the field-aware span redactor
// (feedback-redaction.ts); this port composes the payload
// compiler + literal secret redactor + personal-data detectors
// instead (documented divergence in docs/06). The collected
// sections, projections, aliasing, and coverage accounting are
// ported 1:1.

const REPORT_PROVIDERS: &[&str] = &[
    "openai",
    "anthropic",
    "openrouter",
    "amazon-bedrock",
    "google-vertex",
    "google",
    "azure",
    "typesafe",
    "compatible",
];
const REPORT_CHANNELS: &[&str] = &["web", "telegram", "whatsapp"];
const REPORT_EFFORTS: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];
const REPORT_OUTCOMES: &[&str] = &["succeeded", "failed", "cancelled"];
const USAGE_CATEGORIES: &[&str] = &[
    "agent",
    "memory",
    "review",
    "tasks",
    "analytics",
    "task_classification",
];
const USAGE_OPERATIONS: &[&str] = &[
    "request",
    "compaction",
    "cache_warm",
    "auxiliary",
    "models",
    "attention",
    "review",
    "access",
    "trust",
    "read_only",
    "approval_reply",
    "reflect",
    "style",
    "plan",
    "ideas",
    "brief",
    "activity",
    "check",
    "classify",
    "vision",
    "recall",
    "remember",
    "skill",
    "transcribe",
    "synthesize",
];
const REPORT_TOOLS: &[&str] = &[
    "apps",
    "codemode",
    "files",
    "flights",
    "history_search",
    "limits_update",
    "memory_learn",
    "nod_docs",
    "prepared_list",
    "prepared_update",
    "proactive_issue",
    "read_source",
    "tool_search",
    "usage_get",
    "ask_user",
    "browser",
    "browser_run",
    "computer",
    "create_audio",
    "delegate",
    "follow_up",
    "manage_apps",
    "manage_personal_context",
    "memory",
    "nod",
    "pay",
    "react_to_message",
    "send_message",
    "share_file",
    "sign_in",
    "skills",
    "task",
];
const PROTECTED_LISTS: &[&str] = &[
    "failures",
    "startupLog",
    "settings",
    "modelSettings",
    "channelSettings",
];

fn choice(value: Option<&str>, allowed: &[&str]) -> String {
    match value {
        Some(candidate) if allowed.contains(&candidate) => candidate.to_string(),
        _ => "unknown".to_string(),
    }
}

fn choice_or(value: Option<&str>, allowed: &[&str], fallback: &str) -> String {
    match value {
        Some(candidate) if allowed.contains(&candidate) => candidate.to_string(),
        _ => fallback.to_string(),
    }
}

fn amount_i(value: Option<i64>) -> Option<i64> {
    value
        .filter(|n| *n >= 0)
        .map(|n| n.min(9_007_199_254_740_991))
}

fn amount_f(value: Option<f64>) -> Option<i64> {
    value
        .filter(|n| n.is_finite() && *n >= 0.0)
        .map(|n| (n.round() as i64).min(9_007_199_254_740_991))
}

fn amount_value(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .and_then(|n| amount_i(Some(n)))
        .or_else(|| value.as_f64().and_then(|n| amount_f(Some(n))))
}

fn cost_value(value: Option<f64>) -> Option<f64> {
    value.filter(|n| n.is_finite() && *n >= 0.0 && *n <= 1_000_000.0)
}

fn ts_ms(value: &Option<time::OffsetDateTime>) -> Option<i64> {
    value.map(|ts| ts.unix_timestamp_nanos() as i64 / 1_000_000)
}

fn age_ms(now: i64, ts: &Option<time::OffsetDateTime>) -> Option<i64> {
    ts_ms(ts).and_then(|ms| amount_i(Some(now - ms)))
}

fn duration_ms(
    now: i64,
    end: &Option<time::OffsetDateTime>,
    start: &Option<time::OffsetDateTime>,
) -> Option<i64> {
    let _ = now;
    match (ts_ms(end), ts_ms(start)) {
        (Some(e), Some(s)) => amount_i(Some(e - s)),
        _ => None,
    }
}

const MODEL_WORDS: &[&str] = &[
    "gpt",
    "claude",
    "gemini",
    "gemma",
    "llama",
    "deepseek",
    "qwen",
    "qwq",
    "mistral",
    "mixtral",
    "codestral",
    "devstral",
    "phi",
    "grok",
    "kimi",
    "glm",
    "minimax",
    "command",
    "nova",
    "titan",
    "sonnet",
    "opus",
    "haiku",
    "fable",
    "mythos",
    "mini",
    "nano",
    "pro",
    "max",
    "flash",
    "lite",
    "turbo",
    "preview",
    "latest",
    "instruct",
    "chat",
    "coder",
    "code",
    "codex",
    "reasoner",
    "thinking",
    "vision",
    "large",
    "medium",
    "small",
    "tiny",
    "base",
    "plus",
    "ultra",
    "exp",
    "experimental",
    "it",
    "gguf",
    "openai",
    "anthropic",
    "google",
    "meta",
    "mistralai",
    "xai",
    "ai",
    "microsoft",
    "amazon",
    "cohere",
    "moonshotai",
    "zai",
    "nvidia",
    "bedrock",
    "vertex",
    "us",
    "eu",
    "global",
    "oss",
    "free",
    "nitro",
    "online",
    "high",
    "low",
    "compatible",
];

fn model_name(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.chars().count() > 120 {
        return None;
    }
    let mut chars = value.chars();
    let first_ok = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    let shape_ok = value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '/' | '@' | '-'));
    if !first_ok || !shape_ok {
        return None;
    }
    let words_ok = value
        .to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_lowercase())
        .filter(|word| !word.is_empty())
        .all(|word| word.len() <= 2 || MODEL_WORDS.contains(&word));
    if words_ok {
        Some(value.to_string())
    } else {
        None
    }
}

fn model_family(value: Option<&str>) -> String {
    let Some(value) = value else {
        return "unknown".to_string();
    };
    let lower = value.to_ascii_lowercase();
    for family in [
        "gpt", "claude", "gemini", "llama", "deepseek", "qwen", "mistral",
    ] {
        if let Some(rest) = lower.strip_prefix(family)
            && (rest.is_empty()
                || matches!(rest.chars().next(), Some(c) if matches!(c, '-' | '.' | '/' ) || c.is_ascii_digit()))
        {
            return family.to_string();
        }
    }
    "custom".to_string()
}

fn report_tool(value: Option<&str>) -> String {
    let name = value.unwrap_or("").replace(' ', "_");
    if name.starts_with("mcp__") {
        return "mcp".to_string();
    }
    if ["read", "bash", "edit", "write", "find", "ls", "grep"].contains(&name.as_str()) {
        return "workspace".to_string();
    }
    if [
        "web_search",
        "fetch_content",
        "get_search_content",
        "code_search",
    ]
    .contains(&name.as_str())
    {
        return "web".to_string();
    }
    choice_or(Some(&name), REPORT_TOOLS, "other")
}

fn compact_value(value: &Value) -> Value {
    let encoded = match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    if encoded.chars().count() <= 6000 {
        value.clone()
    } else {
        let chars: Vec<char> = encoded.chars().collect();
        json!({
            "preview": chars[..4000].iter().collect::<String>(),
            "tail": chars[chars.len() - 1500..].iter().collect::<String>(),
            "truncated": true,
        })
    }
}

struct ReportRedactor {
    text_redactor: TextRedactor,
    personal: PersonalRedactor,
    secrets: Vec<String>,
}

impl ReportRedactor {
    fn text(&self, value: &str) -> String {
        self.personal.redact(&self.text_redactor.redact(value))
    }

    fn value(&self, value: &Value) -> Value {
        let redacted = crate::redaction::redact_value_with_limits(
            value,
            &self.secrets,
            Some(32_000),
            Some(160_000),
        );
        fn walk<F>(item: &Value, text: &F) -> Value
        where
            F: Fn(&str) -> String,
        {
            match item {
                Value::String(s) => Value::String(text(s)),
                Value::Array(items) => Value::Array(items.iter().map(|e| walk(e, text)).collect()),
                Value::Object(map) => {
                    let mut out = Map::new();
                    for (key, entry) in map {
                        out.insert(key.clone(), walk(entry, text));
                    }
                    Value::Object(out)
                }
                other => other.clone(),
            }
        }
        walk(&redacted, &|s: &str| self.personal.redact(s))
    }
}

struct AliasMap {
    kinds: HashMap<String, HashMap<String, String>>,
}

impl AliasMap {
    fn new() -> Self {
        Self {
            kinds: HashMap::new(),
        }
    }

    fn alias(&mut self, kind: &str, value: Option<&str>) -> Value {
        let Some(value) = value.filter(|v| !v.is_empty()) else {
            return Value::Null;
        };
        let entries = self.kinds.entry(kind.to_string()).or_default();
        let next = entries.len() + 1;
        let alias = entries
            .entry(value.to_string())
            .or_insert_with(|| format!("{kind}{next}"));
        Value::String(alias.clone())
    }
}

#[derive(Debug, Clone)]
pub struct ClientErrorInput {
    pub kind: String,
    pub message: String,
    pub stack: Option<String>,
    pub age_ms: f64,
}

type SectionInfo = (String, String, usize, bool); // status, scope, rows, truncated

fn section_value(sections: &HashMap<String, SectionInfo>, name: &str) -> Value {
    let (status, scope, rows, truncated) = sections
        .get(name)
        .cloned()
        .unwrap_or_else(|| ("unavailable".into(), "recent".into(), 0, false));
    json!({
        "status": status,
        "scope": scope,
        "rows": rows,
        "truncated": truncated,
    })
}

fn references(
    aliases: &mut AliasMap,
    turn_id: Option<&str>,
    session_id: Option<&str>,
    run_id: Option<&str>,
    parent_run_id: Option<&str>,
) -> Value {
    json!({
        "turnId": aliases.alias("t", turn_id),
        "sessionId": aliases.alias("s", session_id),
        "runId": aliases.alias("r", run_id),
        "parentRunId": aliases.alias("r", parent_run_id),
    })
}

fn entry_row(aliases: &mut AliasMap, entry: &LogEntry, now: i64) -> Value {
    json!({
        "event": entry.event,
        "ageMs": amount_i(Some(now - entry.at_ms)),
        "turnId": aliases.alias("t", entry.scope.turn_id.as_deref()),
        "sessionId": aliases.alias("s", entry.scope.session_id.as_deref()),
        "runId": aliases.alias("r", entry.scope.run_id.as_deref()),
        "parentRunId": aliases.alias("r", entry.scope.parent_run_id.as_deref()),
        "callId": aliases.alias("c", entry.scope.call_id.as_deref()),
    })
}

fn bounded_text(value: Option<&str>, pattern: &str) -> Option<String> {
    let value = value?;
    regex::Regex::new(pattern)
        .ok()
        .filter(|re| re.is_match(value))
        .map(|_| value.to_string())
}

fn os_type() -> String {
    match std::env::consts::OS {
        "macos" => "Darwin".to_string(),
        "windows" => "Windows_NT".to_string(),
        "linux" => "Linux".to_string(),
        other => other.to_string(),
    }
}

fn meminfo_mb(key: &str) -> Option<i64> {
    let info = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in info.lines() {
        if let Some(rest) = line.strip_prefix(key)
            && let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<i64>().ok())
        {
            return Some(kb / 1024);
        }
    }
    None
}

fn process_rss_mb() -> Option<i64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:")
            && let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<i64>().ok())
        {
            return Some(kb / 1024);
        }
    }
    None
}

static PROCESS_START: OnceLock<Instant> = OnceLock::new();

fn uptime_seconds() -> i64 {
    PROCESS_START.get_or_init(Instant::now).elapsed().as_secs() as i64
}

fn local_timezone() -> Option<String> {
    if let Ok(tz) = std::env::var("TZ")
        && !tz.is_empty()
    {
        return Some(tz);
    }
    let target = std::fs::read_link("/etc/localtime").ok()?;
    let text = target.to_string_lossy();
    let marker = "zoneinfo/";
    text.rsplit(marker)
        .next()
        .map(|zone| zone.to_string())
        .filter(|zone| !zone.is_empty())
}

impl FeedbackService {
    fn report_redactor(&self) -> ReportRedactor {
        let mut secrets = self.secrets.clone();
        secrets.push(self.owner_id.clone());
        ReportRedactor {
            text_redactor: TextRedactor::new(&secrets),
            personal: PersonalRedactor::new(&(self.profile)()),
            secrets,
        }
    }

    fn model_id(&self, redact: &ReportRedactor, value: Option<&str>) -> Option<String> {
        let id = model_name(value)?;
        if redact.text(&id) == id {
            Some(id)
        } else {
            None
        }
    }

    /// Upstream `buildFeedbackReport`.
    #[allow(clippy::type_complexity)]
    pub async fn build_report(
        &self,
        activity: Vec<FeedbackActivity>,
        errors: Vec<ClientErrorInput>,
        errors_available: bool,
        client: Option<Value>,
    ) -> Result<String, ServiceError> {
        let redact = self.report_redactor();
        let now = now_ms();
        let now_ts = time::OffsetDateTime::now_utc();
        let from_ts = now_ts - time::Duration::hours(24);
        let owner = self.owner_id.clone();
        let mut aliases = AliasMap::new();
        let mut sections: HashMap<String, SectionInfo> = HashMap::new();
        let mut lists: HashMap<String, Vec<Value>> = HashMap::new();

        macro_rules! collect {
            ($name:literal, $scope:literal, $limit:expr, $project:expr, $body:block) => {{
                let limit: usize = $limit;
                let outcome = async $body.await;
                match outcome {
                    Ok(rows) => {
                        let truncated = rows.len() > limit;
                        let mut projected: Vec<Value> =
                            rows.iter().take(limit).map(|row| $project(row)).collect();
                        projected.reverse();
                        sections.insert(
                            $name.to_string(),
                            (
                                "collected".to_string(),
                                $scope.to_string(),
                                projected.len(),
                                truncated,
                            ),
                        );
                        lists.insert($name.to_string(), projected);
                    }
                    Err(_) => {
                        sections.insert(
                            $name.to_string(),
                            (
                                "unavailable".to_string(),
                                $scope.to_string(),
                                0,
                                false,
                            ),
                        );
                        lists.insert($name.to_string(), Vec::new());
                    }
                }
            }};
        }

        collect!(
            "messages",
            "recent",
            200,
            |row: &(
                String,
                Option<String>,
                Option<String>,
                time::OffsetDateTime,
                i64,
                Option<String>,
                i64,
                bool
            )| {
                let mut out = json!({
                    "id": aliases.alias("m", Some(&row.0)),
                    "turnId": aliases.alias("t", row.1.as_deref()),
                    "role": choice(row.2.as_deref(), &["user", "assistant", "system"]),
                    "ageMs": age_ms(now, &Some(row.3)),
                    "characters": amount_i(Some(row.4)),
                    "attachmentCount": amount_i(Some(row.6)),
                    "hasReply": row.7,
                });
                if row.2.as_deref() != Some("system")
                    && let Some(text) = &row.5
                {
                    out["text"] = json!(redact.text(text));
                }
                out
            },
            {
                sqlx::query_as::<_, (String, Option<String>, Option<String>, time::OffsetDateTime, i64, Option<String>, i64, bool)>(
                sqlx::AssertSqlSafe("SELECT id::text,turn_id::text,role,created_at,char_length(text)::bigint AS characters, CASE WHEN text IS NULL THEN NULL WHEN octet_length(text)<=65536 THEN text ELSE '[message omitted: content limit]' END AS text, (CASE WHEN jsonb_typeof(attachments)='array' THEN jsonb_array_length(attachments) ELSE 0 END)::bigint AS attachment_count, reply_to_message_id IS NOT NULL AS has_reply FROM messages WHERE owner_id=$1 AND created_at BETWEEN $2 AND $3 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "turns",
            "recent",
            200,
            |row: &(
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                bool,
                bool,
                Option<String>,
                bool,
                bool,
                Option<String>,
                time::OffsetDateTime,
                Option<time::OffsetDateTime>,
                Option<time::OffsetDateTime>
            )| {
                let mut statuses: Vec<&str> = vec!["queued", "running", "waiting"];
                statuses.extend(REPORT_OUTCOMES);
                let mut out = json!({
                    "id": aliases.alias("t", Some(&row.0)),
                    "parentTurnId": aliases.alias("t", row.1.as_deref()),
                    "sessionId": aliases.alias("s", row.2.as_deref()),
                    "source": choice(row.3.as_deref(), &["user", "schedule", "event", "resume", "task"]),
                    "channel": choice_or(row.4.as_deref(), REPORT_CHANNELS, "other"),
                    "status": choice(row.5.as_deref(), &statuses),
                    "background": row.6,
                    "proactive": row.7,
                    "screened": row.9,
                    "waitingReason": choice(row.8.as_deref(), &["question", "approval", "credentials"]),
                    "errorPresent": row.10,
                    "ageMs": age_ms(now, &Some(row.12)),
                    "queueMs": duration_ms(now, &row.13, &Some(row.12)),
                    "durationMs": duration_ms(now, &row.14, &row.13),
                });
                if let Some(error) = &row.11 {
                    out["error"] = json!(redact.text(error));
                }
                out
            },
            {
                sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, bool, bool, Option<String>, bool, bool, Option<String>, time::OffsetDateTime, Option<time::OffsetDateTime>, Option<time::OffsetDateTime>)>(
                sqlx::AssertSqlSafe("SELECT id::text,parent_turn_id::text,session_id::text,source,split_part(channel,':',1) AS channel,status,background,proactive,waiting_reason, EXISTS(SELECT 1 FROM turn_events e WHERE e.turn_id=turns.id AND e.type='source_screened') AS screened, error IS NOT NULL AS error_present, CASE WHEN error IS NULL THEN NULL WHEN octet_length(error)<=65536 THEN error ELSE '[error omitted: content limit]' END AS error, created_at,started_at,finished_at FROM turns WHERE owner_id=$1 AND created_at BETWEEN $2 AND $3 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "execution",
            "recent",
            400,
            |row: &(
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                time::OffsetDateTime
            )| {
                let mut types: Vec<&str> = vec![
                    "started", "steered", "step", "thought", "intent", "final", "queued",
                    "running", "waiting",
                ];
                types.extend(REPORT_OUTCOMES);
                types.extend([
                    "tool_start",
                    "tool_complete",
                    "tool_failed",
                    "agent_start",
                    "agent_complete",
                    "agent_cancelled",
                    "agent_failed",
                    "agent_waiting",
                    "source_screened",
                ]);
                let refs = references(
                    &mut aliases,
                    row.1.as_deref(),
                    row.4.as_deref(),
                    row.2.as_deref(),
                    row.3.as_deref(),
                );
                let mut out = refs;
                out["id"] = aliases.alias("e", Some(&row.0));
                out["callId"] = aliases.alias("c", row.5.as_deref());
                out["type"] = json!(choice(row.6.as_deref(), &types));
                out["tool"] = json!(report_tool(row.7.as_deref()));
                out["ageMs"] = json!(age_ms(now, &Some(row.8)));
                out
            },
            {
                sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT e.id::text,e.turn_id::text,e.run_id::text,e.parent_run_id::text,e.session_id::text,e.call_id::text,e.type, CASE WHEN e.type IN ('tool_start','tool_complete','tool_failed') THEN e.summary END AS tool, e.created_at FROM turn_events e JOIN turns t ON t.id=e.turn_id WHERE t.owner_id=$1 AND e.created_at BETWEEN $2 AND $3 ORDER BY e.created_at DESC,e.id DESC LIMIT 401".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "modelUsage",
            "recent",
            200,
            |row: &(
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<f64>,
                Value,
                time::OffsetDateTime
            )| {
                let details = row.5.as_object().cloned().unwrap_or_default();
                let str_field =
                    |key: &str| details.get(key).and_then(Value::as_str).map(str::to_string);
                let refs = references(
                    &mut aliases,
                    row.0.as_deref(),
                    row.1.as_deref(),
                    row.2.as_deref(),
                    row.3.as_deref(),
                );
                let mut out = refs;
                out["provider"] = json!(choice_or(
                    str_field("provider").as_deref(),
                    REPORT_PROVIDERS,
                    "other"
                ));
                out["modelFamily"] = json!(model_family(str_field("model").as_deref()));
                out["model"] = json!(self.model_id(&redact, str_field("model").as_deref()));
                out["category"] = json!(choice(str_field("category").as_deref(), USAGE_CATEGORIES));
                out["operation"] =
                    json!(choice(str_field("operation").as_deref(), USAGE_OPERATIONS));
                out["status"] = json!(choice(str_field("status").as_deref(), REPORT_OUTCOMES));
                out["durationMs"] = json!(details.get("durationMs").and_then(amount_value));
                out["inputTokens"] = json!(details.get("inputTokens").and_then(amount_value));
                out["outputTokens"] = json!(details.get("outputTokens").and_then(amount_value));
                out["cacheReadTokens"] =
                    json!(details.get("cacheReadTokens").and_then(amount_value));
                out["cacheWriteTokens"] =
                    json!(details.get("cacheWriteTokens").and_then(amount_value));
                out["costUsd"] = json!(cost_value(row.4));
                out["estimateUsd"] = json!(cost_value(
                    details.get("estimateUsd").and_then(Value::as_f64)
                ));
                out["pricing"] = json!(choice(
                    str_field("pricing").as_deref(),
                    &["reported", "sdk_estimate", "unavailable"]
                ));
                out["ageMs"] = json!(age_ms(now, &Some(row.6)));
                out
            },
            {
                sqlx::query_as::<_, (Option<String>, Option<String>, Option<String>, Option<String>, Option<f64>, Value, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT u.turn_id::text,u.session_id::text,u.run_id::text,u.parent_run_id::text,u.cost_usd,u.details,u.created_at FROM model_usage u LEFT JOIN turns t ON t.id=u.turn_id WHERE u.owner_id=$1 AND (u.turn_id IS NULL OR t.owner_id=$1) AND u.created_at BETWEEN $2 AND $3 ORDER BY u.created_at DESC,u.id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "tasks",
            "recent",
            200,
            |row: &(
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<i64>,
                Option<i64>,
                Option<i64>,
                Option<i64>,
                time::OffsetDateTime
            )| {
                json!({
                    "id": aliases.alias("task", Some(&row.0)),
                    "turnId": aliases.alias("t", row.1.as_deref()),
                    "sessionId": aliases.alias("s", row.2.as_deref()),
                    "state": choice(row.3.as_deref(), &["open", "done", "cancelled"]),
                    "step": amount_i(row.4),
                    "steps": amount_i(row.5),
                    "revision": amount_i(row.6),
                    "appliedRevision": amount_i(row.7),
                    "ageMs": age_ms(now, &Some(row.8)),
                })
            },
            {
                sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>, Option<i64>, Option<i64>, Option<i64>, Option<i64>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT id::text,turn_id::text,session_id::text,state,step_index::bigint,jsonb_array_length(steps)::bigint AS step_count, revision::bigint,applied_revision::bigint,updated_at FROM tasks WHERE owner_id=$1 AND updated_at BETWEEN $2 AND $3 ORDER BY updated_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "connections",
            "current",
            200,
            |row: &(
                String,
                Option<String>,
                bool,
                bool,
                bool,
                bool,
                bool,
                Option<i64>,
                bool,
                bool,
                Option<time::OffsetDateTime>,
                Option<time::OffsetDateTime>,
                time::OffsetDateTime
            )| {
                let status = if row.4 {
                    "disconnected"
                } else if row.5 {
                    "connecting"
                } else if row.2 {
                    if row.3 { "connected" } else { "reconnect" }
                } else {
                    "disconnected"
                };
                json!({
                    "id": aliases.alias("connection", Some(&row.0)),
                    "method": "managed_app",
                    "app": choice_or(row.1.as_deref(), INTEGRATION_IDS, "custom"),
                    "status": status,
                    "triggersEnabled": row.6,
                    "watchFailures": amount_i(row.7),
                    "inboxFailed": row.8,
                    "reconnectRequired": row.9,
                    "checkedAgeMs": age_ms(now, &row.10),
                    "inboxCheckedAgeMs": age_ms(now, &row.11),
                })
            },
            {
                sqlx::query_as::<_, (String, Option<String>, bool, bool, bool, bool, bool, Option<i64>, bool, bool, Option<time::OffsetDateTime>, Option<time::OffsetDateTime>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT id::text,slug,account_id IS NOT NULL AS connected,account_active,revoked, callback_expires>now() AS pending,triggers_enabled,watch_failures::bigint,inbox_failed,inbox_reconnect_required, account_checked_at,inbox_checked_at,created_at FROM app_connections WHERE owner_id=$1 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "directConnections",
            "current",
            200,
            |row: &(
                String,
                bool,
                bool,
                Option<Vec<String>>,
                time::OffsetDateTime
            )| {
                let mut methods: Vec<String> = Vec::new();
                if let Some(items) = &row.3 {
                    for item in items {
                        let mapped = choice_or(Some(item), &["http", "mcp", "cli"], "other");
                        if !methods.contains(&mapped) {
                            methods.push(mapped);
                        }
                    }
                }
                json!({
                    "id": aliases.alias("connection", Some(&row.0)),
                    "methods": methods,
                    "reconnectRequired": row.1,
                    "replaced": row.2,
                })
            },
            {
                sqlx::query_as::<_, (String, bool, bool, Option<Vec<String>>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT id::text,reconnect_required,replaced_at IS NOT NULL AS replaced, ARRAY(SELECT p->>'kind' FROM jsonb_array_elements(paths) p) AS methods,created_at FROM discovered_connections WHERE owner_id=$1 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "modelConnections",
            "current",
            200,
            |row: &(
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                bool,
                time::OffsetDateTime,
                Value,
                Value
            )| {
                let models = row.6.as_array().cloned().unwrap_or_default();
                let projected: Vec<Value> = models
                .iter()
                .take(30)
                .map(|item| {
                    let model = item.as_object().cloned().unwrap_or_default();
                    json!({
                        "id": self.model_id(&redact, model.get("id").and_then(Value::as_str)),
                        "contextWindow": model.get("contextWindow").and_then(amount_value),
                        "images": model.get("images").and_then(Value::as_bool) == Some(true),
                        "efforts": model.get("efforts").and_then(Value::as_array).map(|efforts| {
                            efforts.iter().map(|effort| Value::String(choice(effort.as_str(), REPORT_EFFORTS))).collect::<Vec<_>>()
                        }).unwrap_or_default(),
                    })
                })
                .collect();
                json!({
                    "id": aliases.alias("modelConnection", Some(&row.0)),
                    "models": projected,
                    "modelCount": row.6.as_array().map(|items| items.len() as i64),
                    "requestFailures": row.7.as_object().map(|map| map.len() as i64),
                    "provider": choice_or(row.1.as_deref(), REPORT_PROVIDERS, "other"),
                    "method": choice(row.2.as_deref(), &["api_key", "subscription", "oauth"]),
                    "status": choice(row.3.as_deref(), &["connected", "reconnect", "loading"]),
                    "managed": row.4,
                })
            },
            {
                sqlx::query_as::<_, (String, Option<String>, Option<String>, Option<String>, bool, time::OffsetDateTime, Value, Value)>(
                sqlx::AssertSqlSafe("SELECT id::text,provider,method,status,managed,created_at, to_jsonb(model_connections)->'models' AS models, to_jsonb(model_connections)->'request_failures' AS request_failures FROM model_connections WHERE owner_id=$1 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "integrationEvents",
            "recent",
            200,
            |row: &(Option<String>, Option<String>, time::OffsetDateTime)| {
                json!({
                    "app": choice_or(row.0.as_deref(), INTEGRATION_IDS, "custom"),
                    "status": choice(row.1.as_deref(), &["queued", "processing", "discarded", "delivered"]),
                    "ageMs": age_ms(now, &Some(row.2)),
                })
            },
            {
                sqlx::query_as::<_, (Option<String>, Option<String>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT slug,state,created_at FROM integration_events WHERE owner_id=$1 AND created_at BETWEEN $2 AND $3 ORDER BY created_at DESC,id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "schedules",
            "recent",
            200,
            |row: &(
                String,
                Option<String>,
                bool,
                Option<time::OffsetDateTime>,
                Option<i64>,
                Option<i64>
            )| {
                json!({
                    "id": aliases.alias("schedule", Some(&row.0)),
                    "kind": choice(row.1.as_deref(), &["once", "recurring"]),
                    "enabled": row.2,
                    "overdue": row.2 && ts_ms(&row.3).is_some_and(|ms| ms < now),
                    "recentRuns": amount_i(row.4),
                    "failedRuns": amount_i(row.5),
                })
            },
            {
                sqlx::query_as::<_, (String, Option<String>, bool, Option<time::OffsetDateTime>, Option<i64>, Option<i64>)>(
                sqlx::AssertSqlSafe("SELECT s.id::text,s.kind,s.enabled,s.next_run_at, (SELECT count(*)::bigint FROM schedule_runs r WHERE r.owner_id=s.owner_id AND r.schedule_id=s.id AND r.created_at BETWEEN $2 AND $3) AS recent_runs, (SELECT count(*)::bigint FROM schedule_runs r JOIN turns t ON t.id=r.turn_id AND t.owner_id=r.owner_id WHERE r.owner_id=s.owner_id AND r.schedule_id=s.id AND r.created_at BETWEEN $2 AND $3 AND t.status='failed') AS failed_runs FROM schedules s WHERE s.owner_id=$1 ORDER BY s.created_at DESC,s.id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "channels",
            "recent",
            200,
            |row: &(
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                time::OffsetDateTime,
                Option<time::OffsetDateTime>
            )| {
                json!({
                    "provider": choice_or(row.0.as_deref(), REPORT_CHANNELS, "other"),
                    "turnId": aliases.alias("t", row.4.as_deref()),
                    "receiveState": choice(row.1.as_deref(), &["pending", "discarded", "submitted"]),
                    "deliveryState": choice(row.2.as_deref(), &["pending", "preparing", "sending", "sent", "blocked", "uncertain"]),
                    "reason": choice(row.3.as_deref(), &[
                        "interrupted_send", "send_not_confirmed", "message_owner_changed",
                        "channel_access_changed", "thread_changed", "question_closed",
                        "message_changed", "reply_window_closed", "presentation_unavailable",
                    ]),
                    "ageMs": age_ms(now, &Some(row.5)),
                    "deliveryAgeMs": age_ms(now, &row.6),
                })
            },
            {
                sqlx::query_as::<_, (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, time::OffsetDateTime, Option<time::OffsetDateTime>)>(
                sqlx::AssertSqlSafe("SELECT i.provider,i.state AS receive_state,o.state AS delivery_state,o.reason, i.turn_id::text,i.created_at,o.updated_at FROM channel_inbox i LEFT JOIN channel_outbox o ON o.source_id=i.source_id WHERE i.owner_id=$1 AND i.created_at BETWEEN $2 AND $3 ORDER BY i.created_at DESC,i.source_id DESC LIMIT 201".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "modelSettings",
            "current",
            200,
            |row: &(Value, Value)| {
                let mut selected = |value: &Value| -> Value {
                    if value.as_str() == Some("light") {
                        return json!("light");
                    }
                    let Some(map) = value.as_object() else {
                        return Value::Null;
                    };
                    match map.get("modelId").and_then(Value::as_str) {
                        Some(model_id) => json!({
                            "connection": aliases.alias("modelConnection", map.get("connectionId").and_then(Value::as_str)),
                            "model": self.model_id(&redact, Some(model_id)),
                            "effort": choice(map.get("effort").and_then(Value::as_str), REPORT_EFFORTS),
                        }),
                        None => Value::Null,
                    }
                };
                json!({
                    "selection": selected(&row.0),
                    "schedule": selected(row.1.get("schedule").unwrap_or(&Value::Null)),
                    "background": selected(row.1.get("background").unwrap_or(&Value::Null)),
                })
            },
            {
                sqlx::query_as::<_, (Value, Value)>(
                sqlx::AssertSqlSafe("SELECT selection,to_jsonb(model_settings)->'routes' AS routes FROM model_settings WHERE owner_id=$1 LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "modelUsageSummary",
            "recent",
            100,
            |row: &(
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<i64>,
                Option<f64>,
                time::OffsetDateTime
            )| {
                json!({
                    "provider": choice_or(row.0.as_deref(), REPORT_PROVIDERS, "other"),
                    "model": self.model_id(&redact, row.1.as_deref()),
                    "category": choice(row.2.as_deref(), USAGE_CATEGORIES),
                    "operation": choice(row.3.as_deref(), USAGE_OPERATIONS),
                    "status": choice(row.4.as_deref(), REPORT_OUTCOMES),
                    "requests": amount_i(row.5),
                    "costUsd": cost_value(row.6),
                    "lastAgeMs": age_ms(now, &Some(row.7)),
                })
            },
            {
                sqlx::query_as::<_, (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<i64>, Option<f64>, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT u.details->>'provider' AS provider,u.details->>'model' AS model,u.details->>'category' AS category, u.details->>'operation' AS operation,u.details->>'status' AS status,count(*)::bigint AS requests, sum(u.cost_usd)::float8 AS cost_usd,max(u.created_at) AS created_at FROM model_usage u WHERE u.owner_id=$1 AND u.created_at BETWEEN $2 AND $3 GROUP BY 1,2,3,4,5 ORDER BY max(u.created_at) DESC LIMIT 101".to_string()),
            )
            .bind(&owner).bind(from_ts).bind(now_ts)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "settings",
            "current",
            200,
            |row: &(
                Option<String>,
                Option<String>,
                Option<String>,
                bool,
                Option<String>,
                Option<String>,
                Value,
                Value,
                Option<String>,
                bool,
                bool,
                Option<f64>,
                Value,
                Value
            )| {
                json!({
                    "timeZone": bounded_text(row.0.as_deref(), r"^[A-Za-z0-9_+/-]{1,64}$"),
                    "locale": bounded_text(row.1.as_deref(), r"^[A-Za-z0-9-]{1,35}$"),
                    "hourCycle": choice(row.2.as_deref(), &["auto", "h12", "h23"]),
                    "quietHours": row.3,
                    "quietStart": bounded_text(row.4.as_deref(), r"^\d{2}:\d{2}$"),
                    "quietEnd": bounded_text(row.5.as_deref(), r"^\d{2}:\d{2}$"),
                    "proactivePaused": row.6.as_bool() == Some(true),
                    "localFiles": row.7.as_bool() == Some(true),
                    "speechReply": choice(row.8.as_deref(), &["auto", "voice", "always", "never"]),
                    "notificationRuleSet": row.9,
                    "rulesSet": row.10,
                    "monthlyLimitUsd": cost_value(row.11),
                    "taskCheckInUsd": cost_value(row.12.as_f64()),
                    "preparationAllowanceUsd": cost_value(row.13.as_f64()),
                })
            },
            {
                sqlx::query_as::<_, (Option<String>, Option<String>, Option<String>, bool, Option<String>, Option<String>, Value, Value, Option<String>, bool, bool, Option<f64>, Value, Value)>(
                sqlx::AssertSqlSafe("SELECT p.time_zone,p.locale,p.hour_cycle,p.quiet_hours_enabled,p.quiet_start,p.quiet_end, to_jsonb(p)->'proactive_paused' AS proactive_paused, to_jsonb(p)->'local_files_enabled' AS local_files_enabled, to_jsonb(p)->>'speech_reply' AS speech_reply, p.notification_rule<>'' AS notification_rule_set, COALESCE(to_jsonb(p)->>'rules','')<>'' AS rules_set, l.monthly_usd,to_jsonb(l)->'task_usd' AS task_usd,to_jsonb(l)->'preparation_usd' AS preparation_usd FROM preferences p LEFT JOIN spending_limits l ON l.owner_id=p.owner_id WHERE p.owner_id=$1 LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        collect!(
            "channelSettings",
            "current",
            200,
            |row: &(Option<String>, bool, Value, time::OffsetDateTime)| {
                let summary = row.2.as_object().cloned().unwrap_or_default();
                json!({
                    "provider": choice_or(row.0.as_deref(), REPORT_CHANNELS, "other"),
                    "enabled": row.1,
                    "managed": summary.get("managed").and_then(Value::as_bool) == Some(true),
                    "mode": choice(summary.get("mode").and_then(Value::as_str), &["polling", "webhook", "linked"]),
                    "connectionState": choice(summary.get("connectionState").and_then(Value::as_str), &[
                        "connecting", "awaiting_scan", "connected", "disconnected",
                        "logged_out", "expired", "failed",
                    ]),
                    "webhookStatus": choice(summary.get("webhookStatus").and_then(Value::as_str), &[
                        "registered", "manual_setup", "registration_pending",
                    ]),
                    "updatedAgeMs": age_ms(now, &Some(row.3)),
                })
            },
            {
                sqlx::query_as::<_, (Option<String>, bool, Value, time::OffsetDateTime)>(
                sqlx::AssertSqlSafe("SELECT provider,enabled,summary,updated_at FROM channel_settings WHERE owner_id=$1 ORDER BY provider LIMIT 201".to_string()),
            )
            .bind(&owner)
            .fetch_all(&self.pool).await
            }
        );

        // Database version (best-effort).
        let database: Option<String> =
            sqlx::query_scalar("SELECT current_setting('server_version')")
                .fetch_optional(&self.pool)
                .await
                .ok()
                .flatten()
                .and_then(|version: String| {
                    let trimmed: String = version.chars().take(40).collect();
                    if trimmed.is_empty() {
                        None
                    } else {
                        Some(trimmed)
                    }
                });

        // Journals (logs + failures).
        let (all_entries, log_coverage) = self.log.snapshot();
        let in_window: Vec<LogEntry> = all_entries
            .into_iter()
            .filter(|entry| entry.at_ms <= now && entry.at_ms >= now - 86_400_000)
            .collect();
        let coverage_truncated = log_coverage
            .get("truncated")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            || log_coverage
                .get("dropped")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                > 0;
        sections.insert(
            "logs".to_string(),
            (
                "collected".to_string(),
                "recent".to_string(),
                0,
                coverage_truncated,
            ),
        );
        sections.insert(
            "failures".to_string(),
            (
                "collected".to_string(),
                "recent".to_string(),
                0,
                coverage_truncated,
            ),
        );
        let mut log_rows: Vec<Value> = Vec::new();
        let mut repeated: Vec<(String, Value)> = Vec::new();
        let mut repeated_index: HashMap<String, usize> = HashMap::new();
        let mut failure_entries: Vec<LogEntry> = in_window
            .iter()
            .filter(|entry| entry.event == "failure")
            .cloned()
            .collect();
        failure_entries.sort_by_key(|entry| entry.at_ms);
        let mut recorded_sorted: Vec<LogEntry> = in_window.clone();
        recorded_sorted.sort_by_key(|entry| entry.at_ms);
        for entry in recorded_sorted
            .iter()
            .filter(|entry| entry.event == "failure")
            .chain(failure_entries.iter())
        {
            let data = redact.value(&entry.data);
            let error = data.get("error").cloned().unwrap_or(Value::Null);
            let error_obj = error.as_object().cloned().unwrap_or_default();
            let context = data.get("context").cloned().unwrap_or(Value::Null);
            let context_obj = context.as_object().cloned().unwrap_or_default();
            let key = json!([
                data.get("event"),
                error_obj.get("name"),
                error_obj.get("message"),
                error_obj.get("code"),
                error_obj.get("status"),
                context_obj.get("reason"),
            ])
            .to_string();
            let count_here = context_obj
                .get("count")
                .and_then(amount_value)
                .unwrap_or(1)
                .max(1);
            let mut row = entry_row(&mut aliases, entry, now);
            let previous = repeated_index
                .get(&key)
                .map(|index| repeated[*index].1.clone());
            if let Some(index) = repeated_index.get(&key).copied() {
                repeated.remove(index);
                repeated_index.clear();
                for (i, (k, _)) in repeated.iter().enumerate() {
                    repeated_index.insert(k.clone(), i);
                }
            }
            let (count, first_age) = match &previous {
                Some(previous) => (
                    previous["count"].as_i64().unwrap_or(0) + count_here,
                    previous["firstAgeMs"]
                        .as_i64()
                        .unwrap_or_else(|| now - entry.at_ms),
                ),
                None => (count_here, now - entry.at_ms),
            };
            row["count"] = json!(count);
            row["firstAgeMs"] = json!(amount_i(Some(first_age)));
            row["data"] = data;
            repeated_index.insert(key.clone(), repeated.len());
            repeated.push((key, row));
        }
        let failure_total = repeated.len();
        let mut failure_rows: Vec<Value> = repeated.into_iter().map(|(_, row)| row).collect();
        if failure_rows.len() > 150 {
            failure_rows = failure_rows.split_off(failure_rows.len() - 150);
        }
        if let Some(info) = sections.get_mut("failures") {
            info.2 = failure_rows.len();
            info.3 = info.3 || failure_total > failure_rows.len();
        }
        lists.insert("failures".to_string(), failure_rows);
        for entry in &in_window {
            if entry.event == "failure" {
                continue;
            }
            let mut row = entry_row(&mut aliases, entry, now);
            let data = redact.value(&entry.data);
            row["data"] = if entry.event == "tool_end"
                && let Some(object) = data.as_object()
            {
                let mut clipped = object.clone();
                if let Some(output) = object.get("output").cloned() {
                    clipped.insert("output".to_string(), compact_value(&output));
                }
                Value::Object(clipped)
            } else {
                data
            };
            log_rows.push(row);
        }
        if let Some(info) = sections.get_mut("logs") {
            info.2 = log_rows.len();
        }
        lists.insert("logs".to_string(), log_rows);

        // Startup log tail.
        let (startup_rows, startup_status, startup_truncated) = self.startup_log_rows(&redact, now);
        sections.insert(
            "startupLog".to_string(),
            (
                startup_status.to_string(),
                "recent".to_string(),
                startup_rows.len(),
                startup_truncated,
            ),
        );
        lists.insert("startupLog".to_string(), startup_rows);

        // Client errors.
        let client_rows: Vec<Value> = errors
            .iter()
            .rev()
            .take(10)
            .rev()
            .map(|error| {
                let mut data = json!({
                    "type": error.kind,
                    "message": error.message,
                });
                if let Some(stack) = &error.stack {
                    data["stack"] = json!(stack);
                }
                json!({
                    "event": "client_error",
                    "ageMs": amount_f(Some(error.age_ms)),
                    "data": redact.value(&data),
                })
            })
            .collect();
        sections.insert(
            "clientErrors".to_string(),
            (
                if errors_available {
                    "collected".to_string()
                } else {
                    "unavailable".to_string()
                },
                "recent".to_string(),
                client_rows.len(),
                false,
            ),
        );
        lists.insert("clientErrors".to_string(), client_rows);

        let environment = self.context.to_value();
        let database_pool = json!({
            "max": self.pool.options().get_max_connections(),
            "total": self.pool.size(),
            "idle": self.pool.num_idle() as i64,
            "waiting": 0,
        });
        let offset_minutes = time::UtcOffset::current_local_offset()
            .map(|offset| offset.whole_minutes() as i64)
            .unwrap_or(0);
        let mut report = json!({
            "format": "nod-feedback-report-v3",
            "revision": 2,
            "purpose": "support-debugging-and-product-improvement",
            "generatedAt": iso_now(),
            "environment": environment,
            "system": {
                "os": bounded_text(Some(&os_type()), r"^[\w .-]{1,40}$"),
                "osRelease": bounded_text(std::fs::read_to_string("/proc/sys/kernel/osrelease").ok().as_deref().map(str::trim), r"^[\w .+~-]{1,80}$"),
                "osVersion": bounded_text(std::env::var("NOD_OS_VERSION").ok().as_deref(), r"^[\w .+~-]{1,80}$"),
                "arch": bounded_text(Some(match std::env::consts::ARCH {
                    "x86_64" => "x64",
                    "aarch64" => "arm64",
                    other => other,
                }), r"^[\w-]{1,20}$"),
                "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
                "memoryMb": meminfo_mb("MemTotal:"),
                "freeMemoryMb": meminfo_mb("MemFree:"),
                "processMemoryMb": process_rss_mb(),
                "node": Value::Null,
                "electron": bounded_text(std::env::var("NOD_ELECTRON_VERSION").ok().as_deref(), r"^[\w.+-]{1,40}$"),
                "database": database,
                "databasePool": database_pool,
                "container": std::path::Path::new("/.dockerenv").exists(),
                "uptimeSeconds": uptime_seconds(),
                "timeZone": bounded_text(local_timezone().as_deref().or(Some("UTC")), r"^[\w+/-]{1,64}$"),
                "utcOffsetMinutes": offset_minutes,
            },
            "runtime": {
                "provider": choice_or((self.provider)().as_deref(), REPORT_PROVIDERS, "other"),
                "modelFamily": model_family((self.model)().as_deref()),
                "model": self.model_id(&redact, (self.model)().as_deref()),
                "trustModel": choice((self.trust_model)().as_deref(), &["selected", "llm", "decision"]),
            },
            "coverage": {
                "hours": 24,
                "contentIncluded": true,
                "redaction": "best-effort",
                "logs": log_coverage,
                "truncated": false,
                "sections": {},
            },
            "appActivity": {
                "windowMinutes": 30,
                "source": "current-runtime-and-window",
                "entries": activity
                    .iter()
                    .map(|entry| {
                        json!({
                            "source": entry.source,
                            "ageMs": entry.age_ms,
                            "event": entry.event,
                            "properties": Value::Object(entry.properties.clone()),
                        })
                    })
                    .collect::<Vec<_>>(),
            },
        });
        if let Some(client) = client {
            report["client"] = client;
        }
        for (name, rows) in &lists {
            report[name] = Value::Array(rows.clone());
        }
        report["coverage"]["sections"] = Value::Object(
            sections
                .keys()
                .map(|name| (name.clone(), section_value(&sections, name)))
                .collect(),
        );

        // Shrink to the report byte cap (upstream loop).
        let mut encoded = serde_json::to_string_pretty(&report)
            .map_err(|e| ServiceError::internal(&e.to_string()))?;
        while encoded.len() > REPORT_BYTES_LIMIT {
            let names: Vec<String> = lists
                .iter()
                .filter(|(_, rows)| !rows.is_empty())
                .map(|(name, _)| name.clone())
                .collect();
            let candidates: Vec<String> = {
                let unprotected: Vec<String> = names
                    .iter()
                    .filter(|name| !PROTECTED_LISTS.contains(&name.as_str()))
                    .cloned()
                    .collect();
                if unprotected.is_empty() {
                    names.clone()
                } else {
                    unprotected
                }
            };
            let largest = candidates.iter().max_by_key(|name| {
                lists[name.as_str()]
                    .iter()
                    .map(|row| row.to_string().len())
                    .sum::<usize>()
            });
            let Some(largest) = largest else {
                return Err(fail(500, "The diagnostic report is too large."));
            };
            let largest = largest.clone();
            lists.get_mut(&largest).expect("list").remove(0);
            if let Some(info) = sections.get_mut(&largest) {
                info.3 = true;
                info.2 = lists[&largest].len();
            }
            report[&largest] = Value::Array(lists[&largest].clone());
            report["coverage"]["sections"] = Value::Object(
                sections
                    .keys()
                    .map(|name| (name.clone(), section_value(&sections, name)))
                    .collect(),
            );
            report["coverage"]["truncated"] = json!(true);
            encoded = serde_json::to_string_pretty(&report)
                .map_err(|e| ServiceError::internal(&e.to_string()))?;
        }
        Ok(encoded)
    }

    fn startup_log_rows(
        &self,
        redact: &ReportRedactor,
        now: i64,
    ) -> (Vec<Value>, &'static str, bool) {
        let Some(root) = &self.data_root else {
            return (Vec::new(), "unavailable", false);
        };
        let path = root.join("logs").join("startup.log");
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return (Vec::new(), "collected", false);
            }
            Err(_) => return (Vec::new(), "unavailable", false),
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if !metadata.file_type().is_file() || metadata.is_symlink() || metadata.nlink() != 1 {
                return (Vec::new(), "unavailable", false);
            }
        }
        #[cfg(not(unix))]
        if !metadata.file_type().is_file() {
            return (Vec::new(), "unavailable", false);
        }
        let size = metadata.len() as usize;
        let take = size.min(48_000);
        let Ok(bytes) = std::fs::read(&path) else {
            return (Vec::new(), "unavailable", false);
        };
        let tail = &bytes[bytes.len().saturating_sub(take)..];
        let text = String::from_utf8_lossy(tail);
        let mut lines: Vec<&str> = text.lines().filter(|line| !line.is_empty()).collect();
        if size > take {
            lines.remove(0);
        }
        let truncated = size > take || lines.len() > 200;
        let stamp_re = regex::Regex::new(r"^(\d{4}-\d{2}-\d{2}T[\d:.]+Z) ").expect("stamp regex");
        let rows = lines
            .iter()
            .rev()
            .take(200)
            .rev()
            .map(|line| {
                let stamp = stamp_re.captures(line);
                let (age, rest) = match &stamp {
                    Some(captures) => {
                        let stamp_text = captures.get(1).map(|m| m.as_str()).unwrap_or("");
                        let ts_ms = parse_rfc3339_ms(stamp_text);
                        (
                            ts_ms.and_then(|ms| amount_i(Some(now - ms))),
                            &line[captures.get(0).unwrap().end()..],
                        )
                    }
                    None => (None, *line),
                };
                json!({
                    "ageMs": age,
                    "line": redact.text(rest).chars().take(4000).collect::<String>(),
                })
            })
            .collect();
        (rows, "collected", truncated)
    }
}

fn parse_rfc3339_ms(value: &str) -> Option<i64> {
    let parsed =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok()?;
    Some(parsed.unix_timestamp_nanos() as i64 / 1_000_000)
}

// ---- HTTP routes (feedback.ts registerFeedback) ---------------------------

const DEFAULT_BODY_LIMIT: usize = 1_048_576;

fn svc(state: &crate::AppState) -> Result<std::sync::Arc<FeedbackService>, crate::ApiError> {
    state.feedback.clone().ok_or_else(|| {
        crate::ApiError::new(
            crate::status_code(503),
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    response
}

fn json_body(bytes: &Bytes, limit: usize) -> Result<Value, ServiceError> {
    if bytes.len() > limit {
        return Err(fail(413, "Request body too large"));
    }
    if bytes.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(bytes).map_err(|_| bad("Check the supplied values."))
}

fn path_id(raw: &str) -> Result<String, crate::ApiError> {
    uuid_v4(raw).ok_or_else(|| crate::ApiError::from(bad("Check the supplied values.")))
}

fn int_in_range(value: &Value, min: i64, max: i64) -> bool {
    value.as_f64().is_some_and(|number| {
        number.is_finite() && number.fract() == 0.0 && number >= min as f64 && number <= max as f64
    })
}

fn valid_viewport(value: &Value) -> bool {
    let Some(map) = value.as_object() else {
        return false;
    };
    strict_keys(map, &["width", "height"])
        && map
            .get("width")
            .is_some_and(|width| int_in_range(width, 0, 1_000_000))
        && map
            .get("height")
            .is_some_and(|height| int_in_range(height, 0, 1_000_000))
}

fn valid_client_state(value: &Value) -> bool {
    let Some(map) = value.as_object() else {
        return false;
    };
    if !strict_keys(
        map,
        &[
            "online",
            "visibility",
            "stream",
            "lastEventAgeMs",
            "streamReconnects",
            "savedMessages",
            "renderedMessages",
            "pendingTurn",
            "viewport",
            "locale",
            "timeZone",
            "clockOffsetMs",
            "uptimeMs",
        ],
    ) {
        return false;
    }
    let count = |item: &Value| int_in_range(item, 0, 1_000_000);
    let age = |item: &Value| int_in_range(item, 0, 31_536_000_000);
    for (key, item) in map {
        let ok = match key.as_str() {
            "online" => item.as_bool().is_some(),
            "visibility" => matches!(item.as_str(), Some("visible" | "hidden")),
            "stream" => matches!(
                item.as_str(),
                Some("open" | "connecting" | "closed" | "unknown")
            ),
            "lastEventAgeMs" => item.is_null() || age(item),
            "streamReconnects" => count(item),
            "savedMessages" | "renderedMessages" => item.is_null() || count(item),
            "pendingTurn" => item.is_null() || item.as_bool().is_some(),
            "viewport" => valid_viewport(item),
            "locale" => item.as_str().is_some_and(|text| {
                (1..=35).contains(&text.chars().count())
                    && text
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || ch == '-')
            }),
            "timeZone" => item.as_str().is_some_and(|text| {
                (1..=64).contains(&text.chars().count())
                    && text
                        .chars()
                        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '+' | '/' | '-'))
            }),
            "clockOffsetMs" => {
                item.is_null() || int_in_range(item, -1_000_000_000_000, 1_000_000_000_000)
            }
            "uptimeMs" => age(item),
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn parse_client_error(value: &Value) -> Option<ClientErrorInput> {
    let map = value.as_object()?;
    if !strict_keys(map, &["type", "message", "stack", "ageMs"]) {
        return None;
    }
    let kind = map
        .get("type")?
        .as_str()
        .filter(|kind| matches!(*kind, "render" | "error" | "rejection"))?
        .to_string();
    let message = map
        .get("message")?
        .as_str()
        .filter(|text| text.chars().count() <= 8192)?
        .to_string();
    let stack = match map.get("stack") {
        None => None,
        Some(Value::String(text)) if text.chars().count() <= 8192 => Some(text.clone()),
        Some(_) => return None,
    };
    let age_ms = map
        .get("ageMs")?
        .as_f64()
        .filter(|age| age.is_finite() && (0.0..=1_800_000.0).contains(age))?;
    Some(ClientErrorInput {
        kind,
        message,
        stack,
        age_ms,
    })
}

struct ReportInput {
    activity: Vec<FeedbackActivity>,
    errors: Vec<ClientErrorInput>,
    errors_available: bool,
    client: Option<Value>,
}

fn parse_report_input(body: &Value) -> Result<ReportInput, ServiceError> {
    let invalid = || bad("Check the supplied values.");
    let map = body.as_object().ok_or_else(invalid)?;
    if !strict_keys(map, &["activity", "errorsAvailable", "errors", "client"]) {
        return Err(invalid());
    }
    let activity = match map.get("activity") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 100 {
                return Err(invalid());
            }
            let stamped: Vec<Value> = items
                .iter()
                .map(|item| {
                    let mut item = item.clone();
                    if let Some(object) = item.as_object_mut() {
                        object.insert("source".to_string(), json!("app"));
                    }
                    item
                })
                .collect();
            parse_feedback_activity(&Value::Array(stamped))
        }
        Some(_) => return Err(invalid()),
    };
    let errors_present = map.contains_key("errors");
    let errors = match map.get("errors") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 10 {
                return Err(invalid());
            }
            items
                .iter()
                .map(parse_client_error)
                .collect::<Option<Vec<_>>>()
                .ok_or_else(invalid)?
        }
        Some(_) => return Err(invalid()),
    };
    let errors_available = match map.get("errorsAvailable") {
        None => errors_present,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return Err(invalid()),
    };
    let client = match map.get("client") {
        None => None,
        Some(value) if valid_client_state(value) => Some(value.clone()),
        Some(_) => return Err(invalid()),
    };
    Ok(ReportInput {
        activity,
        errors,
        errors_available,
        client,
    })
}

async fn context_handler(
    State(state): State<crate::AppState>,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    Ok(no_store(Json(service.context_value()).into_response()))
}

fn body_rejection(error: axum::extract::rejection::BytesRejection) -> crate::ApiError {
    let status = error.status();
    let message = if status == axum::http::StatusCode::PAYLOAD_TOO_LARGE {
        "Request body too large"
    } else {
        "Could not read the feedback request."
    };
    crate::ApiError::new(status, message)
}

async fn report_handler(
    State(state): State<crate::AppState>,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Result<Response, crate::ApiError> {
    let body = body.map_err(body_rejection)?;
    let service = svc(&state)?;
    let value = json_body(&body, REPORT_BODY_LIMIT)?;
    let input = parse_report_input(&value)?;
    let report = service
        .create_report(
            input.activity,
            input.errors,
            input.errors_available,
            input.client,
        )
        .await?;
    Ok(no_store(Json(report).into_response()))
}

async fn submit_handler(
    State(state): State<crate::AppState>,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Result<Response, crate::ApiError> {
    let body = body.map_err(body_rejection)?;
    let started = Instant::now();
    let service = svc(&state)?;
    let value = json_body(&body, REQUEST_BYTES_LIMIT)?;
    let input = parse_submission(&value)?;
    let receipt = service.deliver(input, started, false).await?;
    Ok(no_store(Json(receipt).into_response()))
}

async fn draft_handler(
    State(state): State<crate::AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&id)?;
    let Some(summary) = service.draft_summary(&id).await? else {
        return Err(fail(404, "This bug report is no longer available.").into());
    };
    let receipt = service.sent_receipt(&id).await?;
    Ok(no_store(
        Json(json!({
            "id": id,
            "summary": summary,
            "enabled": service.configured(),
            "receipt": receipt,
        }))
        .into_response(),
    ))
}

async fn send_draft_handler(
    State(state): State<crate::AppState>,
    AxumPath(id): AxumPath<String>,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Result<Response, crate::ApiError> {
    let body = body.map_err(body_rejection)?;
    let started = Instant::now();
    let service = svc(&state)?;
    let id = path_id(&id)?;
    let invalid = || bad("Check the supplied values.");
    let value = json_body(&body, DEFAULT_BODY_LIMIT)?;
    let map = value.as_object().ok_or_else(invalid)?;
    if !strict_keys(map, &["reportId"]) {
        return Err(invalid().into());
    }
    let report_id = match map.get("reportId") {
        Some(Value::Null) => None,
        Some(Value::String(text)) => Some(uuid_v4(text).ok_or_else(invalid)?),
        _ => return Err(invalid().into()),
    };
    let receipt = service.send_draft(&id, report_id, started).await?;
    Ok(no_store(Json(receipt).into_response()))
}

async fn status_handler(
    State(state): State<crate::AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Response, crate::ApiError> {
    let service = svc(&state)?;
    let id = path_id(&id)?;
    let receipt = service.status(&id).await?;
    Ok(no_store(Json(receipt).into_response()))
}

async fn retry_handler(
    State(state): State<crate::AppState>,
    AxumPath(id): AxumPath<String>,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Result<Response, crate::ApiError> {
    let body = body.map_err(body_rejection)?;
    let service = svc(&state)?;
    let id = path_id(&id)?;
    let value = json_body(&body, DEFAULT_BODY_LIMIT)?;
    let empty = value.as_object().is_some_and(|map| map.is_empty());
    if !empty {
        return Err(bad("Check the supplied values.").into());
    }
    let receipt = service.retry(&id).await?;
    Ok(no_store(Json(receipt).into_response()))
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/feedback/context", get(context_handler))
        .route(
            "/api/feedback/report",
            post(report_handler).layer(axum::extract::DefaultBodyLimit::max(REPORT_BODY_LIMIT)),
        )
        .route(
            "/api/feedback",
            post(submit_handler).layer(axum::extract::DefaultBodyLimit::max(REQUEST_BYTES_LIMIT)),
        )
        .route("/api/feedback/drafts/{id}", get(draft_handler))
        .route("/api/feedback/drafts/{id}/send", post(send_draft_handler))
        .route("/api/feedback/{id}", get(status_handler))
        .route("/api/feedback/{id}/retry", post(retry_handler))
        .route_layer(axum::extract::DefaultBodyLimit::max(DEFAULT_BODY_LIMIT))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_v4_requires_version_4_and_lowercases() {
        assert!(uuid_v4("3f8a1b2c-4d5e-4f6a-8b7c-9d0e1f2a3b4c").is_some());
        assert!(uuid_v4("3f8a1b2c-4d5e-1f6a-8b7c-9d0e1f2a3b4c").is_none());
        assert!(uuid_v4("not-a-uuid").is_none());
        assert_eq!(
            uuid_v4("3F8A1B2C-4D5E-4F6A-8B7C-9D0E1F2A3B4C").unwrap(),
            "3f8a1b2c-4d5e-4f6a-8b7c-9d0e1f2a3b4c"
        );
    }

    #[test]
    fn report_input_empty_object_defaults() {
        let input = parse_report_input(&json!({})).unwrap();
        assert!(input.activity.is_empty());
        assert!(input.errors.is_empty());
        assert!(!input.errors_available);
        assert!(input.client.is_none());
    }

    #[test]
    fn report_input_stamps_app_source_on_activity() {
        let input = parse_report_input(&json!({
            "activity": [
                {"event": "ui_error", "properties": {"area": "chat", "action": "load"}, "ageMs": 5000}
            ]
        }))
        .unwrap();
        assert_eq!(input.activity.len(), 1);
        assert_eq!(input.activity[0].source, "app");
        assert_eq!(input.activity[0].age_ms, 5000);
    }

    #[test]
    fn report_input_errors_available_defaults_to_errors_presence() {
        let with_errors = parse_report_input(&json!({
            "errors": [{"type": "render", "message": "boom", "ageMs": 12.5}]
        }))
        .unwrap();
        assert!(with_errors.errors_available);
        assert_eq!(with_errors.errors.len(), 1);
        assert_eq!(with_errors.errors[0].kind, "render");
        assert_eq!(with_errors.errors[0].age_ms, 12.5);

        let explicit = parse_report_input(&json!({"errorsAvailable": true})).unwrap();
        assert!(explicit.errors_available);
        assert!(explicit.errors.is_empty());
    }

    #[test]
    fn report_input_rejects_invalid_shapes() {
        // Unknown top-level key (strict).
        assert!(parse_report_input(&json!({"nope": 1})).is_err());
        // Error item with unknown key (strict).
        assert!(
            parse_report_input(&json!({
                "errors": [{"type": "error", "message": "x", "ageMs": 1, "extra": true}]
            }))
            .is_err()
        );
        // Error kind outside the enum.
        assert!(
            parse_report_input(&json!({
                "errors": [{"type": "panic", "message": "x", "ageMs": 1}]
            }))
            .is_err()
        );
        // ageMs above the 30-minute cap.
        assert!(
            parse_report_input(&json!({
                "errors": [{"type": "error", "message": "x", "ageMs": 1_800_001}]
            }))
            .is_err()
        );
        // errorsAvailable must be a boolean.
        assert!(parse_report_input(&json!({"errorsAvailable": "yes"})).is_err());
        // activity is optional but not nullable.
        assert!(parse_report_input(&json!({"activity": null})).is_err());
    }

    #[test]
    fn client_state_partial_validation() {
        assert!(valid_client_state(&json!({})));
        assert!(valid_client_state(&json!({
            "online": true,
            "visibility": "hidden",
            "stream": "closed",
            "lastEventAgeMs": null,
            "streamReconnects": 3,
            "savedMessages": 12,
            "renderedMessages": null,
            "pendingTurn": false,
            "viewport": {"width": 800, "height": 600},
            "locale": "en-US",
            "timeZone": "Europe/Berlin",
            "clockOffsetMs": -42,
            "uptimeMs": 999
        })));
        // Unknown key inside the partial client object.
        assert!(!valid_client_state(&json!({"browser": "firefox"})));
        // Fractional count is not an int.
        assert!(!valid_client_state(&json!({"streamReconnects": 1.5})));
        // uptimeMs is not nullable.
        assert!(!valid_client_state(&json!({"uptimeMs": null})));
        // viewport must carry both dimensions and nothing else.
        assert!(!valid_client_state(&json!({"viewport": {"width": 800}})));
        assert!(!valid_client_state(&json!({
            "viewport": {"width": 800, "height": 600, "depth": 2}
        })));
        // locale/timeZone character classes.
        assert!(!valid_client_state(&json!({"locale": "en US"})));
        assert!(!valid_client_state(&json!({"timeZone": "Europe Berlin"})));
        // Stream enum.
        assert!(!valid_client_state(&json!({"stream": "half-open"})));
    }

    #[test]
    fn create_feedback_delivery_is_disabled_by_default() {
        let delivery = create_feedback_delivery(&|key| match key {
            "NOD_FEEDBACK_URL" => Some("https://example.invalid/webhook".to_string()),
            "NOD_FEEDBACK_TOKEN" => Some("secret".to_string()),
            "NOD_FEEDBACK_RECEIPT_URL_PREFIX" => {
                Some("https://example.invalid/status/".to_string())
            }
            _ => None,
        })
        .expect("factory succeeds");
        assert!(
            !delivery.configured(),
            "feedback delivery must stay disabled regardless of env"
        );
    }
}
