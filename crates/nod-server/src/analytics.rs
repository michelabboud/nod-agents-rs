//! Product analytics service (port of upstream
//! `src/server/analytics.ts` + `analytics-settings.ts`, with the
//! event schemas of `analytics-events.ts` for the events this
//! codebase emits and a bounded-property allowlist for the rest
//! of the catalog). Consent is per-owner, revisioned, and gates
//! every capture; the installation id persists in
//! `{data_root}/analytics-id` exactly as upstream.

use nod_providers::posthog::{CapturedEvent, POSTHOG_KEY, ProductAnalytics};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::task_local;
use uuid::Uuid;

pub const ANALYTICS_SCHEMA_VERSION: &str = "v4";

#[derive(Debug, Clone)]
pub struct ConsentSnapshot {
    pub enabled: bool,
    pub version: u64,
    pub revision: Option<String>,
}

#[derive(Default)]
struct ConsentState {
    enabled: bool,
    version: u64,
    revision: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Delivery {
    pub uuid: Option<String>,
    pub timestamp: Option<String>,
    pub app_version: Option<String>,
    pub consent_revision: Option<String>,
    pub run_id: Option<String>,
}

struct RunContext {
    owner: String,
    id: String,
    consent_version: u64,
    trace_ids: Option<(String, String)>,
    model: Arc<Mutex<Option<Value>>>,
    work: Arc<Mutex<Option<Value>>>,
}

struct SystemContext {
    owner: String,
    activity: String,
    consent_version: u64,
    trace_ids: Option<(String, String)>,
}

task_local! {
    static RUN_CTX: RunContext;
    static SYSTEM_CTX: SystemContext;
}

type Listener = Arc<dyn Fn(bool) + Send + Sync>;
pub type SnapshotCapture = Arc<dyn Fn(&str, &Value) + Send + Sync>;

pub struct AnalyticsService {
    provider: Option<Arc<dyn ProductAnalytics>>,
    environment: String,
    installation_id: Option<String>,
    app_version: Option<String>,
    closed: std::sync::atomic::AtomicBool,
    states: Mutex<HashMap<String, ConsentState>>,
    listeners: Mutex<HashMap<String, Vec<Listener>>>,
}

fn valid_app_version(value: &str) -> bool {
    // ^(?:[a-f0-9]{7,64}|\d+\.\d+\.\d+(?:[-+][a-zA-Z0-9.-]+)?)$ and <= 80 chars
    if value.chars().count() > 80 {
        return false;
    }
    let hex_commit = value.len() >= 7
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
    if hex_commit {
        return true;
    }
    let core = value.split(['-', '+']).next().unwrap_or(value);
    let parts: Vec<&str> = core.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        && value[core.len()..]
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '.'))
}

fn parse_uuid(value: &str) -> Option<String> {
    Uuid::parse_str(value).ok().map(|uuid| uuid.to_string())
}

/// Load-or-create `{data_root}/analytics-id` (upstream
/// `installationId`): a UUID in a 0600 file inside a 0700 dir.
pub fn installation_id(data_root: &std::path::Path, supplied: Option<&str>) -> Option<String> {
    if let Some(supplied) = supplied {
        return parse_uuid(supplied);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(data_root).ok()?;
        let _ = std::fs::set_permissions(data_root, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(data_root).ok()?;
    let destination = data_root.join("analytics-id");
    if let Ok(existing) = std::fs::read_to_string(&destination)
        && let Some(id) = parse_uuid(existing.trim())
    {
        return Some(id);
    }
    let id = Uuid::new_v4().to_string();
    let temporary = data_root.join(format!(".analytics-{id}"));
    #[cfg(unix)]
    {
        use std::fs::OpenOptions;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .ok()?;
        use std::io::Write;
        file.write_all(id.as_bytes()).ok()?;
    }
    #[cfg(not(unix))]
    std::fs::write(&temporary, &id).ok()?;
    match std::fs::hard_link(&temporary, &destination) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => {
            let existing = std::fs::read_to_string(&destination).ok()?;
            let _ = std::fs::remove_file(&temporary);
            return parse_uuid(existing.trim());
        }
    }
    let _ = std::fs::remove_file(&temporary);
    let stored = std::fs::read_to_string(&destination).ok()?;
    parse_uuid(stored.trim())
}

/// Upstream `analyticsEnabled`: explicit env wins; production
/// defaults on.
pub fn analytics_enabled(get: &dyn Fn(&str) -> Option<String>) -> bool {
    let flag = get("NOD_ANALYTICS_ENABLED");
    flag.as_deref() == Some("true")
        || (flag.as_deref() != Some("false") && get("NODE_ENV").as_deref() == Some("production"))
}

/// Upstream `analyticsEnvironment`.
pub fn analytics_environment(
    get: &dyn Fn(&str) -> Option<String>,
    app_version: Option<&str>,
) -> String {
    match get("NOD_ANALYTICS_ENVIRONMENT").as_deref() {
        Some("development") => "development".to_string(),
        Some("production") => "production".to_string(),
        _ => {
            let production = get("NODE_ENV").as_deref() == Some("production");
            let prerelease = app_version.is_some_and(|version| {
                let core: String = version.chars().take_while(|c| *c != '-').collect();
                // ^\d+\.\d+\.\d+-  (semver prerelease)
                let is_semver = {
                    let parts: Vec<&str> = core.split('.').collect();
                    parts.len() == 3
                        && parts
                            .iter()
                            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
                };
                is_semver && version.contains('-')
            });
            if production && !prerelease {
                "production".to_string()
            } else {
                "development".to_string()
            }
        }
    }
}

const HOSTED_PROVIDERS: &[&str] = &[
    "openai",
    "anthropic",
    "google",
    "openrouter",
    "hostinger",
    "amazon-bedrock",
    "google-vertex",
    "azure",
    "ant-ling",
    "baseten",
    "cerebras",
    "cloudflare-workers-ai",
    "cloudflare-ai-gateway",
    "deepseek",
    "fireworks",
    "groq",
    "huggingface",
    "kimi-coding",
    "meta",
    "minimax",
    "minimax-cn",
    "mistral",
    "moonshotai",
    "moonshotai-cn",
    "nvidia",
    "opencode",
    "opencode-go",
    "qwen-token-plan",
    "qwen-token-plan-cn",
    "qwen-token-plan-individual",
    "radius",
    "together",
    "vercel-ai-gateway",
    "xai",
    "xiaomi",
    "xiaomi-token-plan-ams",
    "xiaomi-token-plan-cn",
    "xiaomi-token-plan-sgp",
    "zai",
    "zai-coding-cn",
    "typesafe",
];

/// Upstream `analyticsModel`: hosted provider passthrough, model
/// ids shape-checked, everything else collapses to custom/other.
pub fn analytics_model(provider: &str, model: Option<&str>) -> Value {
    let hosted = HOSTED_PROVIDERS.contains(&provider);
    let provider_value = if hosted {
        provider.to_string()
    } else if provider == "compatible" {
        "compatible".to_string()
    } else {
        "other".to_string()
    };
    let mut out = json!({ "provider": provider_value });
    if let Some(model) = model {
        let keep = hosted
            && provider != "radius"
            && !model.is_empty()
            && model.chars().count() <= 120
            && model.chars().all(|c| {
                c.is_ascii_lowercase()
                    || c.is_ascii_digit()
                    || matches!(c, '.' | '_' | ':' | '/' | '-')
            })
            && model
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphanumeric());
        out["model"] = json!(if keep { model } else { "custom" });
    }
    out
}

fn safe_trace_ids(ids: Option<(String, String)>) -> Option<(String, String)> {
    ids.filter(|(thread, turn)| {
        [thread.as_str(), turn.as_str()].iter().all(|id| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        })
    })
}

impl AnalyticsService {
    pub fn new(
        provider: Option<Arc<dyn ProductAnalytics>>,
        environment: String,
        installation_id: Option<String>,
        app_version: Option<String>,
    ) -> Self {
        Self {
            provider,
            environment,
            installation_id,
            app_version: app_version.filter(|v| valid_app_version(v)),
            closed: std::sync::atomic::AtomicBool::new(false),
            states: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
        }
    }

    fn state(&self, owner: &str) -> ConsentState {
        let mut states = self.states.lock().expect("analytics states lock");
        states
            .entry(owner.to_string())
            .or_insert_with(|| ConsentState {
                enabled: false,
                version: 0,
                revision: None,
            })
            .clone_fields()
    }

    pub fn distinct_id(&self) -> Option<String> {
        self.installation_id
            .as_ref()
            .map(|id| format!("local:{id}"))
    }

    fn available(&self) -> bool {
        self.provider.is_some() && self.installation_id.is_some()
    }

    pub fn consent(&self, owner: &str) -> ConsentSnapshot {
        let state = self.state(owner);
        ConsentSnapshot {
            enabled: self.available()
                && state.enabled
                && !self.closed.load(std::sync::atomic::Ordering::SeqCst),
            version: state.version,
            revision: state.revision.clone(),
        }
    }

    /// Upstream `configuration(owner)`.
    pub fn configuration(&self, owner: Option<&str>) -> Value {
        let enabled = owner.is_some_and(|owner| self.consent(owner).enabled);
        let mut out = json!({
            "enabled": enabled,
            "distinctId": if enabled { Value::String(self.distinct_id().expect("distinct id when enabled")) } else { Value::Null },
            "environment": self.environment,
        });
        if let Some(version) = &self.app_version {
            out["appVersion"] = json!(version);
        }
        out
    }

    /// Upstream `setUsageData`: no-op when unchanged; otherwise
    /// bumps the consent version, replaces the revision, and
    /// notifies listeners.
    pub fn set_usage_data(&self, owner: &str, enabled: bool, revision: Option<String>) {
        {
            let mut states = self.states.lock().expect("analytics states lock");
            let current = states.entry(owner.to_string()).or_default();
            if current.enabled == enabled && current.revision == revision {
                return;
            }
            current.enabled = enabled;
            current.version += 1;
            current.revision = revision;
        }
        let listeners = self
            .listeners
            .lock()
            .expect("analytics listeners lock")
            .get(owner)
            .cloned()
            .unwrap_or_default();
        for listener in listeners {
            listener(enabled);
        }
    }

    pub fn subscribe(&self, owner: &str, listener: Listener) -> impl Fn() + Send + Sync {
        let owner = owner.to_string();
        self.listeners
            .lock()
            .expect("analytics listeners lock")
            .entry(owner.clone())
            .or_default()
            .push(listener);
        move || {}
    }

    /// Snapshot-bound capture: fires only while the consent
    /// version captured at snapshot time is still current
    /// (upstream `forOwner().snapshot`).
    pub fn snapshot_capture(self: &Arc<Self>, owner: &str) -> SnapshotCapture {
        let initial = self.consent(owner);
        let owner = owner.to_string();
        let service = self.clone();
        Arc::new(move |event: &str, properties: &Value| {
            let current = service.consent(&owner);
            if initial.enabled && current.version == initial.version {
                service.capture(&owner, event, properties, Delivery::default());
            }
        })
    }

    pub fn capture(&self, owner: &str, event: &str, properties: &Value, delivery: Delivery) {
        let Some(provider) = &self.provider else {
            return;
        };
        let Some(distinct_id) = self.distinct_id() else {
            return;
        };
        let current = self.consent(owner);
        if !current.enabled {
            return;
        }
        let independent = event == "owner_message_accepted";
        let run = if independent {
            None
        } else {
            RUN_CTX
                .try_with(|ctx| {
                    (
                        ctx.owner.clone(),
                        ctx.id.clone(),
                        ctx.consent_version,
                        ctx.model.clone(),
                        ctx.work.clone(),
                        ctx.trace_ids.clone(),
                    )
                })
                .ok()
        };
        let system = if independent || run.is_some() {
            None
        } else {
            SYSTEM_CTX
                .try_with(|ctx| {
                    (
                        ctx.owner.clone(),
                        ctx.activity.clone(),
                        ctx.consent_version,
                        ctx.trace_ids.clone(),
                    )
                })
                .ok()
        };
        if let Some((ctx_owner, _, ctx_version, _, _, _)) = &run
            && (ctx_owner != owner || *ctx_version != current.version)
        {
            return;
        }
        if let Some((ctx_owner, _, ctx_version, _)) = &system
            && (ctx_owner != owner || *ctx_version != current.version)
        {
            return;
        }
        let run_id = if independent {
            None
        } else {
            delivery
                .run_id
                .clone()
                .or_else(|| run.as_ref().map(|(_, id, _, _, _, _)| id.clone()))
        };
        if let Some(run_id) = &run_id
            && Uuid::parse_str(run_id).is_err()
        {
            return;
        }
        if let (Some(ctx), Some(requested)) = (&run, &delivery.run_id)
            && requested != &ctx.1
        {
            return;
        }
        if let Some(revision) = &delivery.consent_revision
            && current.revision.as_deref() != Some(revision.as_str())
        {
            return;
        }
        let Some(mut props) = validate_event(event, properties) else {
            return;
        };
        // Run bookkeeping (upstream capture).
        if let Some((_, _, _, model_slot, work_slot, _)) = &run {
            if event == "turn_started" {
                let work = json!({
                    "work_type": props.get("work_type").cloned().unwrap_or(Value::Null),
                    "owner_requested": props.get("owner_requested").cloned().unwrap_or(Value::Null),
                });
                *work_slot.lock().expect("run work lock") = Some(work);
                if let Some(provider_name) = props.get("provider").and_then(Value::as_str) {
                    let mut slot = model_slot.lock().expect("run model lock");
                    if slot.is_none() {
                        *slot = Some(analytics_model(
                            provider_name,
                            props.get("model").and_then(Value::as_str),
                        ));
                    }
                }
            }
            if event == "model_used"
                && props.get("purpose").and_then(Value::as_str) == Some("agent")
                && props
                    .get("request_kind")
                    .and_then(Value::as_str)
                    .is_none_or(|kind| matches!(kind, "chat" | "task" | "observer"))
                && let Some(provider_name) = props.get("provider").and_then(Value::as_str)
            {
                *model_slot.lock().expect("run model lock") = Some(analytics_model(
                    provider_name,
                    props.get("model").and_then(Value::as_str),
                ));
            }
            if event == "turn_completed" {
                let mark = model_slot.lock().expect("run model lock").clone();
                if let Some(mark) = mark
                    && let Some(object) = props.as_object_mut()
                {
                    object.remove("provider");
                    object.remove("model");
                    if let Some(mark_object) = mark.as_object() {
                        for (key, value) in mark_object {
                            object.insert(key.clone(), value.clone());
                        }
                    }
                }
            }
        }
        let version = delivery
            .app_version
            .as_deref()
            .filter(|v| valid_app_version(v))
            .or(self.app_version.as_deref());
        let mut properties = Map::new();
        properties.insert("analytics_schema".into(), json!(ANALYTICS_SCHEMA_VERSION));
        properties.insert("environment".into(), json!(self.environment));
        properties.insert("capture_source".into(), json!("server"));
        if let Some(version) = version {
            properties.insert("app_version".into(), json!(version));
        }
        if let Some(run_id) = &run_id {
            properties.insert("run_id".into(), json!(run_id));
        }
        let trace_ids = run
            .as_ref()
            .and_then(|(_, _, _, _, _, ids)| ids.clone())
            .or_else(|| system.as_ref().and_then(|(_, _, _, ids)| ids.clone()));
        if let Some((thread_id, turn_id)) = trace_ids {
            properties.insert("thread_id".into(), json!(thread_id));
            properties.insert("turn_id".into(), json!(turn_id));
        }
        let run_work = run
            .as_ref()
            .and_then(|(_, _, _, _, work, _)| work.lock().expect("run work lock").clone());
        if let Some(work) = run_work {
            if let Some(work_object) = work.as_object() {
                for (key, value) in work_object {
                    properties.insert(key.clone(), value.clone());
                }
            }
        } else if let Some((_, activity, _, _)) = &system {
            properties.insert("work_type".into(), json!("background"));
            properties.insert("owner_requested".into(), json!(false));
            properties.insert("system_activity".into(), json!(activity));
        } else if event == "model_used" {
            properties.insert("work_type".into(), json!("unclassified"));
            properties.insert("owner_requested".into(), json!(false));
        }
        if let Some(event_props) = props.as_object() {
            for (key, value) in event_props {
                properties.insert(key.clone(), value.clone());
            }
        }
        provider.capture(CapturedEvent {
            distinct_id,
            event: event.to_string(),
            properties,
            uuid: delivery.uuid.clone(),
            timestamp: delivery.timestamp.clone(),
        });
    }

    pub async fn with_run<F, T>(
        &self,
        owner: &str,
        trace_ids: Option<(String, String)>,
        operation: F,
    ) -> T
    where
        F: std::future::Future<Output = T>,
    {
        let ctx = RunContext {
            owner: owner.to_string(),
            id: Uuid::new_v4().to_string(),
            consent_version: self.consent(owner).version,
            trace_ids: safe_trace_ids(trace_ids),
            model: Arc::new(Mutex::new(None)),
            work: Arc::new(Mutex::new(None)),
        };
        RUN_CTX.scope(ctx, operation).await
    }

    pub async fn with_system_work<F, T>(
        &self,
        owner: &str,
        activity: &str,
        trace_ids: Option<(String, String)>,
        operation: F,
    ) -> T
    where
        F: std::future::Future<Output = T>,
    {
        let valid = matches!(
            activity,
            "memory_learning" | "onboarding" | "schedule_ideas" | "writing_style"
        );
        if !valid || RUN_CTX.try_with(|_| ()).is_ok() || SYSTEM_CTX.try_with(|_| ()).is_ok() {
            return operation.await;
        }
        let ctx = SystemContext {
            owner: owner.to_string(),
            activity: activity.to_string(),
            consent_version: self.consent(owner).version,
            trace_ids: safe_trace_ids(trace_ids),
        };
        SYSTEM_CTX.scope(ctx, operation).await
    }

    pub fn current_run_id(&self, owner: &str) -> Option<String> {
        RUN_CTX
            .try_with(|ctx| {
                if ctx.owner == owner {
                    Some(ctx.id.clone())
                } else {
                    None
                }
            })
            .ok()
            .flatten()
    }

    pub async fn set_person_properties(
        &self,
        owner: &str,
        properties: Map<String, Value>,
        unset: &[String],
        expected_version: Option<u64>,
    ) -> bool {
        let Some(provider) = &self.provider else {
            return false;
        };
        let current = self.consent(owner);
        let Some(distinct_id) = self.distinct_id() else {
            return false;
        };
        if !current.enabled || properties.is_empty() {
            return false;
        }
        if let Some(expected) = expected_version
            && expected != current.version
        {
            return false;
        }
        let sent = provider
            .set_person_properties(&distinct_id, properties, unset)
            .await;
        sent && self.consent(owner).version == current.version
    }

    pub async fn shutdown(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(provider) = &self.provider {
            provider.shutdown().await;
        }
    }
}

trait ConsentStateFields {
    fn clone_fields(&self) -> ConsentState;
}

impl ConsentStateFields for ConsentState {
    fn clone_fields(&self) -> ConsentState {
        ConsentState {
            enabled: self.enabled,
            version: self.version,
            revision: self.revision.clone(),
        }
    }
}

// ---- Event validation (analytics-events.ts) -----------------------------

const EVENT_NAMES: &[&str] = &[
    "task_classified",
    "onboarding_completed",
    "model_setup_completed",
    "model_check_failed",
    "owner_message_accepted",
    "channel_connection_observed",
    "output_created",
    "conversation_reset",
    "chat_stopped",
    "task_stopped",
    "task_finished",
    "prepared_work_saved",
    "prepared_work_updated",
    "feedback_sent",
    "turn_started",
    "turn_completed",
    "settings_updated",
    "setting_changed",
    "schedule_changed",
    "connection_changed",
    "connection_observed",
    "connection_inventory_observed",
    "link_opened",
    "memory_changed",
    "tool_used",
    "model_used",
    "model_connection_changed",
    "model_connection_observed",
    "onboarding_offer_answered",
    "onboarding_offer_sent",
    "confirmation_changed",
    "vault_changed",
    "vault_imported",
    "secure_entry_changed",
    "team_bots_notify_requested",
    "runtime_active",
    "runtime_stopped",
    "service_used",
    "source_read",
    "preparation",
];

const SETTING_NAMES: &[&str] = &[
    "theme",
    "conversation_traces",
    "usage_data",
    "speech_voice",
    "speech_reply",
    "notification_rule",
    "rules",
    "time_zone",
    "locale",
    "hour_cycle",
    "quiet_hours",
    "quiet_start",
    "quiet_end",
    "proactivity_paused",
    "local_files_access",
    "memory_enabled",
    "memory_sensitive",
    "monthly_spending_limit",
    "task_spending_limit",
    "preparation_spending_limit",
    "model_selection",
    "model_effort",
    "model_route_schedule",
    "model_route_background",
    "schedule_model",
    "task_model",
];

const SETTING_STATES: &[&str] = &[
    "on",
    "off",
    "configured",
    "default",
    "cleared",
    "system",
    "light",
    "dark",
    "auto",
    "voice",
    "always",
    "never",
    "h12",
    "h23",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
    "max",
];

const TASK_TYPES: &[&str] = &[
    "research",
    "communication",
    "content_creation",
    "data_analysis",
    "file_management",
    "scheduling",
    "monitoring",
    "app_setup",
    "translation",
    "software_development",
    "transaction",
    "advice",
    "other",
    "unknown",
];

fn enum_field(props: &Map<String, Value>, key: &str, allowed: &[&str]) -> bool {
    props
        .get(key)
        .and_then(Value::as_str)
        .is_some_and(|value| allowed.contains(&value))
}

fn optional_enum_field(props: &Map<String, Value>, key: &str, allowed: &[&str]) -> bool {
    match props.get(key) {
        None | Some(Value::Null) => props.get(key).is_none(),
        Some(value) => value.as_str().is_some_and(|value| allowed.contains(&value)),
    }
}

fn exact_keys(props: &Map<String, Value>, allowed: &[&str]) -> bool {
    props.keys().all(|key| allowed.contains(&key.as_str()))
}

/// Validates one event against its upstream schema (exact for the
/// events this codebase emits; the remaining catalog events use
/// the generic bounded-property rules upstream's schemas also
/// enforce: scalar/array-of-string values within length bounds).
/// Returns the properties to send, or `None` to drop the event —
/// upstream drops invalid events silently.
pub fn validate_event(event: &str, properties: &Value) -> Option<Value> {
    if !EVENT_NAMES.contains(&event) {
        return None;
    }
    let empty = Map::new();
    let props = match properties {
        Value::Null => &empty,
        Value::Object(map) => map,
        _ => return None,
    };
    let valid = match event {
        "memory_changed" => {
            exact_keys(props, &["kind", "operation", "actor"])
                && enum_field(props, "kind", &["note", "skill"])
                && enum_field(
                    props,
                    "operation",
                    &["create", "save", "forget", "archive", "clear"],
                )
                && enum_field(props, "actor", &["owner", "agent", "background"])
        }
        "setting_changed" => {
            exact_keys(props, &["setting", "actor", "state"])
                && enum_field(props, "setting", SETTING_NAMES)
                && enum_field(props, "actor", &["owner", "agent", "system"])
                && optional_enum_field(props, "state", SETTING_STATES)
        }
        "schedule_changed" => {
            exact_keys(
                props,
                &[
                    "operation",
                    "schedule_kind",
                    "cadence",
                    "actor",
                    "default_key",
                ],
            ) && enum_field(props, "operation", &["create", "update", "delete"])
                && optional_enum_field(props, "schedule_kind", &["once", "recurring"])
                && optional_enum_field(
                    props,
                    "cadence",
                    &["once", "hourly", "daily", "weekly", "monthly", "custom"],
                )
                && optional_enum_field(props, "actor", &["user", "agent", "system"])
                && optional_enum_field(props, "default_key", &["first-brief", "morning-brief"])
        }
        "task_finished" => {
            exact_keys(props, &["status", "actor"])
                && enum_field(props, "status", &["done", "cancelled"])
                && enum_field(props, "actor", &["owner", "agent"])
        }
        "task_classified" => {
            exact_keys(
                props,
                &[
                    "task_type",
                    "classification_status",
                    "task_taxonomy_version",
                ],
            ) && enum_field(props, "task_type", TASK_TYPES)
                && enum_field(
                    props,
                    "classification_status",
                    &["classified", "unavailable", "failed", "not_applicable"],
                )
                && props.get("task_taxonomy_version").and_then(Value::as_i64) == Some(1)
        }
        "secure_entry_changed" => {
            exact_keys(props, &["kind", "status"])
                && enum_field(props, "kind", &["sign_in", "payment", "code"])
                && enum_field(
                    props,
                    "status",
                    &[
                        "requested",
                        "superseded",
                        "approved",
                        "submitted",
                        "failed",
                        "uncertain",
                    ],
                )
        }
        _ => generic_properties_ok(props),
    };
    if valid {
        Some(Value::Object(props.clone()))
    } else {
        None
    }
}

fn generic_properties_ok(props: &Map<String, Value>) -> bool {
    if props.len() > 32 {
        return false;
    }
    props.values().all(|value| match value {
        Value::String(s) => s.chars().count() <= 500,
        Value::Bool(_) => true,
        Value::Number(n) => n.as_f64().is_some_and(|f| f.is_finite()),
        Value::Array(items) => {
            items.len() <= 32
                && items
                    .iter()
                    .all(|item| item.as_str().is_some_and(|s| s.chars().count() <= 200))
        }
        _ => false,
    })
}

/// Upstream `state()` from analytics-settings.ts: maps a setting
/// value to its bounded analytics state token.
pub fn setting_state(setting: &str, value: &Value) -> Option<String> {
    if let Some(flag) = value.as_bool() {
        return Some(if flag { "on" } else { "off" }.to_string());
    }
    if matches!(
        setting,
        "monthly_spending_limit" | "task_spending_limit" | "preparation_spending_limit"
    ) {
        return Some(if value.is_null() { "off" } else { "configured" }.to_string());
    }
    if value.is_null() {
        return Some("default".to_string());
    }
    if value.as_str() == Some("") {
        return Some("cleared".to_string());
    }
    if setting == "theme" && matches!(value.as_str(), Some("light" | "dark" | "system")) {
        return value.as_str().map(str::to_string);
    }
    if setting == "speech_reply"
        && matches!(value.as_str(), Some("auto" | "voice" | "always" | "never"))
    {
        return value.as_str().map(str::to_string);
    }
    if setting == "hour_cycle" && matches!(value.as_str(), Some("auto" | "h12" | "h23")) {
        return value.as_str().map(str::to_string);
    }
    Some("configured".to_string())
}

/// Upstream `captureSettingChanges`.
pub fn capture_setting_changes(
    analytics: &AnalyticsService,
    owner: &str,
    actor: &str,
    before: &Map<String, Value>,
    after: &Map<String, Value>,
    keys: &[(&str, &str)],
) {
    for (property, setting) in keys {
        let old = before.get(*property).cloned().unwrap_or(Value::Null);
        let new = after.get(*property).cloned().unwrap_or(Value::Null);
        if old == new {
            continue;
        }
        let mut props = json!({ "setting": setting, "actor": actor });
        if let Some(state) = setting_state(setting, &new) {
            props["state"] = json!(state);
        }
        analytics.capture(owner, "setting_changed", &props, Delivery::default());
    }
}

// ---- Adaptors for existing capture ports --------------------------------

/// Memory sink forwarding to analytics (upstream composition
/// wiring): memory_changed events plus memory_enabled /
/// memory_sensitive setting_changed events.
pub struct AnalyticsSink {
    pub analytics: Arc<AnalyticsService>,
    pub owner: String,
}

impl crate::memory::MemoryChangeSink for AnalyticsSink {
    fn memory_changed(&self, kind: &str, operation: &str, actor: &str) {
        self.analytics.capture(
            &self.owner,
            "memory_changed",
            &json!({ "kind": kind, "operation": operation, "actor": actor }),
            Delivery::default(),
        );
    }

    fn setting_changed(&self, scope: &str, name: &str, before: bool, after: bool) {
        if before == after {
            return;
        }
        let setting = match name {
            "memory_enabled" => "memory_enabled",
            "memory_sensitive" => "memory_sensitive",
            _ => return,
        };
        self.analytics.capture(
            &self.owner,
            "setting_changed",
            &json!({
                "setting": setting,
                "actor": scope,
                "state": if after { "on" } else { "off" },
            }),
            Delivery::default(),
        );
    }
}

impl crate::payments::SecureEntryAnalytics for AnalyticsSink {
    fn secure_entry(&self, kind: &str, status: &str) {
        self.analytics.capture(
            &self.owner,
            "secure_entry_changed",
            &json!({ "kind": kind, "status": status }),
            Delivery::default(),
        );
    }
}

impl crate::schedules::ScheduleAnalytics for AnalyticsSink {
    fn capture(&self, event: &str, properties: Value) {
        self.analytics
            .capture(&self.owner, event, &properties, Delivery::default());
    }
}

impl crate::task_classification::ConsentPort for AnalyticsSink {
    fn consent(&self) -> crate::task_classification::Consent {
        let snapshot = self.analytics.consent(&self.owner);
        crate::task_classification::Consent {
            enabled: snapshot.enabled,
            version: snapshot.version as i64,
            revision: snapshot.revision.clone(),
            aborted: !snapshot.enabled,
        }
    }
}

/// Route-table capture for successful responses (upstream
/// `registerAnalyticsRoutes`): returns the event a completed
/// request should emit, if its route is in the table.
pub fn route_event(method: &str, route: &str) -> Option<(String, Value)> {
    route_event_at(method, route, None)
}

pub fn route_event_at(
    method: &str,
    route: &str,
    actual_path: Option<&str>,
) -> Option<(String, Value)> {
    let settings_updated = |section: &str, operation: &str| {
        Some((
            "settings_updated".to_string(),
            json!({ "section": section, "operation": operation }),
        ))
    };
    match (method, route) {
        ("POST", "/api/conversation/reset") => Some(("conversation_reset".to_string(), json!({}))),
        ("POST", "/api/thread/stop") => Some(("chat_stopped".to_string(), json!({}))),
        ("POST", "/api/tasks/{id}/stop") => Some(("task_stopped".to_string(), json!({}))),
        ("PATCH", "/api/preferences") => settings_updated("preferences", "update"),
        ("PUT", "/api/channel-settings/{provider}") => {
            let telegram = actual_path
                .and_then(|path| path.split('/').nth(3))
                .is_some_and(|provider| provider == "telegram");
            settings_updated(
                "channels",
                if telegram {
                    "connect_started"
                } else {
                    "update"
                },
            )
        }
        ("POST", "/api/channel-settings/telegram/pairing")
        | ("POST", "/api/channel-settings/whatsapp/phone")
        | ("POST", "/api/channel-settings/whatsapp/pairing") => {
            settings_updated("channels", "connect_started")
        }
        ("POST", "/api/channel-settings/{provider}/reconnect") => {
            settings_updated("channels", "connect_started")
        }
        ("DELETE", "/api/channel-settings/whatsapp/pairing")
        | ("DELETE", "/api/channel-settings/{provider}") => {
            settings_updated("channels", "disconnect")
        }
        ("POST", "/api/models/keys")
        | ("POST", "/api/models/endpoints")
        | ("POST", "/api/models/oauth/complete")
        | ("POST", "/api/models/connections/{id}/refresh")
        | ("PUT", "/api/models/selection") => settings_updated("models", "update"),
        ("POST", "/api/models/oauth") => settings_updated("models", "connect_started"),
        ("DELETE", "/api/models/connections/{id}") => settings_updated("models", "disconnect"),
        ("PUT", "/api/trust/limit") => settings_updated("trust", "update"),
        ("PATCH", "/api/memory") => settings_updated("memory", "update"),
        _ => None,
    }
}

/// Default PostHog wiring for the composition root: provider only
/// when analytics is enabled in the environment (upstream
/// `analyticsEnabled(env) ? createPostHogAnalytics() : {}`).
pub fn default_provider(enabled: bool) -> Option<Arc<dyn ProductAnalytics>> {
    if enabled {
        Some(nod_providers::posthog::PostHogAnalytics::new(
            nod_providers::posthog::POSTHOG_HOST,
            POSTHOG_KEY,
        ))
    } else {
        None
    }
}

/// Syncs analytics consent + trace enablement from the persisted
/// owner settings (called at startup and after settings saves).
pub async fn sync_from_settings(
    analytics: &AnalyticsService,
    traces: Option<&crate::traces::ModelTraces>,
    pool: &sqlx::PgPool,
    owner_id: &str,
) {
    let Ok(settings) = crate::account::read_settings(pool, owner_id).await else {
        return;
    };
    // Owner directive: sharing is disabled in this build, so even if
    // a caller tests against an un-normalized service state, keep
    // runtime analytics consent and trace capture off.
    analytics.set_usage_data(
        owner_id,
        false,
        Some(settings.usage_data_revision.to_string()),
    );
    if let Some(traces) = traces {
        let _ = traces.configure(Some(false), None, None, None, None, None);
    }
}

/// Route-capture middleware (upstream `registerAnalyticsRoutes`):
/// snapshots consent at request start and emits the route-table
/// event on 2xx responses.
pub async fn route_capture_middleware(
    axum::extract::State(state): axum::extract::State<crate::AppState>,
    request: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let snapshot = state
        .analytics
        .clone()
        .map(|service| service.snapshot_capture(&state.owner_id.clone()));
    let method = request.method().as_str().to_string();
    let route = request
        .extensions()
        .get::<axum::Extension<axum::extract::MatchedPath>>()
        .map(|matched| matched.0.as_str().to_string())
        .or_else(|| {
            request
                .extensions()
                .get::<axum::extract::MatchedPath>()
                .map(|matched| matched.as_str().to_string())
        });
    let actual = request.uri().path().to_string();
    let response = next.run(request).await;
    if (200..300).contains(&response.status().as_u16())
        && let (Some(snapshot), Some(route)) = (snapshot, route)
        && let Some((event, properties)) = route_event_at(&method, &route, Some(&actual))
    {
        snapshot(&event, &properties);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use nod_providers::posthog::CapturedEvent;
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    struct Recording {
        events: StdMutex<Vec<CapturedEvent>>,
    }

    #[async_trait]
    impl ProductAnalytics for Recording {
        fn capture(&self, event: CapturedEvent) {
            self.events.lock().unwrap().push(event);
        }

        async fn set_person_properties(
            &self,
            _distinct_id: &str,
            _properties: Map<String, Value>,
            _unset: &[String],
        ) -> bool {
            true
        }

        async fn shutdown(&self) {}
    }

    fn service_with(recorder: Arc<Recording>) -> AnalyticsService {
        AnalyticsService::new(
            Some(recorder),
            "development".to_string(),
            Some("11111111-2222-3333-4444-555555555555".to_string()),
            Some("1.2.3".to_string()),
        )
    }

    #[test]
    fn consent_gates_capture_and_revisions() {
        let recorder = Arc::new(Recording::default());
        let service = service_with(recorder.clone());
        service.capture(
            "owner-a",
            "memory_changed",
            &json!({ "kind": "note", "operation": "save", "actor": "owner" }),
            Delivery::default(),
        );
        assert!(recorder.events.lock().unwrap().is_empty());
        service.set_usage_data("owner-a", true, Some("rev-1".to_string()));
        service.capture(
            "owner-a",
            "memory_changed",
            &json!({ "kind": "note", "operation": "save", "actor": "owner" }),
            Delivery::default(),
        );
        {
            let events = recorder.events.lock().unwrap();
            assert_eq!(events.len(), 1);
            assert_eq!(
                events[0].distinct_id,
                "local:11111111-2222-3333-4444-555555555555"
            );
            assert_eq!(events[0].properties["analytics_schema"], "v4");
            assert_eq!(events[0].properties["capture_source"], "server");
            assert_eq!(events[0].properties["kind"], "note");
        }
        // A stale delivery revision after a consent change drops.
        service.set_usage_data("owner-a", true, Some("rev-2".to_string()));
        service.capture(
            "owner-a",
            "memory_changed",
            &json!({ "kind": "note", "operation": "save", "actor": "owner" }),
            Delivery {
                consent_revision: Some("rev-1".to_string()),
                ..Delivery::default()
            },
        );
        assert_eq!(recorder.events.lock().unwrap().len(), 1);
    }

    #[test]
    fn invalid_events_are_dropped() {
        assert!(
            validate_event(
                "memory_changed",
                &json!({ "kind": "diary", "operation": "save", "actor": "owner" })
            )
            .is_none()
        );
        assert!(
            validate_event(
                "memory_changed",
                &json!({ "kind": "note", "operation": "save", "actor": "owner", "extra": 1 })
            )
            .is_none()
        );
        assert!(validate_event("not_a_real_event", &json!({})).is_none());
        assert!(
            validate_event(
                "setting_changed",
                &json!({ "setting": "theme", "actor": "owner", "state": "dark" })
            )
            .is_some()
        );
        assert!(validate_event(
            "task_classified",
            &json!({ "task_type": "research", "classification_status": "classified", "task_taxonomy_version": 1 })
        )
        .is_some());
        assert!(validate_event(
            "schedule_changed",
            &json!({ "operation": "create", "schedule_kind": "recurring", "cadence": "daily", "actor": "user" })
        )
        .is_some());
    }

    #[test]
    fn configuration_reports_distinct_id_only_when_enabled() {
        let recorder = Arc::new(Recording::default());
        let service = service_with(recorder);
        let off = service.configuration(Some("owner-a"));
        assert_eq!(off["enabled"], false);
        assert_eq!(off["distinctId"], Value::Null);
        service.set_usage_data("owner-a", true, Some("rev-1".to_string()));
        let on = service.configuration(Some("owner-a"));
        assert_eq!(on["enabled"], true);
        assert_eq!(
            on["distinctId"],
            "local:11111111-2222-3333-4444-555555555555"
        );
        assert_eq!(on["appVersion"], "1.2.3");
    }

    #[test]
    fn analytics_model_collapses_unknowns() {
        assert_eq!(
            analytics_model("openai", Some("gpt-5")),
            json!({ "provider": "openai", "model": "gpt-5" })
        );
        assert_eq!(
            analytics_model("acme", Some("x")),
            json!({ "provider": "other", "model": "custom" })
        );
        assert_eq!(
            analytics_model("radius", Some("m")),
            json!({ "provider": "radius", "model": "custom" })
        );
    }

    #[test]
    fn environment_helpers_match_upstream() {
        let env = |pairs: &[(&str, &str)]| {
            let owned: Vec<(String, String)> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            move |key: &str| owned.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
        };
        assert!(analytics_enabled(&env(&[("NODE_ENV", "production")])));
        assert!(!analytics_enabled(&env(&[
            ("NODE_ENV", "production"),
            ("NOD_ANALYTICS_ENABLED", "false")
        ])));
        assert!(analytics_enabled(&env(&[(
            "NOD_ANALYTICS_ENABLED",
            "true"
        )])));
        assert_eq!(
            analytics_environment(&env(&[("NODE_ENV", "production")]), Some("1.2.3-beta.1")),
            "development"
        );
        assert_eq!(
            analytics_environment(&env(&[("NODE_ENV", "production")]), Some("1.2.3")),
            "production"
        );
    }
}
