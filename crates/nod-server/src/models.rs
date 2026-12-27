//! Model connections service (port of the store/selection/pricing
//! subset of upstream `src/server/models.ts` + `model-store.ts`).
//!
//! Persisted connections, selection, lane routes and backups live in
//! `model_connections`/`model_settings`; credentials are sealed in
//! the app-grant vault exactly as upstream. Catalog acquisition
//! (API-key connect, OAuth sign-in, endpoint probing) runs over the
//! Phase 3b provider clients; the OAuth sign-in routes are live
//! (in-memory attempt registry, loopback/CLI drivers, lazy refresh).
//! Bedrock, Vertex, and Radius catalogs run through the provider
//! clients; radius chat stays fail-closed on the pi-messages seam.
//! Everything the schedules/tasks ports consume (validateChoice,
//! pricing, pricing thresholds, paused) is implemented here over the
//! stored catalog.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};
use sha2::Digest;
use sqlx::{PgConnection, PgPool};
use std::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::events::EventBus;
use crate::schedules::{ServiceError, ServiceResult, WorkPrice, parse_model_selection};
use crate::vault::{self, CheckedKeyStore};

pub const AGENT_MODELS: &[(&str, &str)] = &[
    ("ant-ling", "Ling-3.1-flash"),
    ("anthropic", "claude-opus-5-5"),
    ("azure", "gpt-6.1-sol"),
    ("baseten", "moonshotai/Kimi-K3"),
    ("cerebras", "qwen-3.8-27b"),
    ("cloudflare-ai-gateway", "gpt-6.1-sol"),
    ("cloudflare-workers-ai", "@cf/zai-org/glm-5.3"),
    ("deepseek", "deepseek-flash"),
    ("fireworks", "accounts/fireworks/models/kimi-k3"),
    ("google", "gemini-4-argon"),
    ("google-vertex", "gemini-4-argon"),
    ("groq", "qwen/qwen3.8-27b"),
    ("huggingface", "moonshotai/Kimi-K3"),
    ("kimi-coding", "k3"),
    ("meta", "muse-spark-1.3"),
    ("minimax", "MiniMax-M3"),
    ("minimax-cn", "MiniMax-M3"),
    ("mistral", "mistral-large-4"),
    ("moonshotai", "kimi-k3"),
    ("moonshotai-cn", "kimi-k3"),
    ("nvidia", "z-ai/glm-5.3-flash"),
    ("openai", "gpt-6.1-sol"),
    ("opencode", "gpt-6.1-sol"),
    ("opencode-go", "kimi-k3"),
    ("openrouter", "openai/gpt-6.1-sol"),
    ("hostinger", "default-hostinger"),
    ("qwen-token-plan", "qwen3.8-max"),
    ("qwen-token-plan-cn", "qwen3.8-max"),
    ("qwen-token-plan-individual", "qwen3.8-max"),
    ("radius", "balanced"),
    ("together", "moonshotai/Kimi-K3"),
    ("vercel-ai-gateway", "openai/gpt-6.1-sol"),
    ("xai", "grok-4.7"),
    ("xiaomi", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-ams", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-cn", "mimo-v2.6-pro"),
    ("xiaomi-token-plan-sgp", "mimo-v2.6-pro"),
    ("zai", "glm-5.3-flash"),
    ("zai-coding-cn", "glm-5.3-flash"),
];

pub const MEMORY_MODELS: &[(&str, &str)] = &[
    ("openai", "gpt-6-luna"),
    ("anthropic", "claude-haiku-5-5"),
    ("openrouter", "openai/gpt-6-luna"),
    ("hostinger", "gpt-6-luna"),
    ("google", "gemini-3.8-flash"),
    ("google-vertex", "gemini-3.8-flash"),
    ("mistral", "mistral-small-latest"),
    ("opencode", "gpt-6-luna"),
    ("vercel-ai-gateway", "openai/gpt-6-luna"),
    ("radius", "cheap"),
];

fn table_lookup(table: &'static [(&'static str, &'static str)], key: &str) -> Option<&'static str> {
    table
        .iter()
        .find(|(name, _)| *name == key)
        .map(|(_, value)| *value)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Selection {
    pub connection_id: Uuid,
    pub model_id: String,
    pub effort: String,
}

impl Selection {
    pub fn to_value(&self) -> Value {
        json!({
            "connectionId": self.connection_id.to_string(),
            "modelId": self.model_id,
            "effort": self.effort,
        })
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        let parsed = parse_model_selection(value).ok()?;
        Some(Self {
            connection_id: Uuid::parse_str(parsed["connectionId"].as_str()?).ok()?,
            model_id: parsed["modelId"].as_str()?.to_string(),
            effort: parsed["effort"].as_str()?.to_string(),
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct ModelDefinition {
    pub choice: Value,
    pub spec: Value,
}

impl ModelDefinition {
    pub fn from_value(value: &Value) -> Self {
        // Older rows stored the transport and display fields in one definition.
        let (choice, spec) = match (value.get("choice"), value.get("spec")) {
            (None, None) => (Some(value), Some(value)),
            (choice, spec) => (choice.or(spec), spec),
        };
        Self {
            choice: choice.cloned().unwrap_or(Value::Null),
            spec: spec.cloned().unwrap_or(Value::Null),
        }
    }
    pub fn to_value(&self) -> Value {
        json!({ "choice": self.choice, "spec": self.spec })
    }
    pub fn id(&self) -> &str {
        self.choice.get("id").and_then(Value::as_str).unwrap_or("")
    }
    pub fn name(&self) -> &str {
        self.choice
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
    }
    pub fn audio(&self) -> bool {
        self.choice
            .get("audio")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
    pub fn images(&self) -> bool {
        self.choice
            .get("images")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
    pub fn efforts(&self) -> Vec<String> {
        self.choice
            .get("efforts")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn normalize_endpoint_efforts(&mut self) {
        // Older endpoint catalogs used "none" for the API's "off" choice.
        if let Some(efforts) = self.choice.get_mut("efforts").and_then(Value::as_array_mut) {
            for effort in efforts {
                if effort.as_str() == Some("none") {
                    *effort = json!("off");
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct ModelRecord {
    pub id: Uuid,
    pub provider: String,
    pub method: String,
    pub label: String,
    pub status: String,
    pub models: Vec<ModelDefinition>,
    pub managed: bool,
    pub credential: Option<Value>,
    pub request_failures: Value,
}

#[derive(Debug, Clone)]
pub struct ModelStateRaw {
    pub connections: Vec<ModelRecord>,
    pub selection: Option<Selection>,
    pub selection_set: bool,
    pub routes: Value,
    pub backups: Vec<Selection>,
    pub host_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct ModelRow {
    pub record: ModelRecord,
    #[allow(dead_code)]
    pub credential_tag: Option<String>,
    pub key_ending: Option<String>,
    pub issue: Option<Value>,
    pub retry: Map<String, Value>,
}

pub fn credential_tag(value: Option<&Value>) -> Option<String> {
    let value = value?;
    let basis = match value.get("type").and_then(Value::as_str) {
        Some("oauth") => json!([
            value.get("accountId").cloned().unwrap_or(Value::Null),
            value.get("clientId").cloned().unwrap_or(Value::Null),
        ]),
        Some("claude_cli") => json!([
            value.get("accountId").cloned().unwrap_or(Value::Null),
            value.get("configDir").cloned().unwrap_or(Value::Null),
        ]),
        _ => value.clone(),
    };
    let text = serde_json::to_string(&basis).ok()?;
    Some(
        sha2::Sha256::digest(text.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect(),
    )
}

pub fn default_effort(definition: &ModelDefinition) -> String {
    let efforts = definition.efforts();
    ["medium", "high"]
        .iter()
        .find(|level| efforts.iter().any(|effort| effort == *level))
        .map(|level| level.to_string())
        .unwrap_or_else(|| {
            efforts
                .first()
                .cloned()
                .unwrap_or_else(|| "medium".to_string())
        })
}

pub fn lighter_effort(efforts: &[String], current: &str) -> String {
    let rank = |level: &str| {
        nod_shared::EFFORT_LEVELS
            .iter()
            .position(|candidate| *candidate == level)
            .map(|index| index as i64)
            .unwrap_or(-1)
    };
    let chosen = rank(current);
    let target = ["low", "medium", "minimal"]
        .iter()
        .find_map(|level| efforts.iter().find(|effort| effort.as_str() == *level));
    if let Some(target) = target
        && (chosen < 0 || rank(target) < chosen)
    {
        return target.clone();
    }
    if efforts.iter().any(|effort| effort == current) {
        current.to_string()
    } else {
        efforts
            .first()
            .cloned()
            .unwrap_or_else(|| current.to_string())
    }
}

/// shared/model-defaults.ts `defaultModel` over stored choices.
pub fn default_model_index(
    provider: &str,
    models: &[ModelDefinition],
    method: Option<&str>,
) -> Option<usize> {
    if provider == "amazon-bedrock" && models.len() > 1 {
        return None;
    }
    let find = |id: &str| models.iter().position(|model| model.id() == id);
    let preferred = (provider == "openai")
        .then(|| find("gpt-6.2-sol"))
        .flatten()
        .or_else(|| {
            (method == Some("subscription"))
                .then(|| find("gpt-6-sol"))
                .flatten()
        })
        .or_else(|| table_lookup(AGENT_MODELS, provider).and_then(find));
    if preferred.is_some() || provider == "google" {
        return preferred;
    }
    if models.is_empty() { None } else { Some(0) }
}

/// models.ts `modelPricing`: definition spec cost → choice pricing.
pub fn model_pricing(definition: &ModelDefinition) -> Option<Value> {
    let provider = definition
        .spec
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or("");
    if provider == "compatible" {
        return None;
    }
    if definition.id() == "openrouter/auto" {
        return Some(json!("variable"));
    }
    let cost = definition.spec.get("cost")?;
    fn num(value: f64) -> Value {
        // Match JS JSON number serialization (272000, not 272000.0).
        if value.is_finite() && value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
            json!(value as i64)
        } else {
            json!(value)
        }
    }
    let rated = |value: &Value| -> Option<Value> {
        let input = value.get("input").and_then(Value::as_f64)?;
        let output = value.get("output").and_then(Value::as_f64)?;
        if !input.is_finite() || !output.is_finite() {
            return None;
        }
        let mut out = json!({ "input": num(input), "output": num(output) });
        for key in ["cacheRead", "cacheWrite"] {
            if let Some(number) = value.get(key).and_then(Value::as_f64)
                && number.is_finite()
            {
                out[key] = num(number);
            }
        }
        Some(out)
    };
    let mut base = rated(cost)?;
    if provider == "bifrost" && base.get("output").and_then(Value::as_f64) == Some(0.0) {
        return None;
    }
    let tiers = cost
        .get("tiers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut tier_values: Vec<Value> = Vec::new();
    for tier in &tiers {
        let mut rated_tier = rated(tier)?;
        let above = tier.get("inputTokensAbove").and_then(Value::as_f64)?;
        if !above.is_finite() || above < 0.0 {
            return None;
        }
        rated_tier["inputTokensAbove"] = num(above);
        tier_values.push(rated_tier);
    }
    let has_negative = [&base].into_iter().chain(tier_values.iter()).any(|rates| {
        rates.as_object().is_some_and(|map| {
            map.values()
                .filter_map(Value::as_f64)
                .any(|value| value < 0.0)
        })
    });
    if has_negative {
        return Some(json!("variable"));
    }
    if !tier_values.is_empty() {
        base["tiers"] = Value::Array(tier_values);
    }
    let api = definition.spec.get("api").and_then(Value::as_str);
    if matches!(
        api,
        Some("anthropic-messages") | Some("bedrock-converse-stream")
    ) {
        base["longCacheWrites"] = json!(true);
    }
    Some(base)
}

fn text_companion_index(record: &ModelRecord) -> Option<usize> {
    let candidates: Vec<usize> = record
        .models
        .iter()
        .enumerate()
        .filter(|(_, model)| {
            !model.audio()
                && !model.efforts().is_empty()
                && model
                    .spec
                    .get("input")
                    .and_then(Value::as_array)
                    .is_some_and(|items| items.iter().any(|item| item.as_str() == Some("text")))
        })
        .map(|(index, _)| index)
        .collect();
    let choices: Vec<ModelDefinition> = candidates
        .iter()
        .map(|index| record.models[*index].clone())
        .collect();
    default_model_index(&record.provider, &choices, Some(&record.method))
        .map(|position| candidates[position])
}

fn failures_for(row: &ModelRecord, tag: Option<&str>) -> Vec<(String, Value)> {
    let Some(tag) = tag else {
        return Vec::new();
    };
    let Some(map) = row.request_failures.as_object() else {
        return Vec::new();
    };
    map.iter()
        .filter(|(_, failure)| failure.get("credentialTag").and_then(Value::as_str) == Some(tag))
        .map(|(id, failure)| (id.clone(), failure.clone()))
        .collect()
}

fn requested_ids(record: &ModelRecord, model_id: &str) -> Vec<String> {
    let Some(chosen) = record.models.iter().find(|model| model.id() == model_id) else {
        return Vec::new();
    };
    if chosen.audio()
        && let Some(index) = text_companion_index(record)
    {
        return vec![
            chosen.id().to_string(),
            record.models[index].id().to_string(),
        ];
    }
    vec![chosen.id().to_string()]
}

/// shared/models.ts `routeModel` over cached rows.
fn route_selection(
    rows: &[ModelRow],
    selection: &Option<Selection>,
    routes: &Value,
    light: Option<&Selection>,
    kind: &str,
    own_schedule: Option<&Selection>,
) -> Option<Selection> {
    let present = |choice: Option<&Selection>| -> Option<Selection> {
        choice
            .filter(|choice| rows.iter().any(|row| row.record.id == choice.connection_id))
            .cloned()
    };
    if kind == "schedule"
        && let Some(choice) = present(own_schedule)
    {
        return Some(choice);
    }
    // One lane route serves schedules and the work Nod starts on its
    // own (upstream fe054035): every non-chat kind reads the
    // `schedule` route; there is no separate `background` route.
    let route = if kind == "chat" {
        None
    } else {
        routes.get("schedule").cloned()
    };
    if route.as_ref().and_then(Value::as_str) == Some("light")
        && let Some(light) = light
    {
        return Some(light.clone());
    }
    if route.as_ref().is_some_and(|value| value.is_object())
        && let Some(choice) = route
            .as_ref()
            .and_then(Selection::from_value)
            .filter(|choice| rows.iter().any(|row| row.record.id == choice.connection_id))
    {
        return Some(choice);
    }
    selection.clone()
}

const SETTINGS_MODELS: &str = "Settings > Models";

fn record_value(record: &ModelRecord) -> Value {
    json!({
        "id": record.id.to_string(),
        "provider": record.provider,
        "method": record.method,
        "label": record.label,
        "status": record.status,
        "models": record.models.iter().map(ModelDefinition::to_value).collect::<Vec<_>>(),
        "managed": record.managed,
        "credential": record.credential,
        "requestFailures": record.request_failures,
    })
}

fn text_choice_records(records: &[ModelRecord], choice: &Selection) -> ServiceResult<()> {
    let row = records.iter().find(|row| row.id == choice.connection_id);
    let definition = row.filter(|row| row.status == "connected").and_then(|row| {
        row.models
            .iter()
            .find(|model| model.id() == choice.model_id && !model.audio())
    });
    match (row, definition) {
        (Some(row), Some(model)) if needs_secure_model_url(row, model) => {
            Err(ServiceError::bad_request(&model_https_reason(row)))
        }
        (Some(_), Some(definition)) if definition.efforts().iter().any(|e| e == &choice.effort) => {
            Ok(())
        }
        _ => Err(ServiceError::bad_request(
            "Choose an available text model and effort.",
        )),
    }
}

#[derive(Clone, Default)]
pub struct Cached {
    pub rows: Vec<ModelRow>,
    pub selection: Option<Selection>,
    pub routes: Value,
    pub backups: Vec<Selection>,
    pub host_id: Uuid,
    pub generation: u64,
}

struct PendingOAuthRefresh {
    original: Value,
    replacement: Value,
}

/// Outcome of immediately persisting a rotated refresh credential.
enum RefreshPersist {
    /// The vault now holds the replacement credential.
    Stored,
    /// A different credential is stored (or the grant is gone);
    /// it must never be overwritten by the stale replacement.
    Superseded(Option<Value>),
}

type ChoiceChangedHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
pub struct Models {
    pool: PgPool,
    owner_id: String,
    keys: Option<Arc<CheckedKeyStore>>,
    events: EventBus,
    cache: Arc<RwLock<Cached>>,
    next_generation: Arc<std::sync::atomic::AtomicU64>,
    pending_oauth_refreshes: Arc<Mutex<HashMap<Uuid, Arc<PendingOAuthRefresh>>>>,
    oauth_refresh_locks: Arc<Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>>,
    oauth_attempts: Arc<OAuthAttempts>,
    oauth_start_lock: Arc<tokio::sync::Mutex<()>>,
    oauth: nod_providers::ModelOAuth,
    desktop: bool,
    origin: String,
    closed: Arc<std::sync::atomic::AtomicBool>,
    /// Latest catalog-check failure per managed provider (upstream
    /// `managedIssues`, 77fab1db): shown as the connection's `issue`
    /// while a managed row is not `connected`, cleared on success.
    managed_issues: Arc<Mutex<HashMap<String, String>>>,
    /// Fired after a published cache changes the selection or
    /// routes (upstream `onModelChoiceChanged`, 4a733329): the
    /// composition layer clears the preparation decline so a
    /// differently-priced model is not held to the old refusal.
    on_choice_changed: Arc<std::sync::RwLock<Option<ChoiceChangedHook>>>,
}

impl Models {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        keys: Option<Arc<CheckedKeyStore>>,
        events: EventBus,
        desktop: bool,
        origin: String,
    ) -> Self {
        Self::new_with_oauth_client(
            pool,
            owner_id,
            keys,
            events,
            desktop,
            origin,
            nod_providers::ModelOAuth::new(),
        )
    }

    /// Test constructor: injects a `ModelOAuth` pointed at mock
    /// token/JWKS endpoints (see `nod_providers::oauth`).
    pub fn new_with_oauth_client(
        pool: PgPool,
        owner_id: String,
        keys: Option<Arc<CheckedKeyStore>>,
        events: EventBus,
        desktop: bool,
        origin: String,
        oauth: nod_providers::ModelOAuth,
    ) -> Self {
        Self {
            pool,
            owner_id,
            keys,
            events,
            cache: Arc::new(RwLock::new(Cached::default())),
            next_generation: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            pending_oauth_refreshes: Arc::new(Mutex::new(HashMap::new())),
            oauth_refresh_locks: Arc::new(Mutex::new(HashMap::new())),
            oauth_attempts: Arc::new(OAuthAttempts::new()),
            oauth_start_lock: Arc::new(tokio::sync::Mutex::new(())),
            oauth,
            desktop,
            origin,
            closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            managed_issues: Arc::new(Mutex::new(HashMap::new())),
            on_choice_changed: Arc::new(std::sync::RwLock::new(None)),
        }
    }

    /// Registers the model-choice-changed callback (upstream
    /// `setRequestBudget(reserve, onChoiceChanged)`, 4a733329).
    /// Fires only for changes published after initialization,
    /// mirroring upstream's `initialized` guard.
    pub fn set_on_choice_changed(&self, callback: Arc<dyn Fn() + Send + Sync>) {
        *self.on_choice_changed.write().unwrap() = Some(callback);
    }

    async fn read_state(
        &self,
        conn: &mut PgConnection,
    ) -> ServiceResult<(ModelStateRaw, HashMap<Uuid, i32>)> {
        type ConnectionRow = (Uuid, String, String, String, String, Value, bool, Value);
        let rows: Vec<ConnectionRow> = sqlx::query_as(
            "SELECT id,provider,method,label,status,models,managed,request_failures \
                 FROM model_connections WHERE owner_id=$1 ORDER BY created_at,id",
        )
        .bind(&self.owner_id)
        .fetch_all(&mut *conn)
        .await?;
        let mut connections: Vec<ModelRecord> = Vec::new();
        let mut credential_versions = HashMap::new();
        for (id, provider, method, label, status, models, managed, failures) in rows {
            let mut credential: Option<Value> = None;
            if !managed {
                // Absent grant (`Ok(None)`) leaves the credential
                // unset; `initialize()` derives `reconnect` only for
                // that case. A vault-decrypt or JSON-parse failure
                // propagates instead of silently dropping the
                // credential, so a transient store failure can never
                // be persisted as `reconnect` at startup.
                let Some(keys) = &self.keys else {
                    return Err(ServiceError::internal(
                        "The credential store is not configured.",
                    ));
                };
                match vault::grant_read_versioned_on(conn, keys, &self.owner_id, &id.to_string())
                    .await
                {
                    Ok(Some((text, version))) => match serde_json::from_str::<Value>(&text) {
                        Ok(parsed) => {
                            credential = Some(parsed);
                            credential_versions.insert(id, version);
                        }
                        Err(error) => {
                            tracing::error!(
                                connection_id = %id,
                                error = %error,
                                "stored model credential is not valid JSON"
                            );
                            return Err(ServiceError::internal(
                                "The model credential store could not be read.",
                            ));
                        }
                    },
                    Ok(None) => {}
                    Err(error) => {
                        tracing::error!(
                            connection_id = %id,
                            error = %error,
                            "stored model credential could not be opened"
                        );
                        return Err(ServiceError::internal(
                            "The model credential store could not be read.",
                        ));
                    }
                }
            }
            let mut models: Vec<ModelDefinition> = models
                .as_array()
                .map(|items| items.iter().map(ModelDefinition::from_value).collect())
                .unwrap_or_default();
            if matches!(provider.as_str(), "compatible" | "bifrost") {
                for model in &mut models {
                    model.normalize_endpoint_efforts();
                }
            }
            connections.push(ModelRecord {
                id,
                provider,
                method,
                label,
                status,
                models,
                managed,
                credential,
                request_failures: failures,
            });
        }
        let settings: Option<(Option<Value>, bool, Value, Value, Uuid)> = sqlx::query_as(
            "SELECT selection,selection_set,routes,backups,host_id FROM model_settings WHERE owner_id=$1",
        )
        .bind(&self.owner_id)
        .fetch_optional(&mut *conn)
        .await?;
        let (selection_json, selection_set, routes, backups_json, host_id) =
            settings.unwrap_or((None, false, json!({}), json!([]), Uuid::nil()));
        Ok((
            ModelStateRaw {
                connections,
                selection: selection_json.as_ref().and_then(Selection::from_value),
                selection_set,
                routes,
                backups: backups_json
                    .as_array()
                    .map(|items| items.iter().filter_map(Selection::from_value).collect())
                    .unwrap_or_default(),
                host_id,
            },
            credential_versions,
        ))
    }

    async fn begin_model_transaction(
        &self,
    ) -> ServiceResult<sqlx::Transaction<'static, sqlx::Postgres>> {
        let mut tx = self.pool.begin().await?;
        crate::vault_use::lock_key(&mut tx, &format!("models:{}", self.owner_id))
            .await
            .map_err(|message| ServiceError::internal(&message))?;
        Ok(tx)
    }

    pub async fn change<F, T>(&self, operation: F) -> ServiceResult<T>
    where
        F: std::ops::AsyncFnOnce(&mut ModelStateRaw) -> ServiceResult<T>,
    {
        self.change_versioned(async move |state, _| operation(state).await)
            .await
    }

    async fn change_versioned<F, T>(&self, operation: F) -> ServiceResult<T>
    where
        F: std::ops::AsyncFnOnce(&mut ModelStateRaw, &HashMap<Uuid, i32>) -> ServiceResult<T>,
    {
        let mut tx = self.begin_model_transaction().await?;
        let (mut state, credential_versions) = self.read_state(tx.as_mut()).await?;
        let previous = state.clone();
        let result = operation(&mut state, &credential_versions).await?;
        let previous_values: HashMap<Uuid, Value> = previous
            .connections
            .iter()
            .map(|row| (row.id, record_value(row)))
            .collect();
        let current_ids: std::collections::HashSet<Uuid> =
            state.connections.iter().map(|row| row.id).collect();
        for old in &previous.connections {
            if current_ids.contains(&old.id) {
                continue;
            }
            sqlx::query("DELETE FROM model_connections WHERE id=$1 AND owner_id=$2")
                .bind(old.id)
                .bind(&self.owner_id)
                .execute(tx.as_mut())
                .await?;
            if !old.managed && self.keys.is_some() {
                vault::grant_remove_on(tx.as_mut(), &self.owner_id, &old.id.to_string())
                    .await
                    .map_err(|error| ServiceError::internal(&error.to_string()))?;
            }
        }
        for row in &state.connections {
            let before = previous_values.get(&row.id);
            let current = record_value(row);
            if before == Some(&current) {
                continue;
            }
            let credential_changed =
                before.and_then(|value| value.get("credential")) != row.credential.as_ref();
            if !row.managed
                && credential_changed
                && let Some(credential) = &row.credential
            {
                let Some(keys) = &self.keys else {
                    return Err(ServiceError::internal(
                        "The credential store is not configured.",
                    ));
                };
                vault::grant_put_on(
                    tx.as_mut(),
                    keys,
                    &self.owner_id,
                    &row.id.to_string(),
                    &credential.to_string(),
                )
                .await
                .map_err(|error| ServiceError::internal(&error.to_string()))?;
            }
            let saved: Option<(Uuid,)> = sqlx::query_as(
                "INSERT INTO model_connections(id,owner_id,provider,method,label,models,managed,status,request_failures) \
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) \
                 ON CONFLICT(id) DO UPDATE SET models=excluded.models,label=excluded.label,\
                   status=excluded.status,request_failures=excluded.request_failures \
                 WHERE model_connections.owner_id=excluded.owner_id RETURNING id",
            )
            .bind(row.id)
            .bind(&self.owner_id)
            .bind(&row.provider)
            .bind(&row.method)
            .bind(&row.label)
            .bind(json!(row.models.iter().map(ModelDefinition::to_value).collect::<Vec<_>>()))
            .bind(row.managed)
            .bind(&row.status)
            .bind(&row.request_failures)
            .fetch_optional(tx.as_mut())
            .await?;
            if saved.is_none() {
                tx.rollback().await.ok();
                return Err(ServiceError::internal(
                    "This model connection is unavailable.",
                ));
            }
        }
        if state.selection != previous.selection || state.selection_set != previous.selection_set {
            sqlx::query(
                "UPDATE model_settings SET selection=$2,selection_set=$3 WHERE owner_id=$1",
            )
            .bind(&self.owner_id)
            .bind(state.selection.as_ref().map(Selection::to_value))
            .bind(state.selection_set)
            .execute(tx.as_mut())
            .await?;
        }
        if state.routes != previous.routes {
            sqlx::query("UPDATE model_settings SET routes=$2 WHERE owner_id=$1")
                .bind(&self.owner_id)
                .bind(&state.routes)
                .execute(tx.as_mut())
                .await?;
        }
        let backups_now: Vec<Value> = state.backups.iter().map(Selection::to_value).collect();
        let backups_before: Vec<Value> = previous.backups.iter().map(Selection::to_value).collect();
        if backups_now != backups_before {
            sqlx::query("UPDATE model_settings SET backups=$2 WHERE owner_id=$1")
                .bind(&self.owner_id)
                .bind(json!(backups_now))
                .execute(tx.as_mut())
                .await?;
        }
        let generation = self
            .next_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let persisted_or_superseded: Vec<_> = self
            .pending_oauth_refreshes
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, pending)| {
                state
                    .connections
                    .iter()
                    .find(|row| row.id == **id)
                    .and_then(|row| row.credential.as_ref())
                    != Some(&pending.original)
            })
            .map(|(id, pending)| (*id, Arc::clone(pending)))
            .collect();
        let next_cached = Self::build_cached(state, generation);
        tx.commit().await?;
        if !persisted_or_superseded.is_empty() {
            let mut pending = self.pending_oauth_refreshes.lock().unwrap();
            for (id, committed) in persisted_or_superseded {
                // Another refresh may have started after commit released the owner lock.
                if pending
                    .get(&id)
                    .is_some_and(|current| Arc::ptr_eq(current, &committed))
                {
                    pending.remove(&id);
                }
            }
        }
        self.publish_cached(next_cached);
        self.events.refresh();
        Ok(result)
    }

    fn pending_oauth_refresh(
        &self,
        id: Uuid,
        credential: Option<&Value>,
    ) -> Option<Arc<PendingOAuthRefresh>> {
        self.pending_oauth_refreshes
            .lock()
            .unwrap()
            .get(&id)
            .filter(|pending| credential == Some(&pending.original))
            .cloned()
    }

    /// Snapshot read of one connection on a pooled connection, with
    /// no model transaction or owner lock held open across it.
    async fn short_read_connection(&self, id: Uuid) -> ServiceResult<Option<ModelRecord>> {
        let mut conn = self.pool.acquire().await?;
        let (state, _) = self.read_state(&mut conn).await?;
        Ok(state.connections.into_iter().find(|row| row.id == id))
    }

    /// Per-connection singleflight lock serializing refresh-token
    /// exchanges so concurrent readers never consume the same
    /// single-use refresh token twice.
    fn refresh_lock(&self, id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        self.oauth_refresh_locks
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    fn clear_pending_refresh(&self, id: Uuid, pending: &Arc<PendingOAuthRefresh>) {
        let mut pending_map = self.pending_oauth_refreshes.lock().unwrap();
        if pending_map
            .get(&id)
            .is_some_and(|current| Arc::ptr_eq(current, pending))
        {
            pending_map.remove(&id);
        }
    }

    /// Persist a rotated credential in a dedicated minimal
    /// transaction, re-checking the stored grant under the owner
    /// lock so a credential changed concurrently during the
    /// network exchange is never overwritten.
    async fn persist_refreshed_credential(
        &self,
        id: Uuid,
        original: &Value,
        replacement: &Value,
    ) -> ServiceResult<RefreshPersist> {
        let Some(keys) = &self.keys else {
            return Err(ServiceError::internal(
                "The credential store is not configured.",
            ));
        };
        let mut tx = self.begin_model_transaction().await?;
        let stored =
            vault::grant_read_versioned_on(tx.as_mut(), keys, &self.owner_id, &id.to_string())
                .await
                .map_err(|error| ServiceError::internal(&error.to_string()))?;
        let Some((text, _version)) = stored else {
            tx.rollback().await.ok();
            return Ok(RefreshPersist::Superseded(None));
        };
        let current: Value = serde_json::from_str(&text).map_err(|error| {
            tracing::error!(
                connection_id = %id,
                error = %error,
                "stored model credential is not valid JSON"
            );
            ServiceError::internal("The model credential store could not be read.")
        })?;
        if current == *replacement {
            tx.commit().await?;
            return Ok(RefreshPersist::Stored);
        }
        if current != *original {
            tx.rollback().await.ok();
            return Ok(RefreshPersist::Superseded(Some(current)));
        }
        vault::grant_put_on(
            tx.as_mut(),
            keys,
            &self.owner_id,
            &id.to_string(),
            &replacement.to_string(),
        )
        .await
        .map_err(|error| ServiceError::internal(&error.to_string()))?;
        tx.commit().await?;
        Ok(RefreshPersist::Stored)
    }

    /// Commit a pending rotated credential now. The pending entry
    /// is removed only after the commit succeeds (or a newer
    /// credential supersedes it); a transient failure keeps the
    /// replacement in RAM so the next read retries the write
    /// without re-exchanging the consumed original token. On
    /// success the cache is reloaded so snapshot readers stop
    /// seeing the consumed credential.
    async fn settle_pending_refresh(
        &self,
        id: Uuid,
        pending: &Arc<PendingOAuthRefresh>,
    ) -> ServiceResult<Option<Value>> {
        match self
            .persist_refreshed_credential(id, &pending.original, &pending.replacement)
            .await?
        {
            RefreshPersist::Stored => {
                self.clear_pending_refresh(id, pending);
                if let Err(error) = self.clear_reconnect_status(id).await {
                    tracing::warn!(
                        connection_id = %id,
                        status = error.status,
                        "clearing reconnect status after OAuth refresh failed"
                    );
                }
                if let Err(error) = self.reload().await {
                    tracing::warn!(
                        connection_id = %id,
                        status = error.status,
                        "model cache reload after OAuth refresh failed"
                    );
                }
                Ok(Some(pending.replacement.clone()))
            }
            RefreshPersist::Superseded(current) => {
                self.clear_pending_refresh(id, pending);
                Ok(current)
            }
        }
    }

    /// Mark a connection `reconnect` only if its credential is
    /// still `expected`; a credential changed concurrently during
    /// the exchange is preserved and returned instead. Returns
    /// `(marked, current_credential)`.
    async fn mark_reconnect_if_unchanged(
        &self,
        id: Uuid,
        expected: &Value,
    ) -> ServiceResult<(bool, Option<Value>)> {
        let expected = expected.clone();
        self.change(async move |state| {
            let Some(row) = state.connections.iter_mut().find(|row| row.id == id) else {
                return Ok((false, None));
            };
            if row.credential.as_ref() == Some(&expected) {
                row.status = "reconnect".to_string();
                Ok((true, row.credential.clone()))
            } else {
                Ok((false, row.credential.clone()))
            }
        })
        .await
    }

    /// Reset a `reconnect` status to `connected` after a
    /// successful refresh persist proves the stored credential
    /// is live. Without this, a racing peer that marked the
    /// connection `reconnect` (its exchange of the same
    /// single-use original failed) before the winner's persist
    /// would stick forever: later reads short-circuit on the
    /// status despite the valid vault credential.
    async fn clear_reconnect_status(&self, id: Uuid) -> ServiceResult<()> {
        self.change(async move |state| {
            if let Some(row) = state.connections.iter_mut().find(|row| row.id == id)
                && row.status == "reconnect"
            {
                row.status = "connected".to_string();
            }
            Ok(())
        })
        .await
    }

    fn build_cached(state: ModelStateRaw, generation: u64) -> Cached {
        let mut rows: Vec<ModelRow> = Vec::new();
        for record in state.connections {
            let tag = credential_tag(record.credential.as_ref());
            let key_ending = record
                .credential
                .as_ref()
                .and_then(|value| value.get("key"))
                .and_then(Value::as_str)
                .filter(|key| key.chars().count() > 4)
                .map(|key| key[key.len() - 4..].to_string());
            let mut failed = failures_for(&record, tag.as_deref());
            failed.sort_by(|a, b| {
                let retry_at = |entry: &(String, Value)| {
                    entry.1.get("retryAt").and_then(Value::as_i64).unwrap_or(0)
                };
                retry_at(b).cmp(&retry_at(a))
            });
            let issue = failed
                .first()
                .map(|(_, failure)| json!({ "reason": failure.get("reason").cloned().unwrap_or(Value::Null) }));
            let mut retry = Map::new();
            for (id, failure) in &failed {
                retry.insert(
                    id.clone(),
                    failure.get("retryAt").cloned().unwrap_or(Value::Null),
                );
            }
            rows.push(ModelRow {
                record,
                credential_tag: tag,
                key_ending,
                issue,
                retry,
            });
        }
        Cached {
            rows,
            selection: state.selection,
            routes: state.routes,
            backups: state.backups,
            host_id: state.host_id,
            generation,
        }
    }

    pub(crate) fn publish_cached(&self, next: Cached) -> bool {
        let mut cache = self.cache.write().unwrap();
        if next.generation <= cache.generation {
            return false;
        }
        // Upstream 4a733329: notify on a post-initialization
        // selection/routes change (connection, model, effort, or
        // routes value) so preparation-decline state resets.
        let initialized = cache.generation > 0;
        let selection_changed = match (&cache.selection, &next.selection) {
            (Some(before), Some(after)) => {
                before.connection_id != after.connection_id
                    || before.model_id != after.model_id
                    || before.effort != after.effort
            }
            (before, after) => before.is_some() != after.is_some(),
        };
        let changed = initialized && (selection_changed || cache.routes != next.routes);
        *cache = next;
        drop(cache);
        if changed && let Some(callback) = self.on_choice_changed.read().unwrap().clone() {
            callback();
        }
        true
    }

    pub async fn reload(&self) -> ServiceResult<()> {
        // Snapshot contents and generation must follow the writer's commit order.
        let mut tx = self.begin_model_transaction().await?;
        let (state, _) = self.read_state(tx.as_mut()).await?;
        let generation = self
            .next_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let next = Self::build_cached(state, generation);
        tx.commit().await?;
        if self.publish_cached(next) {
            self.events.refresh();
        }
        Ok(())
    }

    pub async fn initialize(&self) -> ServiceResult<()> {
        sqlx::query("INSERT INTO model_settings(owner_id) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(&self.owner_id)
            .execute(&self.pool)
            .await?;
        self.change(async |state| {
            // One lane route (upstream fe054035): fold a stored
            // `background` route into `schedule` when no schedule
            // route is set, then drop the `background` key.
            if let Some(routes) = state.routes.as_object_mut()
                && routes.contains_key("background")
            {
                let background = routes.remove("background").unwrap_or(Value::Null);
                let schedule_unset = matches!(routes.get("schedule"), None | Some(Value::Null));
                if schedule_unset && !background.is_null() {
                    routes.insert("schedule".to_string(), background);
                }
            }
            // No bootstrap credentials in the Rust composition yet:
            // managed rows cannot be refreshed and are dropped, as
            // upstream drops managed rows without bootstrap values.
            state.connections.retain(|row| !row.managed);
            if let Some(selection) = &state.selection
                && !state
                    .connections
                    .iter()
                    .any(|row| row.id == selection.connection_id)
            {
                state.selection = None;
            }
            let ids: std::collections::HashSet<Uuid> =
                state.connections.iter().map(|row| row.id).collect();
            state
                .backups
                .retain(|choice| ids.contains(&choice.connection_id));
            for row in state.connections.iter_mut() {
                if row.credential.is_none() {
                    row.status = "reconnect".to_string();
                }
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    fn classification_model(
        &self,
        cache: &Cached,
        other_connections: bool,
    ) -> Option<(usize, usize)> {
        let selected = cache.selection.clone();
        let current_index = selected.as_ref().and_then(|choice| {
            cache
                .rows
                .iter()
                .position(|row| row.record.id == choice.connection_id)
        });
        let main_price = current_index.and_then(|index| {
            selected.as_ref().and_then(|choice| {
                cache.rows[index]
                    .record
                    .models
                    .iter()
                    .find(|model| model.id() == choice.model_id)
                    .and_then(model_pricing)
            })
        });
        if let Some(index) = current_index
            && cache.rows[index].record.provider == "openrouter"
            && let Some(price) = &main_price
            && price.is_object()
            && price.get("input").and_then(Value::as_f64).unwrap_or(0.0)
                + price.get("output").and_then(Value::as_f64).unwrap_or(0.0)
                == 0.0
        {
            return None;
        }
        let mut candidate_indices: Vec<usize> = Vec::new();
        if let Some(index) = current_index {
            candidate_indices.push(index);
        }
        if other_connections {
            for index in 0..cache.rows.len() {
                if Some(index) != current_index {
                    candidate_indices.push(index);
                }
            }
        }
        for index in candidate_indices {
            let row = &cache.rows[index];
            if row.record.status != "connected" {
                continue;
            }
            let Some(def_index) = row.record.models.iter().position(|model| {
                model.id() == table_lookup(MEMORY_MODELS, &row.record.provider).unwrap_or("\0")
                    && !model.audio()
            }) else {
                continue;
            };
            if other_connections {
                if Some(index) == current_index {
                    return Some((index, def_index));
                }
                let peers = cache
                    .rows
                    .iter()
                    .filter(|candidate| {
                        candidate.record.status == "connected"
                            && candidate.record.provider == row.record.provider
                            && candidate.record.models.iter().any(|model| {
                                model.id()
                                    == table_lookup(MEMORY_MODELS, &candidate.record.provider)
                                        .unwrap_or("\0")
                                    && !model.audio()
                            })
                    })
                    .count();
                if peers == 1 {
                    return Some((index, def_index));
                }
                continue;
            }
            let Some(selected) = &selected else {
                continue;
            };
            let Some(main) = row
                .record
                .models
                .iter()
                .find(|model| model.id() == selected.model_id)
            else {
                continue;
            };
            let (Some(price), Some(main_price)) = (
                model_pricing(&row.record.models[def_index]),
                model_pricing(main),
            ) else {
                continue;
            };
            if !price.is_object() || !main_price.is_object() {
                continue;
            }
            let num =
                |value: &Value, key: &str| value.get(key).and_then(Value::as_f64).unwrap_or(0.0);
            if num(&price, "input") + num(&price, "output") <= 0.0
                || num(&main_price, "input") + num(&main_price, "output") <= 0.0
                || num(&price, "input") > num(&main_price, "input")
                || num(&price, "output") > num(&main_price, "output")
            {
                continue;
            }
            return Some((index, def_index));
        }
        None
    }

    fn light_model(&self, cache: &Cached) -> Option<Selection> {
        let (row_index, def_index) = self.classification_model(cache, false)?;
        let row = &cache.rows[row_index];
        let definition = &row.record.models[def_index];
        if cache.selection.as_ref().is_some_and(|selection| {
            selection.connection_id == row.record.id && selection.model_id == definition.id()
        }) {
            return None;
        }
        Some(Selection {
            connection_id: row.record.id,
            model_id: definition.id().to_string(),
            effort: lighter_effort(&definition.efforts(), &default_effort(definition)),
        })
    }

    fn chosen(
        &self,
        cache: &Cached,
        auxiliary: bool,
        choice: Option<&Selection>,
    ) -> Option<(usize, usize, Option<usize>)> {
        let selected = if auxiliary {
            cache.selection.as_ref()
        } else {
            choice
        }?;
        let row_index = cache
            .rows
            .iter()
            .position(|row| row.record.id == selected.connection_id)?;
        let row = &cache.rows[row_index];
        if row.record.status != "connected" {
            return None;
        }
        let def_index = if auxiliary {
            let wanted = table_lookup(MEMORY_MODELS, &row.record.provider)?;
            row.record
                .models
                .iter()
                .position(|model| model.id() == wanted)
        } else {
            row.record
                .models
                .iter()
                .position(|model| model.id() == selected.model_id)
        }?;
        let definition = &row.record.models[def_index];
        if !auxiliary && !definition.efforts().iter().any(|e| e == &selected.effort) {
            return None;
        }
        let companion = if definition.audio() {
            Some(text_companion_index(&row.record)?)
        } else {
            None
        };
        Some((row_index, def_index, companion))
    }

    fn unpriced_preparation_model(&self, cache: &Cached) -> Option<String> {
        let light = self.light_model(cache);
        let scheduled = route_selection(
            &cache.rows,
            &cache.selection,
            &cache.routes,
            light.as_ref(),
            "background",
            None,
        )?;
        for auxiliary in [false, true] {
            let (_, def_index, companion) = self.chosen(cache, auxiliary, Some(&scheduled))?;
            let row_index = cache
                .rows
                .iter()
                .position(|row| row.record.id == scheduled.connection_id)?;
            let target = &cache.rows[row_index].record.models[companion.unwrap_or(def_index)];
            let pricing = model_pricing(target).unwrap_or(Value::Null);
            if !crate::schedules::bounded_price(&pricing) {
                return Some(target.name().to_string());
            }
        }
        None
    }

    pub async fn view(&self) -> ServiceResult<Value> {
        let cache = self.cache.read().unwrap().clone();
        let managed_issues = self.managed_issues.lock().unwrap().clone();
        let light = self.light_model(&cache);
        let unpriced = self.unpriced_preparation_model(&cache);
        let connections: Vec<Value> = cache
            .rows
            .iter()
            .map(|row| {
                let record = &row.record;
                let text_name = text_companion_index(record)
                    .map(|index| record.models[index].name().to_string());
                let models: Vec<Value> = record
                    .models
                    .iter()
                    .map(|model| {
                        let mut choice = model.choice.clone();
                        if let Some(object) = choice.as_object_mut() {
                            match model_pricing(model) {
                                Some(pricing) => {
                                    object.insert("pricing".to_string(), pricing);
                                }
                                None => {
                                    object.remove("pricing");
                                }
                            }
                            if model.audio()
                                && let Some(name) = &text_name
                            {
                                object.insert("textModelName".to_string(), json!(name));
                            }
                        }
                        choice
                    })
                    .collect();
                let needs_https = connection_needs_secure_model_url(record);
                let status = if needs_https
                    && record
                        .models
                        .iter()
                        .all(|model| needs_secure_model_url(record, model))
                {
                    "reconnect"
                } else {
                    record.status.as_str()
                };
                let mut entry = json!({
                    "id": record.id.to_string(),
                    "provider": record.provider,
                    "method": record.method,
                    "label": record.label,
                    "status": status,
                    "managed": record.managed,
                    "models": models,
                });
                // A managed connection's latest check failure wins
                // over request-failure issues (upstream 77fab1db).
                let managed_issue = if record.managed && record.status != "connected" {
                    managed_issues.get(&record.provider)
                } else {
                    None
                };
                if let Some(reason) = managed_issue {
                    entry["issue"] = json!({ "reason": reason });
                } else if needs_https {
                    entry["issue"] = json!({ "reason": model_https_reason(record) });
                } else if let Some(issue) = &row.issue {
                    entry["issue"] = issue.clone();
                }
                if let Some(key_ending) = &row.key_ending {
                    entry["keyEnding"] = json!(key_ending);
                }
                entry
            })
            .collect();
        let mut out = json!({
            "connections": connections,
            "selection": cache.selection.as_ref().map(Selection::to_value),
            "routes": cache.routes,
            "backups": cache.backups.iter().map(Selection::to_value).collect::<Vec<_>>(),
            "light": light.map(|choice| choice.to_value()),
        });
        if let Some(unpriced) = unpriced {
            out["unpricedPreparationModel"] = json!(unpriced);
        }
        Ok(out)
    }

    pub fn validate_choice_sync(&self, cache: &Cached, value: &Value) -> ServiceResult<Value> {
        let parsed = parse_model_selection(value)?;
        let choice = Selection::from_value(&parsed).ok_or_else(|| {
            ServiceError::bad_request("Choose an available text model and effort.")
        })?;
        let records: Vec<ModelRecord> = cache.rows.iter().map(|row| row.record.clone()).collect();
        text_choice_records(&records, &choice)?;
        Ok(parsed)
    }

    pub async fn validate_choice(&self, value: &Value) -> ServiceResult<Value> {
        let cache = self.cache.read().unwrap().clone();
        self.validate_choice_sync(&cache, value)
    }

    /// Sync validate for port closures (schedules/tasks).
    pub fn validate_choice_now(&self, value: &Value) -> ServiceResult<Value> {
        let cache = self.cache.read().unwrap().clone();
        self.validate_choice_sync(&cache, value)
    }

    pub fn price_of(cache: &Cached, choice: &Selection) -> Option<WorkPrice> {
        let row = cache
            .rows
            .iter()
            .find(|row| row.record.id == choice.connection_id)?;
        let definition = row
            .record
            .models
            .iter()
            .find(|model| model.id() == choice.model_id)?;
        Some(WorkPrice {
            model_id: definition.id().to_string(),
            pricing: model_pricing(definition).unwrap_or(Value::Null),
            audio: definition.audio(),
            plan: row.record.method == "subscription",
        })
    }

    pub fn pricing_schedule_now(&self, own: Option<&Selection>) -> Option<WorkPrice> {
        let cache = self.cache.read().unwrap().clone();
        self.pricing_schedule_sync(&cache, own)
    }

    pub fn pricing_thresholds_now(&self) -> Vec<f64> {
        let cache = self.cache.read().unwrap().clone();
        let mut out: Vec<f64> = Vec::new();
        for row in &cache.rows {
            for definition in &row.record.models {
                if let Some(pricing) = model_pricing(definition)
                    && pricing.is_object()
                    && let Some(tiers) = pricing.get("tiers").and_then(Value::as_array)
                {
                    for tier in tiers {
                        if let Some(above) = tier.get("inputTokensAbove").and_then(Value::as_f64)
                            && !out.contains(&above)
                        {
                            out.push(above);
                        }
                    }
                }
            }
        }
        out
    }

    pub fn pricing_schedule_sync(
        &self,
        cache: &Cached,
        own: Option<&Selection>,
    ) -> Option<WorkPrice> {
        let light = self.light_model(cache);
        let selection = route_selection(
            &cache.rows,
            &cache.selection,
            &cache.routes,
            light.as_ref(),
            "schedule",
            own,
        )?;
        Self::price_of(cache, &selection)
    }

    pub async fn pricing_schedule(&self, own: Option<&Selection>) -> Option<WorkPrice> {
        self.pricing_schedule_now(own)
    }

    pub async fn paused_schedule(&self, own: Option<&Selection>) -> bool {
        self.paused_schedule_now(own)
    }

    pub async fn pricing_thresholds(&self) -> Vec<f64> {
        let cache = self.cache.read().unwrap().clone();
        let mut out: Vec<f64> = Vec::new();
        for row in &cache.rows {
            for definition in &row.record.models {
                if let Some(pricing) = model_pricing(definition)
                    && pricing.is_object()
                    && let Some(tiers) = pricing.get("tiers").and_then(Value::as_array)
                {
                    for tier in tiers {
                        if let Some(above) = tier.get("inputTokensAbove").and_then(Value::as_f64)
                            && !out.contains(&above)
                        {
                            out.push(above);
                        }
                    }
                }
            }
        }
        out
    }

    pub fn paused_schedule_now(&self, own: Option<&Selection>) -> bool {
        let cache = self.cache.read().unwrap().clone();
        let light = self.light_model(&cache);
        let Some(selection) = route_selection(
            &cache.rows,
            &cache.selection,
            &cache.routes,
            light.as_ref(),
            "schedule",
            own,
        ) else {
            return false;
        };
        let now_ms = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
        let paused = |choice: &Selection| -> bool {
            let Some(row) = cache
                .rows
                .iter()
                .find(|row| row.record.id == choice.connection_id)
            else {
                return false;
            };
            let ids = requested_ids(&row.record, &choice.model_id);
            // An expired retry timer cannot restore a disconnected account.
            (!ids.is_empty() && row.record.status != "connected")
                || ids
                    .iter()
                    .any(|id| row.retry.get(id).and_then(Value::as_i64).unwrap_or(0) > now_ms)
        };
        if !paused(&selection) {
            return false;
        }
        let usable = self.chosen(&cache, false, Some(&selection)).is_some();
        if !usable {
            return true;
        }
        let mut seen: Vec<String> = vec![format!(
            "{}:{}",
            selection.connection_id, selection.model_id
        )];
        cache
            .backups
            .iter()
            .filter(|item| {
                let key = format!("{}:{}", item.connection_id, item.model_id);
                let row = cache
                    .rows
                    .iter()
                    .find(|row| row.record.id == item.connection_id);
                let definition_ok = row.is_some_and(|row| {
                    row.record.status == "connected"
                        && row.record.models.iter().any(|model| {
                            model.id() == item.model_id
                                && !model.audio()
                                && !model.efforts().is_empty()
                        })
                });
                if !definition_ok || seen.contains(&key) {
                    return false;
                }
                seen.push(key);
                true
            })
            .all(paused)
    }

    pub async fn select(&self, value: &Value) -> ServiceResult<()> {
        let parsed = parse_model_selection(value)?;
        let choice = Selection::from_value(&parsed)
            .ok_or_else(|| ServiceError::bad_request("Choose an available model and effort."))?;
        let choice_for_change = choice.clone();
        self.change(async move |state| {
            let row = state
                .connections
                .iter()
                .find(|row| row.id == choice_for_change.connection_id);
            let model = row
                .filter(|row| row.status == "connected")
                .and_then(|row| {
                    row.models
                        .iter()
                        .find(|model| model.id() == choice_for_change.model_id)
                });
            let Some(model) = model else {
                return Err(ServiceError::bad_request(
                    "Choose an available model and effort.",
                ));
            };
            if let Some(row) = row && needs_secure_model_url(row, model) {
                return Err(ServiceError::bad_request(&model_https_reason(row)));
            }
            if !model.efforts().iter().any(|e| e == &choice_for_change.effort) {
                return Err(ServiceError::bad_request(
                    "Choose an available model and effort.",
                ));
            }
            if model.audio()
                && let Some(row) = state
                    .connections
                    .iter()
                    .find(|row| row.id == choice_for_change.connection_id)
                && text_companion_index(row).is_none()
            {
                return Err(ServiceError::bad_request(&format!(
                    "This audio model needs a text model on the same connection. Refresh its models or choose another model in {SETTINGS_MODELS}."
                )));
            }
            state.selection = Some(choice_for_change);
            state.selection_set = true;
            Ok(())
        })
        .await
    }

    pub async fn set_backups(&self, raw: &Value) -> ServiceResult<()> {
        let items = raw
            .as_array()
            .ok_or_else(|| ServiceError::bad_request("Invalid model backups."))?;
        if items.len() > 3 {
            return Err(ServiceError::bad_request("Invalid model backups."));
        }
        let parsed: Vec<Selection> = items
            .iter()
            .map(|item| {
                Selection::from_value(item)
                    .ok_or_else(|| ServiceError::bad_request("Invalid model backups."))
            })
            .collect::<ServiceResult<Vec<_>>>()?;
        self.change(async move |state| {
            let saved: Vec<String> = state
                .backups
                .iter()
                .map(|choice| {
                    format!(
                        "{}:{}:{}",
                        choice.connection_id, choice.model_id, choice.effort
                    )
                })
                .collect();
            let mut seen: Vec<String> = Vec::new();
            let mut next: Vec<Selection> = Vec::new();
            for choice in parsed {
                let key = format!(
                    "{}:{}:{}",
                    choice.connection_id, choice.model_id, choice.effort
                );
                if !saved.contains(&key) {
                    text_choice_records(&state.connections, &choice)?;
                }
                let model_key = format!("{}:{}", choice.connection_id, choice.model_id);
                if seen.contains(&model_key) {
                    continue;
                }
                seen.push(model_key);
                next.push(choice);
            }
            state.backups = next;
            Ok(())
        })
        .await
    }

    pub async fn set_route(&self, lane: &str, raw: &Value) -> ServiceResult<()> {
        if lane != "schedule" {
            return Err(ServiceError::bad_request("Invalid model route."));
        }
        let route_value: Value = if raw.is_null() || raw.as_str() == Some("light") {
            raw.clone()
        } else {
            parse_model_selection(raw)?
        };
        let lane_owned = lane.to_string();
        self.change(async move |state| {
            if route_value.is_object() {
                let choice = Selection::from_value(&route_value)
                    .ok_or_else(|| ServiceError::bad_request("Invalid model route."))?;
                text_choice_records(&state.connections, &choice)?;
            }
            let mut routes = state.routes.as_object().cloned().unwrap_or_default();
            routes.insert(lane_owned.clone(), route_value);
            state.routes = Value::Object(routes);
            Ok(())
        })
        .await
    }

    pub async fn remove(&self, id: Uuid) -> ServiceResult<()> {
        // Cancel in-flight sign-ins for this connection first
        // (sequential, before the change transaction), mirroring
        // upstream `remove()` (§2.5 cancel callers).
        let targets: Vec<Arc<OAuthAttempt>> = self
            .oauth_attempts
            .snapshot_all()
            .into_iter()
            .filter(|attempt| attempt.connection_id() == Some(id))
            .collect();
        for target in &targets {
            cancel_registered(
                &self.oauth_attempts,
                target,
                CancelReason::ConnectionRemoved,
            )
            .await;
        }
        self.change(async move |state| {
            if state
                .connections
                .iter()
                .any(|row| row.id == id && row.managed)
            {
                return Err(ServiceError::bad_request(
                    "This connection is managed in server settings.",
                ));
            }
            state.connections.retain(|row| row.id != id);
            if state
                .selection
                .as_ref()
                .is_some_and(|choice| choice.connection_id == id)
            {
                state.selection = None;
            }
            if let Some(routes) = state.routes.as_object().cloned() {
                let filtered: Map<String, Value> = routes
                    .into_iter()
                    .filter(|(_, route)| {
                        route.as_str() == Some("light")
                            || route.get("connectionId").and_then(Value::as_str)
                                != Some(&id.to_string())
                    })
                    .collect();
                state.routes = Value::Object(filtered);
            }
            state.backups.retain(|choice| choice.connection_id != id);
            Ok(())
        })
        .await
    }
}

// ---- Catalog acquisition (Phase 3b) -----------------------------------
//
// Port of the connect/catalog paths in upstream
// `src/server/models.ts` + `src/providers/pi/models.ts` over the
// reqwest clients in `nod-providers::llm`. Pi's bundled catalog is
// replaced by the public models.dev snapshot (the dataset Pi itself
// builds from); provider endpoints are still queried live so a bad
// key fails the connect. OAuth sign-in (five routes, §2 of the
// 1.18.0 plan) is live below; the Bedrock/Vertex/Radius catalogs
// run through the provider clients in `nod-providers::llm`.

use nod_providers::llm::{
    ChatClient, DiscoveredModel, ProviderError, bedrock_catalog, bedrock_runtime_base_url,
    bundled_long_tail_models, check_model_transport, enrich_endpoint_models, fetch_models_dev,
    get_json, long_tail_wire, models_dev_context_window, models_dev_cost, models_dev_entry,
    models_dev_input_modalities, models_dev_max_tokens, models_dev_name, models_dev_reasoning,
    radius_catalog, vertex_catalog,
};

pub const API_KEY_CONNECTION_PROVIDERS: &[&str] = &[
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
    "elevenlabs",
];

const PROVIDER_NAMES: &[(&str, &str)] = &[
    ("openai", "OpenAI"),
    ("anthropic", "Anthropic"),
    ("google", "Google Gemini"),
    ("openrouter", "OpenRouter"),
    ("hostinger", "Hostinger AI Router"),
    ("elevenlabs", "ElevenLabs"),
    ("amazon-bedrock", "Amazon Bedrock"),
    ("google-vertex", "Google Vertex AI"),
    ("azure", "Azure OpenAI"),
    ("ant-ling", "Ant Ling"),
    ("baseten", "Baseten"),
    ("cerebras", "Cerebras"),
    ("cloudflare-workers-ai", "Cloudflare Workers AI"),
    ("cloudflare-ai-gateway", "Cloudflare AI Gateway"),
    ("deepseek", "DeepSeek"),
    ("fireworks", "Fireworks AI"),
    ("groq", "Groq"),
    ("huggingface", "Hugging Face"),
    ("kimi-coding", "Kimi Coding China"),
    ("meta", "Meta"),
    ("minimax", "MiniMax"),
    ("minimax-cn", "MiniMax China"),
    ("mistral", "Mistral"),
    ("moonshotai", "Moonshot AI"),
    ("moonshotai-cn", "Moonshot AI China"),
    ("nvidia", "NVIDIA"),
    ("opencode", "OpenCode Zen"),
    ("opencode-go", "OpenCode Go"),
    ("qwen-token-plan", "Qwen Token Plan"),
    ("qwen-token-plan-cn", "Qwen Token Plan China"),
    ("qwen-token-plan-individual", "Qwen Token Plan Individual"),
    ("radius", "Radius"),
    ("together", "Together AI"),
    ("vercel-ai-gateway", "Vercel AI Gateway"),
    ("xai", "xAI"),
    ("xiaomi", "Xiaomi MiMo"),
    ("xiaomi-token-plan-ams", "Xiaomi Token Plan Amsterdam"),
    ("xiaomi-token-plan-cn", "Xiaomi Token Plan China"),
    ("xiaomi-token-plan-sgp", "Xiaomi Token Plan Singapore"),
    ("zai", "Z.AI"),
    ("zai-coding-cn", "Z.AI Coding China"),
    ("bifrost", "Bifrost"),
    ("compatible", "OpenAI-compatible"),
];

fn provider_name(provider: &str) -> &str {
    PROVIDER_NAMES
        .iter()
        .find(|(id, _)| *id == provider)
        .map(|(_, name)| *name)
        .unwrap_or(provider)
}

const OPENAI_REGIONS: &[(&str, &str)] = &[
    ("global", "Global"),
    ("eu", "Europe (EEA + Switzerland)"),
    ("us", "United States"),
    ("au", "Australia"),
    ("ca", "Canada"),
    ("in", "India"),
    ("jp", "Japan"),
    ("sg", "Singapore"),
    ("kr", "South Korea"),
    ("ae", "United Arab Emirates"),
    ("gb", "United Kingdom"),
];

fn openai_base_url(region: &str) -> String {
    if region == "global" {
        "https://api.openai.com/v1".to_string()
    } else {
        format!("https://{region}.api.openai.com/v1")
    }
}

fn js_num(value: f64) -> Value {
    if value.is_finite() && value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        json!(value as i64)
    } else {
        json!(value)
    }
}

fn model_source(provider: &str, method: &str) -> String {
    if method == "subscription" {
        return if provider == "anthropic" {
            "Claude plan".to_string()
        } else {
            "ChatGPT plan".to_string()
        };
    }
    if provider == "openai" || provider == "anthropic" {
        format!("{} API", provider_name(provider))
    } else {
        provider_name(provider).to_string()
    }
}

fn connection_label(provider: &str, method: &str, credential: &Value) -> String {
    let kind = credential.get("type").and_then(Value::as_str).unwrap_or("");
    if provider == "openai"
        && kind == "api_key"
        && let Some(region) = credential.get("region").and_then(Value::as_str)
    {
        let label = OPENAI_REGIONS
            .iter()
            .find(|(id, _)| *id == region)
            .map(|(_, name)| *name)
            .unwrap_or(region);
        return format!("OpenAI · {label}");
    }
    if provider == "anthropic"
        && kind == "api_key"
        && let Some(workspace) = credential.get("workspaceId").and_then(Value::as_str)
    {
        return workspace.to_string();
    }
    match kind {
        "claude_cli" => credential
            .get("email")
            .and_then(Value::as_str)
            .unwrap_or("Claude account")
            .to_string(),
        "oauth" => credential
            .get("email")
            .and_then(Value::as_str)
            .unwrap_or("ChatGPT account")
            .to_string(),
        "endpoint" => {
            let url = credential.get("url").and_then(Value::as_str).unwrap_or("");
            match url::Url::parse(url) {
                Ok(parsed) => match (parsed.host_str(), parsed.port()) {
                    (Some(host), Some(port)) => format!("{host}:{port}"),
                    (Some(host), None) => host.to_string(),
                    _ => url.to_string(),
                },
                Err(_) => url.to_string(),
            }
        }
        "bedrock" => credential
            .get("region")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        "azure" => credential
            .get("deployment")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        "cloudflare" => credential
            .get("gatewayId")
            .and_then(Value::as_str)
            .or_else(|| credential.get("accountId").and_then(Value::as_str))
            .unwrap_or("")
            .to_string(),
        _ => model_source(provider, method),
    }
}

fn same_account(row: &ModelRecord, provider: &str, method: &str, value: &Value) -> bool {
    if row.managed || row.provider != provider || row.method != method {
        return false;
    }
    let Some(saved) = &row.credential else {
        return false;
    };
    match value.get("type").and_then(Value::as_str) {
        Some("oauth") => {
            saved.get("type").and_then(Value::as_str) == Some("oauth")
                && saved.get("accountId") == value.get("accountId")
        }
        Some("claude_cli") => {
            saved.get("type").and_then(Value::as_str) == Some("claude_cli")
                && saved.get("accountId") == value.get("accountId")
                && saved.get("configDir") == value.get("configDir")
        }
        Some("endpoint") => {
            saved.get("type").and_then(Value::as_str) == Some("endpoint")
                && saved.get("url") == value.get("url")
        }
        _ => saved == value,
    }
}

enum CatalogWrite {
    SameCredential,
    SubmittedEndpoint { previous: Option<(Uuid, i32)> },
}

fn connection_version(
    row: Option<&ModelRecord>,
    versions: &HashMap<Uuid, i32>,
) -> Option<(Uuid, i32)> {
    row.and_then(|row| versions.get(&row.id).map(|&version| (row.id, version)))
}

const KEY_FORMATS: &[(&str, &[&str], Option<&str>)] = &[
    ("sk-ant-", &["anthropic"], None),
    ("sk-or-", &["openrouter"], None),
    ("sk-proj-", &["openai"], None),
    ("AIza", &["google", "google-vertex"], Some("Google")),
    ("ABSK", &["amazon-bedrock"], None),
    ("bedrock-api-key-", &["amazon-bedrock"], None),
    ("gsk_", &["groq"], None),
    ("hf_", &["huggingface"], None),
    ("xai-", &["xai"], None),
];

/// Port of `modelKeyError` (shared/model-keys.ts).
fn model_key_error(provider: &str, key: &str) -> Option<String> {
    let value = key.trim();
    let server = matches!(provider, "compatible" | "bifrost");
    let length = value.chars().count();
    if !server && !(8..=32_000).contains(&length) {
        return Some("Paste the complete API key from your provider.".to_string());
    }
    if value
        .chars()
        .any(|c| c.is_whitespace() || (c as u32) < 0x20 || (c as u32) == 0x7f)
    {
        return Some(
            "API keys cannot contain spaces or control characters. Paste the key again."
                .to_string(),
        );
    }
    if server {
        return None;
    }
    let (prefix, providers, name) = KEY_FORMATS.iter().find(|(p, _, _)| value.starts_with(p))?;
    if length < prefix.chars().count() + 8 {
        return Some("Paste the complete API key from your provider.".to_string());
    }
    if !providers.contains(&provider) {
        let expected = name.unwrap_or_else(|| provider_name(providers[0]));
        return Some(format!(
            "This looks like a key for {expected}. Choose {expected} or enter a key for {}.",
            provider_name(provider)
        ));
    }
    None
}

fn bedrock_region_ok(region: &str) -> bool {
    // ^[a-z]{2}(?:-[a-z]+)+-\d{1,2}$
    let parts: Vec<&str> = region.split('-').collect();
    parts.len() >= 3
        && parts[0].len() == 2
        && parts[0].bytes().all(|b| b.is_ascii_lowercase())
        && parts[1..parts.len() - 1]
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase()))
        && parts[parts.len() - 1].len() <= 2
        && !parts[parts.len() - 1].is_empty()
        && parts[parts.len() - 1].bytes().all(|b| b.is_ascii_digit())
}

fn cloudflare_account_ok(account: &str) -> bool {
    account.len() == 32 && account.bytes().all(|b| b.is_ascii_hexdigit())
}

fn cloudflare_gateway_ok(gateway: &str) -> bool {
    !gateway.is_empty()
        && gateway.len() <= 64
        && gateway
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && gateway.as_bytes()[0].is_ascii_lowercase()
        || gateway.as_bytes()[0].is_ascii_digit()
}

/// Port of `azureDeploymentPattern`: ^[\w.-]{1,64}$
fn azure_deployment_ok(deployment: &str) -> bool {
    !deployment.is_empty()
        && deployment.len() <= 64
        && deployment
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

/// Port of `modelKeyCredential`.
fn model_key_credential(provider: &str, key: &str, settings: &Value) -> ServiceResult<Value> {
    let text = |field: &str| {
        settings
            .get(field)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    match provider {
        "openai" => {
            let region = text("region").unwrap_or("global");
            if !OPENAI_REGIONS.iter().any(|(id, _)| *id == region) {
                return Err(ServiceError::bad_request("Choose an OpenAI API region."));
            }
            let mut credential = json!({ "type": "api_key", "key": key });
            if region != "global" {
                credential["region"] = json!(region);
            }
            Ok(credential)
        }
        "anthropic" => {
            let workspace = text("workspaceId");
            if let Some(workspace) = workspace
                && (workspace.chars().count() > 100
                    || !workspace.bytes().all(|b| (0x21..=0x7e).contains(&b)))
            {
                return Err(ServiceError::bad_request(
                    "Enter a Workspace ID from the Claude Console.",
                ));
            }
            let mut credential = json!({ "type": "api_key", "key": key });
            if let Some(workspace) = workspace {
                credential["workspaceId"] = json!(workspace);
            }
            Ok(credential)
        }
        "amazon-bedrock" => {
            let Some(region) = text("region").filter(|region| bedrock_region_ok(region)) else {
                return Err(ServiceError::bad_request(
                    "Enter an AWS Region, such as us-east-1.",
                ));
            };
            Ok(json!({ "type": "bedrock", "key": key, "region": region }))
        }
        "cloudflare-workers-ai" | "cloudflare-ai-gateway" => {
            let Some(account) = text("accountId").filter(|a| cloudflare_account_ok(a)) else {
                return Err(ServiceError::bad_request(
                    "Enter your 32-character Cloudflare account ID.",
                ));
            };
            let mut credential = json!({
                "type": "cloudflare",
                "key": key,
                "accountId": account.to_lowercase(),
            });
            if provider == "cloudflare-ai-gateway" {
                let Some(gateway) = text("gatewayId").filter(|g| cloudflare_gateway_ok(g)) else {
                    return Err(ServiceError::bad_request(
                        "Enter your Cloudflare AI Gateway ID.",
                    ));
                };
                credential["gatewayId"] = json!(gateway);
            }
            Ok(credential)
        }
        "azure" => {
            let Some(url) = text("url").and_then(azure_address) else {
                return Err(ServiceError::bad_request(
                    "Enter your Azure OpenAI endpoint, such as https://your-resource.openai.azure.com.",
                ));
            };
            let deployment = text("deployment").or_else(|| text("model"));
            if text("model").is_none() || deployment.is_none_or(|value| !azure_deployment_ok(value))
            {
                return Err(ServiceError::bad_request(
                    "Choose the model and enter its deployment name.",
                ));
            }
            Ok(json!({
                "type": "azure",
                "url": url,
                "key": key,
                "model": text("model").expect("model checked"),
                "deployment": deployment.expect("deployment checked"),
            }))
        }
        _ => Ok(json!({ "type": "api_key", "key": key })),
    }
}

fn scheme_colon(value: &str) -> Option<usize> {
    let mut chars = value.char_indices();
    match chars.next() {
        Some((_, first)) if first.is_ascii_alphabetic() => {}
        _ => return None,
    }
    for (index, c) in chars {
        if c == ':' {
            return Some(index);
        }
        if !(c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) {
            return None;
        }
    }
    None
}

/// `^[^/:]+:\d+(/|$)` — a bare host:port prefix (no scheme).
fn bare_host_port(value: &str) -> bool {
    let Some(colon) = value.find(':') else {
        return false;
    };
    let host = &value[..colon];
    if host.is_empty() || host.contains('/') {
        return false;
    }
    let rest = &value[colon + 1..];
    let digits: usize = rest.bytes().take_while(|b| b.is_ascii_digit()).count();
    digits > 0 && (digits == rest.len() || rest.as_bytes()[digits] == b'/')
}

/// Use HTTPS for bare remote addresses. Parse again for loopback to
/// preserve an explicit port even when it is the other scheme's default.
fn endpoint_address(address: &str) -> Option<String> {
    let url = if scheme_colon(address).is_some() && !bare_host_port(address) {
        url::Url::parse(address).ok()?
    } else {
        let address = if address == "::1" { "[::1]" } else { address };
        let secure = url::Url::parse(&format!("https://{address}")).ok()?;
        if secure
            .host_str()
            .is_some_and(nod_providers::discovered::fetch::loopback_host)
        {
            url::Url::parse(&format!("http://{address}")).ok()?
        } else {
            secure
        }
    };
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    Some(url.as_str().trim_end_matches('/').to_string())
}

/// Port of `azureAddress`.
fn azure_address(address: &str) -> Option<String> {
    let value = address.trim();
    let with_scheme = if scheme_colon(value).is_some_and(|colon| value[colon..].starts_with("://"))
    {
        value.to_string()
    } else {
        format!("https://{value}")
    };
    let url_text = endpoint_address(&with_scheme)?;
    let url = url::Url::parse(&url_text).ok()?;
    let local = url
        .host_str()
        .is_some_and(nod_providers::discovered::fetch::loopback_host);
    if url.scheme() != "https" && !local {
        return None;
    }
    if url.path() == "/" || url.path() == "/openai" {
        Some(format!("{}/openai/v1", url.origin().ascii_serialization()))
    } else {
        Some(url_text)
    }
}

/// (wire api, base URL, models.dev provider id) per provider.
fn provider_wire(provider: &str) -> (&'static str, String, &'static str) {
    match provider {
        "anthropic" => (
            "anthropic-messages",
            "https://api.anthropic.com".into(),
            "anthropic",
        ),
        "google" => (
            "google-generative-ai",
            "https://generativelanguage.googleapis.com".into(),
            "google",
        ),
        "openrouter" => (
            "openai-completions",
            "https://openrouter.ai/api/v1".into(),
            "openrouter",
        ),
        "hostinger" => (
            "openai-completions",
            "https://router.hostinger.com/v1".into(),
            "hostinger",
        ),
        _ => {
            // Long-tail table first (plan G1): stamps real bases for
            // ant-ling, kimi-coding, meta, minimax(x2), opencode(x2),
            // xiaomi(+token plans), zai-coding-cn, and radius. The
            // qwen-token-plan trio is deliberately absent there and
            // keeps the fail-closed empty base below.
            if let Some(wire) = long_tail_wire(provider) {
                return (wire.api, wire.base_url.to_string(), wire.models_dev_id);
            }
            match generic_base(provider) {
                Some((base, dev, api)) => (api, base.to_string(), dev),
                None => (
                    "openai-completions",
                    String::new(),
                    provider_static(provider),
                ),
            }
        }
    }
}

fn provider_static(provider: &str) -> &'static str {
    // Leak-free lookup: return the provider id from the static
    // provider-name table when present, else a sentinel that never
    // matches a models.dev entry.
    PROVIDER_NAMES
        .iter()
        .find(|(id, _)| *id == provider)
        .map(|(id, _)| *id)
        .unwrap_or("")
}

/// OpenAI-compatible discovery endpoints for the generic account
/// providers: (base URL, models.dev id, wire api).
fn generic_base(provider: &str) -> Option<(&'static str, &'static str, &'static str)> {
    Some(match provider {
        "groq" => (
            "https://api.groq.com/openai/v1",
            "groq",
            "openai-completions",
        ),
        "deepseek" => (
            "https://api.deepseek.com/v1",
            "deepseek",
            "openai-completions",
        ),
        "mistral" => (
            "https://api.mistral.ai/v1",
            "mistral",
            "mistral-conversations",
        ),
        "xai" => ("https://api.x.ai/v1", "xai", "openai-completions"),
        "cerebras" => (
            "https://api.cerebras.ai/v1",
            "cerebras",
            "openai-completions",
        ),
        "together" => (
            "https://api.together.xyz/v1",
            "together",
            "openai-completions",
        ),
        "fireworks" => (
            "https://api.fireworks.ai/inference/v1",
            "fireworks-ai",
            "openai-completions",
        ),
        "nvidia" => (
            "https://integrate.api.nvidia.com/v1",
            "nvidia",
            "openai-completions",
        ),
        "moonshotai" => (
            "https://api.moonshot.ai/v1",
            "moonshotai",
            "openai-completions",
        ),
        "moonshotai-cn" => (
            "https://api.moonshot.cn/v1",
            "moonshotai-cn",
            "openai-completions",
        ),
        "huggingface" => (
            "https://router.huggingface.co/v1",
            "huggingface",
            "openai-completions",
        ),
        "baseten" => (
            "https://model-api.baseten.co/v1",
            "baseten",
            "openai-completions",
        ),
        "vercel-ai-gateway" => (
            "https://ai-gateway.vercel.sh/v1",
            "vercel",
            "openai-completions",
        ),
        "zai" => ("https://api.z.ai/api/paas/v4", "zai", "openai-completions"),
        _ => return None,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_definitions(
    provider: &str,
    api: &str,
    base_url: &str,
    discovered: Vec<DiscoveredModel>,
    snapshot: Option<&Value>,
    dev_provider: &str,
    compat: Option<Value>,
    default_context: Option<u64>,
) -> Vec<ModelDefinition> {
    let mut definitions = Vec::new();
    for model in discovered {
        let entry = snapshot.and_then(|snap| models_dev_entry(snap, dev_provider, &model.id));
        let reasoning = entry.is_some_and(models_dev_reasoning) || model.reasoning;
        let mut modalities: Vec<String> = entry
            .map(models_dev_input_modalities)
            .filter(|list| !list.is_empty())
            .unwrap_or_else(|| model.input_modalities.clone());
        if modalities.is_empty() {
            modalities.push("text".to_string());
        }
        let name = entry
            .and_then(models_dev_name)
            .or_else(|| model.name.clone())
            .unwrap_or_else(|| model.id.clone());
        let context_window = entry
            .and_then(models_dev_context_window)
            .or(model.context_window)
            .or(default_context);
        let max_tokens = entry.and_then(models_dev_max_tokens).or(model.max_tokens);
        let cost = model
            .cost
            .clone()
            .or_else(|| entry.and_then(models_dev_cost));
        let mut choice = json!({
            "id": model.id,
            "name": name,
            "efforts": if reasoning {
                json!(["off", "low", "medium", "high"])
            } else {
                json!(["off"])
            },
        });
        if modalities.iter().any(|m| m == "image") {
            choice["images"] = json!(true);
        }
        if modalities.iter().any(|m| m == "audio") {
            choice["audio"] = json!(true);
        }
        if let Some(context) = context_window {
            choice["contextWindow"] = js_num(context as f64);
        }
        // No thinkingLevelMap is stamped: no built-in catalog
        // source (models.dev snapshot, live discovery) carries
        // one, so clamping falls back to the canonical ladder.
        // Specs that do carry a map (custom connections) are
        // honored by thread::effort_config_for.
        let mut spec = json!({
            "id": model.id,
            "name": name,
            "api": api,
            "provider": provider,
            "baseUrl": base_url,
            "reasoning": reasoning,
            "input": modalities,
        });
        if let Some(cost) = &cost {
            spec["cost"] = json!({
                "input": js_num(cost.input),
                "output": js_num(cost.output),
                "cacheRead": js_num(cost.cache_read),
                "cacheWrite": js_num(cost.cache_write),
            });
        }
        if let Some(context) = context_window {
            spec["contextWindow"] = js_num(context as f64);
        }
        if let Some(max_tokens) = max_tokens {
            spec["maxTokens"] = js_num(max_tokens as f64);
        }
        if let Some(compat) = &compat {
            spec["compat"] = compat.clone();
        }
        definitions.push(ModelDefinition { choice, spec });
    }
    definitions
}

fn snapshot_only_models(
    snapshot: Option<&Value>,
    dev_provider: &str,
) -> ServiceResult<Vec<DiscoveredModel>> {
    let models = nod_providers::llm::models_dev_provider_models(snapshot, dev_provider)
        .map_err(catalog_error)?;
    Ok(models
        .iter()
        .map(|(id, entry)| DiscoveredModel {
            id: id.clone(),
            name: models_dev_name(entry),
            context_window: None,
            max_tokens: None,
            cost: None,
            input_modalities: Vec::new(),
            reasoning: false,
        })
        .collect())
}

fn provider_error_detail(error: &ProviderError) -> String {
    match error {
        ProviderError::InsecureEndpoint => error.to_string(),
        ProviderError::Http { detail, .. } => detail.clone(),
        ProviderError::Network { message } => message.clone(),
        ProviderError::Decode { message } => message.clone(),
    }
}

fn catalog_error(error: ProviderError) -> ServiceError {
    ServiceError::bad_request(&provider_error_detail(&error))
}

/// Scrubs connection secrets from an outbound catalog error and
/// caps it like upstream's connect path.
fn redact_catalog_error(error: ServiceError, secrets: &[String]) -> ServiceError {
    if error.extra.is_some() {
        return error;
    }
    let redactor = crate::redaction::TextRedactor::new(secrets);
    let message: String = redactor.redact(&error.message).chars().take(2000).collect();
    ServiceError::bad_request(&message)
}

pub(crate) fn credential_key(credential: &Value) -> &str {
    credential
        .get("key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
        .or_else(|| credential.get("access").and_then(Value::as_str))
        .unwrap_or("")
}

fn parse_cloudflare_workers_models(parsed: &Value) -> Result<Vec<DiscoveredModel>, ProviderError> {
    use nod_providers::llm::{model_catalog_entries, model_catalog_identifier};

    model_catalog_entries(parsed, "result")?
        .iter()
        .map(|item| {
            let name = model_catalog_identifier(item, "name")?;
            Ok(DiscoveredModel {
                id: name.to_string(),
                name: Some(name.to_string()),
                context_window: None,
                max_tokens: None,
                cost: None,
                input_modalities: Vec::new(),
                reasoning: false,
            })
        })
        .collect()
}

/// Loopback root overrides for the Bedrock/Vertex/Radius catalog
/// arms (test seam mirroring the provider-layer `root_override`
/// pattern). Production acquisition passes all-`None`, which
/// selects the real provider hosts.
#[derive(Debug, Default, Clone)]
struct CatalogRoots {
    bedrock: Option<String>,
    vertex: Option<String>,
    radius: Option<String>,
}

pub(crate) fn configuration_without_model(
    base: &nod_shared::Configuration,
) -> nod_shared::Configuration {
    nod_shared::Configuration {
        integrations_ready: base.integrations_ready,
        conversation_reset_enabled: base.conversation_reset_enabled,
        ..Default::default()
    }
}

fn needs_secure_model_url(record: &ModelRecord, model: &ModelDefinition) -> bool {
    let Some(credential) = record.credential.as_ref() else {
        return false;
    };
    credential.get("type").and_then(Value::as_str) != Some("claude_cli")
        && model
            .spec
            .get("baseUrl")
            .and_then(Value::as_str)
            .is_some_and(|url| {
                check_model_transport(url, !credential_key(credential).is_empty()).is_err()
            })
}

fn connection_needs_secure_model_url(record: &ModelRecord) -> bool {
    record.status == "connected"
        && record
            .models
            .iter()
            .any(|model| needs_secure_model_url(record, model))
}

fn model_https_reason(record: &ModelRecord) -> String {
    format!(
        "Use HTTPS to connect {} with its saved credentials.",
        record.label
    )
}

/// Whether the stored model and credential can construct a chat transport.
pub(crate) fn chat_candidate<'a>(
    cache: &'a Cached,
    selection: &Selection,
) -> Option<(&'a ModelRecord, &'a ModelDefinition)> {
    let row = &cache
        .rows
        .iter()
        .find(|row| row.record.id == selection.connection_id)?
        .record;
    if row.status != "connected" || selection.model_id.trim().is_empty() {
        return None;
    }
    let model = row
        .models
        .iter()
        .find(|model| model.id() == selection.model_id)?;
    let credential = row.credential.as_ref()?;
    let credential_type = credential.get("type").and_then(Value::as_str);
    match credential_type {
        Some("claude_cli") => {
            if row.provider != "anthropic" {
                return None;
            }
            nod_providers::parse_claude_cli_credential(credential).ok()?;
            return Some((row, model));
        }
        Some("oauth") => {
            nod_providers::oauth::parse_chatgpt_credential(credential).ok()?;
        }
        _ => {}
    }
    // Keyless local endpoints (Ollama, LM Studio, …) carry no key.
    if credential_type != Some("endpoint") && credential_key(credential).trim().is_empty() {
        return None;
    }
    let api = match model.spec.get("api") {
        Some(api) => api.as_str()?,
        None => "openai-completions",
    };
    if !nod_providers::llm::supports_chat_wire_api(api) {
        return None;
    }
    let base_url = url::Url::parse(model.spec.get("baseUrl")?.as_str()?).ok()?;
    if !matches!(base_url.scheme(), "http" | "https")
        || base_url.host().is_none()
        || needs_secure_model_url(row, model)
    {
        return None;
    }
    Some((row, model))
}

impl Models {
    /// Current cached state (rows carry plaintext credentials for
    /// in-process use; the vault seal is only the at-rest form).
    pub fn snapshot(&self) -> Cached {
        self.cache.read().unwrap().clone()
    }

    pub(crate) fn append_credential_secrets(&self, secrets: &mut Vec<String>) {
        let cache = self.cache.read().unwrap();
        for credential in cache
            .rows
            .iter()
            .filter_map(|row| row.record.credential.as_ref())
        {
            secrets.extend(
                ["key", "access", "refresh", "idToken"]
                    .into_iter()
                    .filter_map(|field| credential.get(field).and_then(Value::as_str))
                    .filter(|secret| !secret.is_empty())
                    .map(str::to_string),
            );
        }
    }

    pub fn light_selection_now(&self) -> Option<Selection> {
        let cache = self.snapshot();
        self.light_model(&cache)
    }

    pub(crate) fn chat_candidate_selections(&self, cache: &Cached) -> Vec<Selection> {
        let mut selections: Vec<_> = cache
            .selection
            .clone()
            .or_else(|| self.light_model(cache))
            .into_iter()
            .collect();
        for backup in &cache.backups {
            if !selections
                .iter()
                .any(|s| s.connection_id == backup.connection_id && s.model_id == backup.model_id)
            {
                selections.push(backup.clone());
            }
        }
        selections
    }

    pub(crate) fn review_selection(&self) -> Option<Selection> {
        let cache = self.snapshot();
        self.chat_candidate_selections(&cache)
            .into_iter()
            .find(|selection| chat_candidate(&cache, selection).is_some())
    }

    fn first_chat_candidate<'a>(
        &self,
        cache: &'a Cached,
    ) -> Option<(&'a ModelRecord, &'a ModelDefinition)> {
        self.chat_candidate_selections(cache)
            .iter()
            .find_map(|selection| chat_candidate(cache, selection))
    }

    pub fn onboarding_usable(&self) -> Result<(), String> {
        let cache = self.cache.read().unwrap();
        if self.first_chat_candidate(&cache).is_some() {
            return Ok(());
        }
        for selection in self.chat_candidate_selections(&cache) {
            if let Some(record) =
                cache.rows.iter().map(|row| &row.record).find(|record| {
                    record.id == selection.connection_id && record.status == "connected"
                })
                && let Some(model) = record
                    .models
                    .iter()
                    .find(|model| model.id() == selection.model_id)
                && needs_secure_model_url(record, model)
            {
                return Err(model_https_reason(record));
            }
        }
        if let Some(selection) = &cache.selection
            && let Some(row) = cache
                .rows
                .iter()
                .find(|row| row.record.id == selection.connection_id)
            && row.record.status == "connected"
            && row.record.credential.is_some()
            && !row
                .record
                .models
                .iter()
                .any(|model| model.id() == selection.model_id)
        {
            return Err("Choose an AI model before continuing.".to_string());
        }
        Err("Connect an AI provider before continuing.".to_string())
    }

    /// Derive readiness and the presented model from the first usable chat candidate.
    pub fn configuration_for(&self, base: &nod_shared::Configuration) -> nod_shared::Configuration {
        let cache = self.cache.read().unwrap();
        let mut out = configuration_without_model(base);
        out.model_reconnect = cache.rows.iter().any(|row| {
            row.record.status == "reconnect" || connection_needs_secure_model_url(&row.record)
        });
        out.model_checking = cache
            .rows
            .iter()
            .any(|row| row.record.status == "loading")
            .then_some(true);
        if let Some((row, definition)) = self.first_chat_candidate(&cache) {
            out.provider = row.provider.clone();
            out.model = definition.id().to_string();
            out.llm_ready = true;
        }
        out
    }

    /// Speech credential resolution (upstream `apiKeyConnection`,
    /// models.ts:667-678): connected `api_key` rows for the provider
    /// (OpenRouter also accepts `oauth` method rows), preferring the
    /// selected connection, else the sole candidate. Snapshot-backed
    /// and synchronous so speech `configured()` checks never touch
    /// the database.
    fn speech_connection(&self, provider: &str) -> Option<ModelRecord> {
        let cache = self.cache.read().unwrap();
        let candidates: Vec<&ModelRecord> = cache
            .rows
            .iter()
            .map(|row| &row.record)
            .filter(|record| {
                record.provider == provider
                    && record.status == "connected"
                    && (record.method == "api_key"
                        || (provider == "openrouter" && record.method == "oauth"))
            })
            .collect();
        let selected_id = cache.selection.as_ref().map(|s| s.connection_id);
        if let Some(id) = selected_id
            && let Some(record) = candidates.iter().find(|r| r.id == id)
        {
            return Some((*record).clone());
        }
        match candidates.as_slice() {
            [only] => Some((*only).clone()),
            _ => None,
        }
    }

    /// Whether a speech-usable connection exists (upstream
    /// `hasApiKey`). Presence only; never logs credential material.
    pub fn speech_has_api_key(&self, provider: &str) -> bool {
        self.speech_connection(provider).is_some()
    }

    /// Whether `id`'s cached OAuth or Claude CLI credential is due
    /// for lazy refresh (or marked `reconnect`) so chat turns can
    /// invoke [`Self::read`] before hitting the model transport.
    pub fn credential_needs_refresh(&self, id: Uuid) -> bool {
        let cache = self.cache.read().unwrap();
        let Some(row) = cache.rows.iter().find(|row| row.record.id == id) else {
            return false;
        };
        if row.record.status == "reconnect"
            || self
                .pending_oauth_refresh(id, row.record.credential.as_ref())
                .is_some()
        {
            return true;
        }
        let Some(credential) = row.record.credential.as_ref() else {
            return false;
        };
        let kind = credential.get("type").and_then(Value::as_str).unwrap_or("");
        let now = now_ms();
        match kind {
            "oauth" => nod_providers::oauth::parse_chatgpt_expiry(credential)
                .map_or(true, |expires| oauth_refresh_due(expires, now)),
            "claude_cli" => {
                let checked = credential.get("checkedAt").and_then(Value::as_i64);
                claude_refresh_due(checked, now)
            }
            _ => false,
        }
    }

    /// Speech API key for `openai`/`openrouter`/`elevenlabs`
    /// (upstream `apiKey`): only an `api_key`-type credential yields
    /// a key. An OpenRouter `oauth` row counts for
    /// `speech_has_api_key` but yields no key here, exactly as
    /// upstream `apiCredential` filters on credential type.
    pub fn speech_api_key(&self, provider: &str) -> Option<String> {
        let record = self.speech_connection(provider)?;
        let credential = record.credential.as_ref()?;
        if credential.get("type").and_then(Value::as_str) != Some("api_key") {
            return None;
        }
        credential
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
            .map(str::to_string)
    }

    /// OpenAI speech connection (upstream `apiCredential('openai')`):
    /// key plus region when the stored region is in the known list.
    /// An unlisted region is dropped, never interpolated into a
    /// hostname.
    pub fn speech_openai_connection(&self) -> Option<(String, Option<String>)> {
        let record = self.speech_connection("openai")?;
        let credential = record.credential.as_ref()?;
        if credential.get("type").and_then(Value::as_str) != Some("api_key") {
            return None;
        }
        let key = credential
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())?
            .to_string();
        let region = credential
            .get("region")
            .and_then(Value::as_str)
            .filter(|region| OPENAI_REGIONS.iter().any(|(id, _)| id == region))
            .map(str::to_string);
        Some((key, region))
    }

    fn models_dev_only(
        &self,
        provider: &str,
        snapshot: Option<&Value>,
    ) -> ServiceResult<Vec<ModelDefinition>> {
        let (api, base, dev) = provider_wire(provider);
        let discovered = if provider != "radius" && long_tail_wire(provider).is_some() {
            bundled_long_tail_models(provider, snapshot).map_err(catalog_error)?
        } else {
            snapshot_only_models(snapshot, dev)?
        };
        Ok(build_definitions(
            provider, api, &base, discovered, snapshot, dev, None, None,
        ))
    }

    /// Acquires the model catalog for a credential, returning the
    /// (possibly resolved) credential plus definitions.
    async fn acquire_catalog(
        &self,
        provider: &str,
        credential: Option<&Value>,
    ) -> ServiceResult<(Value, Vec<ModelDefinition>)> {
        let snapshot = if matches!(
            provider,
            "compatible" | "bifrost" | "ant-ling" | "radius" | "elevenlabs"
        ) {
            None
        } else {
            match fetch_models_dev().await {
                Ok(snapshot) => Some(snapshot),
                Err(error) => {
                    tracing::debug!(%provider, %error, "could not load model catalog metadata");
                    None
                }
            }
        };
        self.acquire_catalog_inner(provider, credential, snapshot, &CatalogRoots::default())
            .await
    }

    /// Production acquisition body with the snapshot and catalog
    /// roots injected, so stub-server tests drive the Bedrock,
    /// Vertex, and Radius arms without live network or a live
    /// models.dev fetch.
    async fn acquire_catalog_inner(
        &self,
        provider: &str,
        credential: Option<&Value>,
        snapshot: Option<Value>,
        roots: &CatalogRoots,
    ) -> ServiceResult<(Value, Vec<ModelDefinition>)> {
        let Some(credential) = credential else {
            // Managed refresh without a bootstrap credential:
            // models.dev data only, as upstream's local catalog.
            return Ok((
                Value::Null,
                self.models_dev_only(provider, snapshot.as_ref())?,
            ));
        };
        let credential = credential.clone();
        let key = credential_key(&credential).to_string();
        match provider {
            "elevenlabs" => {
                let headers = [("xi-api-key", key.clone())];
                match get_json("https://api.elevenlabs.io/v2/voices", &headers, &[key]).await {
                    Ok(_) => Ok((credential, Vec::new())),
                    Err(ProviderError::Network { .. }) => Err(ServiceError::bad_request(
                        "ElevenLabs voices could not be loaded. Try again.",
                    )),
                    Err(error) => Err(catalog_error(error)),
                }
            }
            "compatible" | "bifrost" => {
                let definitions = self.endpoint_catalog(provider, &credential).await?;
                Ok((credential, definitions))
            }
            "anthropic" => self.acquire_anthropic(&credential, snapshot.as_ref()).await,
            "amazon-bedrock" => {
                let region = credential
                    .get("region")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let locals = snapshot_only_models(snapshot.as_ref(), "amazon-bedrock")?;
                let local_ids: Vec<String> = locals.iter().map(|model| model.id.clone()).collect();
                let discovered =
                    bedrock_catalog(&key, &region, &local_ids, roots.bedrock.as_deref())
                        .await
                        .map_err(catalog_error)?;
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        "bedrock-converse-stream",
                        &bedrock_runtime_base_url(&region),
                        discovered,
                        snapshot.as_ref(),
                        "amazon-bedrock",
                        None,
                        None,
                    ),
                ))
            }
            "google-vertex" => {
                let locals = snapshot_only_models(snapshot.as_ref(), "google-vertex")?;
                let first = locals
                    .first()
                    .map(|model| model.id.clone())
                    .unwrap_or_default();
                // Both `Accepted` and `NotFoundTolerated` return the
                // full local list (plan G3); auth/service failures
                // surface as catalog errors with the key scrubbed by
                // the provider layer. The `google-vertex` api stamp
                // routes inference to the publishers path.
                let _outcome = vertex_catalog(&key, &first, roots.vertex.as_deref())
                    .await
                    .map_err(catalog_error)?;
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        "google-vertex",
                        "https://aiplatform.googleapis.com/v1",
                        locals,
                        snapshot.as_ref(),
                        "google-vertex",
                        None,
                        None,
                    ),
                ))
            }
            "openai" => {
                let region = credential
                    .get("region")
                    .and_then(Value::as_str)
                    .unwrap_or("global");
                let base = openai_base_url(region);
                let client = ChatClient::new("openai-completions", &base, &key, None);
                let discovered = client
                    .list_models(1_000_000.0)
                    .await
                    .map_err(catalog_error)?;
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        "openai-responses",
                        &base,
                        discovered,
                        snapshot.as_ref(),
                        "openai",
                        None,
                        None,
                    ),
                ))
            }
            "openrouter" | "hostinger" => {
                let (api, base, dev) = provider_wire(provider);
                let per_million = if provider == "openrouter" {
                    1_000_000.0
                } else {
                    10_000.0
                };
                let client = ChatClient::new(api, &base, &key, None);
                let discovered = client
                    .list_models(per_million)
                    .await
                    .map_err(catalog_error)?;
                let compat = if provider == "openrouter" {
                    Some(json!({ "thinkingFormat": "openrouter" }))
                } else {
                    None
                };
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        api,
                        &base,
                        discovered,
                        snapshot.as_ref(),
                        dev,
                        compat,
                        None,
                    ),
                ))
            }
            "google" => {
                let (api, base, dev) = provider_wire(provider);
                let client = ChatClient::new(api, &base, &key, None);
                let discovered = client.list_models(1.0).await.map_err(catalog_error)?;
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        api,
                        &base,
                        discovered,
                        snapshot.as_ref(),
                        dev,
                        None,
                        None,
                    ),
                ))
            }
            "azure" => {
                let url = credential
                    .get("url")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let model_id = credential
                    .get("model")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let client = ChatClient::new("azure-openai-responses", &url, &key, None);
                let discovered: Vec<DiscoveredModel> = client
                    .list_models(1.0)
                    .await
                    .map_err(catalog_error)?
                    .into_iter()
                    .filter(|model| model.id == model_id)
                    .collect();
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        "azure-openai-responses",
                        &url,
                        discovered,
                        snapshot.as_ref(),
                        "azure",
                        None,
                        None,
                    ),
                ))
            }
            "cloudflare-workers-ai" => {
                self.acquire_cloudflare_workers(&credential, snapshot.as_ref())
                    .await
            }
            "cloudflare-ai-gateway" => {
                self.acquire_cloudflare_gateway(&credential, snapshot.as_ref())
                    .await
            }
            "radius" => {
                // Connect/catalog parity (plan G1/G5): the live
                // `/v1/config` arm lands now; chat fail-closes at
                // `unsupported_wire_api("pi-messages")` until the
                // pi-messages transport lands (SEAM-UNPINNED).
                let discovered = radius_catalog(&key, roots.radius.as_deref())
                    .await
                    .map_err(catalog_error)?;
                Ok((
                    credential,
                    build_definitions(
                        provider,
                        "pi-messages",
                        "https://radius.pi.dev/v1",
                        discovered,
                        None,
                        "radius",
                        None,
                        None,
                    ),
                ))
            }
            _ => match generic_base(provider) {
                Some((base, dev, api)) => {
                    let client = ChatClient::new(api, base, &key, None);
                    let discovered = client
                        .list_models(1_000_000.0)
                        .await
                        .map_err(catalog_error)?;
                    Ok((
                        credential,
                        build_definitions(
                            provider,
                            api,
                            base,
                            discovered,
                            snapshot.as_ref(),
                            dev,
                            None,
                            None,
                        ),
                    ))
                }
                None => Ok((
                    credential,
                    self.models_dev_only(provider, snapshot.as_ref())?,
                )),
            },
        }
    }

    async fn acquire_anthropic(
        &self,
        credential: &Value,
        snapshot: Option<&Value>,
    ) -> ServiceResult<(Value, Vec<ModelDefinition>)> {
        let key = credential_key(credential).to_string();
        let workspace = credential
            .get("workspaceId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let list = |workspace: Option<String>| {
            let key = key.clone();
            async move {
                let client = ChatClient::new(
                    "anthropic-messages",
                    "https://api.anthropic.com",
                    &key,
                    workspace,
                );
                client.list_models(1.0).await
            }
        };
        let discovered = match list(workspace.clone()).await {
            Ok(models) => models,
            Err(ProviderError::Http { status: 400, .. }) if workspace.is_none() => {
                // Keys not scoped to one workspace need discovery.
                let refs: Vec<(&str, String)> = vec![
                    ("x-api-key", key.clone()),
                    ("anthropic-version", "2023-06-01".to_string()),
                ];
                let parsed = get_json(
                    "https://api.anthropic.com/v1/organizations/workspaces?include_default=true&limit=1000",
                    &refs,
                    std::slice::from_ref(&key),
                )
                .await;
                let parsed = match parsed {
                    Ok(parsed) => parsed,
                    Err(ProviderError::Http {
                        status: 400 | 401 | 403 | 404,
                        detail,
                    }) => {
                        return Err(ServiceError::bad_request(&format!(
                            "{detail} Enter its Workspace ID from the Claude Console."
                        )));
                    }
                    Err(error) => return Err(catalog_error(error)),
                };
                let data: Vec<Value> = parsed
                    .get("data")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let has_more = parsed
                    .get("has_more")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if data.is_empty() {
                    return Err(ServiceError::bad_request(
                        "Nod couldn’t discover a workspace for this key. Enter its Workspace ID from the Claude Console.",
                    ));
                }
                if has_more || data.len() != 1 {
                    let workspaces: Vec<Value> = data
                        .iter()
                        .filter(|item| item.get("archived_at").is_none_or(Value::is_null))
                        .map(|item| {
                            json!({
                                "id": item.get("id").cloned().unwrap_or(Value::Null),
                                "name": item.get("name").cloned().unwrap_or(Value::Null),
                            })
                        })
                        .collect();
                    return Err(ServiceError::with_workspaces(
                        "Choose an Anthropic workspace to connect.",
                        Value::Array(workspaces),
                    ));
                }
                let workspace_id = data[0]
                    .get("id")
                    .and_then(Value::as_str)
                    .expect("workspace id validated by upstream schema")
                    .to_string();
                let mut resolved = credential.clone();
                resolved["workspaceId"] = json!(workspace_id);
                let discovered = list(Some(workspace_id)).await.map_err(catalog_error)?;
                return Ok((
                    resolved,
                    build_definitions(
                        "anthropic",
                        "anthropic-messages",
                        "https://api.anthropic.com",
                        discovered,
                        snapshot,
                        "anthropic",
                        None,
                        None,
                    ),
                ));
            }
            Err(error) => return Err(catalog_error(error)),
        };
        Ok((
            credential.clone(),
            build_definitions(
                "anthropic",
                "anthropic-messages",
                "https://api.anthropic.com",
                discovered,
                snapshot,
                "anthropic",
                None,
                None,
            ),
        ))
    }

    async fn acquire_cloudflare_workers(
        &self,
        credential: &Value,
        snapshot: Option<&Value>,
    ) -> ServiceResult<(Value, Vec<ModelDefinition>)> {
        let key = credential_key(credential).to_string();
        let account = credential
            .get("accountId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut discovered: Vec<DiscoveredModel> = Vec::new();
        let mut page = 1u32;
        loop {
            let url = format!(
                "https://api.cloudflare.com/client/v4/accounts/{account}/ai/models/search?per_page=1000&page={page}"
            );
            let headers = [("Authorization", format!("Bearer {key}"))];
            let parsed = get_json(&url, &headers, std::slice::from_ref(&key))
                .await
                .map_err(catalog_error)?;
            if parsed.get("success").and_then(Value::as_bool) != Some(true) {
                return Err(ServiceError::bad_request(
                    "Cloudflare rejected this connection. Check the account ID and API key.",
                ));
            }
            discovered.extend(parse_cloudflare_workers_models(&parsed).map_err(catalog_error)?);
            let total = parsed
                .pointer("/result_info/total_pages")
                .and_then(Value::as_u64)
                .unwrap_or(1);
            if page as u64 >= total || page >= 100 {
                break;
            }
            page += 1;
        }
        let base = format!("https://api.cloudflare.com/client/v4/accounts/{account}/ai/v1");
        Ok((
            credential.clone(),
            build_definitions(
                "cloudflare-workers-ai",
                "openai-completions",
                &base,
                discovered,
                snapshot,
                "cloudflare-workers-ai",
                None,
                None,
            ),
        ))
    }

    async fn acquire_cloudflare_gateway(
        &self,
        credential: &Value,
        snapshot: Option<&Value>,
    ) -> ServiceResult<(Value, Vec<ModelDefinition>)> {
        let key = credential_key(credential).to_string();
        let account = credential
            .get("accountId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let gateway = credential
            .get("gatewayId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let url = format!(
            "https://api.cloudflare.com/client/v4/accounts/{account}/ai-gateway/gateways/{gateway}"
        );
        let headers = [("Authorization", format!("Bearer {key}"))];
        let parsed = get_json(&url, &headers, &[key])
            .await
            .map_err(catalog_error)?;
        let matches_gateway = parsed.get("success").and_then(Value::as_bool) == Some(true)
            && parsed.pointer("/result/id").and_then(Value::as_str) == Some(gateway.as_str());
        if !matches_gateway {
            return Err(ServiceError::bad_request(
                "Enter your Cloudflare AI Gateway ID.",
            ));
        }
        let base = format!("https://gateway.ai.cloudflare.com/v1/{account}/{gateway}/compat");
        let discovered = snapshot_only_models(snapshot, "cloudflare-workers-ai")?;
        Ok((
            credential.clone(),
            build_definitions(
                "cloudflare-ai-gateway",
                "openai-completions",
                &base,
                discovered,
                snapshot,
                "cloudflare-workers-ai",
                None,
                None,
            ),
        ))
    }

    async fn endpoint_catalog(
        &self,
        provider: &str,
        credential: &Value,
    ) -> ServiceResult<Vec<ModelDefinition>> {
        let url = credential
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if credential.get("type").and_then(Value::as_str) != Some("endpoint") {
            return Err(ServiceError::bad_request(
                "Add the server address in Models.",
            ));
        }
        let key = credential_key(credential).to_string();
        check_model_transport(&url, !key.is_empty()).map_err(catalog_error)?;
        let candidates: Vec<String> = if url.ends_with("/v1") {
            vec![url.clone()]
        } else {
            vec![url.clone(), format!("{url}/v1")]
        };
        let mut failure = None;
        for candidate in &candidates {
            let client = ChatClient::new("openai-completions", candidate, &key, None);
            match client.list_models(1.0).await {
                Ok(models) if !models.is_empty() => {
                    let compat = json!({
                        "supportsStore": false,
                        "supportsDeveloperRole": false,
                        "maxTokensField": "max_tokens",
                    });
                    // Ollama/LM Studio probes (plan G4): context
                    // caps, vision, and unusable-model drops land
                    // here; Bifrost rows gain datasheet vision.
                    let models = enrich_endpoint_models(
                        candidate,
                        &key,
                        models,
                        provider == "bifrost",
                        None,
                    )
                    .await;
                    let mut definitions = build_definitions(
                        provider,
                        "openai-completions",
                        candidate,
                        models,
                        None,
                        "",
                        Some(compat),
                        Some(128_000),
                    );
                    for definition in &mut definitions {
                        definition.normalize_endpoint_efforts();
                    }
                    // Cost strip (plan G4, Gap-4 row 6 remainder):
                    // compatible-endpoint rows keep no persisted
                    // cost, but Bifrost definitions keep the
                    // datasheet tier cost `enrich_endpoint_models`
                    // stamped (upstream `bifrostCost` feeds catalog
                    // cost, `models.ts:107`). `build_definitions`
                    // carries `DiscoveredModel.cost` into the spec,
                    // so gating the strip on the provider closes
                    // the divergence without inventing prices.
                    if provider != "bifrost" {
                        for definition in &mut definitions {
                            if let Some(spec) = definition.spec.as_object_mut() {
                                spec.remove("cost");
                            }
                        }
                    }
                    return Ok(definitions);
                }
                Ok(_) => {}
                Err(error) => {
                    failure = Some(provider_error_detail(&error));
                }
            }
        }
        let Some(failure) = failure else {
            return Err(ServiceError::bad_request(NO_MODELS));
        };
        let mut message = format!("Model discovery failed: {failure}");
        for secret in [&url, &key] {
            if !secret.is_empty() && secret.len() >= 4 {
                message = message.replace(secret.as_str(), "[redacted]");
            }
        }
        Err(ServiceError::bad_request(&message))
    }

    pub async fn save_connection(
        &self,
        provider: &str,
        method: &str,
        credential: Value,
        definitions: Vec<ModelDefinition>,
    ) -> ServiceResult<Uuid> {
        self.save_connection_catalog(
            provider,
            method,
            credential,
            definitions,
            CatalogWrite::SameCredential,
        )
        .await
    }

    async fn save_connection_catalog(
        &self,
        provider: &str,
        method: &str,
        credential: Value,
        definitions: Vec<ModelDefinition>,
        write: CatalogWrite,
    ) -> ServiceResult<Uuid> {
        let label = connection_label(provider, method, &credential);
        let provider = provider.to_string();
        let method = method.to_string();
        self.change_versioned(async move |state, versions| {
            let existing = state
                .connections
                .iter_mut()
                .find(|row| same_account(row, &provider, &method, &credential));
            let changed = match write {
                CatalogWrite::SameCredential => existing.as_deref().is_some_and(|row| {
                    row.credential.as_ref() != Some(&credential)
                        || self
                            .pending_oauth_refresh(row.id, Some(&credential))
                            .is_some()
                }),
                CatalogWrite::SubmittedEndpoint { previous } => {
                    connection_version(existing.as_deref(), versions) != previous
                }
            };
            if changed {
                return Err(catalog_credential_changed());
            }
            if let Some(row) = existing {
                row.credential = Some(credential);
                row.models = definitions;
                row.status = "connected".to_string();
                row.request_failures = json!({});
                row.label = label;
                return Ok(row.id);
            }
            let id = Uuid::new_v4();
            state.connections.push(ModelRecord {
                id,
                provider,
                method,
                label,
                status: "connected".to_string(),
                models: definitions,
                managed: false,
                credential: Some(credential),
                request_failures: json!({}),
            });
            Ok(id)
        })
        .await
    }

    pub async fn add_key(&self, body: &Value) -> ServiceResult<Uuid> {
        let supplied = || ServiceError::bad_request("Check the supplied values.");
        let map = body.as_object().ok_or_else(supplied)?;
        const FIELDS: &[&str] = &[
            "provider",
            "key",
            "region",
            "url",
            "model",
            "deployment",
            "accountId",
            "gatewayId",
            "workspaceId",
        ];
        if map.keys().any(|key| !FIELDS.contains(&key.as_str())) {
            return Err(supplied());
        }
        let provider = map
            .get("provider")
            .and_then(Value::as_str)
            .filter(|provider| API_KEY_CONNECTION_PROVIDERS.contains(provider))
            .ok_or_else(supplied)?;
        let key = map
            .get("key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|key| (8..=32_000).contains(&key.chars().count()))
            .ok_or_else(supplied)?;
        if let Some(message) = model_key_error(provider, key) {
            return Err(ServiceError::bad_request(&message));
        }
        let credential = model_key_credential(provider, key, body)?;
        if provider == "anthropic" && key.starts_with("sk-ant-oat") {
            return Err(ServiceError::bad_request(
                "Nod does not use Claude setup tokens. Connect your Claude plan through Claude Code, or paste an Anthropic API key.",
            ));
        }
        let (resolved, definitions) = self
            .acquire_catalog(provider, Some(&credential))
            .await
            .map_err(|error| redact_catalog_error(error, &[key.to_string()]))?;
        self.save_connection(provider, "api_key", resolved, definitions)
            .await
    }

    pub async fn add_endpoint(&self, body: &Value) -> ServiceResult<Uuid> {
        let supplied = || ServiceError::bad_request("Check the supplied values.");
        let map = body.as_object().ok_or_else(supplied)?;
        if map
            .keys()
            .any(|key| !matches!(key.as_str(), "url" | "key" | "provider" | "clearKey"))
        {
            return Err(supplied());
        }
        let provider = match map.get("provider") {
            None => "compatible",
            Some(Value::String(provider)) => provider.as_str(),
            Some(_) => return Err(supplied()),
        };
        if !matches!(provider, "compatible" | "bifrost") {
            return Err(supplied());
        }
        let address = map
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|url| !url.is_empty() && url.chars().count() <= 2000)
            .ok_or_else(supplied)?;
        let Some(url) = endpoint_address(address) else {
            return Err(ServiceError::bad_request(
                "Enter a server address such as http://localhost:11434/v1.",
            ));
        };
        let mut credential = json!({ "type": "endpoint", "url": url });
        // Explicit saved-key removal: `clearKey` must be boolean
        // true when present, and must not accompany a submitted key.
        let clear_key = match map.get("clearKey") {
            None => false,
            Some(Value::Bool(true)) => true,
            Some(_) => return Err(supplied()),
        };
        let submitted_key = match map.get("key") {
            None | Some(Value::Null) => None,
            Some(Value::String(key)) => {
                let key = key.trim();
                (!key.is_empty()).then_some(key)
            }
            Some(_) => return Err(supplied()),
        };
        if clear_key && submitted_key.is_some() {
            return Err(supplied());
        }
        check_model_transport(&url, submitted_key.is_some()).map_err(catalog_error)?;
        // Capture the vault version before discovery so even a change back to
        // the original key invalidates an older result.
        let mut tx = self.begin_model_transaction().await?;
        let (state, versions) = self.read_state(tx.as_mut()).await?;
        let existing = state
            .connections
            .iter()
            .find(|row| same_account(row, provider, "api_key", &credential));
        let previous = connection_version(existing, &versions);
        let mut secrets = vec![url];
        // With `clearKey`, never fall back to the saved key: the
        // credential is stored without a `key` field, which also
        // clears the derived `keyEnding` on the connection row.
        let effective_key = if clear_key {
            None
        } else {
            submitted_key.or_else(|| {
                existing
                    .and_then(|row| row.credential.as_ref())
                    .map(credential_key)
                    .filter(|key| !key.is_empty())
            })
        };
        if let Some(key) = effective_key {
            credential["key"] = json!(key);
            secrets.push(key.to_string());
        }
        tx.commit().await?;
        let (_, definitions) = self
            .acquire_catalog(provider, Some(&credential))
            .await
            .map_err(|error| redact_catalog_error(error, &secrets))?;
        if definitions.is_empty() {
            return Err(ServiceError::bad_request(
                "This server has no models Nod can use. Nod needs models with tool support.",
            ));
        }
        self.save_connection_catalog(
            provider,
            "api_key",
            credential,
            definitions,
            CatalogWrite::SubmittedEndpoint { previous },
        )
        .await
    }

    pub async fn refresh_catalog(&self, id: Uuid) -> ServiceResult<()> {
        let (provider, managed, status) = {
            let cache = self.cache.read().unwrap();
            let row = cache
                .rows
                .iter()
                .find(|row| row.record.id == id)
                .ok_or_else(|| ServiceError::bad_request(CONNECTION_UNAVAILABLE))?;
            (
                row.record.provider.clone(),
                row.record.managed,
                row.record.status.clone(),
            )
        };
        let attempt = async {
            let credential = if managed {
                None
            } else {
                Some(
                    self.read(id)
                        .await?
                        .ok_or_else(|| ServiceError::bad_request(CONNECTION_UNAVAILABLE))?,
                )
            };
            let (resolved, definitions) =
                self.acquire_catalog(&provider, credential.as_ref()).await?;
            self.store_discovered_catalog(id, credential.as_ref(), resolved, definitions)
                .await
        }
        .await;
        // Record a managed connection's check failure so the list
        // shows why (upstream 77fab1db); success clears it. The
        // error still propagates to the caller either way.
        if managed {
            match &attempt {
                Ok(()) => {
                    self.managed_issues.lock().unwrap().remove(&provider);
                }
                Err(error) if status != "connected" => {
                    self.managed_issues
                        .lock()
                        .unwrap()
                        .insert(provider, error.message.clone());
                }
                Err(_) => {}
            }
        }
        attempt
    }

    async fn store_discovered_catalog(
        &self,
        id: Uuid,
        credential_used: Option<&Value>,
        resolved: Value,
        definitions: Vec<ModelDefinition>,
    ) -> ServiceResult<()> {
        self.change(async move |state| {
            let Some(row) = state.connections.iter_mut().find(|row| row.id == id) else {
                return Err(ServiceError::bad_request(CONNECTION_UNAVAILABLE));
            };
            // Account identity is stable across token rotation. Compare the full credential.
            if row.credential.as_ref() != credential_used
                || row.status == "reconnect"
                || self.pending_oauth_refresh(id, credential_used).is_some()
            {
                return Err(catalog_credential_changed());
            }
            row.models = definitions;
            row.status = "connected".to_string();
            row.request_failures = json!({});
            if !resolved.is_null() {
                row.credential = Some(resolved);
            }
            Ok(())
        })
        .await
    }

    /// Azure deployment picker list (upstream GET /api/models/azure).
    pub async fn azure_models(&self) -> ServiceResult<Value> {
        let snapshot = fetch_models_dev().await.map_err(|error| {
            tracing::warn!(%error, "could not load Azure model catalog metadata");
            ServiceError::internal("model catalog snapshot unavailable")
        })?;
        let models: Vec<Value> = snapshot_only_models(Some(&snapshot), "azure")?
            .into_iter()
            .map(|model| {
                json!({
                    "id": model.id,
                    "name": model.name.unwrap_or_else(|| model.id.clone()),
                })
            })
            .collect();
        Ok(json!({ "models": models }))
    }
}

// ---- OAuth sign-in (five routes; 1.18.0 plan §2–§5, §7) ------------------
//
// Port of upstream `server/models.ts` `begin`/`complete`/
// `completeCallback`/`finish`/`signInStatus`/`cancel` plus the
// `ModelAccess.read()` lazy refresh. Provider protocol details
// (authorize URLs, token exchange, JWT verify, Claude CLI parsing)
// live in `nod-providers` (`oauth`/`claude_cli`); this section owns
// the in-memory attempt registry (600s TTL, supersede-cancel,
// serialized starts), the loopback + CLI drivers, credential
// persistence through the existing diff-gated `change()` path, and
// the three-surface error masking of §5. Attempts are memory-only:
// a restart loses them and poll then reports the generic expired
// failure, exactly as upstream.

use nod_providers::oauth::{OAuthError, RefreshError};
use tokio_util::sync::CancellationToken;

const OAUTH_ATTEMPT_TTL: Duration = Duration::from_secs(600);
const OAUTH_START_TIMEOUT: Duration = Duration::from_secs(15);
const OAUTH_LOOPBACK_PREFERRED_PORT: u16 = 1455;
const REFRESH_OAUTH_MARGIN_MS: i64 = 300_000;
const REFRESH_CLAUDE_CHECK_MS: i64 = 600_000;
const LOOPBACK_REQUEST_CAP: usize = 64_000;

const SUPPLIED_VALUES: &str = "Check the supplied values.";
const STOPPED: &str = "Model connections have stopped.";
const EXPIRED_REQUEST: &str = "This sign-in request has expired. Start a new connection.";
const EXPIRED_POLL: &str = "Sign-in expired. Start a new connection.";
const SIGN_IN_FAILED_GENERIC: &str = "Sign-in failed. Start a new connection.";
const CATALOG_SOFT_FAIL_GENERIC: &str =
    "Account connected. Refresh the connection to load its models.";
const CONNECTION_UNAVAILABLE: &str = "This model connection is unavailable.";
const CONNECTION_REMOVED: &str = "This model connection was removed. Start a new connection.";
const CONNECTION_CAP: &str = "Remove an unused model connection before adding another.";
const DESKTOP_ONLY: &str = "Claude plan sign-in is available only in the Nod desktop app, on the computer with Claude Code.";
const CONFIGURE_VAULT: &str =
    "Configure NOD_VAULT_KEY in server settings before saving a connection.";
const VAULT_OPEN_FAIL: &str =
    "Nod cannot open its credential storage. Check your server settings, then try again.";
const CLAUDE_WINDOW: &str = "This sign-in finishes in the Claude Code window.";
const CANNOT_COMPLETE: &str = "This sign-in cannot be completed. Start a new connection.";
const CALLBACK_INVALID: &str = "This sign-in callback is invalid.";
const CHATGPT_DECLINED: &str =
    "OpenAI didn’t approve this connection. Use a ChatGPT Plus or Pro plan, or add an API key.";
const CHATGPT_DIDNT_FINISH: &str = "ChatGPT sign-in didn’t finish. Try again.";
const CHATGPT_CANCELED: &str = "ChatGPT sign-in was canceled.";
const CHATGPT_START_FAIL: &str = "ChatGPT sign-in couldn’t start. Try again.";
const CLAUDE_CANCELED: &str = "Claude sign-in was canceled.";
const CLAUDE_INSTALL_HINT: &str = "Nod could not find Claude Code on this computer. Install it with Anthropic’s installer: `curl -fsSL https://claude.ai/install.sh | bash` on macOS or Linux, or `irm https://claude.ai/install.ps1 | iex` in PowerShell on Windows. Then run `claude auth login` and connect again.";
const NO_MODELS: &str = "This connection has no supported models.";

const CATALOG_CREDENTIAL_CHANGED: &str = "catalog_credential_changed";

fn catalog_credential_changed() -> ServiceError {
    let mut error =
        ServiceError::conflict("This model connection changed during discovery. Try again.");
    error.code = Some(CATALOG_CREDENTIAL_CHANGED.into());
    error
}

fn supplied_values() -> ServiceError {
    ServiceError::bad_request(SUPPLIED_VALUES)
}

fn now_ms() -> i64 {
    (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}

/// Strict-`>` reuse margins (§4.2): equality means refresh is due.
fn oauth_refresh_due(expires_ms: f64, now_ms: i64) -> bool {
    expires_ms <= (now_ms + REFRESH_OAUTH_MARGIN_MS) as f64
}

fn claude_refresh_due(checked_at_ms: Option<i64>, now_ms: i64) -> bool {
    checked_at_ms.is_none_or(|checked| checked <= now_ms - REFRESH_CLAUDE_CHECK_MS)
}

/// Whether an `oauth`/`claude_cli` credential is due for refresh;
/// `Err(())` means the stored credential cannot be parsed.
fn refresh_due(kind: &str, credential: &Value, now_ms: i64) -> Result<bool, ()> {
    match kind {
        "oauth" => nod_providers::oauth::parse_chatgpt_credential(credential)
            .map(|parsed| oauth_refresh_due(parsed.expires, now_ms))
            .map_err(|_| ()),
        _ => nod_providers::claude_cli::parse_claude_cli_credential(credential)
            .map(|parsed| claude_refresh_due(parsed.checked_at_ms, now_ms))
            .map_err(|_| ()),
    }
}

/// `attention()` (upstream `models.ts:309-321`) as a `ServiceError`.
fn attention_error(provider: &str, method: &str, managed: bool, status: &str) -> ServiceError {
    let name = format!("the {} connection", model_source(provider, method));
    let message = if status == "loading" {
        format!("Load the models for {name} in {SETTINGS_MODELS}.")
    } else if managed {
        format!("Refresh {name} in {SETTINGS_MODELS}.")
    } else if method == "api_key" {
        format!("Remove {name} and add it again in {SETTINGS_MODELS}.")
    } else {
        format!("Reconnect {name} in {SETTINGS_MODELS}.")
    };
    let extra = (status == "reconnect")
        .then(|| Box::new(json!({ "failure": { "kind": "authentication" } })));
    ServiceError {
        status: 400,
        message,
        code: None,
        not_run: false,
        extra,
    }
}

fn failure_error(message: &str, kind: &str) -> ServiceError {
    ServiceError {
        status: 400,
        message: message.to_string(),
        code: None,
        not_run: false,
        extra: Some(Box::new(json!({ "failure": { "kind": kind } }))),
    }
}

/// §5 finish mapping: provider `OAuthError` → wire `ServiceError`.
/// Connection/Auth-class outcomes are 400 with the real message;
/// transient outcomes are internal (500-path, poll-masked).
fn oauth_error_service_error(provider: &str, error: OAuthError) -> ServiceError {
    match error {
        OAuthError::Message(message) => ServiceError::bad_request(&message),
        OAuthError::Rejected { code, .. } if provider == "openai" => {
            if code == "invalid_grant" {
                ServiceError::bad_request(CHATGPT_DECLINED)
            } else {
                ServiceError::bad_request(CHATGPT_DIDNT_FINISH)
            }
        }
        OAuthError::Rejected { .. } => ServiceError::internal("OpenRouter sign-in was rejected."),
        OAuthError::Network(message) => ServiceError::internal(&message),
        OAuthError::Cancelled => ServiceError::bad_request(EXPIRED_REQUEST),
        OAuthError::InvalidCallback => ServiceError::internal(CALLBACK_INVALID),
    }
}

/// Poll-facing text (§5): real message for Connection/Auth-class
/// (400-class) errors, the generic mask otherwise.
fn poll_mask(error: &ServiceError) -> String {
    if error.status < 500 {
        error.message.clone()
    } else {
        SIGN_IN_FAILED_GENERIC.to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptStatus {
    Waiting,
    Completing,
    Connected,
    Failed,
}

/// First-writer-wins completion cell: provider drivers settle
/// exactly once; `complete`/`completeCallback`/cancel wait on it.
struct Completion {
    cell: Mutex<Option<Result<(), ServiceError>>>,
    notify: tokio::sync::Notify,
}

impl Completion {
    fn new() -> Self {
        Self {
            cell: Mutex::new(None),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn settle(&self, result: Result<(), ServiceError>) {
        {
            let mut cell = self.cell.lock().unwrap();
            if cell.is_none() {
                *cell = Some(result);
            }
        }
        self.notify.notify_waiters();
    }

    async fn wait(&self) -> Result<(), ServiceError> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Some(result) = self.cell.lock().unwrap().clone() {
                return result;
            }
            notified.await;
        }
    }
}

enum AttemptSecret {
    OpenAi {
        verifier: String,
        nonce: String,
        redirect_uri: String,
        expected: url::Url,
        expected_account_id: Option<String>,
        saved_client_id: Option<String>,
    },
    OpenRouter {
        state: String,
        verifier: String,
        redirect_uri: String,
    },
    Anthropic {
        // Kept with the attempt secret (wiped by `finish()`); the
        // driver carries its own copy for the login spawn.
        #[allow(dead_code)]
        config_dir: Option<String>,
    },
}

struct AttemptInner {
    status: AttemptStatus,
    error: Option<String>,
    secret: Option<AttemptSecret>,
    cancelled: bool,
    connection_id: Option<Uuid>,
    completion_started: bool,
    exchange_tx: Option<tokio::sync::oneshot::Sender<(String, String)>>,
    expiry_task: Option<tokio::task::JoinHandle<()>>,
}

pub struct OAuthAttempt {
    state: String,
    generation: Uuid,
    provider: String,
    token: CancellationToken,
    completion: Completion,
    expires_at: Instant,
    inner: Mutex<AttemptInner>,
}

impl OAuthAttempt {
    fn is_expired(&self) -> bool {
        self.is_expired_at(Instant::now())
    }

    fn is_expired_at(&self, now: Instant) -> bool {
        self.expires_at < now
    }

    fn status(&self) -> AttemptStatus {
        self.inner.lock().unwrap().status
    }

    fn connection_id(&self) -> Option<Uuid> {
        self.inner.lock().unwrap().connection_id
    }

    fn set_connection_id(&self, id: Uuid) {
        self.inner.lock().unwrap().connection_id = Some(id);
    }

    /// Waiting → Completing once; returns false when not waiting.
    fn begin_completing(&self) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if inner.status == AttemptStatus::Waiting {
            inner.status = AttemptStatus::Completing;
            true
        } else {
            false
        }
    }

    fn set_terminal(&self, status: AttemptStatus, error: Option<String>) {
        let mut inner = self.inner.lock().unwrap();
        inner.status = status;
        inner.error = error;
    }

    fn set_catalog_error(&self, error: String) {
        self.inner.lock().unwrap().error = Some(error);
    }

    fn take_secret(&self) -> Option<AttemptSecret> {
        self.inner.lock().unwrap().secret.take()
    }

    fn abort_expiry(&self) {
        if let Some(handle) = self.inner.lock().unwrap().expiry_task.take() {
            handle.abort();
        }
    }

    /// Claims the manual-complete channel (exactly one winner).
    fn claim_exchange(&self) -> Option<tokio::sync::oneshot::Sender<(String, String)>> {
        self.inner.lock().unwrap().exchange_tx.take()
    }

    fn openai_peek(&self) -> Option<(url::Url, Option<String>)> {
        let inner = self.inner.lock().unwrap();
        match &inner.secret {
            Some(AttemptSecret::OpenAi {
                expected,
                saved_client_id,
                ..
            }) => Some((expected.clone(), saved_client_id.clone())),
            _ => None,
        }
    }

    fn openrouter_peek(&self) -> Option<(String, String, String)> {
        let inner = self.inner.lock().unwrap();
        match &inner.secret {
            Some(AttemptSecret::OpenRouter {
                state,
                verifier,
                redirect_uri,
            }) => Some((state.clone(), verifier.clone(), redirect_uri.clone())),
            _ => None,
        }
    }

    fn completion_started(&self) -> bool {
        self.inner.lock().unwrap().completion_started
    }

    fn mark_completion_started(&self) {
        self.inner.lock().unwrap().completion_started = true;
    }

    /// Poll wire view (§2.5): `completing` collapses to `waiting`;
    /// `error` present only when set (catalog soft-fail / failure).
    fn poll_view(&self) -> Value {
        let inner = self.inner.lock().unwrap();
        let status = match inner.status {
            AttemptStatus::Waiting | AttemptStatus::Completing => "waiting",
            AttemptStatus::Connected => "connected",
            AttemptStatus::Failed => "failed",
        };
        let mut out = json!({ "status": status });
        if let Some(error) = &inner.error {
            out["error"] = json!(error);
        }
        out
    }
}

pub struct OAuthAttempts {
    map: Mutex<HashMap<String, Arc<OAuthAttempt>>>,
}

impl OAuthAttempts {
    fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }

    fn register(&self, attempt: Arc<OAuthAttempt>) {
        self.map
            .lock()
            .unwrap()
            .insert(attempt.state.clone(), attempt);
    }

    fn get(&self, state: &str) -> Option<Arc<OAuthAttempt>> {
        self.map.lock().unwrap().get(state).cloned()
    }

    /// Deletes the entry only when it is still the same attempt
    /// generation (upstream object-identity guard).
    fn remove_if_generation(&self, state: &str, generation: Uuid) -> bool {
        let mut map = self.map.lock().unwrap();
        if map.get(state).is_some_and(|a| a.generation == generation) {
            map.remove(state);
            true
        } else {
            false
        }
    }

    fn snapshot_all(&self) -> Vec<Arc<OAuthAttempt>> {
        self.map.lock().unwrap().values().cloned().collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CancelReason {
    ClientCancelled,
    Timeout,
    Superseded,
    CallbackRejected,
    ConnectionRemoved,
    Shutdown,
}

impl CancelReason {
    fn as_str(self) -> &'static str {
        match self {
            CancelReason::ClientCancelled => "client_cancelled",
            CancelReason::Timeout => "timeout",
            CancelReason::Superseded => "superseded",
            CancelReason::CallbackRejected => "callback_rejected",
            CancelReason::ConnectionRemoved => "connection_removed",
            CancelReason::Shutdown => "shutdown",
        }
    }
}

/// Cancel one attempt (§2.5): mark cancelled-once, cancel the
/// token, abort the expiry task, await completion settlement
/// (swallowing its error) when a driver exists, then delete the
/// entry if it is still the same generation. Never holds the
/// registry or attempt lock across the await (deadlock rule:
/// drivers settle through `oauth_finish`, which needs the lock).
async fn cancel_registered(
    registry: &OAuthAttempts,
    attempt: &Arc<OAuthAttempt>,
    reason: CancelReason,
) {
    let (started, expiry) = {
        let mut inner = attempt.inner.lock().unwrap();
        if !inner.cancelled {
            inner.cancelled = true;
            if matches!(
                inner.status,
                AttemptStatus::Waiting | AttemptStatus::Completing
            ) {
                inner.status = AttemptStatus::Failed;
            }
        }
        (inner.completion_started, inner.expiry_task.take())
    };
    attempt.token.cancel();
    if let Some(handle) = expiry {
        handle.abort();
    }
    if started {
        let _ = attempt.completion.wait().await;
    }
    registry.remove_if_generation(&attempt.state, attempt.generation);
    tracing::debug!(provider = %attempt.provider, reason = reason.as_str(), "model sign-in attempt cancelled");
}

/// Begin-time supersede sweep targets (§2.5): expired attempts of
/// any provider, plus — only when the new provider is `openai` or
/// `anthropic` — same-provider waiting/completing attempts.
/// OpenRouter attempts are never superseded; terminal attempts
/// stay pollable until expiry/cancel.
fn supersede_targets(
    new_provider: &str,
    attempts: &[Arc<OAuthAttempt>],
    now: Instant,
) -> Vec<Arc<OAuthAttempt>> {
    let gate = matches!(new_provider, "openai" | "anthropic");
    attempts
        .iter()
        .filter(|attempt| {
            attempt.is_expired_at(now)
                || (gate
                    && attempt.provider == new_provider
                    && (attempt.token.is_cancelled()
                        || matches!(
                            attempt.status(),
                            AttemptStatus::Waiting | AttemptStatus::Completing
                        )))
        })
        .cloned()
        .collect()
}

fn sign_in_csp(nonce: &str) -> String {
    format!(
        "default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    )
}

/// Port of upstream `shared/sign-in-page.ts` (body verbatim).
/// Returns `(nonce, html)` so callers can set the CSP header.
fn sign_in_page(succeeded: bool, provider_label: Option<&str>) -> (String, String) {
    let nonce = Uuid::new_v4().to_string();
    let title = if succeeded {
        "Signed in"
    } else {
        "Sign-in failed"
    };
    let heading = if succeeded {
        format!("{} is connected", provider_label.unwrap_or("Your model"))
    } else {
        "Sign-in didn’t finish".to_string()
    };
    let paragraph = if succeeded {
        "You can close this tab and return to Nod."
    } else {
        "Return to Nod and try connecting again."
    };
    let button = if succeeded {
        r#"<button type="button" id="close">Close page</button>"#
    } else {
        ""
    };
    let script_tail = if succeeded {
        "document.getElementById('close').addEventListener('click', () => window.close()); window.close();"
    } else {
        ""
    };
    let html = format!(
        r##"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title} · Nod</title>
  <style nonce="{nonce}">
    :root {{ color-scheme: light dark; --background: #fdfcfe; --foreground: #211c28; --muted: #6d6273; }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; min-height: 100svh; display: grid; place-items: center; padding: 32px 24px; background: var(--background); color: var(--foreground); font-family: Inter, system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; -webkit-font-smoothing: antialiased; }}
    main {{ width: min(100%, 400px); text-align: center; }}
    .brand {{ display: flex; align-items: center; justify-content: center; gap: 10px; margin-bottom: 40px; font-size: 26px; font-weight: 650; letter-spacing: -1px; }}
    .brand svg {{ width: 36px; height: 36px; }}
    h1 {{ margin: 0 0 12px; font-size: 28px; font-weight: 600; letter-spacing: -.8px; line-height: 1.2; }}
    p {{ margin: 0; color: var(--muted); font-size: 15px; line-height: 1.7; }}
    button {{ margin-top: 24px; border: 0; border-radius: 999px; padding: 12px 20px; background: #ff91ac; color: #191919; font: inherit; cursor: pointer; }}
    button:hover {{ background: #ffd0d9; }}
    button:focus-visible {{ outline: 2px solid currentColor; outline-offset: 4px; }}
    @media (prefers-color-scheme: dark) {{ :root {{ --background: #1e1b21; --foreground: #f5f1f6; --muted: #ada4b6; }} }}
  </style>
</head>
<body>
  <main aria-labelledby="title">
    <div class="brand"><svg viewBox="0 0 32 32" fill="none" aria-hidden="true"><circle cx="16" cy="16" r="10" stroke="currentColor" stroke-width="4"/><circle cx="25" cy="6" r="4" fill="#ff91ac"/></svg><span>Nod</span></div>
    <h1 id="title">{heading}</h1>
    <p>{paragraph}</p>
    {button}
  </main>
  <script nonce="{nonce}">
    try {{ history.replaceState(null, '', location.pathname); }} catch {{}}
    {script_tail}
  </script>
</body>
</html>"##
    );
    (nonce, html)
}

/// R1 body (§2.1): strict `{provider, connectionId?}`.
fn parse_oauth_begin_body(body: &Value) -> ServiceResult<(String, Option<Uuid>)> {
    let map = body.as_object().ok_or_else(supplied_values)?;
    if map
        .keys()
        .any(|key| !matches!(key.as_str(), "provider" | "connectionId"))
    {
        return Err(supplied_values());
    }
    let provider = map
        .get("provider")
        .and_then(Value::as_str)
        .filter(|provider| matches!(*provider, "openai" | "anthropic" | "openrouter"))
        .ok_or_else(supplied_values)?
        .to_string();
    let connection_id = match map.get("connectionId") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .and_then(|text| Uuid::parse_str(text).ok())
                .ok_or_else(supplied_values)?,
        ),
    };
    Ok((provider, connection_id))
}

/// R4 body (§2.1): strict `{url}`, string ≤64000 chars, absolute URL.
fn parse_oauth_complete_body(body: &Value) -> ServiceResult<url::Url> {
    let map = body.as_object().ok_or_else(supplied_values)?;
    if map.len() != 1 {
        return Err(supplied_values());
    }
    let text = map
        .get("url")
        .and_then(Value::as_str)
        .filter(|text| text.chars().count() <= 64_000)
        .ok_or_else(supplied_values)?;
    url::Url::parse(text).map_err(|_| supplied_values())
}

/// R2/R3 attempt shape (§2.1): 32–128 chars of `[A-Za-z0-9_-]`.
fn valid_attempt_shape(attempt: &str) -> bool {
    (32..=128).contains(&attempt.len())
        && attempt
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn new_attempt(
    state: String,
    provider: &str,
    connection_id: Option<Uuid>,
    secret: AttemptSecret,
    exchange_tx: Option<tokio::sync::oneshot::Sender<(String, String)>>,
    completion_started: bool,
) -> Arc<OAuthAttempt> {
    Arc::new(OAuthAttempt {
        state,
        generation: Uuid::new_v4(),
        provider: provider.to_string(),
        token: CancellationToken::new(),
        completion: Completion::new(),
        expires_at: Instant::now() + OAUTH_ATTEMPT_TTL,
        inner: Mutex::new(AttemptInner {
            status: AttemptStatus::Waiting,
            error: None,
            secret: Some(secret),
            cancelled: false,
            connection_id,
            completion_started,
            exchange_tx,
            expiry_task: None,
        }),
    })
}

enum PreparedDriver {
    Loopback {
        listener: tokio::net::TcpListener,
        granted: tokio::sync::oneshot::Receiver<(String, String)>,
    },
    Anthropic {
        command: std::path::PathBuf,
        config_dir: Option<String>,
        shortcut: Option<Value>,
    },
    None,
}

struct PreparedAttempt {
    attempt: Arc<OAuthAttempt>,
    driver: PreparedDriver,
    response: Value,
}

/// Whether reconnecting skips the signed-in shortcut (upstream
/// 280cc451): only a previous `claude_cli` credential counts, so a
/// reconnect always spawns a fresh `claude auth login`.
fn claude_reconnect_skips_shortcut(previous: &Option<Value>) -> bool {
    previous
        .as_ref()
        .is_some_and(|value| value.get("type").and_then(Value::as_str) == Some("claude_cli"))
}

/// Sign-in version gate (upstream `claudeSignIn`): a parseable
/// version below `[2,1,280]` is rejected; an unparseable version
/// slips through. Runs `--version` server-side because the
/// plan's `claude_precheck` signature cannot carry this error.
async fn claude_version_gate(command: &std::path::Path) -> ServiceResult<()> {
    let mut version_command = tokio::process::Command::new(command);
    version_command
        .arg("--version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let output = version_command.output();
    let text = match tokio::time::timeout(Duration::from_secs(8), output).await {
        Ok(Ok(output)) => {
            String::from_utf8_lossy(&output.stdout[..output.stdout.len().min(65_536)]).into_owned()
        }
        _ => return Ok(()),
    };
    if let Some(version) = nod_providers::claude_cli::parse_version_triple(&text)
        && version < [2, 1, 280]
    {
        return Err(ServiceError::bad_request(&format!(
            "Claude Code {}.{}.{} is too old. Run `claude update`, then connect again.",
            version[0], version[1], version[2]
        )));
    }
    Ok(())
}

impl Models {
    fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn attempt_active(&self, attempt: &OAuthAttempt) -> bool {
        !self.is_closed()
            && !attempt.token.is_cancelled()
            && !attempt.is_expired()
            && self
                .oauth_attempts
                .get(&attempt.state)
                .is_some_and(|live| live.generation == attempt.generation)
    }

    /// R1 service path (`begin()`, §2.2 gate order). Starts are
    /// serialized across providers on `oauth_start_lock`.
    pub async fn oauth_begin(
        self: &Arc<Self>,
        provider: &str,
        connection_id: Option<Uuid>,
    ) -> ServiceResult<Value> {
        let _start_guard = self.oauth_start_lock.lock().await;
        if self.is_closed() {
            return Err(ServiceError::bad_request(STOPPED));
        }
        if provider == "anthropic" && !self.desktop {
            return Err(ServiceError::bad_request(DESKTOP_ONLY));
        }
        match &self.keys {
            None => return Err(ServiceError::bad_request(CONFIGURE_VAULT)),
            Some(keys) => {
                if keys.get_key().await.is_err() {
                    return Err(ServiceError::bad_request(VAULT_OPEN_FAIL));
                }
            }
        }
        let snapshot = self.snapshot();
        let mut previous: Option<Value> = None;
        if let Some(cid) = connection_id {
            let row = snapshot.rows.iter().find(|row| {
                row.record.id == cid
                    && row.record.provider == provider
                    && row.record.method != "api_key"
            });
            match row {
                Some(row) => previous = row.record.credential.clone(),
                None => return Err(ServiceError::bad_request(CONNECTION_UNAVAILABLE)),
            }
        }
        let sweep_now = Instant::now();
        for target in supersede_targets(provider, &self.oauth_attempts.snapshot_all(), sweep_now) {
            let reason = if target.is_expired_at(sweep_now) {
                CancelReason::Timeout
            } else {
                CancelReason::Superseded
            };
            cancel_registered(&self.oauth_attempts, &target, reason).await;
        }
        if self.is_closed() {
            return Err(ServiceError::bad_request(STOPPED));
        }
        let host_id = snapshot.host_id;
        let canceled_text = if provider == "anthropic" {
            CLAUDE_CANCELED
        } else {
            CHATGPT_CANCELED
        };
        let prepared = tokio::time::timeout(
            OAUTH_START_TIMEOUT,
            self.oauth_provider_begin(provider, connection_id, previous, host_id),
        )
        .await
        .map_err(|_| ServiceError::bad_request(canceled_text))??;
        self.oauth_attempts.register(prepared.attempt.clone());
        // Per-attempt expiry task (600s → cancel/timeout), mirroring
        // upstream's `timer.unref()` watchdog.
        {
            let registry = self.oauth_attempts.clone();
            let attempt = prepared.attempt.clone();
            let handle = tokio::spawn(async move {
                tokio::time::sleep(OAUTH_ATTEMPT_TTL).await;
                cancel_registered(&registry, &attempt, CancelReason::Timeout).await;
            });
            prepared.attempt.inner.lock().unwrap().expiry_task = Some(handle);
        }
        match prepared.driver {
            PreparedDriver::Loopback { listener, granted } => {
                let models = self.clone();
                let attempt = prepared.attempt.clone();
                let oauth = self.oauth.clone();
                tokio::spawn(async move {
                    openai_loopback_driver(models, attempt, listener, granted, oauth).await;
                });
            }
            PreparedDriver::Anthropic {
                command,
                config_dir,
                shortcut,
            } => {
                let models = self.clone();
                let attempt = prepared.attempt.clone();
                tokio::spawn(async move {
                    anthropic_driver(models, attempt, command, config_dir, shortcut).await;
                });
            }
            PreparedDriver::None => {}
        }
        Ok(prepared.response)
    }

    async fn oauth_provider_begin(
        &self,
        provider: &str,
        connection_id: Option<Uuid>,
        previous: Option<Value>,
        host_id: Uuid,
    ) -> ServiceResult<PreparedAttempt> {
        match provider {
            "openai" => {
                let listener = match tokio::net::TcpListener::bind((
                    "127.0.0.1",
                    OAUTH_LOOPBACK_PREFERRED_PORT,
                ))
                .await
                {
                    Ok(listener) => listener,
                    Err(_) => tokio::net::TcpListener::bind(("127.0.0.1", 0u16))
                        .await
                        .map_err(|_| ServiceError::bad_request(CHATGPT_START_FAIL))?,
                };
                let bound_port = listener
                    .local_addr()
                    .map_err(|_| ServiceError::bad_request(CHATGPT_START_FAIL))?
                    .port();
                let expected =
                    url::Url::parse(&format!("http://127.0.0.1:{bound_port}/auth/callback"))
                        .map_err(|_| ServiceError::bad_request(CHATGPT_START_FAIL))?;
                let saved_client_id = previous
                    .as_ref()
                    .and_then(|value| value.get("clientId"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let expected_account_id = previous
                    .as_ref()
                    .and_then(|value| value.get("accountId"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let saved = previous
                    .as_ref()
                    .and_then(|value| nod_providers::oauth::parse_chatgpt_credential(value).ok());
                let params = nod_providers::oauth::OpenAiBeginParams {
                    redirect_uri: expected.to_string(),
                    host_id,
                    saved,
                };
                let begin = self.oauth.openai_authorize_url(&params);
                let (tx, granted) = tokio::sync::oneshot::channel();
                let attempt = new_attempt(
                    begin.state.clone(),
                    "openai",
                    connection_id,
                    AttemptSecret::OpenAi {
                        verifier: begin.verifier,
                        nonce: begin.nonce,
                        redirect_uri: begin.redirect_uri,
                        expected,
                        expected_account_id,
                        saved_client_id,
                    },
                    Some(tx),
                    true,
                );
                Ok(PreparedAttempt {
                    attempt,
                    driver: PreparedDriver::Loopback { listener, granted },
                    response: json!({ "attempt": begin.state, "url": begin.url }),
                })
            }
            "anthropic" => {
                let Some(command) = nod_providers::claude_cli::resolve_claude_cli() else {
                    return Err(ServiceError::bad_request(CLAUDE_INSTALL_HINT));
                };
                claude_version_gate(&command).await?;
                let config_dir = previous
                    .as_ref()
                    .and_then(|value| value.get("configDir"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                // Reconnecting an existing Claude plan always runs a
                // fresh login (upstream 280cc451): the signed-in
                // shortcut would keep an expired login alive.
                let shortcut = if claude_reconnect_skips_shortcut(&previous) {
                    None
                } else {
                    nod_providers::claude_cli::claude_precheck(&command, config_dir.as_deref())
                        .await
                };
                let state = nod_providers::claude_cli::mint_claude_state();
                let attempt = new_attempt(
                    state.clone(),
                    "anthropic",
                    connection_id,
                    AttemptSecret::Anthropic {
                        config_dir: config_dir.clone(),
                    },
                    None,
                    true,
                );
                Ok(PreparedAttempt {
                    attempt,
                    driver: PreparedDriver::Anthropic {
                        command,
                        config_dir,
                        shortcut,
                    },
                    // No `url` key for anthropic (C6).
                    response: json!({ "attempt": state }),
                })
            }
            "openrouter" => {
                let callback_url = format!(
                    "{}/api/models/oauth/callback",
                    self.origin.trim_end_matches('/')
                );
                let begin = self.oauth.openrouter_authorize_url(&callback_url);
                let attempt = new_attempt(
                    begin.state.clone(),
                    "openrouter",
                    connection_id,
                    AttemptSecret::OpenRouter {
                        state: begin.state.clone(),
                        verifier: begin.verifier,
                        redirect_uri: callback_url,
                    },
                    None,
                    false,
                );
                Ok(PreparedAttempt {
                    attempt,
                    driver: PreparedDriver::None,
                    response: json!({ "attempt": begin.state, "url": begin.url }),
                })
            }
            _ => Err(supplied_values()),
        }
    }

    /// R2 poll (§2.5): missing/expired/closed attempts are
    /// indistinguishable from never-existed ones.
    pub async fn oauth_status(&self, attempt_id: &str) -> ServiceResult<Value> {
        let dead = || json!({ "status": "failed", "error": EXPIRED_POLL });
        if self.is_closed() {
            return Ok(dead());
        }
        match self.oauth_attempts.get(attempt_id) {
            Some(attempt) if !attempt.is_expired() => Ok(attempt.poll_view()),
            _ => Ok(dead()),
        }
    }

    /// R3 cancel (§2.5): idempotent; unknown attempts are a no-op.
    pub async fn oauth_cancel(&self, attempt_id: &str) -> ServiceResult<()> {
        if let Some(attempt) = self.oauth_attempts.get(attempt_id) {
            cancel_registered(
                &self.oauth_attempts,
                &attempt,
                CancelReason::ClientCancelled,
            )
            .await;
        }
        Ok(())
    }

    async fn cancel_attempt_state(&self, state: &str, reason: CancelReason) {
        if let Some(attempt) = self.oauth_attempts.get(state) {
            cancel_registered(&self.oauth_attempts, &attempt, reason).await;
        }
    }

    /// Service `close()`: mark closed, wait out any in-flight
    /// begin (start lock), then cancel every attempt (`shutdown`).
    pub async fn close(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        let _start_guard = self.oauth_start_lock.lock().await;
        for attempt in self.oauth_attempts.snapshot_all() {
            cancel_registered(&self.oauth_attempts, &attempt, CancelReason::Shutdown).await;
        }
    }

    fn expired_request() -> ServiceError {
        ServiceError::bad_request(EXPIRED_REQUEST)
    }

    /// R4 `complete()` (§2.4). Returns the settled outcome error
    /// unmasked (§5: Connection-class 400 real, other ≥500).
    pub async fn oauth_complete(self: &Arc<Self>, url: &url::Url) -> ServiceResult<()> {
        let state = url
            .query_pairs()
            .find(|(key, _)| key == "state")
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default();
        let Some(attempt) = self.oauth_attempts.get(&state) else {
            return Err(Self::expired_request());
        };
        if attempt.status() != AttemptStatus::Waiting
            || attempt.is_expired()
            || self.is_closed()
            || attempt.token.is_cancelled()
        {
            return Err(Self::expired_request());
        }
        attempt.begin_completing();
        match attempt.provider.as_str() {
            "anthropic" => Err(ServiceError::bad_request(CLAUDE_WINDOW)),
            "openai" => {
                let Some((expected, saved_client_id)) = attempt.openai_peek() else {
                    self.cancel_attempt_state(&attempt.state, CancelReason::CallbackRejected)
                        .await;
                    return Err(ServiceError::bad_request(CANNOT_COMPLETE));
                };
                let validated = nod_providers::oauth::validate_openai_callback(
                    url,
                    &expected,
                    &attempt.state,
                    saved_client_id.as_deref(),
                );
                let (code, client_id) = match validated {
                    Ok(pair) => pair,
                    Err(OAuthError::Message(message)) => {
                        // User-declined callback: upstream rethrows
                        // the canceled ModelAuthError after cancel.
                        self.cancel_attempt_state(&attempt.state, CancelReason::CallbackRejected)
                            .await;
                        return Err(ServiceError::bad_request(&message));
                    }
                    Err(_) => {
                        self.cancel_attempt_state(&attempt.state, CancelReason::CallbackRejected)
                            .await;
                        return Err(ServiceError::bad_request(CALLBACK_INVALID));
                    }
                };
                let claimed = match attempt.claim_exchange() {
                    Some(tx) => tx.send((code, client_id)).is_ok(),
                    None => false,
                };
                if claimed {
                    attempt.completion.wait().await
                } else {
                    self.cancel_attempt_state(&attempt.state, CancelReason::CallbackRejected)
                        .await;
                    Err(ServiceError::bad_request(CANNOT_COMPLETE))
                }
            }
            "openrouter" => {
                let Some((state_text, verifier, redirect_uri)) = attempt.openrouter_peek() else {
                    return Err(Self::expired_request());
                };
                let secret = nod_providers::oauth::OpenRouterSecret {
                    state: state_text,
                    verifier,
                    redirect_uri,
                };
                attempt.mark_completion_started();
                let result = match nod_providers::oauth::validate_openrouter_callback(url, &secret)
                {
                    Ok(code) => self.oauth.openrouter_exchange(&code, &secret).await,
                    Err(error) => Err(error),
                };
                self.oauth_finish(&attempt, result).await;
                attempt.completion.wait().await
            }
            _ => Err(Self::expired_request()),
        }
    }

    /// R5 `completeCallback()` (§2.4): a refreshed browser callback
    /// re-awaits the existing outcome instead of re-entering
    /// `complete()`. Returns the provider id on success (drives the
    /// page label); errors are swallowed by the handler into the
    /// failure page.
    pub async fn oauth_complete_callback(
        self: &Arc<Self>,
        url: &url::Url,
    ) -> Result<Option<String>, ServiceError> {
        let state = url
            .query_pairs()
            .find(|(key, _)| key == "state")
            .map(|(_, value)| value.into_owned())
            .unwrap_or_default();
        let existing = self.oauth_attempts.get(&state);
        if let Some(attempt) = &existing
            && attempt.completion_started()
            && attempt.status() != AttemptStatus::Waiting
            && !self.is_closed()
            && !attempt.is_expired()
        {
            return attempt
                .completion
                .wait()
                .await
                .map(|()| Some(attempt.provider.clone()));
        }
        self.oauth_complete(url)
            .await
            .map(|()| existing.map(|attempt| attempt.provider.clone()))
    }

    /// The exchange and its write run in an owned task so stopping a turn
    /// cannot strand a refresh token that the provider already consumed.
    pub async fn read(&self, id: Uuid) -> ServiceResult<Option<Value>> {
        let models = self.clone();
        tokio::spawn(async move {
            let result = models.read_and_refresh(id).await;
            if let Err(error) = &result
                && error.status >= 500
            {
                tracing::warn!(connection_id = %id, status = error.status, "model credential read failed");
            }
            result
        })
        .await
        .map_err(|error| {
            tracing::error!(connection_id = %id, panicked = error.is_panic(), "model credential read task failed");
            ServiceError::internal("The model credential could not be read.")
        })?
    }

    async fn read_and_refresh(&self, id: Uuid) -> ServiceResult<Option<Value>> {
        // The exchange runs outside any model transaction, serialized
        // per connection, and a rotated credential is committed to
        // the vault in its own minimal transaction immediately after
        // the exchange — before any other state work — narrowing
        // the loss window after the provider consumed the
        // single-use refresh token to that one commit. A crash
        // inside that window still loses the replacement (the
        // vault commit is the first durable record; nothing is
        // written before the exchange) and surfaces as a forced
        // reconnect. A transient commit failure
        // keeps the replacement in `pending_oauth_refreshes` for
        // retry without re-exchanging the consumed original.
        let refresh_lock = self.refresh_lock(id);
        let mut refresh_guard: Option<tokio::sync::MutexGuard<'_, ()>> = None;
        for _ in 0..2 {
            let Some(row) = self.short_read_connection(id).await? else {
                return Ok(None);
            };
            if let Some(pending) = self.pending_oauth_refresh(id, row.credential.as_ref()) {
                let value = self.settle_pending_refresh(id, &pending).await?;
                // Re-read after settling: the persist may have
                // cleared a racing peer's `reconnect` status, and
                // the pre-settle snapshot would wrongly fail this
                // read on the stale status.
                let fresh = self.short_read_connection(id).await?;
                let status = fresh
                    .as_ref()
                    .map_or_else(|| row.status.clone(), |fresh| fresh.status.clone());
                return if status == "reconnect" {
                    let (provider, method, managed) = fresh.as_ref().map_or_else(
                        || (row.provider.clone(), row.method.clone(), row.managed),
                        |fresh| (fresh.provider.clone(), fresh.method.clone(), fresh.managed),
                    );
                    Err(attention_error(&provider, &method, managed, &status))
                } else {
                    Ok(value)
                };
            }
            let Some(current) = row.credential.clone() else {
                return if row.status == "reconnect" {
                    Err(attention_error(
                        &row.provider,
                        &row.method,
                        row.managed,
                        &row.status,
                    ))
                } else {
                    Ok(None)
                };
            };
            let kind = current.get("type").and_then(Value::as_str).unwrap_or("");
            if kind != "oauth" && kind != "claude_cli" {
                if row.status == "reconnect" {
                    return Err(attention_error(
                        &row.provider,
                        &row.method,
                        row.managed,
                        &row.status,
                    ));
                }
                return Ok(Some(current));
            }
            if row.status == "reconnect"
                && matches!(refresh_due(kind, &current, now_ms()), Ok(false))
            {
                // Self-heal a stuck `reconnect` status: the
                // stored credential is an OAuth credential that
                // is not due for refresh, so it was persisted
                // after the status was marked (a racing peer's
                // successful refresh). Clearing the status makes
                // this and later reads honor the live credential
                // instead of failing forever. A due credential
                // falls through to the exchange below.
                if let Err(error) = self.clear_reconnect_status(id).await {
                    tracing::warn!(
                        connection_id = %id,
                        status = error.status,
                        "clearing stale reconnect status on credential read failed"
                    );
                }
                return Ok(Some(current));
            }
            let due = match refresh_due(kind, &current, now_ms()) {
                Ok(due) => due,
                Err(()) => {
                    let (marked, value) = self.mark_reconnect_if_unchanged(id, &current).await?;
                    return if marked {
                        Err(attention_error(
                            &row.provider,
                            &row.method,
                            row.managed,
                            "reconnect",
                        ))
                    } else {
                        Ok(value)
                    };
                }
            };
            if !due {
                return Ok(Some(current));
            }
            if refresh_guard.is_none() {
                // Singleflight: peers wait here, then re-read and
                // reuse the winner's persisted replacement instead
                // of exchanging the consumed token again.
                refresh_guard = Some(refresh_lock.lock().await);
                continue;
            }
            let refreshed = if kind == "oauth" {
                self.oauth.openai_refresh(&current).await
            } else {
                nod_providers::claude_cli::claude_refresh(&current).await
            };
            return match refreshed {
                Ok(next) => {
                    if next == current {
                        Ok(Some(next))
                    } else {
                        let pending = Arc::new(PendingOAuthRefresh {
                            original: current,
                            replacement: next,
                        });
                        self.pending_oauth_refreshes
                            .lock()
                            .unwrap()
                            .insert(id, Arc::clone(&pending));
                        self.settle_pending_refresh(id, &pending).await
                    }
                }
                Err(RefreshError::Reconnect(message)) => {
                    tracing::debug!(connection_id = %id, error = %message, "model credential needs reconnect");
                    let (marked, value) = self.mark_reconnect_if_unchanged(id, &current).await?;
                    if marked {
                        Err(attention_error(
                            &row.provider,
                            &row.method,
                            row.managed,
                            "reconnect",
                        ))
                    } else {
                        Ok(value)
                    }
                }
                Err(RefreshError::Unavailable(message)) => {
                    Err(failure_error(&message, "unavailable"))
                }
            };
        }
        Err(ServiceError::internal(
            "The model credential could not be read.",
        ))
    }

    /// Credential persistence step of `finish()` (§2.3 step 3):
    /// replace-by-id / same-account update in place at `loading`
    /// (models and request failures kept), else insert with the
    /// 80-connection cap. `change()` seals via diff-gated
    /// `grant_put_on`.
    async fn persist_oauth_credential(
        &self,
        provider: &str,
        method: &str,
        credential: Value,
        connection_id: Option<Uuid>,
    ) -> ServiceResult<Uuid> {
        let label = connection_label(provider, method, &credential);
        let provider_owned = provider.to_string();
        let method_owned = method.to_string();
        self.change(async move |state| {
            let existing = match connection_id {
                Some(cid) => {
                    let row = state.connections.iter_mut().find(|row| row.id == cid);
                    match row {
                        Some(row) => Some(row),
                        None => {
                            return Err(ServiceError::bad_request(CONNECTION_REMOVED));
                        }
                    }
                }
                None => state
                    .connections
                    .iter_mut()
                    .find(|row| same_account(row, &provider_owned, &method_owned, &credential)),
            };
            if let Some(row) = existing {
                row.credential = Some(credential);
                row.label = label;
                row.status = "loading".to_string();
                return Ok(row.id);
            }
            if state.connections.len() >= 80 {
                return Err(ServiceError::bad_request(CONNECTION_CAP));
            }
            let id = Uuid::new_v4();
            state.connections.push(ModelRecord {
                id,
                provider: provider_owned,
                method: method_owned,
                label,
                status: "loading".to_string(),
                models: Vec::new(),
                managed: false,
                credential: Some(credential),
                request_failures: json!({}),
            });
            Ok(id)
        })
        .await
    }

    /// Picker filter for `claude_cli` definitions (plan G7): keeps
    /// definitions the Claude CLI picker offers (by `value` or
    /// `resolvedModel` alias); an absent/empty picker result, or
    /// one matching nothing locally, keeps every definition —
    /// exactly `filter_claude_picker_models` semantics, so a
    /// missing binary never narrows the catalog.
    fn picker_filtered_definitions(
        definitions: Vec<ModelDefinition>,
        picked: Option<&[nod_providers::ClaudePickerModel]>,
    ) -> Vec<ModelDefinition> {
        let ids: Vec<String> = definitions.iter().map(|d| d.id().to_string()).collect();
        let kept = nod_providers::filter_claude_picker_models(&ids, picked);
        definitions
            .into_iter()
            .filter(|d| kept.iter().any(|id| id == d.id()))
            .collect()
    }

    /// Catalog step of `finish()` (§2.3 step 5): sets models +
    /// `connected` + cleared failures. `claude_cli` credentials
    /// use models.dev definitions filtered through the Claude
    /// picker when the CLI is present (plan G7; no live Anthropic
    /// API call, picker failures stay soft); other credentials go
    /// through the existing live acquisition.
    async fn oauth_update_catalog(
        &self,
        id: Uuid,
        provider: &str,
        credential: &Value,
    ) -> ServiceResult<()> {
        let (saved_credential, definitions) = if credential.get("type").and_then(Value::as_str)
            == Some("claude_cli")
        {
            let snapshot = fetch_models_dev().await.map_err(catalog_error)?;
            let locals = self.models_dev_only(provider, Some(&snapshot))?;
            let config_dir = nod_providers::claude_cli::claude_config_dir_from(credential);
            let picked = match nod_providers::claude_cli::resolve_claude_cli() {
                Some(command) => {
                    nod_providers::claude_picker_models(&command, config_dir.as_deref()).await
                }
                None => None,
            };
            (
                credential.clone(),
                Self::picker_filtered_definitions(locals, picked.as_deref()),
            )
        } else {
            let (resolved, definitions) = self.acquire_catalog(provider, Some(credential)).await?;
            let saved = if resolved.is_null() {
                credential.clone()
            } else {
                resolved
            };
            (saved, definitions)
        };
        if definitions.is_empty() {
            return Err(ServiceError::bad_request(NO_MODELS));
        }
        self.store_discovered_catalog(id, Some(credential), saved_credential, definitions)
            .await
    }

    /// Persist the credential before discovery. Discovery errors are soft
    /// unless another operation superseded the credential in the meantime.
    async fn oauth_finish(
        self: &Arc<Self>,
        attempt: &Arc<OAuthAttempt>,
        result: Result<Value, OAuthError>,
    ) {
        let outcome: Result<(), ServiceError> = async {
            let credential =
                result.map_err(|error| oauth_error_service_error(&attempt.provider, error))?;
            if !self.attempt_active(attempt) {
                return Err(Self::expired_request());
            }
            attempt.begin_completing();
            let method = if attempt.provider == "openrouter" {
                "oauth"
            } else {
                "subscription"
            };
            let secrets: Vec<String> = ["access", "refresh", "idToken", "key"]
                .iter()
                .filter_map(|field| credential.get(*field).and_then(Value::as_str))
                .filter(|secret| secret.len() >= 4)
                .map(str::to_string)
                .collect();
            let id = self
                .persist_oauth_credential(
                    &attempt.provider,
                    method,
                    credential.clone(),
                    attempt.connection_id(),
                )
                .await?;
            attempt.set_connection_id(id);
            if !self.attempt_active(attempt) {
                return Err(Self::expired_request());
            }
            match self
                .oauth_update_catalog(id, &attempt.provider, &credential)
                .await
            {
                Ok(()) => {}
                Err(error) if error.code.as_deref() == Some(CATALOG_CREDENTIAL_CHANGED) => {
                    return Err(error);
                }
                Err(error) => {
                    if !self.attempt_active(attempt) {
                        return Err(Self::expired_request());
                    }
                    let poll_error = if error.status < 500 {
                        redact_catalog_error(error, &secrets).message
                    } else {
                        CATALOG_SOFT_FAIL_GENERIC.to_string()
                    };
                    attempt.set_catalog_error(poll_error);
                }
            }
            if !self.attempt_active(attempt) {
                return Err(Self::expired_request());
            }
            Ok(())
        }
        .await;
        match &outcome {
            Ok(()) => {
                let catalog_error = attempt.inner.lock().unwrap().error.clone();
                attempt.set_terminal(AttemptStatus::Connected, catalog_error);
            }
            Err(error) => {
                attempt.set_terminal(AttemptStatus::Failed, Some(poll_mask(error)));
            }
        }
        let _ = attempt.take_secret();
        attempt.abort_expiry();
        attempt.completion.settle(outcome);
    }
}

/// Anthropic login driver: the precheck shortcut settles
/// immediately; otherwise the provider login helper spawns
/// `claude auth login`, drains output, kills the child on token
/// cancel, and re-reads auth status into a credential.
async fn anthropic_driver(
    models: Arc<Models>,
    attempt: Arc<OAuthAttempt>,
    command: std::path::PathBuf,
    config_dir: Option<String>,
    shortcut: Option<Value>,
) {
    if let Some(credential) = shortcut {
        models.oauth_finish(&attempt, Ok(credential)).await;
        return;
    }
    let result =
        nod_providers::claude_cli::claude_login(&command, config_dir.as_deref(), &attempt.token)
            .await;
    models.oauth_finish(&attempt, result).await;
}

async fn respond_sign_in(
    stream: &mut tokio::net::TcpStream,
    status: u16,
    succeeded: bool,
    label: Option<&str>,
) {
    use tokio::io::AsyncWriteExt;
    let (nonce, html) = sign_in_page(succeeded, label);
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        _ => "Not Found",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/html; charset=utf-8\r\nCache-Control: no-store\r\nReferrer-Policy: no-referrer\r\nContent-Security-Policy: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        sign_in_csp(&nonce),
        html.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(html.as_bytes()).await;
    let _ = stream.shutdown().await;
}

/// Reads until the header terminator (64_000-byte cap, §3.5/V9).
async fn read_request_head(stream: &mut tokio::net::TcpStream) -> Option<String> {
    use tokio::io::AsyncReadExt;
    let reading = async {
        let mut buffer: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    buffer.extend_from_slice(&chunk[..read]);
                    if buffer.windows(4).any(|window| window == b"\r\n\r\n")
                        || buffer.len() >= LOOPBACK_REQUEST_CAP
                    {
                        break;
                    }
                }
            }
        }
        buffer
    };
    let buffer = tokio::time::timeout(Duration::from_secs(10), reading)
        .await
        .ok()?;
    if buffer.is_empty() {
        return None;
    }
    Some(String::from_utf8_lossy(&buffer).into_owned())
}

fn request_url(expected: &url::Url, target: &str) -> Option<url::Url> {
    if let Ok(url) = url::Url::parse(target) {
        return Some(url);
    }
    url::Url::parse(&format!(
        "{}{}",
        expected.origin().ascii_serialization(),
        target
    ))
    .ok()
}

/// Runs the token exchange for a claimed grant, then finishes.
async fn openai_exchange_and_finish(
    models: &Arc<Models>,
    attempt: &Arc<OAuthAttempt>,
    oauth: &nod_providers::ModelOAuth,
    code: String,
    client_id: String,
) -> Result<(), ServiceError> {
    let secret = attempt.take_secret();
    let Some(AttemptSecret::OpenAi {
        verifier,
        nonce,
        redirect_uri,
        expected_account_id,
        ..
    }) = secret
    else {
        models
            .oauth_finish(attempt, Err(OAuthError::Cancelled))
            .await;
        return Err(Models::expired_request());
    };
    let exchange = nod_providers::oauth::OpenAiExchange {
        code,
        client_id,
        verifier,
        nonce,
        redirect_uri,
        expected_account_id,
    };
    let result = tokio::select! {
        biased;
        _ = attempt.token.cancelled() => Err(OAuthError::Cancelled),
        exchanged = oauth.openai_exchange(&exchange, &attempt.token) => exchanged,
    };
    models.oauth_finish(attempt, result).await;
    attempt.completion.wait().await
}

/// OpenAI loopback driver (§3.5): owns the listener until the
/// exchange settles or the attempt token fires. Non-callback
/// requests get the 404 page and the listener survives (V9); a
/// validation failure cancels the attempt (callback-rejected).
async fn openai_loopback_driver(
    models: Arc<Models>,
    attempt: Arc<OAuthAttempt>,
    listener: tokio::net::TcpListener,
    mut granted: tokio::sync::oneshot::Receiver<(String, String)>,
    oauth: nod_providers::ModelOAuth,
) {
    let expected = match attempt.openai_peek() {
        Some((expected, _)) => expected,
        None => {
            models
                .oauth_finish(&attempt, Err(OAuthError::Cancelled))
                .await;
            return;
        }
    };
    let saved_client_id = attempt.openai_peek().and_then(|(_, saved)| saved);
    loop {
        tokio::select! {
            biased;
            _ = attempt.token.cancelled() => {
                models.oauth_finish(&attempt, Err(OAuthError::Cancelled)).await;
                return;
            }
            grant = &mut granted => {
                match grant {
                    Ok((code, client_id)) => {
                        let _ = openai_exchange_and_finish(
                            &models, &attempt, &oauth, code, client_id,
                        ).await;
                    }
                    Err(_) => {
                        models.oauth_finish(&attempt, Err(OAuthError::Cancelled)).await;
                    }
                }
                return;
            }
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else { continue };
                let Some(head) = read_request_head(&mut stream).await else { continue };
                let mut parts = head.split_whitespace();
                let method = parts.next().unwrap_or("");
                let target = parts.next().unwrap_or("/");
                let Some(callback) = request_url(&expected, target) else {
                    respond_sign_in(&mut stream, 404, false, Some("ChatGPT")).await;
                    continue;
                };
                if method != "GET" || callback.path() != expected.path() {
                    respond_sign_in(&mut stream, 404, false, Some("ChatGPT")).await;
                    continue;
                }
                let validated = nod_providers::oauth::validate_openai_callback(
                    &callback,
                    &expected,
                    &attempt.state,
                    saved_client_id.as_deref(),
                );
                let (code, client_id) = match validated {
                    Ok(pair) => pair,
                    Err(error) => {
                        models.oauth_finish(&attempt, Err(error)).await;
                        respond_sign_in(&mut stream, 400, false, Some("ChatGPT")).await;
                        models.cancel_attempt_state(&attempt.state, CancelReason::CallbackRejected).await;
                        return;
                    }
                };
                // First claim wins: a manual complete that already
                // claimed the channel owns the exchange via `granted`.
                if attempt.claim_exchange().is_none() {
                    respond_sign_in(&mut stream, 400, false, Some("ChatGPT")).await;
                    continue;
                }
                let outcome = openai_exchange_and_finish(
                    &models, &attempt, &oauth, code, client_id,
                ).await;
                let succeeded = outcome.is_ok();
                respond_sign_in(
                    &mut stream,
                    if succeeded { 200 } else { 400 },
                    succeeded,
                    Some("ChatGPT"),
                ).await;
                return;
            }
        }
    }
}

// ---- HTTP routes ----------------------------------------------------------

use axum::extract::{Path, State};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};

fn svc(state: &crate::AppState) -> Result<Arc<Models>, crate::ApiError> {
    state.models.clone().ok_or_else(|| {
        crate::ApiError::new(
            crate::status_code(503),
            "database not configured: set DATABASE_URL (see docker-compose.yaml)",
        )
    })
}

async fn view_handler(
    State(state): State<crate::AppState>,
) -> Result<Json<Value>, crate::ApiError> {
    Ok(Json(svc(&state)?.view().await?))
}

async fn select_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    service.select(&body).await?;
    Ok(Json(service.view().await?))
}

async fn backups_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let map = body
        .as_object()
        .ok_or_else(|| ServiceError::bad_request("Invalid model backups."))?;
    if map.keys().any(|key| key != "backups") || !map.contains_key("backups") {
        return Err(ServiceError::bad_request("Invalid model backups.").into());
    }
    service.set_backups(&map["backups"]).await?;
    Ok(Json(service.view().await?))
}

async fn routes_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let map = body
        .as_object()
        .ok_or_else(|| ServiceError::bad_request("Invalid model route."))?;
    if map.keys().any(|key| key != "lane" && key != "route")
        || !map.contains_key("lane")
        || !map.contains_key("route")
    {
        return Err(ServiceError::bad_request("Invalid model route.").into());
    }
    let lane = map["lane"]
        .as_str()
        .ok_or_else(|| ServiceError::bad_request("Invalid model route."))?;
    service.set_route(lane, &map["route"]).await?;
    Ok(Json(service.view().await?))
}

async fn delete_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = Uuid::parse_str(&raw_id).map_err(|_| ServiceError::bad_request("Invalid id."))?;
    service.remove(id).await?;
    Ok(Json(service.view().await?))
}

async fn oauth_begin_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let (provider, connection_id) = parse_oauth_begin_body(&body)?;
    Ok(Json(service.oauth_begin(&provider, connection_id).await?))
}

async fn oauth_status_handler(
    State(state): State<crate::AppState>,
    Path(attempt): Path<String>,
) -> Result<(axum::http::HeaderMap, Json<Value>), crate::ApiError> {
    if !valid_attempt_shape(&attempt) {
        return Err(supplied_values().into());
    }
    let service = svc(&state)?;
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok((headers, Json(service.oauth_status(&attempt).await?)))
}

async fn oauth_cancel_handler(
    State(state): State<crate::AppState>,
    Path(attempt): Path<String>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    if !valid_attempt_shape(&attempt) {
        return Err(supplied_values().into());
    }
    let service = svc(&state)?;
    service.oauth_cancel(&attempt).await?;
    Ok(Json(service.view().await?))
}

async fn oauth_complete_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let url = parse_oauth_complete_body(&body)?;
    service.oauth_complete(&url).await?;
    Ok(Json(service.view().await?))
}

fn sign_in_html_response(succeeded: bool, label: Option<&str>) -> axum::response::Response {
    let (nonce, html) = sign_in_page(succeeded, label);
    let status = if succeeded {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::BAD_REQUEST
    };
    axum::response::Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(axum::http::header::CACHE_CONTROL, "no-store")
        .header(axum::http::header::REFERRER_POLICY, "no-referrer")
        .header(
            axum::http::header::HeaderName::from_static("content-security-policy"),
            sign_in_csp(&nonce),
        )
        .body(axum::body::Body::from(html))
        .unwrap_or_else(|_| axum::response::Response::new(axum::body::Body::empty()))
}

/// R5 callback: builds the callback `Url` from the service origin
/// plus path + raw query (upstream row: `new URL(request.url,
/// options.origin)`) and always answers the HTML sign-in page —
/// 200 on success with the provider label, generic 400 otherwise.
async fn oauth_callback_handler(
    State(state): State<crate::AppState>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> axum::response::Response {
    let failure = || sign_in_html_response(false, None);
    let Ok(service) = svc(&state) else {
        return failure();
    };
    let target = format!(
        "{}/api/models/oauth/callback{}",
        service.origin.trim_end_matches('/'),
        query
            .as_deref()
            .map(|raw| format!("?{raw}"))
            .unwrap_or_default()
    );
    let Ok(url) = url::Url::parse(&target) else {
        return failure();
    };
    match service.oauth_complete_callback(&url).await {
        Ok(Some(provider)) if provider == "openai" => sign_in_html_response(true, Some("ChatGPT")),
        Ok(_) => sign_in_html_response(true, Some("OpenRouter")),
        Err(_) => failure(),
    }
}

async fn keys_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    service.add_key(&body).await?;
    Ok(Json(service.view().await?))
}

async fn endpoints_handler(
    State(state): State<crate::AppState>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    service.add_endpoint(&body).await?;
    Ok(Json(service.view().await?))
}

async fn azure_handler(
    State(state): State<crate::AppState>,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    Ok(Json(service.azure_models().await?))
}

async fn refresh_handler(
    State(state): State<crate::AppState>,
    Path(raw_id): Path<String>,
    _: crate::EmptyOrEmptyObject,
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ServiceError::bad_request("Check the supplied values."))?;
    service.refresh_catalog(id).await?;
    Ok(Json(service.view().await?))
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/models", get(view_handler))
        .route("/api/models/selection", put(select_handler))
        .route("/api/models/backups", put(backups_handler))
        .route("/api/models/routes", put(routes_handler))
        .route("/api/models/connections/{id}", delete(delete_handler))
        .route("/api/models/keys", post(keys_handler))
        .route("/api/models/endpoints", post(endpoints_handler))
        .route("/api/models/azure", get(azure_handler))
        .route("/api/models/oauth", post(oauth_begin_handler))
        .route(
            "/api/models/oauth/status/{attempt}",
            get(oauth_status_handler),
        )
        .route("/api/models/oauth/{attempt}", delete(oauth_cancel_handler))
        .route("/api/models/oauth/complete", post(oauth_complete_handler))
        .route("/api/models/oauth/callback", get(oauth_callback_handler))
        .route(
            "/api/models/connections/{id}/refresh",
            post(refresh_handler),
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_attempt(provider: &str, expires_at: Instant) -> Arc<OAuthAttempt> {
        Arc::new(OAuthAttempt {
            state: "a".repeat(43),
            generation: Uuid::new_v4(),
            provider: provider.to_string(),
            token: CancellationToken::new(),
            completion: Completion::new(),
            expires_at,
            inner: Mutex::new(AttemptInner {
                status: AttemptStatus::Waiting,
                error: None,
                secret: None,
                cancelled: false,
                connection_id: None,
                completion_started: false,
                exchange_tx: None,
                expiry_task: None,
            }),
        })
    }

    fn test_models() -> Arc<Models> {
        let pool = PgPool::connect_lazy("postgres://nod:nod@127.0.0.1:1/nod").expect("lazy pool");
        Arc::new(Models::new(
            pool,
            "test-owner".to_string(),
            None,
            crate::events::EventBus::new(),
            false,
            "http://127.0.0.1:8080".to_string(),
        ))
    }

    fn speech_record(
        provider: &str,
        method: &str,
        status: &str,
        credential: Option<Value>,
    ) -> ModelRow {
        ModelRow {
            record: ModelRecord {
                id: Uuid::new_v4(),
                provider: provider.to_string(),
                method: method.to_string(),
                label: String::new(),
                status: status.to_string(),
                models: Vec::new(),
                managed: false,
                credential,
                request_failures: Value::Null,
            },
            credential_tag: None,
            key_ending: None,
            issue: None,
            retry: Map::new(),
        }
    }

    // T-cred-1 (pure half): selected connection wins, sole candidate
    // fallback, OpenAI region surfacing/validation, oauth rows count
    // for presence but yield no speech key (upstream apiCredential
    // type filter), absent provider has no key.
    #[tokio::test]
    async fn speech_key_accessors_resolve_selected_then_sole() {
        let models = test_models();
        assert!(!models.speech_has_api_key("openai"));
        assert_eq!(models.speech_api_key("elevenlabs"), None);
        assert_eq!(models.speech_openai_connection(), None);

        let first = speech_record(
            "openai",
            "api_key",
            "connected",
            Some(json!({ "type": "api_key", "key": "sk-first", "region": "eu" })),
        );
        let second = speech_record(
            "openai",
            "api_key",
            "connected",
            Some(json!({ "type": "api_key", "key": "sk-second", "region": "evil.example" })),
        );
        let first_id = first.record.id;
        let second_id = second.record.id;
        {
            let mut cache = models.cache.write().unwrap();
            cache.rows = vec![first, second];
            cache.selection = Some(Selection {
                connection_id: first_id,
                model_id: "m".to_string(),
                effort: "auto".to_string(),
            });
        }
        assert!(models.speech_has_api_key("openai"));
        assert_eq!(
            models.speech_openai_connection(),
            Some(("sk-first".to_string(), Some("eu".to_string())))
        );
        // Two candidates and no usable selection: no key (upstream
        // refuses to guess between connections).
        {
            let mut cache = models.cache.write().unwrap();
            cache.selection = None;
        }
        assert_eq!(models.speech_api_key("openai"), None);
        // Selection pointing at the second row (bad region dropped).
        {
            let mut cache = models.cache.write().unwrap();
            cache.selection = Some(Selection {
                connection_id: second_id,
                model_id: "m".to_string(),
                effort: "auto".to_string(),
            });
        }
        assert_eq!(
            models.speech_openai_connection(),
            Some(("sk-second".to_string(), None))
        );
        // Disconnected rows never count.
        {
            let mut cache = models.cache.write().unwrap();
            for row in &mut cache.rows {
                row.record.status = "reconnect".to_string();
            }
        }
        assert!(!models.speech_has_api_key("openai"));

        // OpenRouter oauth: presence yes, key no (type filter).
        let oauth = speech_record(
            "openrouter",
            "oauth",
            "connected",
            Some(json!({ "type": "oauth", "access": "tok-1" })),
        );
        {
            let mut cache = models.cache.write().unwrap();
            cache.rows = vec![oauth];
            cache.selection = None;
        }
        assert!(models.speech_has_api_key("openrouter"));
        assert_eq!(models.speech_api_key("openrouter"), None);
        // ElevenLabs xi-api-key lives in the same api_key shape.
        let el = speech_record(
            "elevenlabs",
            "api_key",
            "connected",
            Some(json!({ "type": "api_key", "key": "el-key" })),
        );
        {
            let mut cache = models.cache.write().unwrap();
            cache.rows = vec![el];
        }
        assert_eq!(
            models.speech_api_key("elevenlabs"),
            Some("el-key".to_string())
        );
    }

    #[tokio::test]
    async fn readiness_and_factory_skip_ineligible_models_and_use_a_backup_without_a_primary() {
        let models = test_models();
        let factory = crate::thread::production_agent_factory(Some(models.clone()), None);
        let key = json!({"type": "api_key", "key": "test-key"});
        let cases = [
            (Some(key.clone()), json!({"id": "m"})),
            (
                Some(key.clone()),
                json!({"id": "m", "api": "pi-messages", "baseUrl": "https://example.invalid"}),
            ),
            (
                Some(key.clone()),
                json!({"id": "m", "api": "openai-completions", "baseUrl": "file:///etc"}),
            ),
            (
                None,
                json!({"id": "m", "api": "openai-completions", "baseUrl": "https://example.invalid"}),
            ),
            (
                Some(json!({"type": "oauth", "access": "incomplete"})),
                json!({
                    "id": "m", "api": "openai-completions", "baseUrl": "https://example.invalid"
                }),
            ),
        ];
        let selection_for = |row: &ModelRow| Selection {
            connection_id: row.record.id,
            model_id: "m".into(),
            effort: "medium".into(),
        };
        for (credential, definition) in cases {
            let mut row = speech_record("openai", "api_key", "connected", credential);
            row.record
                .models
                .push(ModelDefinition::from_value(&definition));
            {
                let mut cache = models.cache.write().unwrap();
                cache.selection = Some(selection_for(&row));
                cache.rows = vec![row];
            }
            assert!(models.onboarding_usable().is_err(), "{definition}");
            assert!(factory().is_none(), "{definition}");
            assert!(
                !models
                    .configuration_for(&nod_shared::Configuration::default())
                    .llm_ready
            );
        }

        let mut row = speech_record("openai", "api_key", "connected", Some(key));
        row.record.models.push(ModelDefinition::from_value(&json!({
            "id": "m", "api": "openai-completions", "baseUrl": "https://example.invalid", "contextWindow": 4096
        })));
        {
            let mut cache = models.cache.write().unwrap();
            cache.selection = None;
            cache.backups = vec![selection_for(&row)];
            cache.rows = vec![row];
        }
        assert!(models.onboarding_usable().is_ok());
        let configuration = models.configuration_for(&nod_shared::Configuration::default());
        assert!(configuration.llm_ready);
        assert_eq!(configuration.model, "m");
        assert_eq!(factory().expect("backup agent").context_window, Some(4096));
    }

    #[tokio::test]
    async fn configuration_for_preserves_readiness_flags() {
        let models = test_models();
        let base = nod_shared::Configuration {
            integrations_ready: true,
            conversation_reset_enabled: true,
            ..nod_shared::Configuration::default()
        };
        let out = models.configuration_for(&base);
        assert!(out.integrations_ready);
        assert!(out.conversation_reset_enabled);
    }

    #[tokio::test]
    async fn confirmed_failure_masks_cached_credentials_before_truncation() {
        let models = test_models();
        models.cache.write().unwrap().rows = vec![speech_record(
            "compatible",
            "api_key",
            "connected",
            Some(json!({"type":"api_key", "key":"fixture-credential-37"})),
        )];
        let service = crate::approvals::Approvals::new(models.pool.clone(), "owner".into())
            .with_model_store(Some(models));
        let prefix = "x".repeat(3990);
        assert_eq!(
            service.failure_reason(&format!("{prefix}fixture-credential-37")),
            format!("{prefix}[redacted]")
        );
    }

    #[tokio::test]
    async fn saved_keyed_remote_http_is_not_ready_and_identifies_the_connection() {
        let models = test_models();
        let address = "http://models.example/v1";
        let mut row = speech_record(
            "compatible",
            "api_key",
            "connected",
            Some(json!({"type":"endpoint", "url":address, "key":"test-key"})),
        );
        row.record.label = "Office inference".into();
        row.record.models.push(ModelDefinition::from_value(&json!({
            "id":"m", "api":"openai-completions", "baseUrl":address
        })));
        {
            let mut cache = models.cache.write().unwrap();
            cache.selection = Some(Selection {
                connection_id: row.record.id,
                model_id: "m".into(),
                effort: "medium".into(),
            });
            cache.rows = vec![row];
        }
        let configuration = models.configuration_for(&nod_shared::Configuration::default());
        assert!(!configuration.llm_ready);
        assert!(configuration.model_reconnect);
        assert!(crate::thread::production_agent_factory(Some(models.clone()), None)().is_none());
        let error = models.onboarding_usable().unwrap_err();
        assert!(error.contains("Office inference") && error.contains("HTTPS"));
        let view = models.view().await.unwrap();
        assert_eq!(view["connections"][0]["status"], "reconnect");
        assert!(
            view["connections"][0]["issue"]["reason"]
                .as_str()
                .unwrap()
                .contains("HTTPS")
        );
        let cache = models.snapshot();
        let primary = cache.selection.as_ref().unwrap();
        let err = text_choice_records(&[cache.rows[0].record.clone()], primary).unwrap_err();
        assert!(err.message.contains("HTTPS"));
        assert!(models.review_selection().is_none());
        let mut backup = speech_record(
            "compatible",
            "api_key",
            "connected",
            Some(json!({"type":"endpoint","url":"http://localhost:1234/v1"})),
        );
        backup
            .record
            .models
            .push(ModelDefinition::from_value(&json!({
                "id":"backup", "api":"openai-completions", "baseUrl":"http://localhost:1234/v1"
            })));
        {
            let mut cache = models.cache.write().unwrap();
            cache.backups.push(Selection {
                connection_id: backup.record.id,
                model_id: "backup".into(),
                effort: "medium".into(),
            });
            cache.rows.push(backup);
        }
        assert_eq!(models.review_selection().unwrap().model_id, "backup");
        assert!(crate::thread::production_agent_factory(Some(models.clone()), None)().is_some());
    }

    #[tokio::test]
    async fn keyless_endpoint_credential_is_a_chat_candidate() {
        let models = test_models();
        let definition = json!({
            "id": "llama3",
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:11434/v1",
            "contextWindow": 4096,
        });
        let install = |credential: Value| {
            let mut row = speech_record("compatible", "api_key", "connected", Some(credential));
            row.record
                .models
                .push(ModelDefinition::from_value(&definition));
            let selection = Selection {
                connection_id: row.record.id,
                model_id: "llama3".into(),
                effort: "medium".into(),
            };
            let mut cache = models.cache.write().unwrap();
            cache.selection = Some(selection);
            cache.rows = vec![row];
        };
        // A local endpoint credential carries no key and still counts
        // as a usable chat candidate.
        install(json!({"type": "endpoint", "url": "http://127.0.0.1:11434/v1"}));
        assert!(models.onboarding_usable().is_ok());
        assert!(
            models
                .configuration_for(&nod_shared::Configuration::default())
                .llm_ready
        );
        // The exemption is scoped to endpoint credentials: an
        // api_key credential without a key stays unusable.
        install(json!({"type": "api_key"}));
        assert!(models.onboarding_usable().is_err());
        assert!(
            !models
                .configuration_for(&nod_shared::Configuration::default())
                .llm_ready
        );
    }

    fn chatgpt_credential(expires: f64) -> Value {
        nod_providers::oauth::ChatGptCredential {
            access: "test-access".into(),
            refresh: "test-refresh".into(),
            expires,
            account_id: "test-account".into(),
            client_id: "test-client".into(),
            id_token: "test-id-token".into(),
            email: None,
        }
        .to_value()
    }

    #[tokio::test]
    async fn cached_fractional_oauth_expiry_is_fresh() {
        let models = test_models();
        let row = speech_record(
            "openai",
            "subscription",
            "connected",
            Some(chatgpt_credential(
                (now_ms() + REFRESH_OAUTH_MARGIN_MS + 60_000) as f64 + 0.5,
            )),
        );
        let id = row.record.id;
        models.cache.write().unwrap().rows.push(row);
        assert!(!models.credential_needs_refresh(id));
    }

    // T17: strict margins, boundary-exact.
    #[test]
    fn refresh_margin_boundaries() {
        let now = 1_700_000_000_000i64;
        let boundary = (now + REFRESH_OAUTH_MARGIN_MS) as f64;
        assert!(oauth_refresh_due(boundary, now), "equality refreshes");
        assert!(
            !oauth_refresh_due(boundary + 0.5, now),
            "fractional ms reuses"
        );
        assert!(oauth_refresh_due(now as f64, now));
        assert!(
            claude_refresh_due(Some(now - 600_000), now),
            "equality refreshes"
        );
        assert!(
            !claude_refresh_due(Some(now - 600_000 + 1), now),
            "+1ms reuses"
        );
        assert!(claude_refresh_due(None, now), "missing checkedAt refreshes");
    }

    // T1: dead and never-existed polls are indistinguishable.
    #[tokio::test]
    async fn poll_unknown_attempt_is_generic_failure() {
        let models = test_models();
        let view = models
            .oauth_status(&"z".repeat(43))
            .await
            .expect("poll never errors");
        assert_eq!(view["status"], "failed");
        assert_eq!(view["error"], EXPIRED_POLL);
    }

    #[test]
    fn attempt_shape_validation() {
        assert!(valid_attempt_shape(&"a".repeat(32)));
        assert!(valid_attempt_shape(&"a".repeat(43)));
        assert!(valid_attempt_shape(&"A9_-".repeat(32)));
        assert!(!valid_attempt_shape(&"a".repeat(31)));
        assert!(!valid_attempt_shape(&"a".repeat(129)));
        assert!(!valid_attempt_shape(&format!("{}!", "a".repeat(42))));
        assert!(!valid_attempt_shape(""));
    }

    // T2 (unit part): lazy expiry check + generation-guarded removal.
    #[test]
    fn expired_attempt_is_dead_and_removal_is_generation_guarded() {
        let now = Instant::now();
        let past = now - Duration::from_secs(1);
        let attempt = test_attempt("openai", past);
        assert!(attempt.is_expired_at(now));
        assert!(!test_attempt("openai", now + Duration::from_secs(600)).is_expired_at(now));
        // Boundary: expires_at == now is not dead (`<` semantics).
        assert!(!attempt.is_expired_at(past));

        let registry = OAuthAttempts::new();
        registry.register(attempt.clone());
        assert!(!registry.remove_if_generation(&attempt.state, Uuid::new_v4()));
        assert!(registry.get(&attempt.state).is_some());
        assert!(registry.remove_if_generation(&attempt.state, attempt.generation));
        assert!(registry.get(&attempt.state).is_none());
    }

    // T3: supersede scope — openai/anthropic only for same-provider
    // waiting/completing; openrouter never; terminal untouched.
    #[test]
    fn supersede_scope_matrix() {
        let now = Instant::now();
        let future = now + Duration::from_secs(600);
        let openai_waiting = test_attempt("openai", future);
        let openai_terminal = test_attempt("openai", future);
        openai_terminal.set_terminal(AttemptStatus::Connected, None);
        let openrouter_waiting = test_attempt("openrouter", future);
        let anthropic_waiting = test_attempt("anthropic", future);
        let expired_openrouter = test_attempt("openrouter", now - Duration::from_secs(1));
        let attempts = vec![
            openai_waiting.clone(),
            openai_terminal.clone(),
            openrouter_waiting.clone(),
            anthropic_waiting.clone(),
            expired_openrouter.clone(),
        ];
        let for_openai = supersede_targets("openai", &attempts, now);
        assert!(
            for_openai
                .iter()
                .any(|a| a.generation == openai_waiting.generation)
        );
        assert!(
            !for_openai
                .iter()
                .any(|a| a.generation == openai_terminal.generation)
        );
        assert!(
            !for_openai
                .iter()
                .any(|a| a.generation == openrouter_waiting.generation)
        );
        assert!(
            !for_openai
                .iter()
                .any(|a| a.generation == anthropic_waiting.generation)
        );
        assert!(
            for_openai
                .iter()
                .any(|a| a.generation == expired_openrouter.generation)
        );

        let for_openrouter = supersede_targets("openrouter", &attempts, now);
        assert_eq!(for_openrouter.len(), 1, "only the expired attempt is swept");
        assert_eq!(for_openrouter[0].generation, expired_openrouter.generation);

        let for_anthropic = supersede_targets("anthropic", &attempts, now);
        assert!(
            for_anthropic
                .iter()
                .any(|a| a.generation == anthropic_waiting.generation)
        );
        assert!(
            !for_anthropic
                .iter()
                .any(|a| a.generation == openai_waiting.generation)
        );
    }

    // T4: poll maps completing → waiting.
    #[test]
    fn poll_maps_completing_to_waiting() {
        let attempt = test_attempt("openai", Instant::now() + Duration::from_secs(600));
        assert_eq!(attempt.poll_view()["status"], "waiting");
        assert!(attempt.begin_completing());
        assert!(
            !attempt.begin_completing(),
            "completing is a once transition"
        );
        let view = attempt.poll_view();
        assert_eq!(view["status"], "waiting");
        assert!(view.get("error").is_none());
        attempt.set_terminal(AttemptStatus::Connected, Some("soft".to_string()));
        let view = attempt.poll_view();
        assert_eq!(view["status"], "connected");
        assert_eq!(view["error"], "soft");
    }

    // T5: R1/R4 strict body validation.
    #[test]
    fn begin_and_complete_body_validation() {
        for bad in [
            json!({}),
            json!({ "provider": "google" }),
            json!({ "provider": "openai", "extra": 1 }),
            json!({ "provider": "openai", "connectionId": "not-a-uuid" }),
            json!({ "provider": "openai", "connectionId": null }),
            json!({ "provider": 3 }),
            json!(["openai"]),
        ] {
            let error = parse_oauth_begin_body(&bad).expect_err("rejected");
            assert_eq!(error.status, 400);
            assert_eq!(error.message, SUPPLIED_VALUES);
        }
        let (provider, connection_id) =
            parse_oauth_begin_body(&json!({ "provider": "openai" })).expect("ok");
        assert_eq!(provider, "openai");
        assert!(connection_id.is_none());
        let id = Uuid::new_v4();
        let (_, connection_id) = parse_oauth_begin_body(
            &json!({ "provider": "anthropic", "connectionId": id.to_string() }),
        )
        .expect("ok");
        assert_eq!(connection_id, Some(id));

        for bad in [
            json!({}),
            json!({ "url": "http://127.0.0.1/cb", "extra": 1 }),
            json!({ "url": "/relative/path" }),
            json!({ "url": 42 }),
        ] {
            assert_eq!(
                parse_oauth_complete_body(&bad)
                    .expect_err("rejected")
                    .message,
                SUPPLIED_VALUES
            );
        }
        let long = format!("http://127.0.0.1/{}", "a".repeat(64_001));
        assert!(parse_oauth_complete_body(&json!({ "url": long })).is_err());
        let url = parse_oauth_complete_body(
            &json!({ "url": "http://127.0.0.1:1455/auth/callback?state=x" }),
        )
        .expect("ok");
        assert_eq!(url.path(), "/auth/callback");
    }

    // §5 masking: provider errors → wire classes + poll text.
    #[test]
    fn oauth_error_mapping_surfaces() {
        let declined = oauth_error_service_error(
            "openai",
            OAuthError::Rejected {
                status: 400,
                code: "invalid_grant".to_string(),
            },
        );
        assert_eq!(declined.status, 400);
        assert_eq!(declined.message, CHATGPT_DECLINED);
        assert_eq!(poll_mask(&declined), CHATGPT_DECLINED);

        let other = oauth_error_service_error(
            "openai",
            OAuthError::Rejected {
                status: 500,
                code: "server_error".to_string(),
            },
        );
        assert_eq!(other.message, CHATGPT_DIDNT_FINISH);

        let message = oauth_error_service_error(
            "anthropic",
            OAuthError::Message("provider text".to_string()),
        );
        assert_eq!(poll_mask(&message), "provider text");

        let network = oauth_error_service_error("openai", OAuthError::Network("boom".to_string()));
        assert!(network.status >= 500);
        assert_eq!(poll_mask(&network), SIGN_IN_FAILED_GENERIC);
    }

    // §5.1 attention texts + failure extra.
    #[test]
    fn attention_error_branches() {
        let loading = attention_error("openai", "subscription", false, "loading");
        assert_eq!(
            loading.message,
            "Load the models for the ChatGPT plan connection in Settings > Models."
        );
        assert!(loading.extra.is_none());
        let managed = attention_error("openai", "api_key", true, "connected");
        assert_eq!(
            managed.message,
            "Refresh the OpenAI API connection in Settings > Models."
        );
        let api_key = attention_error("openrouter", "api_key", false, "connected");
        assert_eq!(
            api_key.message,
            "Remove the OpenRouter connection and add it again in Settings > Models."
        );
        let reconnect = attention_error("anthropic", "subscription", false, "reconnect");
        assert_eq!(
            reconnect.message,
            "Reconnect the Claude plan connection in Settings > Models."
        );
        assert_eq!(
            reconnect.extra,
            Some(Box::new(json!({ "failure": { "kind": "authentication" } })))
        );
        let unavailable = failure_error("try later", "unavailable");
        assert_eq!(
            unavailable.extra,
            Some(Box::new(json!({ "failure": { "kind": "unavailable" } })))
        );
    }

    // Sign-in page (upstream `shared/sign-in-page.ts` parity).
    #[test]
    fn sign_in_page_shapes() {
        let (nonce, html) = sign_in_page(true, Some("ChatGPT"));
        assert!(html.contains("<title>Signed in · Nod</title>"));
        assert!(html.contains("<h1 id=\"title\">ChatGPT is connected</h1>"));
        assert!(html.contains(r#"<button type="button" id="close">Close page</button>"#));
        assert!(html.contains("window.close()"));
        assert!(html.contains(&format!("nonce=\"{nonce}\"")));
        assert!(sign_in_csp(&nonce).contains(&format!("script-src 'nonce-{nonce}'")));

        let (_, html) = sign_in_page(true, None);
        assert!(html.contains("Your model is connected"));

        let (nonce, html) = sign_in_page(false, None);
        assert!(html.contains("<title>Sign-in failed · Nod</title>"));
        assert!(html.contains("Sign-in didn’t finish"));
        assert!(!html.contains("<button"));
        assert!(!html.contains("window.close()"));
        assert!(html.contains("history.replaceState"));
        assert!(sign_in_csp(&nonce).starts_with("default-src 'none';"));
    }

    // Completion settles exactly once (first writer wins).
    #[tokio::test]
    async fn completion_first_writer_wins() {
        let completion = Completion::new();
        completion.settle(Ok(()));
        completion.settle(Err(ServiceError::internal("late")));
        completion.wait().await.expect("first outcome wins");
    }

    // T25 (unit part): begin after close → stopped text; poll
    // after close → generic failure.
    #[tokio::test]
    async fn close_blocks_begin_and_polls_generic() {
        let models = test_models();
        models.close().await;
        let error = models
            .oauth_begin("openai", None)
            .await
            .expect_err("closed service refuses begins");
        assert_eq!(error.message, STOPPED);
        let view = models
            .oauth_status(&"z".repeat(43))
            .await
            .expect("poll never errors");
        assert_eq!(view["error"], EXPIRED_POLL);
    }

    // T7 (unit part): desktop gate fires before storage/DB work.
    #[tokio::test]
    async fn anthropic_begin_requires_desktop() {
        let models = test_models();
        let error = models
            .oauth_begin("anthropic", None)
            .await
            .expect_err("non-desktop refuses anthropic");
        assert_eq!(error.status, 400);
        assert_eq!(error.message, DESKTOP_ONLY);
    }

    // ---- LLM wiring Tier-1 (plan G1-G7 server slice) -------------------

    fn stub_http_response(body: &str) -> Vec<u8> {
        stub_http_response_status("200 OK", body)
    }

    fn stub_http_response_status(status: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    /// Stub HTTP server capturing each raw request (head + body),
    /// mirroring the provider-layer stub pattern.
    async fn serve_stub(
        responses: Vec<Vec<u8>>,
    ) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let captured = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let sink = captured.clone();
        let handle = tokio::spawn(async move {
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut buffer: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                for _ in 0..64 {
                    match tokio::time::timeout(Duration::from_millis(300), socket.read(&mut chunk))
                        .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                        Ok(Ok(n)) => {
                            buffer.extend_from_slice(&chunk[..n]);
                            let text = String::from_utf8_lossy(&buffer);
                            if let Some(head_end) = text.find("\r\n\r\n") {
                                let want = text
                                    .lines()
                                    .find_map(|line| {
                                        let (name, value) = line.split_once(':')?;
                                        if name.trim().eq_ignore_ascii_case("content-length") {
                                            value.trim().parse::<usize>().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                if buffer.len() >= head_end + 4 + want {
                                    break;
                                }
                            }
                        }
                    }
                }
                sink.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer).to_string());
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        (format!("http://{address}"), captured, handle)
    }

    fn stub_captured_text(captured: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        captured.lock().unwrap().clone()
    }

    /// Like `serve_stub`, but responses are built from the stub's
    /// own base URL (fixtures that must name the pinned base).
    async fn serve_stub_dynamic<F>(
        make: F,
    ) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>)
    where
        F: Fn(&str) -> Vec<Vec<u8>> + Send + 'static,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let captured = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let responses = make(&base);
        let sink = captured.clone();
        let handle = tokio::spawn(async move {
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut buffer: Vec<u8> = Vec::new();
                let mut chunk = [0u8; 4096];
                for _ in 0..64 {
                    match tokio::time::timeout(Duration::from_millis(300), socket.read(&mut chunk))
                        .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                        Ok(Ok(n)) => {
                            buffer.extend_from_slice(&chunk[..n]);
                            let text = String::from_utf8_lossy(&buffer);
                            if let Some(head_end) = text.find("\r\n\r\n") {
                                let want = text
                                    .lines()
                                    .find_map(|line| {
                                        let (name, value) = line.split_once(':')?;
                                        if name.trim().eq_ignore_ascii_case("content-length") {
                                            value.trim().parse::<usize>().ok()
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or(0);
                                if buffer.len() >= head_end + 4 + want {
                                    break;
                                }
                            }
                        }
                    }
                }
                sink.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer).to_string());
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        (base, captured, handle)
    }

    // G1: every long-tail provider stamps its table base/api/dev id
    // through `provider_wire`; mistral stamps the native api; the
    // unverified qwen trio stays fail-closed empty (seam pin).
    #[tokio::test]
    async fn provider_wire_long_tail_stamps_and_mistral_api() {
        for provider in [
            "ant-ling",
            "kimi-coding",
            "meta",
            "minimax",
            "minimax-cn",
            "opencode",
            "opencode-go",
            "radius",
            "xiaomi",
            "xiaomi-token-plan-ams",
            "xiaomi-token-plan-cn",
            "xiaomi-token-plan-sgp",
            "zai-coding-cn",
        ] {
            let wire = long_tail_wire(provider).unwrap();
            let (api, base, dev) = provider_wire(provider);
            assert_eq!(api, wire.api, "{provider} api");
            assert_eq!(base, wire.base_url, "{provider} base");
            assert_eq!(dev, wire.models_dev_id, "{provider} dev id");
            assert!(!base.is_empty(), "{provider} base empty");
        }
        assert_eq!(provider_wire("mistral").0, "mistral-conversations");
        for provider in [
            "qwen-token-plan",
            "qwen-token-plan-cn",
            "qwen-token-plan-individual",
        ] {
            assert!(provider_wire(provider).1.is_empty(), "{provider} seam");
        }
        // Ant-ling bundled feed: hardcoded model, stamped base, and
        // no snapshot/live call needed (bundled semantics).
        let models = test_models();
        let definitions = models.models_dev_only("ant-ling", None).unwrap();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].id(), "Ling-3.1-flash");
        assert_eq!(
            definitions[0].spec["baseUrl"],
            "https://api.ant-ling.com/v1"
        );
        assert_eq!(definitions[0].spec["api"], "openai-completions");
    }

    // G2: Bedrock arm intersects locals with the paginated live
    // catalog over a stub server and stamps converse-stream.
    #[tokio::test]
    async fn bedrock_catalog_arm_via_stub() {
        let foundations = json!({ "modelSummaries": [
            { "modelId": "m1" }, { "modelId": "m2" },
        ] })
        .to_string();
        let page1 = json!({
            "inferenceProfileSummaries": [
                { "inferenceProfileId": "m3", "status": "ACTIVE" },
            ],
            "nextToken": "tok2",
        })
        .to_string();
        let page2 = json!({ "inferenceProfileSummaries": [
            { "inferenceProfileId": "m4", "status": "ACTIVE" },
        ] })
        .to_string();
        let (base, captured, handle) = serve_stub(vec![
            stub_http_response(&foundations),
            stub_http_response(&page1),
            stub_http_response(&page2),
        ])
        .await;
        let credential = json!({ "type": "bedrock", "key": "test-key", "region": "us-east-1" });
        let snapshot = json!({ "amazon-bedrock": { "models": {
            "m1": {}, "m3": {}, "missing": {},
        } } });
        let roots = CatalogRoots {
            bedrock: Some(base),
            ..Default::default()
        };
        let (_, definitions) = test_models()
            .acquire_catalog_inner("amazon-bedrock", Some(&credential), Some(snapshot), &roots)
            .await
            .unwrap();
        let mut ids: Vec<&str> = definitions.iter().map(|d| d.id()).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec!["m1", "m3"]);
        assert_eq!(definitions[0].spec["api"], "bedrock-converse-stream");
        assert_eq!(
            definitions[0].spec["baseUrl"],
            "https://bedrock-runtime.us-east-1.amazonaws.com"
        );
        let requests = stub_captured_text(&captured);
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert!(requests[0].contains("/foundation-models?byInferenceType=ON_DEMAND"));
        assert!(requests[2].contains("nextToken=tok2"), "{}", requests[2]);
        handle.await.unwrap();
    }

    // G2: a 403 surfaces as an auth catalog error with no key leak.
    #[tokio::test]
    async fn bedrock_catalog_arm_403_redacts_key() {
        let (base, _captured, handle) = serve_stub(vec![stub_http_response_status(
            "403 Forbidden",
            "{\"message\":\"denied for SECRETKEY123\"}",
        )])
        .await;
        let credential = json!({ "type": "bedrock", "key": "SECRETKEY123", "region": "us-east-1" });
        let snapshot = json!({ "amazon-bedrock": { "models": { "m1": {} } } });
        let roots = CatalogRoots {
            bedrock: Some(base),
            ..Default::default()
        };
        let error = test_models()
            .acquire_catalog_inner("amazon-bedrock", Some(&credential), Some(snapshot), &roots)
            .await
            .expect_err("403 is an auth error");
        assert!(!error.message.contains("SECRETKEY123"), "{}", error.message);
        handle.await.unwrap();
    }

    // G3: Vertex probe matrix through the server arm — 200 returns
    // all locals stamped `google-vertex`; 403 fails without the key.
    #[tokio::test]
    async fn vertex_catalog_arm_matrix_via_stub() {
        let (base, captured, handle) = serve_stub(vec![stub_http_response("{}")]).await;
        let credential = json!({ "type": "api_key", "key": "test-key" });
        let snapshot = json!({ "google-vertex": { "models": {
            "gemini-x": {}, "gemini-y": {},
        } } });
        let roots = CatalogRoots {
            vertex: Some(format!("{base}/v1")),
            ..Default::default()
        };
        let (_, definitions) = test_models()
            .acquire_catalog_inner("google-vertex", Some(&credential), Some(snapshot), &roots)
            .await
            .unwrap();
        assert_eq!(definitions.len(), 2);
        assert_eq!(definitions[0].spec["api"], "google-vertex");
        assert_eq!(
            definitions[0].spec["baseUrl"],
            "https://aiplatform.googleapis.com/v1"
        );
        let requests = stub_captured_text(&captured);
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(
            requests[0].contains("/v1/publishers/google/models/gemini-x:countTokens"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();

        let (base, _captured, handle) = serve_stub(vec![stub_http_response_status(
            "403 Forbidden",
            "{\"error\":\"denied for SECRETKEY123\"}",
        )])
        .await;
        let credential = json!({ "type": "api_key", "key": "SECRETKEY123" });
        let snapshot = json!({ "google-vertex": { "models": { "gemini-x": {} } } });
        let roots = CatalogRoots {
            vertex: Some(format!("{base}/v1")),
            ..Default::default()
        };
        let error = test_models()
            .acquire_catalog_inner("google-vertex", Some(&credential), Some(snapshot), &roots)
            .await
            .expect_err("403 is an auth error");
        assert!(!error.message.contains("SECRETKEY123"), "{}", error.message);
        handle.await.unwrap();
    }

    // G1/G5: Radius arm lists from `/config` at the pinned literal
    // base, stamps pi-messages, and rejects a moved gateway.
    #[tokio::test]
    async fn radius_catalog_arm_via_stub_and_moved_gateway_reject() {
        // The fixture must name this stub's own base as the pinned
        // literal base, so the stub builds its response dynamically.
        let (base, captured, handle) = serve_stub_dynamic(|base| {
            vec![stub_http_response(
                &json!({
                    "baseUrl": base,
                    "models": [{
                        "id": "rad-1",
                        "name": "Rad 1",
                        "reasoning": true,
                        "input": ["text"],
                        "contextWindow": 128000,
                        "maxTokens": 8192,
                        "cost": { "input": 1.0, "output": 2.0 },
                    }],
                })
                .to_string(),
            )]
        })
        .await;
        let credential = json!({ "type": "api_key", "key": "test-key" });
        let roots = CatalogRoots {
            radius: Some(base),
            ..Default::default()
        };
        let (_, definitions) = test_models()
            .acquire_catalog_inner("radius", Some(&credential), None, &roots)
            .await
            .unwrap();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].id(), "rad-1");
        assert_eq!(definitions[0].spec["api"], "pi-messages");
        assert_eq!(definitions[0].spec["baseUrl"], "https://radius.pi.dev/v1");
        assert_eq!(definitions[0].spec["contextWindow"], json!(128_000));
        let requests = stub_captured_text(&captured);
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(requests[0].contains("/config"), "{}", requests[0]);
        handle.await.unwrap();

        let (base, _captured, handle) = serve_stub(vec![stub_http_response(
            &json!({ "baseUrl": "https://moved.example/v1", "models": [] }).to_string(),
        )])
        .await;
        let roots = CatalogRoots {
            radius: Some(base),
            ..Default::default()
        };
        let credential = json!({ "type": "api_key", "key": "test-key" });
        let error = test_models()
            .acquire_catalog_inner("radius", Some(&credential), None, &roots)
            .await
            .expect_err("moved gateway is rejected");
        assert!(error.message.contains("moved gateway"), "{}", error.message);
        handle.await.unwrap();
    }

    #[test]
    fn model_endpoint_defaults_to_https_except_loopback() {
        for (input, expected) in [
            ("models.example:8080/v1", "https://models.example:8080/v1"),
            ("models.example:80", "https://models.example:80"),
            ("127.0.0.1.example", "https://127.0.0.1.example"),
            ("localhost:11434", "http://localhost:11434"),
            ("127.42.0.2:8000", "http://127.42.0.2:8000"),
            ("[::1]:1234/v1", "http://[::1]:1234/v1"),
            ("::1", "http://[::1]"),
            ("localhost:443", "http://localhost:443"),
            ("https://localhost:8080", "https://localhost:8080"),
            ("http://models.example:8080", "http://models.example:8080"),
        ] {
            assert_eq!(
                endpoint_address(input).as_deref(),
                Some(expected),
                "{input}"
            );
        }
    }

    #[tokio::test]
    async fn model_endpoint_refuses_remote_http_key_before_discovery() {
        let models = test_models();
        models.pool.close().await;
        let endpoint = json!({"url": "http://models.invalid/v1", "key": "test-key"});
        let connect_error = models.add_endpoint(&endpoint).await.unwrap_err();
        assert_eq!(connect_error.status, 400);
        assert!(connect_error.message.contains("HTTPS"));
        let credential =
            json!({"type": "endpoint", "url": "http://models.invalid/v1", "key": "test-key"});
        // A local configuration error must be ready without awaiting DNS or I/O.
        let mut discovery = std::pin::pin!(models.endpoint_catalog("compatible", &credential));
        let error = std::future::poll_fn(|cx| match discovery.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => std::task::Poll::Ready(result.unwrap_err()),
            std::task::Poll::Pending => panic!("credentialed discovery reached I/O"),
        })
        .await;
        assert_eq!(error.status, 400);
        assert!(error.message.contains("HTTPS"), "{}", error.message);
        assert!(!error.message.contains("test-key"));
    }

    // G4: Ollama-shaped stub through `endpoint_catalog` — list,
    // version, ps (loaded cap wins), studio miss, show (num_ctx
    // min); cost stays stripped for compatible rows (Gap-4 row
    // 6: bifrost rows keep datasheet cost; this row is not one).
    #[tokio::test]
    async fn endpoint_catalog_ollama_enrichment_via_stub() {
        let (base, captured, handle) = serve_stub(vec![
            stub_http_response(&json!({ "data": [{ "id": "m1" }] }).to_string()),
            stub_http_response(&json!({ "version": "0.9.0" }).to_string()),
            stub_http_response(
                &json!({ "models": [{ "name": "m1", "model": "m1", "context_length": 8192 }] })
                    .to_string(),
            ),
            stub_http_response_status("404 Not Found", "{\"error\":\"no studio\"}"),
            stub_http_response(
                &json!({
                    "capabilities": ["tools"],
                    "model_info": { "llama.context_length": 32768 },
                    "parameters": "num_ctx 16384\n",
                })
                .to_string(),
            ),
        ])
        .await;
        let credential = json!({ "type": "endpoint", "url": base, "key": "test-key" });
        let definitions = test_models()
            .endpoint_catalog("compatible", &credential)
            .await
            .unwrap();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].spec["contextWindow"], json!(8192));
        assert_eq!(definitions[0].spec["api"], "openai-completions");
        assert_eq!(definitions[0].choice["efforts"], json!(["off"]));
        assert_eq!(
            definitions[0].spec["compat"]["maxTokensField"],
            "max_tokens"
        );
        assert!(definitions[0].spec.get("cost").is_none());
        let requests = stub_captured_text(&captured);
        assert_eq!(requests.len(), 5, "{requests:?}");
        assert!(
            requests.iter().any(|r| r.contains("/api/ps")),
            "{requests:?}"
        );
        assert!(
            requests.iter().any(|r| r.contains("/api/show")),
            "{requests:?}"
        );
        handle.await.unwrap();
    }

    // G5: Azure arm stamps `azure-openai-responses` and lists with
    // the `api-key` header over the stub.
    #[tokio::test]
    async fn azure_catalog_arm_stamps_responses_api_via_stub() {
        let (base, captured, handle) = serve_stub(vec![stub_http_response(
            &json!({ "data": [{ "id": "dep1", "name": "dep1" }] }).to_string(),
        )])
        .await;
        let credential = json!({
            "type": "azure", "url": base, "key": "test-key",
            "model": "dep1", "deployment": "dep1",
        });
        let (_, definitions) = test_models()
            .acquire_catalog_inner("azure", Some(&credential), None, &CatalogRoots::default())
            .await
            .unwrap();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].spec["api"], "azure-openai-responses");
        let requests = stub_captured_text(&captured);
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(requests[0].starts_with("GET /models"), "{}", requests[0]);
        assert!(
            requests[0].to_lowercase().contains("api-key: test-key"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();
    }

    // G7 (composition pin): picker aliases filter definitions;
    // absent/empty picker results keep every definition. The
    // picker spawn itself is pinned at the provider layer.
    #[test]
    fn picker_filtered_definitions_alias_and_fallback() {
        let definition = |id: &str| ModelDefinition {
            choice: json!({ "id": id }),
            spec: json!({}),
        };
        let picked = vec![nod_providers::ClaudePickerModel {
            value: "sonnet-alias".to_string(),
            resolved_model: Some("claude-sonnet-real".to_string()),
            display_name: None,
        }];
        let filtered = Models::picker_filtered_definitions(
            vec![
                definition("claude-sonnet-real"),
                definition("claude-opus-x"),
            ],
            Some(&picked),
        );
        let ids: Vec<&str> = filtered.iter().map(|d| d.id()).collect();
        assert_eq!(ids, vec!["claude-sonnet-real"]);

        let unfiltered =
            Models::picker_filtered_definitions(vec![definition("a"), definition("b")], None);
        assert_eq!(unfiltered.len(), 2);
        let empty =
            Models::picker_filtered_definitions(vec![definition("a"), definition("b")], Some(&[]));
        assert_eq!(empty.len(), 2);
    }

    #[test]
    fn cloudflare_catalog_distinguishes_empty_and_malformed_entries() {
        assert!(
            parse_cloudflare_workers_models(&json!({"result": []}))
                .unwrap()
                .is_empty()
        );
        assert!(parse_cloudflare_workers_models(&json!({"success": true})).is_err());
        assert!(
            parse_cloudflare_workers_models(&json!({
                "result": [{"name": "model"}, {"name": 42}]
            }))
            .is_err()
        );
    }

    async fn postgres_models(pool: PgPool, oauth: nod_providers::ModelOAuth) -> Models {
        let owner = format!("models-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let keys = Arc::new(CheckedKeyStore::new(
            Arc::new(vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".into()),
            }),
            pool.clone(),
            owner.clone(),
        ));
        let models = Models::new_with_oauth_client(
            pool,
            owner,
            Some(keys),
            EventBus::new(),
            false,
            "http://localhost".into(),
            oauth,
        );
        models.initialize().await.unwrap();
        models
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn blank_key_at_a_new_endpoint_never_sends_or_saves_the_other_endpoints_key() {
        type Requests = Arc<Mutex<Vec<(String, Option<String>)>>>;

        fn catalog_stub(requests: Requests) -> axum::Router {
            axum::Router::new().fallback(
                move |uri: axum::http::Uri, headers: axum::http::HeaderMap| {
                    let requests = requests.clone();
                    async move {
                        let authorization = headers
                            .get("authorization")
                            .map(|header| header.to_str().unwrap().to_string());
                        requests
                            .lock()
                            .unwrap()
                            .push((uri.path().to_string(), authorization));
                        axum::Json(if uri.path() == "/v1/models" {
                            json!({"data": [{"id": "fixture-model"}]})
                        } else {
                            Value::Null
                        })
                    }
                },
            )
        }

        let first = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first_url = format!("http://{}/v1", first.local_addr().unwrap());
        let second_url = format!("http://{}/v1", second.local_addr().unwrap());
        let first_requests = Requests::default();
        let second_requests = Requests::default();
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool, nod_providers::ModelOAuth::new()).await;

        let test = async {
            let key = "first-endpoint-fixture-key";
            let first_id = models
                .add_endpoint(&json!({"url": &first_url, "key": key}))
                .await
                .unwrap();
            let second_id = models
                .add_endpoint(&json!({"url": &second_url, "key": "  "}))
                .await
                .unwrap();
            assert_ne!(first_id, second_id);
            let original = models.read(first_id).await.unwrap().unwrap();
            let added = models.read(second_id).await.unwrap().unwrap();
            assert_eq!(original["url"], first_url);
            assert_eq!(original["key"], key);
            assert_eq!(added["url"], second_url);
            assert!(added.get("key").is_none());

            let expected = format!("Bearer {key}");
            assert!(
                first_requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(path, authorization)| {
                        path == "/v1/models" && authorization.as_deref() == Some(expected.as_str())
                    })
            );
            let requests = second_requests.lock().unwrap();
            assert!(requests.iter().any(|(path, _)| path == "/v1/models"));
            assert!(requests.iter().all(|(_, authorization)| {
                authorization
                    .as_deref()
                    .is_none_or(|value| matches!(value.trim(), "" | "Bearer"))
            }));
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(first, catalog_stub(first_requests.clone())) => panic!("first mock endpoint stopped: {result:?}"),
            result = axum::serve(second, catalog_stub(second_requests.clone())) => panic!("second mock endpoint stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn clear_key_removes_saved_endpoint_key_without_losing_models() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = format!("http://{}/v1", listener.local_addr().unwrap());
        let router = axum::Router::new().fallback(|uri: axum::http::Uri| async move {
            axum::Json(if uri.path() == "/v1/models" {
                json!({"data": [{"id": "fixture-model"}]})
            } else {
                Value::Null
            })
        });
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool, nod_providers::ModelOAuth::new()).await;
        let test = async {
            let key = "saved-fixture-key-1234";
            let id = models
                .add_endpoint(&json!({"url": &root, "key": key}))
                .await
                .unwrap();
            assert_eq!(models.read(id).await.unwrap().unwrap()["key"], key);

            // Invalid clearKey shapes are rejected without mutating
            // the saved credential.
            for body in [
                json!({"url": &root, "clearKey": false}),
                json!({"url": &root, "clearKey": "yes"}),
                json!({"url": &root, "key": "sk-1", "clearKey": true}),
            ] {
                let error = models.add_endpoint(&body).await.unwrap_err();
                assert_eq!(error.status, 400, "{body}");
            }
            assert_eq!(models.read(id).await.unwrap().unwrap()["key"], key);

            // Explicit removal keeps the same connection and its
            // models, but drops the saved key.
            let cleared_id = models
                .add_endpoint(&json!({"url": &root, "clearKey": true}))
                .await
                .unwrap();
            assert_eq!(cleared_id, id);
            let credential = models.read(id).await.unwrap().unwrap();
            assert_eq!(credential["type"], "endpoint");
            assert_eq!(credential["url"], root);
            assert!(credential.get("key").is_none(), "{credential}");

            models.reload().await.unwrap();
            let cache = models.snapshot();
            let row = cache
                .rows
                .iter()
                .find(|row| row.record.id == id)
                .expect("connection survives key removal");
            assert_eq!(row.record.status, "connected");
            assert!(row.key_ending.is_none());
            let model_ids: Vec<&str> = row.record.models.iter().map(|model| model.id()).collect();
            assert_eq!(model_ids, ["fixture-model"]);
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock endpoint stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn malformed_catalog_refresh_preserves_saved_models() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let root = format!("http://{}/v1", listener.local_addr().unwrap());
        let router = axum::Router::new().route(
            "/v1/models",
            axum::routing::get(|| async {
                axum::Json(json!({"data": [{"id": "would-replace"}, {"id": 42}]}))
            }),
        );
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool, nod_providers::ModelOAuth::new()).await;
        let test = async {
            let saved = ModelDefinition {
                choice: json!({"id": "saved"}),
                spec: json!({"api": "openai-completions", "baseUrl": &root}),
            };
            let id = models
                .save_connection(
                    "compatible",
                    "api_key",
                    json!({"type": "endpoint", "url": &root}),
                    vec![saved],
                )
                .await
                .unwrap();
            let error = models.refresh_catalog(id).await.unwrap_err();
            assert!(error.message.contains("invalid 'id'"), "{}", error.message);
            models.reload().await.unwrap();
            let cache = models.snapshot();
            let row = &cache
                .rows
                .iter()
                .find(|row| row.record.id == id)
                .unwrap()
                .record;
            assert_eq!(row.status, "connected");
            assert_eq!(row.models.len(), 1);
            assert_eq!(row.models[0].id(), "saved");
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock endpoint stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn stale_discovery_cannot_replace_rotated_credential_or_publish_catalog() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool, nod_providers::ModelOAuth::new()).await;
        let original = chatgpt_credential(1.0);
        let saved_model = ModelDefinition {
            choice: json!({"id": "saved"}),
            spec: json!({}),
        };
        let id = models
            .save_connection(
                "openai",
                "subscription",
                original.clone(),
                vec![saved_model],
            )
            .await
            .unwrap();
        // Discovery captured the old credential while a different operation completed rotation.
        let mut rotated = original.clone();
        rotated["refresh"] = json!("test-refresh-rotated");
        models
            .change(async |state| {
                let row = state
                    .connections
                    .iter_mut()
                    .find(|row| row.id == id)
                    .unwrap();
                row.credential = Some(rotated.clone());
                row.status = "loading".into();
                Ok(())
            })
            .await
            .unwrap();
        let stale_model = ModelDefinition {
            choice: json!({"id": "stale"}),
            spec: json!({}),
        };
        let error = models
            .store_discovered_catalog(id, Some(&original), original.clone(), vec![stale_model])
            .await
            .unwrap_err();
        assert_eq!(error.code.as_deref(), Some(CATALOG_CREDENTIAL_CHANGED));
        models.reload().await.unwrap();
        let cache = models.snapshot();
        let row = &cache
            .rows
            .iter()
            .find(|row| row.record.id == id)
            .unwrap()
            .record;
        assert_eq!(row.credential.as_ref(), Some(&rotated));
        assert_eq!(row.status, "loading");
        assert_eq!(row.models[0].id(), "saved");
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn rotated_token_survives_failed_vault_write_and_is_reused_without_an_exchange() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let exchanges = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/token",
            axum::routing::post({
                let counter = exchanges.clone();
                move || {
                    let first_exchange = counter.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first_exchange {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "access_token": "test-access-rotated",
                                    "refresh_token": "test-refresh-rotated",
                                    "expires_in": 3600.0005,
                                    "scope": nod_providers::oauth::OPENAI_PLAN_SCOPE,
                                })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({"error": "invalid_grant"})),
                            )
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_url = format!("http://{}/token", listener.local_addr().unwrap());
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(
            pool.clone(),
            nod_providers::ModelOAuth::new().with_openai_token_url(token_url),
        )
        .await;
        let test = async {
            let original = chatgpt_credential(1.0);
            let id = models
                .save_connection("openai", "subscription", original.clone(), vec![])
                .await
                .unwrap();
            let mut blocker = pool.begin().await.unwrap();
            // Plain reads still see the original credential. Only its replacement write times out.
            sqlx::query("SELECT id FROM vault_app_grants WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_one(blocker.as_mut())
                .await
                .unwrap();
            let worker_pool = sqlx::postgres::PgPoolOptions::new()
                .after_connect(|connection, _| {
                    Box::pin(async move {
                        sqlx::query("SET lock_timeout = '250ms'")
                            .execute(connection)
                            .await?;
                        Ok(())
                    })
                })
                .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
                .await
                .unwrap();
            let models = Models::new_with_oauth_client(
                worker_pool,
                models.owner_id.clone(),
                models.keys.clone(),
                EventBus::new(),
                false,
                "http://localhost".into(),
                models.oauth.clone(),
            );
            let error = models.read(id).await.unwrap_err();
            assert_eq!(error.status, 500);
            assert!(error.message.contains("lock timeout"), "{}", error.message);
            blocker.rollback().await.unwrap();

            let saved = models.read(id).await.unwrap().unwrap();
            assert_eq!(saved["refresh"], "test-refresh-rotated");
            assert_eq!(saved["access"], "test-access-rotated");
            let persisted = vault::grant_read_versioned(
                &pool,
                models.keys.as_ref().unwrap(),
                &models.owner_id,
                &id.to_string(),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
            assert_eq!(serde_json::from_str::<Value>(&persisted).unwrap(), saved);
            assert!(
                saved["expires"].as_i64().is_none(),
                "fixture must have a fractional expiry"
            );
            assert!(!models.credential_needs_refresh(id));
            assert_eq!(models.read(id).await.unwrap().as_ref(), Some(&saved));
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock token server stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn rotated_token_committed_to_vault_immediately_despite_downstream_failure() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let exchanges = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/token",
            axum::routing::post({
                let counter = exchanges.clone();
                move || {
                    let first_exchange = counter.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first_exchange {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "access_token": "test-access-rotated",
                                    "refresh_token": "test-refresh-rotated",
                                    "expires_in": 3600.0005,
                                    "scope": nod_providers::oauth::OPENAI_PLAN_SCOPE,
                                })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({"error": "invalid_grant"})),
                            )
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_url = format!("http://{}/token", listener.local_addr().unwrap());
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(
            pool.clone(),
            nod_providers::ModelOAuth::new().with_openai_token_url(token_url),
        )
        .await;
        let test = async {
            let original = chatgpt_credential(1.0);
            let id = models
                .save_connection("openai", "subscription", original.clone(), vec![])
                .await
                .unwrap();
            let saved = models.read(id).await.unwrap().unwrap();
            assert_eq!(saved["refresh"], "test-refresh-rotated");
            assert_eq!(saved["access"], "test-access-rotated");
            // The rotated credential is already durable in the vault
            // the moment the exchange returns, before any downstream
            // catalog/settings work runs.
            let persisted = vault::grant_read_versioned(
                &pool,
                models.keys.as_ref().unwrap(),
                &models.owner_id,
                &id.to_string(),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
            assert_eq!(serde_json::from_str::<Value>(&persisted).unwrap(), saved);
            assert!(!models.credential_needs_refresh(id));

            // A downstream operation that then fails (vault write
            // blocked past lock_timeout) must not lose or alter the
            // already-committed rotated token.
            let mut blocker = pool.begin().await.unwrap();
            sqlx::query("SELECT id FROM vault_app_grants WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_one(blocker.as_mut())
                .await
                .unwrap();
            let worker_pool = sqlx::postgres::PgPoolOptions::new()
                .after_connect(|connection, _| {
                    Box::pin(async move {
                        sqlx::query("SET lock_timeout = '250ms'")
                            .execute(connection)
                            .await?;
                        Ok(())
                    })
                })
                .connect(&std::env::var("TEST_DATABASE_URL").unwrap())
                .await
                .unwrap();
            let models = Models::new_with_oauth_client(
                worker_pool,
                models.owner_id.clone(),
                models.keys.clone(),
                EventBus::new(),
                false,
                "http://localhost".into(),
                models.oauth.clone(),
            );
            let error = models
                .change(async |state| {
                    let row = state
                        .connections
                        .iter_mut()
                        .find(|row| row.id == id)
                        .unwrap();
                    row.credential = Some(original.clone());
                    row.status = "loading".into();
                    Ok(())
                })
                .await
                .unwrap_err();
            assert_eq!(error.status, 500);
            assert!(error.message.contains("lock timeout"), "{}", error.message);
            blocker.rollback().await.unwrap();

            let persisted = vault::grant_read_versioned(
                &pool,
                models.keys.as_ref().unwrap(),
                &models.owner_id,
                &id.to_string(),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
            assert_eq!(serde_json::from_str::<Value>(&persisted).unwrap(), saved);
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock token server stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn rotated_token_persist_clears_racing_reconnect_status() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let exchanges = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/token",
            axum::routing::post({
                let counter = exchanges.clone();
                move || {
                    let first_exchange = counter.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first_exchange {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "access_token": "test-access-rotated",
                                    "refresh_token": "test-refresh-rotated",
                                    "expires_in": 3600.0005,
                                    "scope": nod_providers::oauth::OPENAI_PLAN_SCOPE,
                                })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({"error": "invalid_grant"})),
                            )
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_url = format!("http://{}/token", listener.local_addr().unwrap());
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(
            pool.clone(),
            nod_providers::ModelOAuth::new().with_openai_token_url(token_url),
        )
        .await;
        let test = async {
            let original = chatgpt_credential(1.0);
            let id = models
                .save_connection("openai", "subscription", original.clone(), vec![])
                .await
                .unwrap();
            // Simulate the racing peer sharing this database: its
            // exchange of the same single-use original failed and
            // it marked the connection `reconnect` before this
            // process exchanged and persisted the replacement.
            models
                .change(async |state| {
                    let row = state
                        .connections
                        .iter_mut()
                        .find(|row| row.id == id)
                        .unwrap();
                    row.status = "reconnect".into();
                    Ok(())
                })
                .await
                .unwrap();
            let saved = models.read(id).await.unwrap().unwrap();
            assert_eq!(saved["refresh"], "test-refresh-rotated");
            // The successful persist clears the stuck status, so
            // later reads keep working instead of failing with
            // reconnect forever despite the valid credential.
            let fresh = models.short_read_connection(id).await.unwrap().unwrap();
            assert_eq!(fresh.status, "connected");
            let again = models.read(id).await.unwrap().unwrap();
            assert_eq!(again["refresh"], "test-refresh-rotated");
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock token server stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn rotated_token_concurrent_reads_trigger_single_exchange() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let exchanges = Arc::new(AtomicUsize::new(0));
        let router = axum::Router::new().route(
            "/token",
            axum::routing::post({
                let counter = exchanges.clone();
                move || {
                    let first_exchange = counter.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        // Hold the exchange open so concurrent readers overlap it.
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if first_exchange {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(json!({
                                    "access_token": "test-access-rotated",
                                    "refresh_token": "test-refresh-rotated",
                                    "expires_in": 3600.0005,
                                    "scope": nod_providers::oauth::OPENAI_PLAN_SCOPE,
                                })),
                            )
                        } else {
                            (
                                axum::http::StatusCode::BAD_REQUEST,
                                axum::Json(json!({"error": "invalid_grant"})),
                            )
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_url = format!("http://{}/token", listener.local_addr().unwrap());
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(
            pool.clone(),
            nod_providers::ModelOAuth::new().with_openai_token_url(token_url),
        )
        .await;
        let test = async {
            let original = chatgpt_credential(1.0);
            let id = models
                .save_connection("openai", "subscription", original.clone(), vec![])
                .await
                .unwrap();
            let mut handles = Vec::new();
            for _ in 0..4 {
                let models = models.clone();
                handles.push(tokio::spawn(async move { models.read(id).await }));
            }
            let mut saved_values = Vec::new();
            for handle in handles {
                let saved = handle.await.unwrap().unwrap().unwrap();
                assert_eq!(saved["refresh"], "test-refresh-rotated");
                assert_eq!(saved["access"], "test-access-rotated");
                saved_values.push(saved);
            }
            assert!(saved_values.windows(2).all(|pair| pair[0] == pair[1]));
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
            let persisted = vault::grant_read_versioned(
                &pool,
                models.keys.as_ref().unwrap(),
                &models.owner_id,
                &id.to_string(),
            )
            .await
            .unwrap()
            .unwrap()
            .0;
            assert_eq!(
                serde_json::from_str::<Value>(&persisted).unwrap(),
                saved_values[0]
            );
            assert!(!models.credential_needs_refresh(id));
        };
        tokio::select! {
            _ = test => {}
            result = axum::serve(listener, router) => panic!("mock token server stopped: {result:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn reload_waits_for_uncommitted_model_change_and_publishes_its_state() {
        use std::time::Duration;
        use tokio::sync::Notify;

        let pool = sqlx::PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let owner = format!("models-reload-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner).await.unwrap();
        let models = Models::new(
            pool,
            owner,
            None,
            EventBus::new(),
            false,
            "http://localhost".into(),
        );
        models.initialize().await.unwrap();

        let writer_has_snapshot = Notify::new();
        let allow_commit = Notify::new();
        let wanted = json!({"memory": "edited"});
        let writer = models.change(async |state| {
            state.routes = wanted.clone();
            writer_has_snapshot.notify_one();
            allow_commit.notified().await;
            Ok(())
        });
        let reader = async {
            writer_has_snapshot.notified().await;
            let reload = models.reload();
            tokio::pin!(reload);
            assert!(
                tokio::time::timeout(Duration::from_secs(2), &mut reload)
                    .await
                    .is_err(),
                "reload read the old rows while a writer held the owner lock"
            );
            allow_commit.notify_one();
            reload.await.unwrap();
        };
        let (changed, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(writer, reader)
        })
        .await
        .expect("writer and reader finished");
        changed.unwrap();
        assert_eq!(models.snapshot().routes, wanted);
    }

    #[test]
    fn build_definitions_emits_off_never_none_and_passes_selection_parse() {
        let discovered = |reasoning: bool| DiscoveredModel {
            id: "m1".to_string(),
            name: None,
            context_window: None,
            max_tokens: None,
            cost: None,
            input_modalities: Vec::new(),
            reasoning,
        };
        let reasoning_definitions = build_definitions(
            "openai",
            "openai-responses",
            "https://api.openai.com/v1",
            vec![discovered(true)],
            None,
            "openai",
            None,
            None,
        );
        assert_eq!(reasoning_definitions.len(), 1);
        assert_eq!(
            reasoning_definitions[0].efforts(),
            ["off", "low", "medium", "high"]
        );
        let plain_definitions = build_definitions(
            "openai",
            "openai-responses",
            "https://api.openai.com/v1",
            vec![discovered(false)],
            None,
            "openai",
            None,
            None,
        );
        assert_eq!(plain_definitions.len(), 1);
        assert_eq!(plain_definitions[0].efforts(), ["off"]);
        for definition in [&reasoning_definitions[0], &plain_definitions[0]] {
            for effort in definition.efforts() {
                assert_ne!(effort, "none");
                let parsed = parse_model_selection(&json!({
                    "connectionId": Uuid::nil().to_string(),
                    "modelId": "m1",
                    "effort": effort,
                }))
                .expect("emitted effort passes selection parsing");
                assert_eq!(parsed["effort"], json!(effort));
            }
        }
    }

    fn route_test_row(id: Uuid) -> ModelRow {
        ModelRow {
            record: ModelRecord {
                id,
                provider: "anthropic".to_string(),
                method: "api_key".to_string(),
                label: "Fixture".to_string(),
                status: "connected".to_string(),
                models: Vec::new(),
                managed: false,
                credential: None,
                request_failures: json!({}),
            },
            credential_tag: None,
            key_ending: None,
            issue: None,
            retry: Map::new(),
        }
    }

    #[tokio::test]
    async fn schedule_stays_paused_until_model_reconnects() {
        let models = test_models();
        let selection = Selection {
            connection_id: Uuid::new_v4(),
            model_id: "fixture".into(),
            effort: "off".into(),
        };
        let mut row = route_test_row(selection.connection_id);
        row.record.status = "reconnect".into();
        row.record.models.push(ModelDefinition::from_value(&json!({
            "choice": {"id": "fixture", "name": "Fixture", "efforts": ["off"]},
            "spec": {"provider": "anthropic"}
        })));
        row.retry.insert("fixture".into(), json!(1));
        {
            let mut cache = models.cache.write().unwrap();
            cache.rows.push(row);
            cache.selection = Some(selection.clone());
        }
        assert!(models.paused_schedule_now(None));
        assert!(models.paused_schedule_now(Some(&selection)));
        let missing = Selection {
            model_id: "unknown".into(),
            ..selection
        };
        assert!(!models.paused_schedule_now(Some(&missing)));
        models.cache.write().unwrap().rows[0].record.status = "connected".into();
        assert!(!models.paused_schedule_now(None));
    }

    #[test]
    fn route_selection_background_reads_schedule_route() {
        let chat_id = Uuid::new_v4();
        let lane_id = Uuid::new_v4();
        let stale_id = Uuid::new_v4();
        let rows = vec![
            route_test_row(chat_id),
            route_test_row(lane_id),
            route_test_row(stale_id),
        ];
        let selection = Selection::from_value(&json!({
            "connectionId": chat_id.to_string(), "modelId": "chat-model", "effort": "off",
        }));
        let routes = json!({
            "schedule": { "connectionId": lane_id.to_string(), "modelId": "lane-model", "effort": "off" },
            "background": { "connectionId": stale_id.to_string(), "modelId": "stale-model", "effort": "off" },
        });
        let background = route_selection(&rows, &selection, &routes, None, "background", None)
            .expect("background kind resolves");
        assert_eq!(background.connection_id, lane_id);
        assert_eq!(background.model_id, "lane-model");
        let chat = route_selection(&rows, &selection, &routes, None, "chat", None)
            .expect("chat kind resolves");
        assert_eq!(chat.connection_id, chat_id);
    }

    #[test]
    fn claude_reconnect_shortcut_skip_predicate() {
        let claude_cli = Some(json!({ "type": "claude_cli", "accountId": "a1" }));
        assert!(claude_reconnect_skips_shortcut(&claude_cli));
        assert!(!claude_reconnect_skips_shortcut(&None));
        let oauth = Some(json!({ "type": "oauth", "accountId": "a1" }));
        assert!(!claude_reconnect_skips_shortcut(&oauth));
    }

    // 6B guard wiring (beyond the predicate above): a reconnect
    // begin whose previous credential is `claude_cli` must hand
    // the driver no signed-in shortcut even when the CLI reports
    // a live sign-in, so a fresh `claude auth login` always
    // spawns; a fresh begin (no previous) keeps the shortcut the
    // precheck finds. The fake CLI is signed in, so only the
    // wiring in `oauth_provider_begin` can explain a dropped
    // shortcut on reconnect.
    #[cfg(unix)]
    #[tokio::test]
    async fn guard6b_claude_reconnect_begin_drops_shortcut() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "nod-claude-reconnect-{}-{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("claude");
        std::fs::write(
            &script,
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo \"2.1.300 (Claude Code)\"; exit 0; fi\n\
             if [ \"$1\" = \"auth\" ] && [ \"$2\" = \"status\" ]; then \
             echo '{\"loggedIn\":true,\"email\":\"user@example.com\",\"subscriptionType\":\"max\"}'; exit 0; fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let previous_env = std::env::var("NOD_CLAUDE_PATH").ok();
        // SAFETY: the previous value is restored before this test
        // returns; the fake CLI satisfies the same version and
        // signed-in shape a real resolution would need.
        unsafe { std::env::set_var("NOD_CLAUDE_PATH", &script) };
        let models = test_models();
        let fresh = models
            .oauth_provider_begin("anthropic", None, None, Uuid::new_v4())
            .await
            .expect("fresh anthropic begin prepares");
        let fresh_shortcut = match &fresh.driver {
            PreparedDriver::Anthropic { shortcut, .. } => shortcut.clone(),
            _ => panic!("anthropic begin must prepare the anthropic driver"),
        };
        assert!(
            fresh_shortcut.is_some(),
            "fresh begin keeps the signed-in shortcut: {fresh_shortcut:?}"
        );
        let previous = Some(json!({ "type": "claude_cli", "accountId": "a1" }));
        let reconnect = models
            .oauth_provider_begin("anthropic", None, previous, Uuid::new_v4())
            .await
            .expect("reconnect anthropic begin prepares");
        let reconnect_shortcut = match &reconnect.driver {
            PreparedDriver::Anthropic { shortcut, .. } => shortcut.clone(),
            _ => panic!("anthropic begin must prepare the anthropic driver"),
        };
        match previous_env {
            Some(value) => unsafe { std::env::set_var("NOD_CLAUDE_PATH", value) },
            None => unsafe { std::env::remove_var("NOD_CLAUDE_PATH") },
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            reconnect_shortcut.is_none(),
            "claude_cli reconnect must drop the shortcut so a fresh login spawns: \
             {reconnect_shortcut:?}"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn schedule_route_migration_and_validation() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool.clone(), nod_providers::ModelOAuth::new()).await;
        let background = json!({
            "connectionId": Uuid::new_v4().to_string(), "modelId": "bg-model", "effort": "off",
        });
        let seed_routes = |routes: Value| {
            let pool = pool.clone();
            let owner = models.owner_id.clone();
            async move {
                sqlx::query("UPDATE model_settings SET routes=$1 WHERE owner_id=$2")
                    .bind(routes)
                    .bind(owner)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        };
        // A lone background route folds into schedule.
        seed_routes(json!({ "background": background })).await;
        models.initialize().await.unwrap();
        let view = models.view().await.unwrap();
        assert_eq!(view["routes"]["schedule"], background);
        assert!(
            view["routes"].get("background").is_none(),
            "{}",
            view["routes"]
        );
        // An existing schedule route wins; background is dropped.
        let scheduled = json!({
            "connectionId": Uuid::new_v4().to_string(), "modelId": "lane-model", "effort": "low",
        });
        seed_routes(json!({ "schedule": scheduled, "background": background })).await;
        models.initialize().await.unwrap();
        let view = models.view().await.unwrap();
        assert_eq!(view["routes"]["schedule"], scheduled);
        assert!(
            view["routes"].get("background").is_none(),
            "{}",
            view["routes"]
        );
        // Only `schedule` is a valid lane now.
        let error = models
            .set_route("background", &json!("light"))
            .await
            .expect_err("background lane rejected");
        assert_eq!(error.message, "Invalid model route.");
        models.set_route("schedule", &json!("light")).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn managed_catalog_failure_issue_lifecycle() {
        let pool = PgPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let models = postgres_models(pool.clone(), nod_providers::ModelOAuth::new()).await;
        let id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO model_connections(id,owner_id,provider,method,label,status,models,managed,request_failures) \
             VALUES($1,$2,'anthropic','api_key','Managed fixture','reconnect','[]'::jsonb,true,'{}'::jsonb)",
        )
        .bind(id)
        .bind(&models.owner_id)
        .execute(&pool)
        .await
        .unwrap();
        models.reload().await.unwrap();
        let issue_of = |view: &Value| {
            view["connections"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == json!(id.to_string()))
                .and_then(|row| row.get("issue"))
                .cloned()
        };
        assert!(issue_of(&models.view().await.unwrap()).is_none());
        // A failed catalog check records the reason for the list.
        assert!(models.refresh_catalog(id).await.is_err());
        let issue = issue_of(&models.view().await.unwrap()).expect("managed issue shown");
        let reason = issue["reason"].as_str().expect("reason text");
        assert!(!reason.is_empty(), "reason must explain the failure");
        // Once connected, failures no longer surface as an issue.
        sqlx::query("UPDATE model_connections SET status='connected' WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        models.reload().await.unwrap();
        let _ = models.refresh_catalog(id).await;
        assert!(issue_of(&models.view().await.unwrap()).is_none());
        // Back in reconnect, the next failed check shows again.
        sqlx::query("UPDATE model_connections SET status='reconnect' WHERE id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        models.reload().await.unwrap();
        assert!(models.refresh_catalog(id).await.is_err());
        assert!(issue_of(&models.view().await.unwrap()).is_some());
    }
}
