//! Model connections service (port of the store/selection/pricing
//! subset of upstream `src/server/models.ts` + `model-store.ts`).
//!
//! Persisted connections, selection, lane routes and backups live in
//! `model_connections`/`model_settings`; credentials are sealed in
//! the app-grant vault exactly as upstream. Catalog acquisition
//! (API-key connect, OAuth sign-in, endpoint probing) needs the
//! provider catalog backend and lands with the Phase 3b provider
//! clients / Phase 4 runtime — those routes answer 503 until then.
//! Everything the schedules/tasks ports consume (validateChoice,
//! pricing, pricing thresholds, paused) is implemented here over the
//! stored catalog.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};
use sha2::Digest;
use sqlx::{PgConnection, PgPool};
use std::sync::RwLock;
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
        Self {
            choice: value.get("choice").cloned().unwrap_or(Value::Null),
            spec: value.get("spec").cloned().unwrap_or(Value::Null),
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
        ["off", "minimal", "low", "medium", "high", "xhigh", "max"]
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
    let route = if kind == "chat" {
        None
    } else {
        routes.get(kind).cloned()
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
}

pub struct Models {
    pool: PgPool,
    owner_id: String,
    keys: Option<Arc<CheckedKeyStore>>,
    events: EventBus,
    cache: RwLock<Cached>,
}

impl Models {
    pub fn new(
        pool: PgPool,
        owner_id: String,
        keys: Option<Arc<CheckedKeyStore>>,
        events: EventBus,
    ) -> Self {
        Self {
            pool,
            owner_id,
            keys,
            events,
            cache: RwLock::new(Cached::default()),
        }
    }

    async fn read_state(&self, conn: &mut PgConnection) -> ServiceResult<ModelStateRaw> {
        type ConnectionRow = (Uuid, String, String, String, String, Value, bool, Value);
        let rows: Vec<ConnectionRow> = sqlx::query_as(
            "SELECT id,provider,method,label,status,models,managed,request_failures \
                 FROM model_connections WHERE owner_id=$1 ORDER BY created_at,id",
        )
        .bind(&self.owner_id)
        .fetch_all(&mut *conn)
        .await?;
        let mut connections: Vec<ModelRecord> = Vec::new();
        for (id, provider, method, label, status, models, managed, failures) in rows {
            let mut credential: Option<Value> = None;
            if !managed
                && let Some(keys) = &self.keys
                && let Ok(Some(text)) =
                    vault::grant_read_on(conn, keys, &self.owner_id, &id.to_string()).await
                && let Ok(parsed) = serde_json::from_str::<Value>(&text)
            {
                credential = Some(parsed);
            }
            connections.push(ModelRecord {
                id,
                provider,
                method,
                label,
                status,
                models: models
                    .as_array()
                    .map(|items| items.iter().map(ModelDefinition::from_value).collect())
                    .unwrap_or_default(),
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
        Ok(ModelStateRaw {
            connections,
            selection: selection_json.as_ref().and_then(Selection::from_value),
            selection_set,
            routes,
            backups: backups_json
                .as_array()
                .map(|items| items.iter().filter_map(Selection::from_value).collect())
                .unwrap_or_default(),
            host_id,
        })
    }

    pub async fn change<F, T>(&self, operation: F) -> ServiceResult<T>
    where
        F: std::ops::AsyncFnOnce(&mut ModelStateRaw) -> ServiceResult<T>,
    {
        let mut tx = self.pool.begin().await?;
        crate::vault_use::lock_key(&mut tx, &format!("models:{}", self.owner_id))
            .await
            .map_err(|message| ServiceError::internal(&message))?;
        let mut state = self.read_state(tx.as_mut()).await?;
        let previous = state.clone();
        let result = operation(&mut state).await?;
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
        tx.commit().await?;
        self.reload().await?;
        Ok(result)
    }

    pub async fn reload(&self) -> ServiceResult<()> {
        let mut conn = self.pool.acquire().await?;
        let state = self.read_state(&mut conn).await?;
        drop(conn);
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
        {
            let mut cache = self.cache.write().unwrap();
            *cache = Cached {
                rows,
                selection: state.selection,
                routes: state.routes,
                backups: state.backups,
            };
        }
        self.events.refresh();
        Ok(())
    }

    pub async fn initialize(&self) -> ServiceResult<()> {
        sqlx::query("INSERT INTO model_settings(owner_id) VALUES($1) ON CONFLICT DO NOTHING")
            .bind(&self.owner_id)
            .execute(&self.pool)
            .await?;
        self.change(async |state| {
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
        let background = route_selection(
            &cache.rows,
            &cache.selection,
            &cache.routes,
            light.as_ref(),
            "background",
            None,
        )?;
        for auxiliary in [false, true] {
            let (_, def_index, companion) = self.chosen(cache, auxiliary, Some(&background))?;
            let row_index = cache
                .rows
                .iter()
                .position(|row| row.record.id == background.connection_id)?;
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
                let mut entry = json!({
                    "id": record.id.to_string(),
                    "provider": record.provider,
                    "method": record.method,
                    "label": record.label,
                    "status": record.status,
                    "managed": record.managed,
                    "models": models,
                });
                if let Some(issue) = &row.issue {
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
        if self.chosen(&cache, false, Some(&selection)).is_none() {
            // workModel would throw for an unusable own/schedule pick;
            // upstream paused() catches and returns false only when the
            // routed selection itself cannot resolve. A resolved but
            // unconnected selection still reports its retry state
            // below through the backup rule.
            if route_selection(
                &cache.rows,
                &cache.selection,
                &cache.routes,
                light.as_ref(),
                "schedule",
                None,
            )
            .is_none()
                && own.is_none()
            {
                return false;
            }
        }
        let now_ms = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
        let paused = |choice: &Selection| -> bool {
            let Some(row) = cache
                .rows
                .iter()
                .find(|row| row.record.id == choice.connection_id)
            else {
                return false;
            };
            requested_ids(&row.record, &choice.model_id)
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
        if lane != "schedule" && lane != "background" {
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

fn backend_unavailable() -> ServiceError {
    ServiceError {
        status: 503,
        message: "Model connections need the provider catalog backend, which lands in a later phase of the Rust migration."
            .to_string(),
        code: Some("model_backend_unavailable".to_string()),
        not_run: false,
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
) -> Result<Json<Value>, crate::ApiError> {
    let service = svc(&state)?;
    let id = Uuid::parse_str(&raw_id).map_err(|_| ServiceError::bad_request("Invalid id."))?;
    service.remove(id).await?;
    Ok(Json(service.view().await?))
}

async fn unavailable_handler() -> Result<Json<Value>, crate::ApiError> {
    Err(backend_unavailable().into())
}

pub fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/api/models", get(view_handler))
        .route("/api/models/selection", put(select_handler))
        .route("/api/models/backups", put(backups_handler))
        .route("/api/models/routes", put(routes_handler))
        .route("/api/models/connections/{id}", delete(delete_handler))
        .route("/api/models/keys", post(unavailable_handler))
        .route("/api/models/endpoints", post(unavailable_handler))
        .route("/api/models/azure", get(unavailable_handler))
        .route("/api/models/oauth", post(unavailable_handler))
        .route(
            "/api/models/oauth/status/{attempt}",
            get(unavailable_handler),
        )
        .route("/api/models/oauth/{attempt}", delete(unavailable_handler))
        .route("/api/models/oauth/complete", post(unavailable_handler))
        .route("/api/models/oauth/callback", get(unavailable_handler))
        .route(
            "/api/models/connections/{id}/refresh",
            post(unavailable_handler),
        )
}
