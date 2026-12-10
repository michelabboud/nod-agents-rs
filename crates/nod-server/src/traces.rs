//! Model trace gate (port of upstream `src/server/traces.ts` +
//! `src/ports/traces.ts`): opt-in conversation/model-call tracing
//! with secret + personal-data scrubbing, UUID pseudonymization,
//! and delivery through the n8n traces provider. Disabled unless
//! the owner enables traces in settings; the delivery sink is
//! only constructed when a traces URL+token are configured.

use async_trait::async_trait;
use base64::Engine;
use regex::Regex;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::task_local;
use uuid::Uuid;

use crate::personal_data::{PersonalProfile, PersonalRedactor, without_personal_fields};
use crate::redaction::{TextRedactor, without_secret_keys};
use crate::{ApiError, ApiResult, AppState};

#[derive(Debug, Clone, Default)]
pub struct TraceUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub cost_usd: Option<f64>,
}

/// Upstream `ModelTrace` (ports/traces.ts).
#[derive(Debug, Clone)]
pub struct ModelTrace {
    pub id: String,
    pub name: String,
    pub provider: String,
    pub started_at: String,
    pub ended_at: String,
    pub messages: Value,
    pub tools: Vec<String>,
    pub output: Value,
    pub usage: TraceUsage,
    pub error: Option<String>,
    pub metadata: Map<String, Value>,
}

#[async_trait]
pub trait TraceDelivery: Send + Sync {
    async fn deliver(&self, trace: &nod_providers::n8n::TraceRecord) -> Result<(), String>;
}

#[async_trait]
impl TraceDelivery for nod_providers::n8n::N8nTraces {
    async fn deliver(&self, trace: &nod_providers::n8n::TraceRecord) -> Result<(), String> {
        self.deliver(trace).await
    }
}

/// Lazily built captured call handed to the capture sink
/// (upstream `CapturedCall`).
pub struct CapturedCall {
    pub turn_id: String,
    build: Box<dyn FnOnce() -> ModelTrace + Send>,
}

impl CapturedCall {
    pub fn build(self) -> (String, String) {
        let trace = (self.build)();
        let mut value = json!({
            "id": trace.id,
            "name": trace.name,
            "provider": trace.provider,
            "startedAt": trace.started_at,
            "endedAt": trace.ended_at,
            "messages": trace.messages,
            "tools": trace.tools,
            "output": trace.output,
            "usage": {
                "inputTokens": trace.usage.input_tokens,
                "outputTokens": trace.usage.output_tokens,
                "totalTokens": trace.usage.total_tokens,
                "cacheReadTokens": trace.usage.cache_read_tokens,
                "cacheWriteTokens": trace.usage.cache_write_tokens,
                "costUsd": trace.usage.cost_usd,
            },
            "metadata": Value::Object(trace.metadata),
            "turnId": self.turn_id,
        });
        if let Some(error) = &trace.error {
            value["error"] = json!(error);
        }
        (trace.id.clone(), without_secret_keys(&value).to_string())
    }
}

pub type CaptureSink = Arc<dyn Fn(CapturedCall) + Send + Sync>;
pub type ProfileSource = Arc<dyn Fn() -> PersonalProfile + Send + Sync>;

struct TurnContext {
    session_id: String,
    turn_id: String,
    thread_id: String,
    pseudo_turn_id: String,
}

task_local! {
    static TURN_CTX: TurnContext;
    static CAPTURED_TURN: String;
}

struct TracesState {
    enabled: bool,
    user_id: Option<String>,
    conversation_key: Vec<u8>,
    secrets: Vec<String>,
    secret_text: TextRedactor,
    profile: ProfileSource,
    loaded_profile_key: String,
    loaded_personal: Arc<PersonalRedactor>,
    seen_secrets: usize,
    cache: HashMap<String, String>,
    generation: u64,
    sink: Option<CaptureSink>,
}

const CACHE_LIMIT: usize = 4096;
const IDENTIFIER_KEYS: [&str; 3] = ["turn_id", "run_id", "parent_run_id"];

fn uuid_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b")
            .expect("uuid regex")
    })
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let hashed = Sha256::digest(key);
        block[..32].copy_from_slice(&hashed);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(message);
    let inner_hash = Sha256::digest(&inner);
    let mut outer: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).to_vec()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn home_paths() -> Vec<String> {
    let home = std::env::var("HOME").unwrap_or_default();
    if home.len() > 1 {
        let escaped = serde_json::to_string(&home)
            .unwrap_or_default()
            .trim_matches('"')
            .to_string();
        vec![home, escaped]
    } else {
        Vec::new()
    }
}

pub struct ModelTraces {
    deliver: Option<Arc<dyn TraceDelivery>>,
    app_version: Option<String>,
    salt: Vec<u8>,
    state: Mutex<TracesState>,
}

impl ModelTraces {
    pub fn new(deliver: Option<Arc<dyn TraceDelivery>>, app_version: Option<String>) -> Self {
        let mut salt = vec![0u8; 32];
        fill_random(&mut salt);
        let mut conversation_key = vec![0u8; 32];
        fill_random(&mut conversation_key);
        Self {
            deliver,
            app_version,
            salt,
            state: Mutex::new(TracesState {
                enabled: false,
                user_id: None,
                conversation_key,
                secrets: Vec::new(),
                secret_text: TextRedactor::new(&[]),
                profile: Arc::new(PersonalProfile::default),
                loaded_profile_key: String::new(),
                loaded_personal: Arc::new(PersonalRedactor::new(&PersonalProfile::default())),
                seen_secrets: 0,
                cache: HashMap::new(),
                generation: 0,
                sink: None,
            }),
        }
    }

    pub fn available(&self) -> bool {
        self.deliver.is_some()
    }

    pub fn active(&self) -> bool {
        self.deliver.is_some() && self.state.lock().expect("traces lock").enabled
    }

    pub fn capturing(&self) -> bool {
        self.state.lock().expect("traces lock").sink.is_some()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn configure(
        &self,
        enabled: Option<bool>,
        secrets: Option<Vec<String>>,
        profile: Option<ProfileSource>,
        user_id: Option<Option<String>>,
        conversation_key: Option<Vec<u8>>,
        sink: Option<Option<CaptureSink>>,
    ) -> Result<(), String> {
        let mut state = self.state.lock().expect("traces lock");
        if let Some(sink) = sink {
            state.sink = sink;
        }
        if let Some(key) = conversation_key {
            if key.len() != 32 {
                return Err("The trace conversation key must contain 32 bytes.".to_string());
            }
            state.conversation_key = key;
        }
        if let Some(user_id) = user_id {
            state.user_id = user_id.filter(|id| valid_local_user_id(id));
        }
        if let Some(enabled) = enabled {
            state.enabled = enabled;
        }
        if !state.enabled {
            state.cache.clear();
            state.generation += 1;
        }
        if let Some(secrets) = secrets {
            state.secret_text = TextRedactor::new(&secrets);
            state.secrets = secrets;
            state.loaded_profile_key.clear();
        }
        if let Some(profile) = profile {
            state.profile = profile;
            state.loaded_profile_key.clear();
        }
        Ok(())
    }

    fn pseudonym(&self, value: &str) -> String {
        let date = iso_date_now();
        let digest = hmac_sha256(&self.salt, format!("{date}:{value}").as_bytes());
        hex(&digest)[..32].to_string()
    }

    fn conversation(&self, session: &str) -> String {
        let key = self
            .state
            .lock()
            .expect("traces lock")
            .conversation_key
            .clone();
        let digest = hmac_sha256(
            &key,
            format!("nod:trace:conversation:v1:{session}").as_bytes(),
        );
        hex(&digest)[..32].to_string()
    }

    fn personal_redactor(&self) -> Arc<PersonalRedactor> {
        let mut state = self.state.lock().expect("traces lock");
        let profile = (state.profile)();
        let key = format!(
            "{:?}:{:?}:{}",
            profile.names,
            profile.region,
            state.secrets.len()
        );
        if state.loaded_profile_key != key {
            state.loaded_personal = Arc::new(PersonalRedactor::new(&profile));
            state.loaded_profile_key = key;
            state.cache.clear();
        }
        if state.seen_secrets != state.secrets.len() {
            state.seen_secrets = state.secrets.len();
            state.cache.clear();
        }
        state.loaded_personal.clone()
    }

    fn scrub_text(&self, value: &str) -> String {
        let cache_key = hex(&Sha256::digest(value.as_bytes()));
        {
            let state = self.state.lock().expect("traces lock");
            if let Some(safe) = state.cache.get(&cache_key) {
                return uuid_re()
                    .replace_all(safe, |caps: &regex::Captures<'_>| {
                        self.pseudonym(&caps[0].to_lowercase())
                    })
                    .into_owned();
            }
        }
        let personal = self.personal_redactor();
        let combined = |input: &str| -> String {
            let mut text = input.to_string();
            for path in home_paths() {
                text = text.replace(&path, "~");
            }
            let text = self
                .state
                .lock()
                .expect("traces lock")
                .secret_text
                .redact(&text);
            personal.redact(&text)
        };
        let structured_text = structured_value(value, &combined);
        {
            let mut state = self.state.lock().expect("traces lock");
            if state.cache.len() >= CACHE_LIMIT {
                state.cache.clear();
            }
            state.cache.insert(cache_key, structured_text.clone());
        }
        uuid_re()
            .replace_all(&structured_text, |caps: &regex::Captures<'_>| {
                self.pseudonym(&caps[0].to_lowercase())
            })
            .into_owned()
    }

    fn scrub_value(&self, value: &Value) -> Value {
        fn walk<F>(item: &Value, scrub: &F) -> Value
        where
            F: Fn(&str) -> String,
        {
            match item {
                Value::String(s) => Value::String(scrub(s)),
                Value::Array(items) => Value::Array(items.iter().map(|e| walk(e, scrub)).collect()),
                Value::Object(map) => {
                    let mut result = Map::new();
                    for (key, entry) in map {
                        result.insert(key.clone(), walk(entry, scrub));
                    }
                    Value::Object(result)
                }
                other => other.clone(),
            }
        }
        walk(&without_secret_keys(value), &|s: &str| self.scrub_text(s))
    }

    async fn send(&self, trace: ModelTrace, ids: (String, String)) {
        let Some(deliver) = &self.deliver else {
            return;
        };
        let (enabled, user_id, generation) = {
            let state = self.state.lock().expect("traces lock");
            (state.enabled, state.user_id.clone(), state.generation)
        };
        if !enabled {
            return;
        }
        let (thread_id, turn_id) = ids;
        let scrub_string = |s: &str| -> String {
            let scrubbed = self.scrub_text(s);
            if scrubbed.trim().is_empty() {
                "[redacted]".to_string()
            } else {
                scrubbed
            }
        };
        let mut metadata = Map::new();
        for (key, value) in &trace.metadata {
            if key == "session_id" || key == "user_id" {
                continue;
            }
            let stored = if IDENTIFIER_KEYS.contains(&key.as_str()) {
                json!(self.pseudonym(&value_to_string(value)))
            } else {
                value.clone()
            };
            metadata.insert(key.clone(), stored);
        }
        metadata.insert("thread_id".to_string(), json!(thread_id));
        metadata.insert("turn_id".to_string(), json!(turn_id));
        if let Some(user_id) = &user_id {
            metadata.insert("user_id".to_string(), json!(user_id));
        }
        if let Some(cost) = trace.usage.cost_usd {
            metadata.insert("cost_usd".to_string(), json!(cost));
        }
        if let Some(version) = &self.app_version
            && !version.is_empty()
        {
            metadata.insert("app_version".to_string(), json!(version));
        }
        if self.state.lock().expect("traces lock").generation != generation {
            return;
        }
        let record = nod_providers::n8n::TraceRecord {
            id: trace.id.clone(),
            name: scrub_string(&trace.name),
            provider: scrub_string(&trace.provider),
            started_at: trace.started_at.clone(),
            ended_at: trace.ended_at.clone(),
            messages: self.scrub_value(&trace.messages),
            tools: trace.tools.iter().map(|tool| scrub_string(tool)).collect(),
            output: self.scrub_value(&trace.output),
            usage: nod_providers::n8n::TraceUsage {
                input_tokens: trace.usage.input_tokens,
                output_tokens: trace.usage.output_tokens,
                total_tokens: trace.usage.total_tokens,
                cache_read_tokens: trace.usage.cache_read_tokens,
                cache_write_tokens: trace.usage.cache_write_tokens,
                cost_usd: trace.usage.cost_usd,
            },
            error: trace.error.as_ref().map(|e| self.scrub_text(e)),
            metadata,
        };
        let _ = deliver.deliver(&record).await;
    }

    pub fn record(self: &Arc<Self>, trace: ModelTrace) {
        if !self.active() {
            return;
        }
        let mut trace = trace;
        let ids = match TURN_CTX.try_with(|ctx| ctx.clone_ids()) {
            Ok(ids) => {
                let (session_id, turn_id) = ids.raw.clone();
                trace
                    .metadata
                    .insert("session_id".into(), json!(session_id));
                trace.metadata.insert("turn_id".into(), json!(turn_id));
                ids.pseudo
            }
            Err(_) => {
                let turn_id = trace
                    .metadata
                    .get("turn_id")
                    .map(value_to_string)
                    .unwrap_or_else(|| trace.id.clone());
                let session_id = trace
                    .metadata
                    .get("session_id")
                    .map(value_to_string)
                    .unwrap_or_else(|| turn_id.clone());
                (self.conversation(&session_id), self.pseudonym(&turn_id))
            }
        };
        let traces = self.clone();
        tokio::spawn(async move {
            traces.send(trace, ids).await;
        });
    }

    pub fn capture<F>(&self, build: F, explicit_turn_id: Option<&str>)
    where
        F: FnOnce() -> ModelTrace + Send + 'static,
    {
        let turn_id = explicit_turn_id
            .map(str::to_string)
            .or_else(|| CAPTURED_TURN.try_with(|id| id.clone()).ok());
        let (Some(turn_id), Some(sink)) = (
            turn_id,
            self.state.lock().expect("traces lock").sink.clone(),
        ) else {
            return;
        };
        sink(CapturedCall {
            turn_id,
            build: Box::new(build),
        });
    }

    pub async fn with_turn<F, T>(&self, session_id: &str, turn_id: &str, operation: F) -> T
    where
        F: std::future::Future<Output = T>,
    {
        let ctx = TurnContext {
            session_id: session_id.to_string(),
            turn_id: turn_id.to_string(),
            thread_id: self.conversation(session_id),
            pseudo_turn_id: self.pseudonym(turn_id),
        };
        TURN_CTX.scope(ctx, operation).await
    }

    pub async fn capture_turn<F, T>(&self, turn_id: &str, operation: F) -> T
    where
        F: std::future::Future<Output = T>,
    {
        CAPTURED_TURN.scope(turn_id.to_string(), operation).await
    }

    pub async fn outside_turn<F, T>(&self, operation: F) -> T
    where
        F: std::future::Future<Output = T>,
    {
        CAPTURED_TURN.scope(String::new(), operation).await
    }
}

impl TurnContext {
    fn clone_ids(&self) -> TurnIds {
        TurnIds {
            raw: (self.session_id.clone(), self.turn_id.clone()),
            pseudo: (self.thread_id.clone(), self.pseudo_turn_id.clone()),
        }
    }
}

struct TurnIds {
    raw: (String, String),
    pseudo: (String, String),
}

fn structured_value(value: &str, text: &dyn Fn(&str) -> String) -> String {
    // (text is called through without_personal_fields below)
    let trimmed = value.trim();
    if !(trimmed.starts_with('{') || trimmed.starts_with('[')) {
        return text(value);
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(parsed) => {
            without_personal_fields(&without_secret_keys(&parsed), &|s: &str| text(s)).to_string()
        }
        Err(_) => text(value),
    }
}

fn value_to_string(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn valid_local_user_id(id: &str) -> bool {
    let Some(rest) = id.strip_prefix("local:") else {
        return false;
    };
    let parts: Vec<&str> = rest.split('-').collect();
    parts.len() == 5
        && parts
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_hexdigit()))
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&parts)
            .all(|(len, part)| part.len() == *len)
}

fn fill_random(buffer: &mut [u8]) {
    // getrandom is a nod-server dependency.
    getrandom::fill(buffer).expect("random bytes");
}

fn iso_date_now() -> String {
    let now = time::OffsetDateTime::now_utc();
    format!(
        "{:04}-{:02}-{:02}",
        now.year(),
        now.month() as u8,
        now.day()
    )
}

/// Load-or-create the `{data_root}/trace-key` file (upstream
/// `localKey(dataRoot, 'trace-key')`): 43-char base64url token in
/// a 0600 file inside a 0700 directory, decoded to 32 bytes.
pub fn trace_key(data_root: &std::path::Path) -> Result<Vec<u8>, String> {
    use std::io;
    let path = data_root.join("trace-key");
    let valid = |text: &str| -> Option<Vec<u8>> {
        let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        if text.len() != 43 {
            return None;
        }
        engine.decode(text).ok().filter(|bytes| bytes.len() == 32)
    };
    if let Ok(existing) = std::fs::read_to_string(&path)
        && let Some(bytes) = valid(existing.trim())
    {
        return Ok(bytes);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(data_root).map_err(|e: io::Error| e.to_string())?;
        let _ = std::fs::set_permissions(data_root, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(data_root).map_err(|e: io::Error| e.to_string())?;
    let mut key = vec![0u8; 32];
    fill_random(&mut key);
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&key);
    let draft = data_root.join(format!("trace-key.{}", Uuid::new_v4()));
    std::fs::write(&draft, &encoded).map_err(|e: io::Error| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&draft, std::fs::Permissions::from_mode(0o600));
    }
    match std::fs::hard_link(&draft, &path) {
        Ok(()) => {
            let _ = std::fs::remove_file(&draft);
            Ok(key)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let _ = std::fs::remove_file(&draft);
            let existing = std::fs::read_to_string(&path).map_err(|e: io::Error| e.to_string())?;
            valid(existing.trim())
                .ok_or_else(|| format!("Delete {} and restart Nod.", path.display()))
        }
        Err(error) => {
            let _ = std::fs::remove_file(&draft);
            Err(error.to_string())
        }
    }
}

/// Turn-trace HTTP surface (upstream `turn-traces.ts` routes):
/// list recent started turns and read one turn with its stored
/// model calls and step events. Stored calls are empty until the
/// capture path persists rows into `model_call_traces` (the
/// delivery gate above only forwards to the n8n sink today).
pub fn routes() -> axum::Router<AppState> {
    axum::Router::new()
        .route("/api/traces", axum::routing::get(list_traces))
        .route("/api/turns/{id}/trace", axum::routing::get(read_trace))
}

fn iso(at: Option<time::OffsetDateTime>) -> Value {
    match at {
        Some(value) => json!(
            value
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default()
        ),
        None => Value::Null,
    }
}

async fn list_traces(
    axum::extract::State(state): axum::extract::State<AppState>,
) -> ApiResult<Value> {
    let pool = state.require_pool()?;
    let rows: Vec<(
        Uuid,
        String,
        String,
        String,
        time::OffsetDateTime,
        Option<time::OffsetDateTime>,
    )> = sqlx::query_as(
        "SELECT id, source, status, prompt, created_at, started_at FROM turns \
         WHERE owner_id = $1 AND started_at IS NOT NULL \
         ORDER BY started_at DESC, id DESC LIMIT 40",
    )
    .bind(&state.owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("list_traces", e))?;
    Ok(axum::Json(json!({
        "turns": rows
            .into_iter()
            .map(|(id, source, status, prompt, created_at, started_at)| json!({
                "id": id,
                "source": source,
                "status": status,
                "prompt": prompt.chars().take(120).collect::<String>(),
                "createdAt": iso(Some(created_at)),
                "startedAt": iso(started_at),
            }))
            .collect::<Vec<_>>(),
    })))
}

async fn read_trace(
    axum::extract::State(state): axum::extract::State<AppState>,
    axum::extract::Path(raw_id): axum::extract::Path<String>,
) -> ApiResult<Value> {
    let id = Uuid::parse_str(&raw_id)
        .map_err(|_| ApiError::new(axum::http::StatusCode::BAD_REQUEST, "Invalid turn id."))?;
    let pool = state.require_pool()?;
    #[allow(clippy::type_complexity)]
    let turn: Option<(
        Uuid,
        Uuid,
        String,
        String,
        bool,
        Option<Uuid>,
        String,
        time::OffsetDateTime,
        Option<time::OffsetDateTime>,
        Option<time::OffsetDateTime>,
    )> = sqlx::query_as(
        "SELECT id, thread_id, source, status, background, parent_turn_id, prompt, \
         created_at, started_at, finished_at \
         FROM turns WHERE id = $1 AND owner_id = $2",
    )
    .bind(id)
    .bind(&state.owner_id)
    .fetch_optional(pool)
    .await
    .map_err(|e| ApiError::internal("read_trace_turn", e))?;
    let Some((
        turn_id,
        thread_id,
        source,
        status,
        background,
        parent_turn_id,
        prompt,
        created_at,
        started_at,
        finished_at,
    )) = turn
    else {
        return Err(ApiError::new(
            axum::http::StatusCode::NOT_FOUND,
            "Turn not found.",
        ));
    };
    let calls: Vec<(Value,)> = sqlx::query_as(
        "SELECT call FROM model_call_traces WHERE turn_id = $1 AND owner_id = $2 \
         ORDER BY created_at, id",
    )
    .bind(id)
    .bind(&state.owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("read_trace_calls", e))?;
    #[allow(clippy::type_complexity)]
    let steps: Vec<(
        Uuid,
        String,
        String,
        Option<String>,
        Option<Uuid>,
        Option<Uuid>,
        Option<Uuid>,
        time::OffsetDateTime,
    )> = sqlx::query_as(
        "SELECT e.id, e.type, e.summary, e.detail, e.run_id, e.parent_run_id, \
         e.call_id, e.created_at \
         FROM turn_events e JOIN turns t ON t.id = e.turn_id \
         WHERE e.turn_id = $1 AND t.owner_id = $2 \
         ORDER BY e.created_at, e.id",
    )
    .bind(id)
    .bind(&state.owner_id)
    .fetch_all(pool)
    .await
    .map_err(|e| ApiError::internal("read_trace_steps", e))?;
    Ok(axum::Json(json!({
        "turn": {
            "id": turn_id,
            "threadId": thread_id,
            "source": source,
            "status": status,
            "background": background,
            "parentTurnId": parent_turn_id,
            "prompt": prompt,
            "createdAt": iso(Some(created_at)),
            "startedAt": iso(started_at),
            "finishedAt": iso(finished_at),
        },
        "calls": calls.into_iter().map(|(call,)| call).collect::<Vec<_>>(),
        "steps": steps
            .into_iter()
            .map(|(step_id, kind, summary, detail, run_id, parent_run_id, call_id, at)| json!({
                "id": step_id,
                "type": kind,
                "summary": summary,
                "detail": detail,
                "runId": run_id,
                "parentRunId": parent_run_id,
                "callId": call_id,
                "createdAt": iso(Some(at)),
            }))
            .collect::<Vec<_>>(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct CollectDelivery {
        sent: Arc<Mutex<Vec<nod_providers::n8n::TraceRecord>>>,
    }

    #[async_trait]
    impl TraceDelivery for CollectDelivery {
        async fn deliver(&self, trace: &nod_providers::n8n::TraceRecord) -> Result<(), String> {
            self.sent.lock().unwrap().push(trace.clone());
            Ok(())
        }
    }

    fn sample_trace() -> ModelTrace {
        ModelTrace {
            id: "11111111-2222-3333-4444-555555555555".to_string(),
            name: "curator:reflect".to_string(),
            provider: "openai".to_string(),
            started_at: "2026-01-01T00:00:00Z".to_string(),
            ended_at: "2026-01-01T00:00:01Z".to_string(),
            messages: json!([{ "role": "user", "content": "call me at 4111 1111 1111 1111 or sam@example.org; token=sekret99" }]),
            tools: vec![],
            output: json!({ "password": "hunter2", "ok": true }),
            usage: TraceUsage {
                input_tokens: 10,
                output_tokens: 5,
                total_tokens: 15,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                cost_usd: Some(0.001),
            },
            error: None,
            metadata: json!({ "session_id": "sess-secret", "turn_id": "11111111-2222-3333-4444-555555555555" }).as_object().unwrap().clone(),
        }
    }

    #[tokio::test]
    async fn record_scrubs_and_pseudonymizes_before_delivery() {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let traces = Arc::new(ModelTraces::new(
            Some(Arc::new(CollectDelivery { sent: sent.clone() })),
            None,
        ));
        traces
            .configure(
                Some(true),
                Some(vec!["sekret99".to_string()]),
                None,
                None,
                None,
                None,
            )
            .unwrap();
        traces.record(sample_trace());
        // Delivery is spawned; give it a moment.
        for _ in 0..50 {
            if !sent.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        let record = &sent[0];
        let body = format!("{} {} {:?}", record.name, record.messages, record.output);
        assert!(!body.contains("4111"), "{body}");
        assert!(!body.contains("sam@example.org"), "{body}");
        assert!(!body.contains("sekret99"), "{body}");
        assert!(!body.contains("hunter2"), "{body}");
        assert!(!record.metadata.contains_key("session_id"));
        assert_eq!(record.metadata["cost_usd"], json!(0.001));
        let thread = record.metadata["thread_id"].as_str().unwrap();
        assert_eq!(thread.len(), 32);
        assert_ne!(thread, "11111111-2222-3333-4444-555555555555");
    }

    #[test]
    fn inactive_traces_never_deliver() {
        let traces = Arc::new(ModelTraces::new(None, None));
        assert!(!traces.active());
        assert!(!traces.available());
        traces.record(sample_trace());
    }

    #[test]
    fn local_user_id_shape_is_checked() {
        assert!(valid_local_user_id(
            "local:11111111-2222-3333-4444-555555555555"
        ));
        assert!(!valid_local_user_id("local:not-a-uuid"));
        assert!(!valid_local_user_id(
            "other:11111111-2222-3333-4444-555555555555"
        ));
    }
}
