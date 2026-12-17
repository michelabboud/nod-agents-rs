//! Decision-model provider clients (upstream
//! `src/providers/decisions.ts`): the OpenAI, OpenRouter and
//! Typesafe decision services behind the `nod-ports` decision
//! port, plus the cached OpenRouter decision-model catalog.
//!
//! Faithful port of `createDecisionModel` /
//! `createOpenRouterDecisionCatalog`: predicate questions
//! (OpenAI `predicate.probability`, the others `noul`), choice
//! questions with probability-mass and argmax validation,
//! `minProbability` uncertain substitution, refusal propagation,
//! duplicate-name rejection, and the usage/cost settlement report
//! (upstream `finally` block) delivered to the optional sink.
//!
//! Divergences forced by the Rust port trait (`DecisionModel::
//! check` returns `Result<Value, String>` with no signal/report
//! channel): upstream failure codes (`decision_http`,
//! `decision_response`, `decision_json`, `decision_validation`)
//! cannot cross the trait, so wrapped failures carry the
//! upstream message text ("The decision service could not
//! complete the check.") and settlement rides the sink instead.
//! The budget `reserve` callback now lives inside this provider
//! (`with_preparation_reserve`): a refusal returns the upstream
//! `PreparationLimitError` message (never the generic wrapped
//! failure) and dispatches nothing. Question-shape errors keep
//! upstream's exact messages and are thrown before any request,
//! exactly as upstream.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nod_ports::agent::{PreparationReservation, PreparationReserve};
use nod_ports::{DecisionModel, DecisionQuestion, DecisionRequest, DecisionSelection, ForModel};
use serde_json::{Map, Value};

/// Which decision service a connection talks to (upstream
/// `DecisionConnection.provider`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionProviderKind {
    OpenAi,
    OpenRouter,
    TypeSafe,
}

impl DecisionProviderKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::OpenRouter => "openrouter",
            Self::TypeSafe => "typesafe",
        }
    }
}

/// One resolved decision connection (upstream `DecisionConnection`).
#[derive(Debug, Clone)]
pub struct DecisionConnection {
    pub provider: DecisionProviderKind,
    pub key: String,
    pub model: Option<String>,
    pub region: Option<String>,
}

struct Service {
    url: &'static str,
    model: &'static str,
    rate: f64,
}

fn service(kind: DecisionProviderKind) -> Service {
    match kind {
        DecisionProviderKind::OpenAi => Service {
            url: "https://api.openai.com/v1/decisions",
            model: "gpt-6-luna",
            rate: 0.1,
        },
        DecisionProviderKind::OpenRouter => Service {
            url: "https://openrouter.ai/api/alpha/decisions",
            model: "typesafe/jev-1.13",
            rate: 0.042,
        },
        DecisionProviderKind::TypeSafe => Service {
            url: "https://api.typesafe.ai/v1/systemone",
            model: "jev-1.13.0",
            rate: 0.042,
        },
    }
}

/// OpenAI regional base URL (upstream `openAIBaseUrl` in
/// `providers/openai/api.ts`): `global` has no subdomain, unknown
/// regions fail closed instead of interpolating into a hostname.
pub fn openai_base_url(region: Option<&str>) -> Result<String, String> {
    let region = region.unwrap_or("global");
    const REGIONS: &[&str] = &[
        "global", "eu", "us", "au", "ca", "in", "jp", "sg", "kr", "ae", "gb",
    ];
    if !REGIONS.contains(&region) {
        return Err("Choose an OpenAI API region.".to_string());
    }
    Ok(if region == "global" {
        "https://api.openai.com/v1".to_string()
    } else {
        format!("https://{region}.api.openai.com/v1")
    })
}

/// Settlement report for one dispatched check (upstream
/// `report({...})` payload in the `finally` block).
#[derive(Debug, Clone)]
pub struct DecisionUsageReport {
    pub id: String,
    pub provider: String,
    pub model: String,
    pub category: &'static str,
    pub operation: &'static str,
    pub status: &'static str,
    pub duration_ms: u64,
    pub input_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub pricing: &'static str,
    /// Reservation scope id when this check ran under a
    /// preparation reservation (`PreparationReservation::id`);
    /// `None` when no gate was attached. The recording layer
    /// stamps it as `details["preparationId"]` (with
    /// `preparation: true`) so the ledger release can match
    /// tagged spend against the held maximum.
    pub preparation_id: Option<String>,
}

/// Endpoint overrides (stub tests); `None` keeps the upstream
/// production URLs.
#[derive(Debug, Clone, Default)]
pub struct DecisionEndpoints {
    pub openai_base: Option<String>,
    pub openrouter_url: Option<String>,
    pub typesafe_url: Option<String>,
    pub openrouter_catalog_url: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct ParsedUsage {
    input_tokens: u64,
    output_tokens: u64,
    cost: Option<f64>,
    cached_tokens: u64,
    cache_write_tokens: u64,
    has_details: bool,
}

fn int_field(value: &Value, key: &str) -> Option<i64> {
    let number = value.get(key)?;
    number.as_i64().or_else(|| {
        number
            .as_f64()
            .filter(|f| f.is_finite() && f.fract() == 0.0)
            .map(|f| f as i64)
    })
}

fn parse_usage(value: &Value) -> Option<ParsedUsage> {
    let input = int_field(value, "input_tokens")?;
    if input < 0 {
        return None;
    }
    let output = int_field(value, "output_tokens").unwrap_or(0);
    if output < 0 {
        return None;
    }
    let cost = match value.get("cost") {
        None | Some(Value::Null) => None,
        Some(other) => {
            let cost = other.as_f64()?;
            if cost.is_nan() || cost < 0.0 {
                return None;
            }
            Some(cost)
        }
    };
    let mut parsed = ParsedUsage {
        input_tokens: u64::try_from(input).ok()?,
        output_tokens: u64::try_from(output).ok()?,
        cost,
        cached_tokens: 0,
        cache_write_tokens: 0,
        has_details: false,
    };
    if let Some(details) = value.get("input_tokens_details").filter(|v| !v.is_null()) {
        if !details.is_object() {
            return None;
        }
        let cached = int_field(details, "cached_tokens").unwrap_or(0);
        let write = int_field(details, "cache_write_tokens").unwrap_or(0);
        if cached < 0 || write < 0 {
            return None;
        }
        parsed.cached_tokens = u64::try_from(cached).ok()?;
        parsed.cache_write_tokens = u64::try_from(write).ok()?;
        parsed.has_details = true;
    }
    Some(parsed)
}

/// JS `String(value)` for the choice values the port allows
/// (string | boolean; numbers/null stringify the JS way too).
fn js_string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Bool(flag) => flag.to_string(),
        Value::Null => "null".to_string(),
        other => other.to_string(),
    }
}

fn valid_answer(answer: &Value) -> bool {
    let Some(kind) = answer.get("type").and_then(Value::as_str) else {
        return false;
    };
    match kind {
        "choice" => matches!(
            answer.get("choice"),
            Some(Value::String(_)) | Some(Value::Bool(_))
        ),
        "noul" => answer
            .get("noul")
            .and_then(Value::as_f64)
            .is_some_and(|p| (0.0..=1.0).contains(&p)),
        "predicate" => answer
            .get("probability")
            .and_then(Value::as_f64)
            .is_some_and(|p| (0.0..=1.0).contains(&p)),
        "refusal" => true,
        _ => false,
    }
}

/// One question's selection (upstream `select`): `Err(())` is the
/// upstream bare `throw new Error()` the caller wraps as a
/// validation failure.
fn select_answer(
    question: &DecisionQuestion,
    answer: &Value,
    provider: DecisionProviderKind,
) -> Result<Value, ()> {
    let kind = answer.get("type").and_then(Value::as_str).ok_or(())?;
    if kind == "refusal" {
        return Ok(serde_json::json!({ "refused": true }));
    }
    if question.format.as_deref() == Some("predicate") {
        let shape_ok = (provider == DecisionProviderKind::OpenAi && kind == "predicate")
            || (provider != DecisionProviderKind::OpenAi && kind == "noul");
        if !shape_ok {
            return Err(());
        }
        let value = if kind == "predicate" {
            answer
                .get("probability")
                .and_then(Value::as_f64)
                .ok_or(())?
        } else {
            answer.get("noul").and_then(Value::as_f64).ok_or(())?
        };
        let choice = value >= 0.5;
        let probability = if choice { value } else { 1.0 - value };
        let min_probability = question.min_probability.unwrap_or(0.0);
        let selected = if probability < min_probability {
            question.uncertain_value.clone().unwrap_or(Value::Null)
        } else {
            Value::Bool(choice)
        };
        let mut out = Map::new();
        out.insert(question.name.clone(), selected);
        out.insert("choice".to_string(), Value::Bool(choice));
        out.insert(
            "probability".to_string(),
            serde_json::Number::from_f64(probability)
                .map(Value::Number)
                .ok_or(())?,
        );
        return Ok(Value::Object(out));
    }
    if kind != "choice" {
        return Err(());
    }
    let answer_choice = answer.get("choice").cloned().ok_or(())?;
    let selected = question
        .choices
        .iter()
        .find(|choice| {
            if provider == DecisionProviderKind::OpenAi {
                choice.value == answer_choice
            } else {
                js_string(&choice.value) == js_string(&answer_choice)
                    && matches!(answer_choice, Value::String(_))
            }
        })
        .ok_or(())?;
    let Some(min_probability) = question.min_probability else {
        let mut out = Map::new();
        out.insert(question.name.clone(), selected.value.clone());
        return Ok(Value::Object(out));
    };
    // Probability-mass validation (upstream choice branch).
    let probabilities = answer.get("probabilities").cloned().ok_or(())?;
    let mut entries: Vec<(String, f64)> = Vec::new();
    if provider == DecisionProviderKind::OpenAi {
        let items = probabilities.as_array().ok_or(())?;
        for item in items {
            let raw_value = item.get("value").cloned().ok_or(())?;
            if !matches!(raw_value, Value::String(_) | Value::Bool(_)) {
                return Err(());
            }
            let probability = item
                .get("probability")
                .and_then(Value::as_f64)
                .filter(|p| (0.0..=1.0).contains(p))
                .ok_or(())?;
            entries.push((js_string(&raw_value), probability));
        }
    } else {
        let object = probabilities.as_object().ok_or(())?;
        for (name, raw) in object {
            let probability = raw.as_f64().filter(|p| (0.0..=1.0).contains(p)).ok_or(())?;
            entries.push((name.clone(), probability));
        }
    }
    let values: Vec<String> = question
        .choices
        .iter()
        .map(|c| js_string(&c.value))
        .collect();
    let unique: HashSet<&str> = entries.iter().map(|(name, _)| name.as_str()).collect();
    let sum: f64 = entries.iter().map(|(_, p)| p).sum();
    if entries.len() != values.len()
        || unique.len() != values.len()
        || entries.iter().any(|(name, _)| !values.contains(name))
        || (sum - 1.0).abs() > 0.001
    {
        return Err(());
    }
    let selected_key = js_string(&selected.value);
    let chosen = entries
        .iter()
        .find(|(name, _)| *name == selected_key)
        .map(|(_, p)| *p)
        .ok_or(())?;
    if entries.iter().any(|(_, p)| *p > chosen) {
        return Err(());
    }
    let probabilities_object: Map<String, Value> = entries
        .iter()
        .map(|(name, p)| {
            (
                name.clone(),
                serde_json::Number::from_f64(*p).map_or(Value::Null, Value::Number),
            )
        })
        .collect();
    let mut out = Map::new();
    out.insert(
        question.name.clone(),
        if chosen < min_probability {
            question.uncertain_value.clone().unwrap_or(Value::Null)
        } else {
            selected.value.clone()
        },
    );
    out.insert("choice".to_string(), selected.value.clone());
    out.insert(
        "probability".to_string(),
        serde_json::Number::from_f64(chosen).map_or(Value::Null, Value::Number),
    );
    out.insert(
        "probabilities".to_string(),
        Value::Object(probabilities_object),
    );
    Ok(Value::Object(out))
}

fn describe_question(item: &DecisionQuestion, index: usize, instructions: &str) -> String {
    if index == 0
        && let Some(own) = &item.instructions
    {
        format!("{own}\n{instructions}")
    } else {
        item.instructions
            .clone()
            .unwrap_or_else(|| instructions.to_string())
    }
}

/// OpenRouter decision-catalog (`createOpenRouterDecisionCatalog`):
/// 300 s in-memory cache keyed by API key, filtered on
/// text-in / decisions-out models serving `/api/alpha/decisions`.
/// Cached catalog entry: (api key, fetch instant, model ids).
type CachedDecisionModels = Option<(String, Instant, Arc<HashSet<String>>)>;

#[derive(Debug)]
pub struct OpenRouterDecisionCatalog {
    url: String,
    cached: Mutex<CachedDecisionModels>,
}

impl Default for OpenRouterDecisionCatalog {
    fn default() -> Self {
        Self {
            url: "https://openrouter.ai/api/v1/models/user?output_modalities=decisions".to_string(),
            cached: Mutex::new(None),
        }
    }
}

impl OpenRouterDecisionCatalog {
    pub fn with_url(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cached: Mutex::new(None),
        }
    }

    pub async fn models(
        &self,
        http: &reqwest::Client,
        key: &str,
    ) -> Result<Arc<HashSet<String>>, String> {
        {
            let cache = self.cached.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((cached_key, until, models)) = cache.as_ref()
                && cached_key == key
                && *until > Instant::now()
            {
                return Ok(models.clone());
            }
        }
        let unavailable = || "The decision model list is unavailable.".to_string();
        let response = http
            .get(&self.url)
            .header("authorization", format!("Bearer {key}"))
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|_| unavailable())?;
        if !response.status().is_success() {
            return Err(unavailable());
        }
        let body: Value = response.json().await.map_err(|_| unavailable())?;
        use crate::llm::{model_catalog_entries, model_catalog_identifier};

        let entries = model_catalog_entries(&body, "data").map_err(|_| unavailable())?;
        let mut models = HashSet::new();
        for entry in entries {
            let id = model_catalog_identifier(entry, "id").map_err(|_| unavailable())?;
            let architecture = entry.get("architecture").ok_or_else(unavailable)?;
            let has = |item, field, wanted| {
                let values = model_catalog_entries(item, field).map_err(|_| unavailable())?;
                if values.iter().any(|value| !value.is_string()) {
                    return Err(unavailable());
                }
                Ok(values.iter().any(|value| value.as_str() == Some(wanted)))
            };
            let text = has(architecture, "input_modalities", "text")?;
            let decisions = has(architecture, "output_modalities", "decisions")?;
            let endpoint = has(entry, "endpoints", "/api/alpha/decisions")?;
            if text && decisions && endpoint {
                models.insert(id.to_string());
            }
        }
        let models = Arc::new(models);
        let mut cache = self.cached.lock().unwrap_or_else(|p| p.into_inner());
        *cache = Some((
            key.to_string(),
            Instant::now() + Duration::from_secs(300),
            models.clone(),
        ));
        Ok(models)
    }
}

/// HTTP decision model over one resolved connection (or none).
/// Composition wrappers resolve the connection per `select`/
/// `check` (upstream `resolve` callback) and hand the pinned
/// connection here; `select` on a pinned model re-pins itself.
#[derive(Clone)]
pub struct HttpDecisionModel {
    connection: Option<DecisionConnection>,
    configured: Option<bool>,
    http: reqwest::Client,
    endpoints: DecisionEndpoints,
    catalog: Arc<OpenRouterDecisionCatalog>,
    on_usage: Option<Arc<dyn Fn(DecisionUsageReport) + Send + Sync>>,
    preparation: Option<Arc<dyn PreparationReserve>>,
}

/// Upstream decision reserve estimate (`providers/decisions.ts`):
/// serialized request-body bytes at `max(service rate, 0.125)` per
/// million. The 0.125 floor is upstream's conservative minimum
/// rate for services without a default price.
pub(crate) fn decision_estimate_usd(body: &Value, rate: f64) -> f64 {
    let bytes = serde_json::to_vec(body).map_or(0, |bytes| bytes.len());
    bytes as f64 * rate.max(0.125) / 1_000_000.0
}

/// The exact request body `run_check` dispatches (extracted so
/// the preparation estimate measures the final body, as upstream
/// does, instead of a look-alike).
fn decision_request_body(
    connection: &DecisionConnection,
    model: &str,
    instructions: &str,
    input: &Value,
    questions: &[DecisionQuestion],
) -> Value {
    if connection.provider == DecisionProviderKind::OpenAi {
        let qs: Vec<Value> = questions
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let mut entry = serde_json::json!({
                    "type": if item.format.as_deref() == Some("predicate") { "predicate" } else { "choice" },
                    "name": item.name,
                    "instructions": describe_question(item, index, instructions),
                });
                if item.format.as_deref() != Some("predicate") {
                    entry["choices"] = serde_json::json!(item.choices);
                }
                entry
            })
            .collect();
        serde_json::json!({
            "model": model,
            "input": serde_json::to_string(input).unwrap_or_else(|_| "null".to_string()),
            "questions": qs,
        })
    } else {
        let mut qs = Map::new();
        for (index, item) in questions.iter().enumerate() {
            let mut entry = serde_json::json!({
                "type": if item.format.as_deref() == Some("predicate") { "noul" } else { "choice" },
                "instructions": describe_question(item, index, instructions),
            });
            if item.format.as_deref() != Some("predicate") {
                let criteria: Map<String, Value> = item
                    .choices
                    .iter()
                    .map(|choice| {
                        (
                            js_string(&choice.value),
                            Value::String(choice.description.clone()),
                        )
                    })
                    .collect();
                entry["criteria"] = Value::Object(criteria);
            }
            qs.insert(item.name.clone(), entry);
        }
        let mut body = serde_json::json!({ "model": model, "state": input, "questions": qs });
        if connection.provider == DecisionProviderKind::OpenRouter {
            body["provider"] = serde_json::json!({ "allow_fallbacks": false });
        }
        body
    }
}

impl HttpDecisionModel {
    pub fn new(connection: DecisionConnection) -> Self {
        Self {
            connection: Some(connection),
            configured: None,
            http: default_http(),
            endpoints: DecisionEndpoints::default(),
            catalog: Arc::new(OpenRouterDecisionCatalog::default()),
            on_usage: None,
            preparation: None,
        }
    }

    /// Upstream model with no `configured` option and no
    /// resolvable connection: `configured()` stays `None`,
    /// `check` answers `null` (upstream `undefined`).
    pub fn unconfigured() -> Self {
        Self {
            connection: None,
            configured: None,
            http: default_http(),
            endpoints: DecisionEndpoints::default(),
            catalog: Arc::new(OpenRouterDecisionCatalog::default()),
            on_usage: None,
            preparation: None,
        }
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    pub fn with_configured(mut self, configured: bool) -> Self {
        self.configured = Some(configured);
        self
    }

    pub fn with_endpoints(mut self, endpoints: DecisionEndpoints) -> Self {
        self.endpoints = endpoints;
        self
    }

    pub fn with_catalog(mut self, catalog: Arc<OpenRouterDecisionCatalog>) -> Self {
        self.catalog = catalog;
        self
    }

    pub fn with_usage_sink(mut self, sink: Arc<dyn Fn(DecisionUsageReport) + Send + Sync>) -> Self {
        self.on_usage = Some(sink);
        self
    }

    /// Attach the preparation budget gate (upstream decision
    /// `reserve` callback): when set, `check` estimates from the
    /// serialized request body and reserves before dispatch. A
    /// refusal returns the upstream preparation-limit message
    /// and dispatches nothing (and reports no usage); an
    /// unpriced model refuses the same fail-closed way. The
    /// `String` error channel is this port's documented
    /// divergence (see module docs); the message still carries
    /// the preparation-limit wording, never the generic wrapped
    /// decision failure.
    pub fn with_preparation_reserve(mut self, reserve: Arc<dyn PreparationReserve>) -> Self {
        self.preparation = Some(reserve);
        self
    }

    pub fn connection(&self) -> Option<&DecisionConnection> {
        self.connection.as_ref()
    }

    pub fn catalog(&self) -> &Arc<OpenRouterDecisionCatalog> {
        &self.catalog
    }

    fn url_for(&self, connection: &DecisionConnection) -> Result<String, String> {
        match connection.provider {
            DecisionProviderKind::OpenAi => {
                let base = match &self.endpoints.openai_base {
                    Some(base) => base.trim_end_matches('/').to_string(),
                    None => openai_base_url(connection.region.as_deref())?,
                };
                Ok(format!("{base}/decisions"))
            }
            DecisionProviderKind::OpenRouter => Ok(self
                .endpoints
                .openrouter_url
                .clone()
                .unwrap_or_else(|| service(connection.provider).url.to_string())),
            DecisionProviderKind::TypeSafe => Ok(self
                .endpoints
                .typesafe_url
                .clone()
                .unwrap_or_else(|| service(connection.provider).url.to_string())),
        }
    }

    fn report_usage(&self, report: DecisionUsageReport) {
        if let Some(sink) = &self.on_usage {
            sink(report);
        }
    }
}

/// Shared redirect-refusing HTTP client for decision calls
/// (composition roots without their own reqwest dependency use
/// this instead of naming the type).
pub fn decision_http_client() -> reqwest::Client {
    default_http()
}

fn default_http() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default()
}

/// Upstream `openAIRequestError` message (`model-error.ts`
/// `modelServiceError` with service "OpenAI API request"): the
/// provider's detail fields joined, credential-redacted.
fn openai_request_error(status: u16, body: &str, key: &str) -> String {
    let mut reason: String = reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|code| code.canonical_reason().map(str::to_string))
        .unwrap_or_default();
    if let Ok(parsed) = serde_json::from_str::<Value>(body) {
        let error = parsed
            .get("error")
            .cloned()
            .unwrap_or_else(|| parsed.clone());
        if let Some(text) = error.as_str() {
            reason = text.to_string();
        } else if error.is_object() {
            let fields: Vec<String> = ["message", "type", "code", "status", "param"]
                .iter()
                .filter_map(|name| {
                    let value = error.get(*name)?;
                    match value {
                        Value::String(text) => Some(format!("{name}: {text}")),
                        Value::Number(number) => Some(format!("{name}: {number}")),
                        _ => None,
                    }
                })
                .collect();
            if !fields.is_empty() {
                reason = fields.join("; ");
            }
        }
    }
    let mut details: String = reason.chars().take(2000).collect();
    if !key.is_empty() {
        details = details.replace(key, "[redacted]");
    }
    if details.is_empty() {
        format!("OpenAI API request failed (HTTP {status}).")
    } else {
        format!("OpenAI API request failed (HTTP {status}): {details}")
    }
}

struct CheckOutcome {
    result: Result<Value, String>,
    usage: Option<ParsedUsage>,
    dispatched: bool,
}

#[async_trait]
impl DecisionModel for HttpDecisionModel {
    fn configured(&self) -> Option<bool> {
        self.configured
    }

    fn has_select(&self) -> bool {
        true
    }

    async fn select(&self) -> Option<Arc<dyn DecisionModel>> {
        if self.configured == Some(false) {
            return None;
        }
        self.connection.as_ref()?;
        Some(Arc::new(self.clone()))
    }

    async fn check(
        &self,
        request: DecisionRequest,
        for_model: Option<ForModel>,
    ) -> Result<Value, String> {
        if self.configured == Some(false) {
            return Ok(Value::Null);
        }
        let Some(connection) = self.connection.clone() else {
            return Ok(Value::Null);
        };
        let svc = service(connection.provider);
        let model = connection
            .model
            .clone()
            .unwrap_or_else(|| svc.model.to_string());
        let rewritten = match &for_model {
            Some(rewrite) => rewrite(&DecisionSelection {
                provider: connection.provider.as_str().to_string(),
                model: model.clone(),
            }),
            None => request,
        };
        let DecisionRequest {
            instructions,
            input,
            question,
            additional_questions,
            include_model,
        } = rewritten;
        let mut questions: Vec<DecisionQuestion> = vec![question];
        questions.extend(additional_questions.iter().cloned());
        let names: HashSet<&str> = questions.iter().map(|q| q.name.as_str()).collect();
        if names.len() != questions.len() {
            return Err("Decision question names must be unique.".to_string());
        }
        let invalid_predicate = questions.iter().any(|item| {
            item.name.is_empty()
                || (item.format.as_deref() == Some("predicate")
                    && (item.choices.len() != 2
                        || !item.choices.iter().any(|c| c.value == Value::Bool(true))
                        || !item.choices.iter().any(|c| c.value == Value::Bool(false))))
        });
        if invalid_predicate {
            return Err("Decision predicates must have both boolean choices.".to_string());
        }
        let operation: &'static str = match questions[0].name.as_str() {
            "answer" => "approval_reply",
            "access" => "access",
            "trust" => "trust",
            "readOnly" => "read_only",
            _ => "trust",
        };
        let priced = model == svc.model
            || (connection.provider == DecisionProviderKind::TypeSafe && model == "jev-1.14.0")
            || (connection.provider == DecisionProviderKind::OpenRouter
                && model == "typesafe/jev-1.14");
        // Preparation reserve (upstream decision `reserve`): only
        // when a gate is attached (automatic preparation scope).
        // Refusals dispatch nothing and report no usage.
        let mut reservation: Option<Arc<dyn PreparationReservation>> = None;
        if let Some(reserve) = &self.preparation {
            if !priced {
                return Err(nod_ports::agent::PREPARATION_UNAVAILABLE_MESSAGE.to_string());
            }
            let body =
                decision_request_body(&connection, &model, &instructions, &input, &questions);
            let estimate = decision_estimate_usd(&body, svc.rate);
            reservation = Some(
                reserve
                    .reserve(estimate)
                    .await
                    .map_err(|refusal| refusal.to_string())?,
            );
        }
        let id = uuid::Uuid::new_v4().to_string();
        let started = Instant::now();

        let outcome = self
            .run_check(
                &connection,
                &model,
                &instructions,
                &input,
                &questions,
                include_model,
            )
            .await;

        // Settlement (upstream `finally`): cost + report fire on
        // every dispatched outcome, success or failure.
        let (cache_read, cache_write) = if connection.provider == DecisionProviderKind::OpenAi {
            outcome
                .usage
                .as_ref()
                .map(|u| (u.cached_tokens, u.cache_write_tokens))
                .unwrap_or((0, 0))
        } else {
            (0, 0)
        };
        let valid_cache = outcome
            .usage
            .as_ref()
            .is_none_or(|u| cache_read + cache_write <= u.input_tokens);
        let uncached = outcome.usage.as_ref().map(|u| {
            if valid_cache {
                u.input_tokens - cache_read - cache_write
            } else {
                u.input_tokens
            }
        });
        let cost_usd: Option<f64> = if !outcome.dispatched {
            Some(0.0)
        } else if let Some(usage) = &outcome.usage {
            usage.cost.or_else(|| {
                (priced && valid_cache).then(|| {
                    ((uncached.unwrap_or(0) as f64) * svc.rate
                        + (cache_read as f64) * 0.01
                        + (cache_write as f64) * 0.125)
                        / 1_000_000.0
                })
            })
        } else {
            None
        };
        let pricing: &'static str = if !outcome.dispatched {
            "sdk_estimate"
        } else if outcome.usage.as_ref().is_some_and(|u| u.cost.is_some()) {
            "reported"
        } else if outcome.usage.is_some() && priced && valid_cache {
            "sdk_estimate"
        } else {
            "unavailable"
        };
        if let Some(handle) = &reservation {
            handle.settle(cost_usd).await;
            handle.release().await;
        }
        self.report_usage(DecisionUsageReport {
            id,
            provider: connection.provider.as_str().to_string(),
            model: model.clone(),
            category: "review",
            operation,
            status: if outcome.result.is_ok() {
                "succeeded"
            } else {
                "failed"
            },
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            input_tokens: uncached,
            cache_read_tokens: (valid_cache
                && connection.provider == DecisionProviderKind::OpenAi
                && outcome.usage.as_ref().is_some_and(|u| u.has_details))
            .then_some(cache_read),
            cache_write_tokens: (valid_cache
                && connection.provider == DecisionProviderKind::OpenAi
                && outcome.usage.as_ref().is_some_and(|u| u.has_details))
            .then_some(cache_write),
            output_tokens: outcome.usage.as_ref().map(|u| u.output_tokens),
            cost_usd,
            pricing,
            preparation_id: reservation.as_ref().map(|handle| handle.id().to_string()),
        });

        outcome.result
    }
}

impl HttpDecisionModel {
    /// Dispatch + parse + select (upstream `check` try block).
    /// Wrapped failures share upstream's message; the failure
    /// code stays local to this function (see module docs).
    async fn run_check(
        &self,
        connection: &DecisionConnection,
        model: &str,
        instructions: &str,
        input: &Value,
        questions: &[DecisionQuestion],
        include_model: bool,
    ) -> CheckOutcome {
        let wrapped = || "The decision service could not complete the check.".to_string();
        let fail = |usage: Option<ParsedUsage>, dispatched: bool, message: String| CheckOutcome {
            result: Err(message),
            usage,
            dispatched,
        };
        let url = match self.url_for(connection) {
            Ok(url) => url,
            Err(message) => return fail(None, false, message),
        };
        let request_body = decision_request_body(connection, model, instructions, input, questions);
        let dispatched = true;
        let response = match self
            .http
            .post(&url)
            .header("authorization", format!("Bearer {}", connection.key))
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(45))
            .json(&request_body)
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return fail(None, dispatched, wrapped()),
        };
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let text = response.text().await.unwrap_or_default();
            return fail(
                None,
                dispatched,
                if connection.provider == DecisionProviderKind::OpenAi {
                    openai_request_error(status, &text, &connection.key)
                } else {
                    wrapped()
                },
            );
        }
        let text = match response.text().await {
            Ok(text) => text,
            Err(_) => return fail(None, dispatched, wrapped()),
        };
        let body: Value = match serde_json::from_str(&text) {
            Ok(body) => body,
            Err(_) => return fail(None, dispatched, wrapped()),
        };
        let Some(usage) = body.get("usage").and_then(parse_usage) else {
            return fail(None, dispatched, wrapped());
        };
        if !body.is_object() || body.get("answers").is_none() {
            return fail(Some(usage), dispatched, wrapped());
        }
        // Served-model capture (upstream zod `string.max(200)
        // .optional()`): a present non-string or over-long value
        // fails validation for the whole check.
        let served: Option<String> = match body.get("model") {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) if text.chars().count() <= 200 => Some(text.clone()),
            Some(_) => return fail(Some(usage), dispatched, wrapped()),
        };
        let answers: Vec<(String, Value)> = if connection.provider == DecisionProviderKind::OpenAi {
            let Some(items) = body.get("answers").and_then(Value::as_array) else {
                return fail(Some(usage), dispatched, wrapped());
            };
            if items.len() != questions.len() {
                return fail(Some(usage), dispatched, wrapped());
            }
            let mut parsed = Vec::new();
            for item in items {
                let Some(name) = item.get("name").and_then(Value::as_str) else {
                    return fail(Some(usage), dispatched, wrapped());
                };
                if !valid_answer(item) {
                    return fail(Some(usage), dispatched, wrapped());
                }
                parsed.push((name.to_string(), item.clone()));
            }
            parsed
        } else {
            let Some(object) = body.get("answers").and_then(Value::as_object) else {
                return fail(Some(usage), dispatched, wrapped());
            };
            // Strict: exactly the question names, nothing else.
            if object.len() != questions.len()
                || questions.iter().any(|q| !object.contains_key(&q.name))
            {
                return fail(Some(usage), dispatched, wrapped());
            }
            let mut parsed = Vec::new();
            for question in questions {
                let answer = object.get(&question.name).cloned().unwrap_or(Value::Null);
                if !valid_answer(&answer) {
                    return fail(Some(usage), dispatched, wrapped());
                }
                parsed.push((question.name.clone(), answer));
            }
            parsed
        };
        if connection.provider == DecisionProviderKind::OpenAi
            && usage.cached_tokens + usage.cache_write_tokens > usage.input_tokens
        {
            return fail(Some(usage), dispatched, wrapped());
        }
        let mut selected: Vec<Value> = Vec::new();
        for question in questions {
            let Some((_, answer)) = answers.iter().find(|(name, _)| name == &question.name) else {
                return fail(Some(usage), dispatched, wrapped());
            };
            match select_answer(question, answer, connection.provider) {
                Ok(value) => selected.push(value),
                Err(()) => return fail(Some(usage), dispatched, wrapped()),
            }
        }
        let mut out = selected[0].as_object().cloned().unwrap_or_default();
        if selected
            .iter()
            .any(|item| item.get("refused").and_then(Value::as_bool) == Some(true))
        {
            out.insert("refused".to_string(), Value::Bool(true));
        }
        if include_model {
            let mut model_info = Map::new();
            model_info.insert(
                "provider".to_string(),
                Value::String(connection.provider.as_str().to_string()),
            );
            model_info.insert("requested".to_string(), Value::String(model.to_string()));
            if let Some(served) = served {
                model_info.insert("served".to_string(), Value::String(served));
            }
            out.insert("model".to_string(), Value::Object(model_info));
        }
        if questions.len() > 1 {
            let additional: Map<String, Value> = questions
                .iter()
                .skip(1)
                .enumerate()
                .map(|(index, question)| (question.name.clone(), selected[index + 1].clone()))
                .collect();
            out.insert("additional".to_string(), Value::Object(additional));
        }
        CheckOutcome {
            result: Ok(Value::Object(out)),
            usage: Some(usage),
            dispatched,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn http_response(status: u16, body: &str) -> Vec<u8> {
        let reason = if status == 200 { "OK" } else { "Error" };
        format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    async fn serve_once(
        responses: Vec<Vec<u8>>,
    ) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = captured.clone();
        let handle = tokio::spawn(async move {
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut buffer = vec![0u8; 16384];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                sink.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buffer[..read]).to_string());
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        (format!("http://{address}"), captured, handle)
    }

    fn connection(provider: DecisionProviderKind) -> DecisionConnection {
        DecisionConnection {
            provider,
            key: "test-key".to_string(),
            model: None,
            region: None,
        }
    }

    fn choice_question(min_probability: Option<f64>) -> DecisionQuestion {
        DecisionQuestion {
            name: "q".to_string(),
            format: None,
            instructions: None,
            min_probability,
            uncertain_value: Some(json!("unknown")),
            choices: vec![
                nod_ports::DecisionChoice {
                    value: json!("a"),
                    description: "A".to_string(),
                },
                nod_ports::DecisionChoice {
                    value: json!("b"),
                    description: "B".to_string(),
                },
            ],
        }
    }

    fn predicate_question(min_probability: Option<f64>) -> DecisionQuestion {
        DecisionQuestion {
            name: "ok".to_string(),
            format: Some("predicate".to_string()),
            instructions: None,
            min_probability,
            uncertain_value: Some(json!("unsure")),
            choices: vec![
                nod_ports::DecisionChoice {
                    value: Value::Bool(true),
                    description: "yes".to_string(),
                },
                nod_ports::DecisionChoice {
                    value: Value::Bool(false),
                    description: "no".to_string(),
                },
            ],
        }
    }

    fn request(question: DecisionQuestion) -> DecisionRequest {
        DecisionRequest {
            instructions: "judge".to_string(),
            input: json!({ "x": 1 }),
            question,
            additional_questions: Vec::new(),
            include_model: false,
        }
    }

    #[tokio::test]
    async fn openai_predicate_selects_with_probability() {
        let body = json!({
            "answers": [{ "type": "predicate", "probability": 0.9, "name": "ok" }],
            "usage": { "input_tokens": 10, "output_tokens": 2 },
        })
        .to_string();
        let (base, _captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::OpenAi))
            .with_endpoints(DecisionEndpoints {
                openai_base: Some(base),
                ..DecisionEndpoints::default()
            });
        let answer = model
            .check(request(predicate_question(None)), None)
            .await
            .unwrap();
        assert_eq!(answer["ok"], json!(true));
        assert_eq!(answer["choice"], json!(true));
        assert_eq!(answer["probability"], json!(0.9));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn typesafe_noul_uncertain_substitution() {
        let body = json!({
            "answers": { "ok": { "type": "noul", "noul": 0.1 } },
            "usage": { "input_tokens": 5 },
        })
        .to_string();
        let (base, _captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::TypeSafe))
            .with_endpoints(DecisionEndpoints {
                typesafe_url: Some(base),
                ..DecisionEndpoints::default()
            });
        let answer = model
            .check(request(predicate_question(Some(0.95))), None)
            .await
            .unwrap();
        // 1 - 0.1 = 0.9 confidence in `false`, below the 0.95 floor.
        assert_eq!(answer["ok"], json!("unsure"));
        assert_eq!(answer["choice"], json!(false));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn openrouter_choice_validates_mass_and_argmax() {
        let good = json!({
            "answers": { "q": { "type": "choice", "choice": "a", "probabilities": { "a": 0.7, "b": 0.3 } } },
            "usage": { "input_tokens": 8 },
        })
        .to_string();
        let bad = json!({
            "answers": { "q": { "type": "choice", "choice": "b", "probabilities": { "a": 0.7, "b": 0.3 } } },
            "usage": { "input_tokens": 8 },
        })
        .to_string();
        let (base, _c, handle) =
            serve_once(vec![http_response(200, &good), http_response(200, &bad)]).await;
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::OpenRouter))
            .with_endpoints(DecisionEndpoints {
                openrouter_url: Some(base),
                ..DecisionEndpoints::default()
            });
        let answer = model
            .check(request(choice_question(Some(0.5))), None)
            .await
            .unwrap();
        assert_eq!(answer["q"], json!("a"));
        assert_eq!(answer["probability"], json!(0.7));
        let rejected = model
            .check(request(choice_question(Some(0.5))), None)
            .await
            .unwrap_err();
        assert_eq!(
            rejected,
            "The decision service could not complete the check."
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn refusal_propagates_and_duplicate_names_fail_before_dispatch() {
        let body = json!({
            "answers": { "q": { "type": "refusal" } },
            "usage": { "input_tokens": 3 },
        })
        .to_string();
        let (base, captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::TypeSafe))
            .with_endpoints(DecisionEndpoints {
                typesafe_url: Some(base),
                ..DecisionEndpoints::default()
            });
        let answer = model
            .check(request(choice_question(None)), None)
            .await
            .unwrap();
        assert_eq!(answer["refused"], json!(true));
        let mut duplicate = request(choice_question(None));
        duplicate.additional_questions = vec![choice_question(None)];
        let error = model.check(duplicate, None).await.unwrap_err();
        assert_eq!(error, "Decision question names must be unique.");
        // The duplicate check fires before any second request.
        assert_eq!(captured.lock().unwrap().len(), 1);
        handle.await.unwrap();
    }

    #[derive(Default)]
    struct FakeReservation {
        settles: Arc<Mutex<Vec<Option<f64>>>>,
        releases: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl PreparationReservation for FakeReservation {
        fn id(&self) -> &str {
            "reservation-1"
        }

        async fn settle(&self, spent_usd: Option<f64>) {
            self.settles.lock().unwrap().push(spent_usd);
        }

        async fn release(&self) {
            self.releases
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    #[derive(Default, Clone)]
    struct FakeReserve {
        refusal: Option<nod_ports::agent::PreparationRefusal>,
        estimates: Arc<Mutex<Vec<f64>>>,
        settles: Arc<Mutex<Vec<Option<f64>>>>,
        releases: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl PreparationReserve for FakeReserve {
        async fn reserve(
            &self,
            estimate_usd: f64,
        ) -> Result<Arc<dyn PreparationReservation>, nod_ports::agent::PreparationRefusal> {
            self.estimates.lock().unwrap().push(estimate_usd);
            if let Some(refusal) = &self.refusal {
                return Err(refusal.clone());
            }
            Ok(Arc::new(FakeReservation {
                settles: Arc::clone(&self.settles),
                releases: Arc::clone(&self.releases),
            }))
        }
    }

    #[tokio::test]
    async fn declined_preparation_reserve_never_dispatches_and_reports_no_usage() {
        let body = json!({
            "answers": [{ "type": "predicate", "probability": 0.9, "name": "ok" }],
            "usage": { "input_tokens": 10, "output_tokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let fake = FakeReserve {
            refusal: Some(nod_ports::agent::PreparationRefusal::Declined { maximum_usd: 5.0 }),
            ..FakeReserve::default()
        };
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink_reports = reports.clone();
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::OpenAi))
            .with_endpoints(DecisionEndpoints {
                openai_base: Some(base),
                ..DecisionEndpoints::default()
            })
            .with_preparation_reserve(Arc::new(fake.clone()))
            .with_usage_sink(Arc::new(move |report| {
                sink_reports.lock().unwrap().push(report);
            }));
        let error = model
            .check(request(predicate_question(None)), None)
            .await
            .unwrap_err();
        handle.abort();
        assert_eq!(error, nod_ports::agent::preparation_limit_message(5.0));
        assert_ne!(error, "The decision service could not complete the check.");
        // Estimate over the exact dispatched body at the 0.125 floor
        // (OpenAI service rate 0.1 < 0.125).
        let expected_body = decision_request_body(
            &connection(DecisionProviderKind::OpenAi),
            "gpt-6-luna",
            "judge",
            &json!({ "x": 1 }),
            &[predicate_question(None)],
        );
        assert_eq!(
            *fake.estimates.lock().unwrap(),
            vec![decision_estimate_usd(&expected_body, 0.1)]
        );
        assert!(fake.settles.lock().unwrap().is_empty());
        assert!(captured.lock().unwrap().is_empty());
        assert!(reports.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn accepted_preparation_reserve_settles_and_releases_once() {
        let body = json!({
            "answers": [{ "type": "predicate", "probability": 0.9, "name": "ok" }],
            "usage": { "input_tokens": 10, "output_tokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let fake = FakeReserve::default();
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink_reports = reports.clone();
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::OpenAi))
            .with_endpoints(DecisionEndpoints {
                openai_base: Some(base),
                ..DecisionEndpoints::default()
            })
            .with_preparation_reserve(Arc::new(fake.clone()))
            .with_usage_sink(Arc::new(move |report| {
                sink_reports.lock().unwrap().push(report);
            }));
        let answer = model
            .check(request(predicate_question(None)), None)
            .await
            .unwrap();
        handle.await.unwrap();
        assert_eq!(answer["ok"], json!(true));
        assert_eq!(captured.lock().unwrap().len(), 1);
        assert_eq!(fake.estimates.lock().unwrap().len(), 1);
        // Settled at the reported sdk cost: 10 tokens * 0.1 / 1e6.
        assert_eq!(*fake.settles.lock().unwrap(), vec![Some(0.000001)]);
        assert_eq!(fake.releases.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(reports.lock().unwrap().len(), 1);
        // The report carries the reservation id so the ledger
        // recording layer can stamp `preparationId` on the row.
        assert_eq!(
            reports.lock().unwrap()[0].preparation_id.as_deref(),
            Some("reservation-1")
        );
    }

    #[tokio::test]
    async fn unpriced_decision_model_refuses_preparation_without_dispatch() {
        let body = json!({
            "answers": [{ "type": "predicate", "probability": 0.9, "name": "ok" }],
            "usage": { "input_tokens": 10, "output_tokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let fake = FakeReserve::default();
        let mut conn = connection(DecisionProviderKind::OpenAi);
        conn.model = Some("custom-unpriced".to_string());
        let model = HttpDecisionModel::new(conn)
            .with_endpoints(DecisionEndpoints {
                openai_base: Some(base),
                ..DecisionEndpoints::default()
            })
            .with_preparation_reserve(Arc::new(fake.clone()));
        let error = model
            .check(request(predicate_question(None)), None)
            .await
            .unwrap_err();
        handle.abort();
        assert_eq!(error, nod_ports::agent::PREPARATION_UNAVAILABLE_MESSAGE);
        assert!(fake.estimates.lock().unwrap().is_empty());
        assert!(captured.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn usage_sink_receives_reported_cost() {
        let body = json!({
            "answers": { "q": { "type": "choice", "choice": "a" } },
            "usage": { "input_tokens": 100, "output_tokens": 1, "cost": 0.0042 },
        })
        .to_string();
        let (base, _c, handle) = serve_once(vec![http_response(200, &body)]).await;
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink_reports = reports.clone();
        let model = HttpDecisionModel::new(connection(DecisionProviderKind::TypeSafe))
            .with_endpoints(DecisionEndpoints {
                typesafe_url: Some(base),
                ..DecisionEndpoints::default()
            })
            .with_usage_sink(Arc::new(move |report| {
                sink_reports.lock().unwrap().push(report);
            }));
        model
            .check(request(choice_question(None)), None)
            .await
            .unwrap();
        {
            let reports = reports.lock().unwrap();
            assert_eq!(reports.len(), 1);
            assert_eq!(reports[0].pricing, "reported");
            assert_eq!(reports[0].cost_usd, Some(0.0042));
            assert_eq!(reports[0].category, "review");
        }
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn openrouter_catalog_filters_and_caches() {
        let body = json!({ "data": [
            { "id": "keep", "architecture": { "input_modalities": ["text"], "output_modalities": ["decisions"] }, "endpoints": ["/api/alpha/decisions"] },
            { "id": "wrong-out", "architecture": { "input_modalities": ["text"], "output_modalities": ["text"] }, "endpoints": ["/api/alpha/decisions"] },
            { "id": "wrong-endpoint", "architecture": { "input_modalities": ["text"], "output_modalities": ["decisions"] }, "endpoints": ["/api/chat"] },
        ] })
        .to_string();
        let (base, captured, handle) = serve_once(vec![http_response(200, &body)]).await;
        let catalog = OpenRouterDecisionCatalog::with_url(base);
        let http = reqwest::Client::new();
        let first = catalog.models(&http, "k1").await.unwrap();
        assert!(first.contains("keep"));
        assert!(!first.contains("wrong-out"));
        assert!(!first.contains("wrong-endpoint"));
        let second = catalog.models(&http, "k1").await.unwrap();
        assert!(second.contains("keep"));
        // Second call served from the 300 s cache: one request total.
        assert_eq!(captured.lock().unwrap().len(), 1);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn malformed_openrouter_decision_catalog_keeps_previous_cache() {
        let valid = json!({"data": [{
            "id": "known",
            "architecture": {"input_modalities": ["text"], "output_modalities": ["decisions"]},
            "endpoints": ["/api/alpha/decisions"]
        }]});
        let malformed = json!({"data": [{"id": 42}]});
        let (base, _, handle) = serve_once(vec![
            http_response(200, &valid.to_string()),
            http_response(200, &malformed.to_string()),
            http_response(200, r#"{"data":[]}"#),
        ])
        .await;
        let catalog = OpenRouterDecisionCatalog::with_url(base);
        let http = reqwest::Client::new();
        assert!(
            catalog
                .models(&http, "key")
                .await
                .unwrap()
                .contains("known")
        );
        catalog.cached.lock().unwrap().as_mut().unwrap().1 = Instant::now();
        assert!(catalog.models(&http, "key").await.is_err());
        assert!(
            catalog
                .cached
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .2
                .contains("known")
        );
        assert!(catalog.models(&http, "key").await.unwrap().is_empty());
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn unconfigured_model_short_circuits() {
        let model = HttpDecisionModel::unconfigured().with_configured(false);
        assert_eq!(model.configured(), Some(false));
        assert!(model.has_select());
        assert!(model.select().await.is_none());
        let answer = model
            .check(request(choice_question(None)), None)
            .await
            .unwrap();
        assert_eq!(answer, Value::Null);
    }

    #[test]
    fn openai_region_validation() {
        assert_eq!(openai_base_url(None).unwrap(), "https://api.openai.com/v1");
        assert_eq!(
            openai_base_url(Some("eu")).unwrap(),
            "https://eu.api.openai.com/v1"
        );
        assert_eq!(
            openai_base_url(Some("evil.example.com")),
            Err("Choose an OpenAI API region.".to_string())
        );
    }
}
