//! HTTP LLM clients over `reqwest`, replacing the Pi AI wire layer
//! (`@earendil-works/pi-ai`) for the single-shot completion and
//! model-discovery calls Nod makes outside the agent runtime.
//! Wire shapes follow the provider APIs Pi targets: Anthropic
//! Messages, OpenAI Chat Completions and Responses, Google
//! generateContent, and generic OpenAI-compatible endpoints
//! (including routers such as OpenRouter).
//!
//! Catalog enrichment data comes from the public models.dev
//! snapshot (`https://models.dev/api.json`), the same dataset Pi
//! builds its bundled catalog from; pricing there is USD per
//! million tokens.

use serde_json::{Map, Value};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default)]
pub struct AgentImage {
    pub media_type: String,
    /// Base64-encoded image bytes.
    pub data: String,
}

#[derive(Debug, Clone)]
pub struct CompletionRequest {
    pub system: String,
    pub prompt: String,
    pub model: String,
    /// Optional JSON Schema for structured output.
    pub schema: Option<Value>,
    pub images: Vec<AgentImage>,
}

#[derive(Debug, Clone, Default)]
pub struct CompletionUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
}

#[derive(Debug, Clone)]
pub struct CompletionResponse {
    pub text: String,
    pub usage: CompletionUsage,
}

#[derive(Debug, Clone, Default)]
pub struct ModelCost {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

#[derive(Debug, Clone)]
pub struct DiscoveredModel {
    pub id: String,
    pub name: Option<String>,
    pub context_window: Option<u64>,
    pub max_tokens: Option<u64>,
    pub cost: Option<ModelCost>,
    pub input_modalities: Vec<String>,
    pub reasoning: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("provider answered HTTP {status}: {detail}")]
    Http { status: u16, detail: String },
    #[error("provider request failed: {message}")]
    Network { message: String },
    #[error("provider response was invalid: {message}")]
    Decode { message: String },
}

impl ProviderError {
    pub fn retryable(&self) -> bool {
        match self {
            ProviderError::Network { .. } => true,
            ProviderError::Http { status, .. } => {
                matches!(status, 408 | 409 | 425 | 429) || *status >= 500
            }
            ProviderError::Decode { .. } => false,
        }
    }

    fn http(status: u16, detail: String) -> Self {
        ProviderError::Http { status, detail }
    }
}

fn number_field(value: &Value, key: &str) -> Option<f64> {
    value.get(key).and_then(Value::as_f64)
}

fn u64_field(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64).or_else(|| {
        value
            .get(key)
            .and_then(Value::as_f64)
            .filter(|n| n.is_finite() && *n >= 0.0)
            .map(|n| n as u64)
    })
}

fn string_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Extracts a human message from a provider error body without ever
/// echoing the credential back.
fn error_detail(body: &str, api_key: &str) -> String {
    let mut detail = body.trim().to_string();
    if let Ok(parsed) = serde_json::from_str::<Value>(body) {
        for path in [
            &["error", "message"][..],
            &["message"][..],
            &["error"][..],
            &["detail"][..],
        ] {
            let mut cursor = &parsed;
            for segment in path {
                cursor = cursor.get(*segment).unwrap_or(&Value::Null);
            }
            if let Some(message) = cursor.as_str()
                && !message.is_empty()
            {
                detail = message.to_string();
                break;
            }
        }
    }
    detail = detail.chars().take(500).collect();
    if !api_key.is_empty() {
        detail = detail.replace(api_key, "[redacted]");
    }
    if detail.is_empty() {
        detail = "the provider returned no detail".to_string();
    }
    detail
}

/// A chat client bound to one connection's wire API, base URL and
/// credential. Dispatches on the Pi `api` identifier stored in the
/// model definition spec.
pub struct ChatClient {
    http: reqwest::Client,
    api: String,
    base_url: String,
    api_key: String,
    workspace_id: Option<String>,
}

impl ChatClient {
    pub fn new(api: &str, base_url: &str, api_key: &str, workspace_id: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(300))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap_or_default();
        Self {
            http,
            api: api.to_string(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            workspace_id,
        }
    }

    pub fn with_http_client(
        http: reqwest::Client,
        api: &str,
        base_url: &str,
        api_key: &str,
        workspace_id: Option<String>,
    ) -> Self {
        Self {
            http,
            api: api.to_string(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            workspace_id,
        }
    }

    fn auth_header(&self) -> String {
        format!("Bearer {}", self.api_key)
    }

    async fn send_json(&self, request: reqwest::RequestBuilder) -> Result<Value, ProviderError> {
        let response = request
            .send()
            .await
            .map_err(|error| ProviderError::Network {
                message: error_detail(&error.to_string(), &self.api_key),
            })?;
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        if status >= 400 {
            return Err(ProviderError::http(
                status,
                error_detail(&body, &self.api_key),
            ));
        }
        serde_json::from_str(&body).map_err(|error| ProviderError::Decode {
            message: error.to_string(),
        })
    }

    pub async fn complete(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        match self.api.as_str() {
            "anthropic-messages" => self.complete_anthropic(request).await,
            "openai-responses" => self.complete_responses(request).await,
            "google-generative-ai" => self.complete_google(request).await,
            _ => self.complete_chat(request).await,
        }
    }

    async fn complete_anthropic(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        let mut content: Vec<Value> = vec![json_text_block(&request.prompt)];
        for image in &request.images {
            content.push(serde_json::json!({
                "type": "image",
                "source": { "type": "base64", "media_type": image.media_type, "data": image.data },
            }));
        }
        let mut body = serde_json::json!({
            "model": request.model,
            "max_tokens": 16384,
            "system": request.system,
            "messages": [{ "role": "user", "content": content }],
        });
        if let Some(schema) = &request.schema {
            body["output_config"] = serde_json::json!({
                "format": { "type": "json_schema", "schema": schema },
            });
        }
        let mut builder = self
            .http
            .post(format!("{}/v1/messages", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body);
        if let Some(workspace) = &self.workspace_id {
            builder = builder.header("anthropic-workspace-id", workspace);
        }
        let parsed = self.send_json(builder).await?;
        let mut text = String::new();
        if let Some(blocks) = parsed.get("content").and_then(Value::as_array) {
            for block in blocks {
                if block.get("type").and_then(Value::as_str) == Some("text")
                    && let Some(chunk) = block.get("text").and_then(Value::as_str)
                {
                    text.push_str(chunk);
                }
            }
        }
        let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
        Ok(CompletionResponse {
            text,
            usage: CompletionUsage {
                input_tokens: u64_field(&usage, "input_tokens").unwrap_or(0),
                output_tokens: u64_field(&usage, "output_tokens").unwrap_or(0),
                cache_read_tokens: u64_field(&usage, "cache_read_input_tokens").unwrap_or(0),
                cache_write_tokens: u64_field(&usage, "cache_creation_input_tokens").unwrap_or(0),
            },
        })
    }

    async fn complete_chat(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        let mut user_content: Vec<Value> = vec![serde_json::json!({
            "type": "text",
            "text": request.prompt,
        })];
        for image in &request.images {
            user_content.push(serde_json::json!({
                "type": "image_url",
                "image_url": { "url": format!("data:{};base64,{}", image.media_type, image.data) },
            }));
        }
        let user: Value = if request.images.is_empty() {
            serde_json::json!({ "role": "user", "content": request.prompt })
        } else {
            serde_json::json!({ "role": "user", "content": user_content })
        };
        let mut body = serde_json::json!({
            "model": request.model,
            "messages": [
                { "role": "system", "content": request.system },
                user,
            ],
        });
        if let Some(schema) = &request.schema {
            body["response_format"] = serde_json::json!({
                "type": "json_schema",
                "json_schema": { "name": "nod_response", "schema": schema, "strict": true },
            });
        }
        let parsed = self
            .send_json(
                self.http
                    .post(format!("{}/chat/completions", self.base_url))
                    .header("Authorization", self.auth_header())
                    .json(&body),
            )
            .await?;
        let message = parsed
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|choices| choices.first())
            .and_then(|choice| choice.get("message"))
            .cloned()
            .unwrap_or(Value::Null);
        let text = text_content(&message.get("content").cloned().unwrap_or(Value::Null));
        let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
        let details = usage
            .get("prompt_tokens_details")
            .cloned()
            .unwrap_or(Value::Null);
        Ok(CompletionResponse {
            text,
            usage: CompletionUsage {
                input_tokens: u64_field(&usage, "prompt_tokens").unwrap_or(0),
                output_tokens: u64_field(&usage, "completion_tokens").unwrap_or(0),
                cache_read_tokens: u64_field(&details, "cached_tokens").unwrap_or(0),
                cache_write_tokens: 0,
            },
        })
    }

    async fn complete_responses(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        let input: Value = if request.images.is_empty() {
            Value::String(request.prompt.clone())
        } else {
            let mut parts: Vec<Value> = vec![serde_json::json!({
                "type": "input_text",
                "text": request.prompt,
            })];
            for image in &request.images {
                parts.push(serde_json::json!({
                    "type": "input_image",
                    "image_url": format!("data:{};base64,{}", image.media_type, image.data),
                }));
            }
            serde_json::json!([{ "role": "user", "content": parts }])
        };
        let mut body = serde_json::json!({
            "model": request.model,
            "instructions": request.system,
            "input": input,
        });
        if let Some(schema) = &request.schema {
            body["text"] = serde_json::json!({
                "format": {
                    "type": "json_schema",
                    "name": "nod_response",
                    "schema": schema,
                    "strict": true,
                },
            });
        }
        let parsed = self
            .send_json(
                self.http
                    .post(format!("{}/responses", self.base_url))
                    .header("Authorization", self.auth_header())
                    .json(&body),
            )
            .await?;
        let mut text = parsed
            .get("output_text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if text.is_empty()
            && let Some(outputs) = parsed.get("output").and_then(Value::as_array)
        {
            for item in outputs {
                if let Some(parts) = item.get("content").and_then(Value::as_array) {
                    for part in parts {
                        if let Some(chunk) = part.get("text").and_then(Value::as_str) {
                            text.push_str(chunk);
                        }
                    }
                }
            }
        }
        let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
        let details = usage
            .get("input_tokens_details")
            .cloned()
            .unwrap_or(Value::Null);
        Ok(CompletionResponse {
            text,
            usage: CompletionUsage {
                input_tokens: u64_field(&usage, "input_tokens").unwrap_or(0),
                output_tokens: u64_field(&usage, "output_tokens").unwrap_or(0),
                cache_read_tokens: u64_field(&details, "cached_tokens").unwrap_or(0),
                cache_write_tokens: 0,
            },
        })
    }

    async fn complete_google(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        let mut parts: Vec<Value> = vec![serde_json::json!({ "text": request.prompt })];
        for image in &request.images {
            parts.push(serde_json::json!({
                "inlineData": { "mimeType": image.media_type, "data": image.data },
            }));
        }
        let mut generation_config = Map::new();
        if request.schema.is_some() {
            generation_config.insert(
                "responseMimeType".into(),
                Value::String("application/json".into()),
            );
            generation_config.insert(
                "responseSchema".into(),
                request.schema.clone().expect("schema checked"),
            );
        }
        let body = serde_json::json!({
            "systemInstruction": { "parts": [{ "text": request.system }] },
            "contents": [{ "parts": parts }],
            "generationConfig": Value::Object(generation_config),
        });
        let url = format!(
            "{}/v1beta/models/{}:generateContent",
            self.base_url, request.model
        );
        let parsed = self
            .send_json(
                self.http
                    .post(url)
                    .header("x-goog-api-key", &self.api_key)
                    .json(&body),
            )
            .await?;
        let mut text = String::new();
        if let Some(candidates) = parsed.get("candidates").and_then(Value::as_array)
            && let Some(first) = candidates.first()
            && let Some(parts) = first
                .get("content")
                .and_then(|content| content.get("parts"))
                .and_then(Value::as_array)
        {
            for part in parts {
                if let Some(chunk) = part.get("text").and_then(Value::as_str) {
                    text.push_str(chunk);
                }
            }
        }
        let usage = parsed.get("usageMetadata").cloned().unwrap_or(Value::Null);
        Ok(CompletionResponse {
            text,
            usage: CompletionUsage {
                input_tokens: u64_field(&usage, "promptTokenCount").unwrap_or(0),
                output_tokens: u64_field(&usage, "candidatesTokenCount").unwrap_or(0),
                cache_read_tokens: u64_field(&usage, "cachedContentTokenCount").unwrap_or(0),
                cache_write_tokens: 0,
            },
        })
    }

    /// Lists models from the provider endpoint. `per_million`
    /// converts per-token router pricing to USD per million tokens
    /// (1_000_000 for OpenRouter-style pricing).
    pub async fn list_models(
        &self,
        per_million: f64,
    ) -> Result<Vec<DiscoveredModel>, ProviderError> {
        match self.api.as_str() {
            "anthropic-messages" => self.list_anthropic().await,
            "google-generative-ai" => self.list_google().await,
            _ => self.list_openai(per_million).await,
        }
    }

    async fn list_anthropic(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let mut builder = self
            .http
            .get(format!("{}/v1/models?limit=1000", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01");
        if let Some(workspace) = &self.workspace_id {
            builder = builder.header("anthropic-workspace-id", workspace);
        }
        let parsed = self.send_json(builder).await?;
        let mut models = Vec::new();
        if let Some(items) = parsed.get("data").and_then(Value::as_array) {
            for item in items {
                let Some(id) = item.get("id").and_then(Value::as_str) else {
                    continue;
                };
                models.push(DiscoveredModel {
                    id: id.to_string(),
                    name: item
                        .get("display_name")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    context_window: u64_field(item, "max_input_tokens"),
                    max_tokens: u64_field(item, "max_tokens"),
                    cost: None,
                    input_modalities: Vec::new(),
                    reasoning: false,
                });
            }
        }
        Ok(models)
    }

    async fn list_google(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(
                self.http
                    .get(format!("{}/v1beta/models?pageSize=1000", self.base_url))
                    .header("x-goog-api-key", &self.api_key),
            )
            .await?;
        let mut models = Vec::new();
        if let Some(items) = parsed.get("models").and_then(Value::as_array) {
            for item in items {
                let methods = string_list(item.get("supportedGenerationMethods"));
                if !methods.iter().any(|method| method == "generateContent") {
                    continue;
                }
                let Some(full_name) = item.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let id = full_name.strip_prefix("models/").unwrap_or(full_name);
                models.push(DiscoveredModel {
                    id: id.to_string(),
                    name: item
                        .get("displayName")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                    context_window: u64_field(item, "inputTokenLimit"),
                    max_tokens: u64_field(item, "outputTokenLimit"),
                    cost: None,
                    input_modalities: Vec::new(),
                    reasoning: false,
                });
            }
        }
        Ok(models)
    }

    async fn list_openai(&self, per_million: f64) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(
                self.http
                    .get(format!("{}/models", self.base_url))
                    .header("Authorization", self.auth_header()),
            )
            .await?;
        let mut models = Vec::new();
        if let Some(items) = parsed.get("data").and_then(Value::as_array) {
            for item in items {
                let Some(id) = item.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let context_window = u64_field(item, "context_length")
                    .or_else(|| u64_field(item, "context_window"))
                    .or_else(|| u64_field(item, "max_model_len"));
                let architecture = item.get("architecture").cloned().unwrap_or(Value::Null);
                let mut modalities = string_list(architecture.get("input_modalities"));
                if modalities.is_empty()
                    && let Some(modality) = architecture.get("modality").and_then(Value::as_str)
                {
                    modalities = modality
                        .split('+')
                        .map(|part| match part {
                            "text" => "text".to_string(),
                            "image" => "image".to_string(),
                            "audio" => "audio".to_string(),
                            other => other.to_string(),
                        })
                        .collect();
                }
                let reasoning = item.get("reasoning").is_some_and(|value| {
                    value.as_bool().unwrap_or(false) || value.get("supported_efforts").is_some()
                });
                let cost = item.get("pricing").and_then(|pricing| {
                    let scale = |key: &str| -> Option<f64> {
                        pricing
                            .get(key)
                            .and_then(|v| v.as_str())
                            .and_then(|text| text.parse::<f64>().ok())
                            .or_else(|| pricing.get(key).and_then(Value::as_f64))
                            .map(|per_token| per_token * per_million)
                    };
                    match (scale("prompt"), scale("completion")) {
                        (Some(input), Some(output)) => Some(ModelCost {
                            input,
                            output,
                            cache_read: scale("input_cache_read").unwrap_or(0.0),
                            cache_write: scale("input_cache_write").unwrap_or(0.0),
                        }),
                        _ => None,
                    }
                });
                models.push(DiscoveredModel {
                    id: id.to_string(),
                    name: item.get("name").and_then(Value::as_str).map(str::to_string),
                    context_window,
                    max_tokens: None,
                    cost,
                    input_modalities: modalities,
                    reasoning,
                });
            }
        }
        Ok(models)
    }
}

fn json_text_block(text: &str) -> Value {
    serde_json::json!({ "type": "text", "text": text })
}

fn text_content(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => {
            let mut text = String::new();
            for part in parts {
                if let Some(chunk) = part.get("text").and_then(Value::as_str) {
                    text.push_str(chunk);
                }
            }
            text
        }
        _ => String::new(),
    }
}

/// One-off authenticated GET returning parsed JSON, for discovery
/// calls that do not fit the chat families (voice catalogues,
/// workspace listing, gateway checks). `secrets` are scrubbed from
/// any error detail.
pub async fn get_json(
    url: &str,
    headers: &[(&str, String)],
    secrets: &[String],
) -> Result<Value, ProviderError> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default();
    let mut builder = http.get(url);
    for (name, value) in headers {
        builder = builder.header(*name, value);
    }
    let scrub = |text: &str| -> String {
        let mut detail = text.chars().take(500).collect::<String>();
        for secret in secrets {
            if secret.len() >= 4 {
                detail = detail.replace(secret.as_str(), "[redacted]");
            }
        }
        detail
    };
    let response = builder
        .send()
        .await
        .map_err(|error| ProviderError::Network {
            message: scrub(&error.to_string()),
        })?;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if status >= 400 {
        return Err(ProviderError::http(status, scrub(&body)));
    }
    serde_json::from_str(&body).map_err(|error| ProviderError::Decode {
        message: error.to_string(),
    })
}

const MODELS_DEV_URL: &str = "https://models.dev/api.json";
const MODELS_DEV_TTL: Duration = Duration::from_secs(3600);

fn models_dev_cache() -> &'static Mutex<Option<(Instant, Value)>> {
    static CACHE: OnceLock<Mutex<Option<(Instant, Value)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

/// Fetches (and caches for one hour) the public models.dev catalog.
/// Returns the raw snapshot: `{ providerId: { models: { id: entry } } }`.
pub async fn fetch_models_dev() -> Result<Value, ProviderError> {
    {
        let cache = models_dev_cache().lock().expect("models.dev cache lock");
        if let Some((fetched_at, snapshot)) = &*cache
            && fetched_at.elapsed() < MODELS_DEV_TTL
        {
            return Ok(snapshot.clone());
        }
    }
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default();
    let response =
        http.get(MODELS_DEV_URL)
            .send()
            .await
            .map_err(|error| ProviderError::Network {
                message: error.to_string(),
            })?;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if status >= 400 {
        return Err(ProviderError::http(
            status,
            error_detail(&body, MODELS_DEV_URL),
        ));
    }
    let snapshot: Value = serde_json::from_str(&body).map_err(|error| ProviderError::Decode {
        message: error.to_string(),
    })?;
    let mut cache = models_dev_cache().lock().expect("models.dev cache lock");
    *cache = Some((Instant::now(), snapshot.clone()));
    Ok(snapshot)
}

/// Looks up one model entry in a models.dev snapshot.
pub fn models_dev_entry<'a>(
    snapshot: &'a Value,
    provider: &str,
    model_id: &str,
) -> Option<&'a Value> {
    snapshot
        .get(provider)
        .and_then(|entry| entry.get("models"))
        .and_then(|models| models.get(model_id))
}

/// USD per-million-token rates from a models.dev entry.
pub fn models_dev_cost(entry: &Value) -> Option<ModelCost> {
    let cost = entry.get("cost")?;
    Some(ModelCost {
        input: number_field(cost, "input")?,
        output: number_field(cost, "output")?,
        cache_read: number_field(cost, "cache_read").unwrap_or(0.0),
        cache_write: number_field(cost, "cache_write").unwrap_or(0.0),
    })
}

pub fn models_dev_context_window(entry: &Value) -> Option<u64> {
    u64_field(entry.get("limit")?, "context")
}

pub fn models_dev_max_tokens(entry: &Value) -> Option<u64> {
    u64_field(entry.get("limit")?, "output")
}

pub fn models_dev_input_modalities(entry: &Value) -> Vec<String> {
    string_list(entry.pointer("/modalities/input"))
}

pub fn models_dev_reasoning(entry: &Value) -> bool {
    entry
        .get("reasoning")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

pub fn models_dev_name(entry: &Value) -> Option<String> {
    entry
        .get("name")
        .and_then(Value::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn serve_once(responses: Vec<Vec<u8>>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            for response in responses {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut buffer = vec![0u8; 8192];
                let _ = socket.read(&mut buffer).await;
                let _ = socket.write_all(&response).await;
                let _ = socket.shutdown().await;
            }
        });
        (format!("http://{address}"), handle)
    }

    fn http_response(body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn chat_completion_and_model_listing_parse() {
        let completion = json!({
            "choices": [{ "message": { "content": "{\"ok\":true}" } }],
            "usage": { "prompt_tokens": 12, "completion_tokens": 4, "prompt_tokens_details": { "cached_tokens": 3 } },
        })
        .to_string();
        let listing = json!({
            "data": [
                { "id": "m1", "context_length": 128000 },
                { "id": "m2", "pricing": { "prompt": "0.000003", "completion": "0.000015" }, "architecture": { "input_modalities": ["text", "image"] }, "reasoning": { "supported_efforts": ["high"] } },
            ],
        })
        .to_string();
        let (base, handle) =
            serve_once(vec![http_response(&completion), http_response(&listing)]).await;
        let client = ChatClient::new("openai-completions", &base, "test-key", None);
        let reply = client
            .complete(&CompletionRequest {
                system: "sys".into(),
                prompt: "hi".into(),
                model: "m1".into(),
                schema: None,
                images: vec![],
            })
            .await
            .unwrap();
        assert_eq!(reply.text, "{\"ok\":true}");
        assert_eq!(reply.usage.input_tokens, 12);
        assert_eq!(reply.usage.cache_read_tokens, 3);
        let models = client.list_models(1_000_000.0).await.unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].context_window, Some(128_000));
        let cost = models[1].cost.as_ref().unwrap();
        assert!((cost.input - 3.0).abs() < 1e-9);
        assert!(models[1].reasoning);
        assert!(models[1].input_modalities.iter().any(|m| m == "image"));
        handle.await.unwrap();
    }

    #[test]
    fn models_dev_accessors_read_snapshot_shape() {
        let snapshot = json!({
            "anthropic": { "models": {
                "claude-x": {
                    "name": "Claude X",
                    "reasoning": true,
                    "cost": { "input": 3.0, "output": 15.0, "cache_read": 0.3, "cache_write": 3.75 },
                    "limit": { "context": 200000, "output": 64000 },
                    "modalities": { "input": ["text", "image"], "output": ["text"] },
                },
            }},
        });
        let entry = models_dev_entry(&snapshot, "anthropic", "claude-x").unwrap();
        let cost = models_dev_cost(entry).unwrap();
        assert_eq!(cost.input, 3.0);
        assert_eq!(cost.cache_write, 3.75);
        assert_eq!(models_dev_context_window(entry), Some(200_000));
        assert_eq!(models_dev_max_tokens(entry), Some(64_000));
        assert!(models_dev_reasoning(entry));
        assert_eq!(
            models_dev_input_modalities(entry),
            vec!["text".to_string(), "image".to_string()]
        );
        assert!(models_dev_entry(&snapshot, "anthropic", "missing").is_none());
    }
}
