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
//!
//! GAP-2 provider rows (plan `/tmp/nod-gap2-llm-plan.md`): Bedrock
//! Converse and Vertex publishers inference arms, Mistral-native
//! and Azure Responses arms, long-tail provider wire table,
//! bedrock/vertex/radius catalog helpers, and endpoint (Ollama /
//! LM Studio / Bifrost) enrichment live here. Wire shapes whose
//! evidence is not yet pinned (Pi `pi-messages` SSE,
//! `openai-codex-responses`, `openrouter-images`, qwen-token-plan
//! endpoint tuples) stay fail-closed seams — see
//! [`unsupported_wire_api`] — rather than guessed transports.
//! `nodFetch` attribution headers (plan G23) remain the parity
//! audit's deliberate omission (SEAM-DESIGN): the exact header
//! names/values come from Pi's `getIdentityHeaders`, which is
//! not pinned in this tree, so none are invented here.

use nod_ports::agent::{ModelEffortConfig, PreparationPricing, clamp_thinking_level};
use serde_json::{Map, Value};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Mutex;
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
    /// Canonical effort + model thinking metadata, resolved by
    /// the caller from the stored selection and model spec.
    /// `None` (or a non-reasoning config) emits no
    /// thinking/reasoning wire fields.
    pub effort: Option<ModelEffortConfig>,
    /// Output-token ceiling override (upstream observer cap,
    /// f5be4dec): `Some(cap)` clamps the wire output limit to at
    /// most `cap`; `None` keeps each builder's default.
    pub max_tokens: Option<u64>,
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

/// One model-facing tool definition for the tool-call request path
/// (Phase 4 Slice 4). Provider-neutral: each wire API's tool shape is
/// built from this in the `*_tools_body` mappers below. `parameters`
/// is a JSON Schema value.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolDef {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

impl ToolDef {
    pub fn new(name: impl Into<String>, description: impl Into<String>, parameters: Value) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            parameters,
        }
    }
}

/// Tool-selection directive for one tool-call request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ToolChoice {
    #[default]
    Auto,
    None,
    Required,
    Named(String),
}

/// One tool call emitted by the model. `arguments` is the parsed
/// JSON object the provider sent (a string on some wire APIs).
#[derive(Debug, Clone, PartialEq)]
pub struct ToolCallReq {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

/// One normalized recording handed to the chat wire: base64 WAV
/// bytes (16 kHz mono upstream; normalization rides the local
/// speech sidecar `decode` job, see `speech.rs`). The session
/// layer resolves artifact ids to these parts before the
/// provider call — file identity never crosses this boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioFileData {
    pub wav_base64: String,
}

impl AudioFileData {
    pub fn new(wav_base64: impl Into<String>) -> Self {
        Self {
            wav_base64: wav_base64.into(),
        }
    }
}

/// Upstream native-audio caps (`providers/pi/audio.ts`
/// `nativeAudioRequest`): 25 MB per source file, 20 MB total WAV.
pub const AUDIO_FILE_MAX_BYTES: usize = 25 * 1024 * 1024;
pub const AUDIO_TOTAL_MAX_BYTES: usize = 20 * 1024 * 1024;

/// Upstream exact error strings for native-audio failures.
pub const MISSING_AUDIO_MESSAGE: &str =
    "This recording could not be sent to the model. Send it again or choose a text-only model.";
pub const AUDIO_FILE_TOO_LARGE_MESSAGE: &str =
    "The recording is too large. Send a shorter voice message.";
pub const AUDIO_TOTAL_TOO_LARGE_MESSAGE: &str =
    "These recordings are too long to send together. Send a shorter voice message.";

/// Upstream `readsNativeAudio` gate (`providers/pi/audio.ts`):
/// only OpenAI's `gpt-audio-1.5` on the openai-completions wire
/// takes native `input_audio` parts.
pub fn reads_native_audio(provider: &str, model_id: &str, api: &str) -> bool {
    provider == "openai" && model_id == "gpt-audio-1.5" && api == "openai-completions"
}

/// Upstream recording MIME allowlist (`providers/pi/
/// audio-codec.ts`): the formats the normalizer accepts.
pub fn native_audio_supported_mime(mime_type: &str) -> bool {
    let mime = mime_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    matches!(
        mime.as_str(),
        "audio/wav"
            | "audio/x-wav"
            | "audio/webm"
            | "audio/mpeg"
            | "audio/mp3"
            | "audio/ogg"
            | "audio/opus"
    )
}

fn base64_decoded_len(encoded: &str) -> usize {
    let padding = encoded.chars().rev().take_while(|c| *c == '=').count();
    encoded.len() / 4 * 3 - padding.min(encoded.len() / 4 * 3)
}

fn validate_audio_sizes(sizes: &[usize]) -> Result<(), ProviderError> {
    let mut total = 0usize;
    for size in sizes {
        if *size > AUDIO_FILE_MAX_BYTES {
            return Err(ProviderError::Decode {
                message: AUDIO_FILE_TOO_LARGE_MESSAGE.to_string(),
            });
        }
        total += size;
        if total > AUDIO_TOTAL_MAX_BYTES {
            return Err(ProviderError::Decode {
                message: AUDIO_TOTAL_TOO_LARGE_MESSAGE.to_string(),
            });
        }
    }
    Ok(())
}

/// Enforce the upstream caps over normalized WAV parts before
/// they ride a request (upstream throws the same strings).
pub fn validate_native_audio(audio: &[AudioFileData]) -> Result<(), ProviderError> {
    let sizes: Vec<usize> = audio
        .iter()
        .map(|file| base64_decoded_len(&file.wav_base64))
        .collect();
    validate_audio_sizes(&sizes)
}

/// Text a `UserAudio` message degrades to on wires that cannot
/// carry audio (upstream retention projection: the fallback
/// transcript; the message text when no fallback was supplied).
fn degraded_audio_text(text: &str, fallback: &str) -> String {
    if fallback.is_empty() {
        text.to_string()
    } else {
        fallback.to_string()
    }
}

/// One message in a tool-call request: plain user/assistant text, an
/// assistant step that emitted tool calls, a tool result fed
/// back to the model, or a user message carrying normalized
/// native-audio parts (G12; only the openai-completions wire
/// emits them, every other wire degrades to the fallback text).
/// Provider-neutral; wire shapes are built per API in the
/// `*_tools_body` mappers.
#[derive(Debug, Clone, PartialEq)]
pub enum ChatMessage {
    User(String),
    UserAudio {
        text: String,
        fallback: String,
        audio: Vec<AudioFileData>,
    },
    Assistant {
        text: String,
        tool_calls: Vec<ToolCallReq>,
        google_parts: Option<Vec<Value>>,
    },
    Tool {
        tool_call_id: String,
        name: String,
        content: String,
        is_error: bool,
    },
}

impl ChatMessage {
    pub fn user(text: impl Into<String>) -> Self {
        Self::User(text.into())
    }

    pub fn user_audio(
        text: impl Into<String>,
        fallback: impl Into<String>,
        audio: Vec<AudioFileData>,
    ) -> Self {
        Self::UserAudio {
            text: text.into(),
            fallback: fallback.into(),
            audio,
        }
    }

    pub fn assistant(text: impl Into<String>, tool_calls: Vec<ToolCallReq>) -> Self {
        Self::Assistant {
            text: text.into(),
            tool_calls,
            google_parts: None,
        }
    }

    pub fn tool_result(
        tool_call_id: impl Into<String>,
        name: impl Into<String>,
        content: impl Into<String>,
        is_error: bool,
    ) -> Self {
        Self::Tool {
            tool_call_id: tool_call_id.into(),
            name: name.into(),
            content: content.into(),
            is_error,
        }
    }
}

/// Why a tool-call response ended: final text, pending tool calls,
/// or anything else the provider reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinishReason {
    Stop,
    ToolCalls,
    Other,
}

/// Request for one non-streaming model step with tool definitions
/// and prior tool exchanges (Phase 4 Slice 4). The text-only
/// `CompletionRequest` above stays for non-agent callers (model
/// discovery, summarizers) untouched.
#[derive(Debug, Clone)]
pub struct ChatCompletionRequest {
    pub system: String,
    pub messages: Vec<ChatMessage>,
    pub model: String,
    pub tools: Vec<ToolDef>,
    pub tool_choice: ToolChoice,
    /// Canonical effort + model thinking metadata; see
    /// `CompletionRequest::effort`.
    pub effort: Option<ModelEffortConfig>,
    /// Output-token ceiling override; see
    /// `CompletionRequest::max_tokens`.
    pub max_tokens: Option<u64>,
}

/// Builder-default output limit clamped by the request override
/// (upstream `min(options.maxTokens ?? target.maxTokens,
/// observerOutputTokens)`, f5be4dec).
fn capped_output_limit(requested: Option<u64>, default: u64) -> u64 {
    requested.map_or(default, |cap| cap.min(default))
}

/// Response of one model step: final text and/or tool calls.
#[derive(Debug, Clone)]
pub struct ChatCompletionResponse {
    pub text: String,
    pub tool_calls: Vec<ToolCallReq>,
    pub finish_reason: FinishReason,
    pub usage: CompletionUsage,
    /// Original, ordered model parts for a Google tool-call response.
    pub google_parts: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ModelCost {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
}

/// Catalog cost plus the model's output ceiling as port pricing,
/// for preparation estimate wiring at composition.
pub fn preparation_pricing(cost: &ModelCost, max_output_tokens: Option<u64>) -> PreparationPricing {
    PreparationPricing::new(
        cost.input,
        cost.output,
        cost.cache_read,
        cost.cache_write,
        max_output_tokens,
    )
}

/// Upstream `boundedPrice` over a catalog cost (see
/// [`PreparationPricing::is_bounded`]): missing or all-zero
/// pricing is unknown, never free.
pub fn bounded_model_cost(cost: &ModelCost) -> bool {
    preparation_pricing(cost, None).is_bounded()
}

fn safe_positive_int(value: &Value) -> Option<u64> {
    let raw = value.as_u64()?;
    // JS safe-integer ceiling (`Number.isSafeInteger` upstream).
    (raw > 0 && raw <= 9_007_199_254_740_991).then_some(raw)
}

/// Upstream `requestedOutput` (`providers/pi/models.ts`): the
/// first safe positive integer among the wire body's output
/// fields, in upstream order, else `fallback` (upstream
/// `min(options.maxTokens ?? target.maxTokens, target.maxTokens)`,
/// supplied by the caller through pricing). Reading the final
/// body captures provider-added thinking budgets: the anthropic
/// effort path raises `max_tokens` above the requested cap, and
/// the estimate must reserve for the raised value.
pub fn requested_output_tokens(body: &Value, fallback: u64) -> u64 {
    const FIELDS: [&str; 4] = [
        "max_tokens",
        "max_completion_tokens",
        "max_output_tokens",
        "maxTokens",
    ];
    for field in FIELDS {
        if let Some(found) = body.get(field).and_then(safe_positive_int) {
            return found;
        }
    }
    for (parent, field) in [
        ("inferenceConfig", "maxTokens"),
        ("config", "maxOutputTokens"),
        ("generationConfig", "maxOutputTokens"),
    ] {
        if let Some(found) = body
            .get(parent)
            .and_then(|parent| parent.get(field))
            .and_then(safe_positive_int)
        {
            return found;
        }
    }
    fallback
}

/// Upstream preparation estimate (`models.ts` `onPayload`):
/// `(utf8Bytes(preparedBody) * max(input*2, cacheWrite, cacheRead)
/// + requestedOutput * output) / 1_000_000`, all rates per
/// million tokens. `None` when pricing is unbounded or the
/// result is not a finite non-negative number; callers in a
/// preparation scope fail closed on `None` (no dispatch).
pub fn estimate_preparation_usd(body: &Value, pricing: &PreparationPricing) -> Option<f64> {
    if !pricing.is_bounded() {
        return None;
    }
    let bytes = serde_json::to_vec(body).ok()?.len() as f64;
    let output = requested_output_tokens(body, pricing.max_output_tokens.unwrap_or(0));
    let estimate = (bytes * pricing.input_rate() + output as f64 * pricing.output) / 1_000_000.0;
    (estimate.is_finite() && estimate >= 0.0).then_some(estimate)
}

/// Actual spent USD from reported token usage at the same per-
/// million rates, for reservation settlement. `None` (the
/// upstream no-op settle) when pricing is unbounded or the
/// provider reported no tokens at all.
pub fn usage_cost_usd(usage: &CompletionUsage, pricing: &PreparationPricing) -> Option<f64> {
    if !pricing.is_bounded() {
        return None;
    }
    if usage.input_tokens == 0
        && usage.output_tokens == 0
        && usage.cache_read_tokens == 0
        && usage.cache_write_tokens == 0
    {
        return None;
    }
    let cost = ((usage.input_tokens as f64) * pricing.input
        + (usage.output_tokens as f64) * pricing.output
        + (usage.cache_read_tokens as f64) * pricing.cache_read
        + (usage.cache_write_tokens as f64) * pricing.cache_write)
        / 1_000_000.0;
    (cost.is_finite() && cost >= 0.0).then_some(cost)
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
    #[error(
        "Use HTTPS for a remote model server with an API key. HTTP is allowed only on loopback."
    )]
    InsecureEndpoint,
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
            ProviderError::InsecureEndpoint | ProviderError::Decode { .. } => false,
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
    // Redact first so a credential cut by the output limit cannot leak a prefix.
    detail = crate::model_error::model_error_text(&detail, &[api_key])
        .chars()
        .take(500)
        .collect();
    if detail.is_empty() {
        detail = "the provider returned no detail".to_string();
    }
    detail
}

/// Parse a tool-call `arguments` string (OpenAI Chat/Responses wire
/// both carry arguments as a JSON string) into a value. An empty
/// string means no arguments. Malformed JSON is a decode failure
/// the caller maps to `invalid_tool_calls`.
fn parse_arguments_string(raw: &str, tool_name: &str) -> Result<Value, ProviderError> {
    if raw.trim().is_empty() {
        return Ok(serde_json::json!({}));
    }
    serde_json::from_str(raw).map_err(|error| ProviderError::Decode {
        message: format!("invalid tool call arguments for {tool_name}: {error}"),
    })
}

fn arguments_to_string(arguments: &Value) -> String {
    match arguments {
        Value::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "{}".to_string()),
    }
}

/// Resolved effort for one request: the clamped canonical level
/// plus the originating config. `None` (no config, or a
/// non-reasoning model) means the wire body must carry no
/// thinking/reasoning fields at all.
struct ResolvedEffort<'a> {
    level: String,
    config: &'a ModelEffortConfig,
}

fn resolve_effort(effort: Option<&ModelEffortConfig>) -> Option<ResolvedEffort<'_>> {
    let config = effort?;
    let level = clamp_thinking_level(
        config.reasoning,
        config.thinking_level_map.as_ref(),
        config.effort.as_deref(),
    )?;
    Some(ResolvedEffort { level, config })
}

fn compat_object(config: &ModelEffortConfig) -> Option<&Map<String, Value>> {
    config.compat.as_ref().and_then(Value::as_object)
}

fn compat_bool(config: &ModelEffortConfig, key: &str) -> Option<bool> {
    compat_object(config)
        .and_then(|compat| compat.get(key))
        .and_then(Value::as_bool)
}

fn compat_str<'a>(config: &'a ModelEffortConfig, key: &str) -> Option<&'a str> {
    compat_object(config)
        .and_then(|compat| compat.get(key))
        .and_then(Value::as_str)
}

/// The mapped wire value for one level: the thinkingLevelMap
/// entry when present and non-null, else the canonical level.
fn mapped_level_value(config: &ModelEffortConfig, level: &str) -> Value {
    config
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(level))
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| Value::String(level.to_string()))
}

fn mapped_level_string(config: &ModelEffortConfig, level: &str) -> Option<String> {
    match mapped_level_value(config, level) {
        Value::String(text) => Some(text),
        _ => None,
    }
}

/// Whether the map explicitly disables `off` with a null entry
/// (upstream `thinkingLevelMap?.off !== null` guard, inverted).
fn off_is_null(config: &ModelEffortConfig) -> bool {
    matches!(
        config
            .thinking_level_map
            .as_ref()
            .and_then(|map| map.get("off")),
        Some(Value::Null)
    )
}

/// The off wire value: the map's off entry when present and
/// non-null, else `fallback`.
fn off_level_value(config: &ModelEffortConfig, fallback: &str) -> Value {
    config
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get("off"))
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or_else(|| Value::String(fallback.to_string()))
}

/// Default thinking token budget per canonical level (upstream
/// `DEFAULT_THINKING_BUDGETS`; xhigh/max share the high budget).
fn thinking_budget_for_level(level: &str) -> u64 {
    match level {
        "minimal" => 1024,
        "low" => 2048,
        "medium" => 8192,
        _ => 16384,
    }
}

/// Anthropic adaptive effort mapping: the thinkingLevelMap string
/// when present, else the canonical ladder with minimal folding
/// into low.
fn anthropic_mapped_effort(config: &ModelEffortConfig, level: &str) -> String {
    if let Some(Value::String(mapped)) = config
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(level))
    {
        return mapped.clone();
    }
    match level {
        "minimal" | "low" => "low".to_string(),
        "medium" => "medium".to_string(),
        "high" => "high".to_string(),
        "xhigh" => "xhigh".to_string(),
        "max" => "max".to_string(),
        _ => "high".to_string(),
    }
}

fn remove_temperature(body: &mut Value) {
    if let Some(object) = body.as_object_mut() {
        object.remove("temperature");
    }
}

/// Serialize effort onto an anthropic-messages body
/// (`anthropic_tools_body`, `complete_anthropic`, and the
/// `claude_cli` relay text body, whose consumer forwards
/// `thinking`/`output_config.effort`): disabled thinking for
/// clamped-off, adaptive thinking with a merged
/// `output_config.effort` when `compat.forceAdaptiveThinking`,
/// else budget thinking with `max_tokens` raised by the budget.
pub(crate) fn apply_anthropic_effort(body: &mut Value, effort: Option<&ModelEffortConfig>) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    let level = resolved.level.as_str();
    if level == "off" {
        if !off_is_null(config) {
            body["thinking"] = serde_json::json!({ "type": "disabled" });
        }
        return;
    }
    if compat_bool(config, "forceAdaptiveThinking") == Some(true) {
        body["thinking"] = serde_json::json!({ "type": "adaptive", "display": "summarized" });
        // Merge into output_config so a schema format the caller
        // already set survives.
        if !body["output_config"].is_object() {
            body["output_config"] = serde_json::json!({});
        }
        body["output_config"]["effort"] = serde_json::json!(anthropic_mapped_effort(config, level));
        remove_temperature(body);
        return;
    }
    // Budget-based thinking for older Claude models: raise
    // max_tokens by the budget (capped at the model cap when
    // known), then clamp the budget to leave answer room.
    let mut budget = thinking_budget_for_level(level);
    let current_max = body
        .get("max_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(16384);
    let mut new_max = current_max.saturating_add(budget);
    if let Some(cap) = config.max_tokens {
        new_max = new_max.min(u64::from(cap));
    }
    budget = budget.min(new_max.saturating_sub(1024));
    body["max_tokens"] = serde_json::json!(new_max);
    if budget > 0 {
        body["thinking"] = serde_json::json!({
            "type": "enabled",
            "budget_tokens": budget,
            "display": "summarized",
        });
        remove_temperature(body);
    }
}

/// Serialize effort onto OpenAI Responses bodies (both wire APIs
/// share the shape): `reasoning.effort` plus the encrypted-content
/// include when enabled; the mapped off value when off, except on
/// github-copilot which rejects it.
fn apply_responses_effort(body: &mut Value, effort: Option<&ModelEffortConfig>, provider: &str) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    if resolved.level == "off" {
        if !off_is_null(config) && provider != "github-copilot" {
            body["reasoning"] = serde_json::json!({ "effort": off_level_value(config, "none") });
        }
        return;
    }
    body["reasoning"] = serde_json::json!({
        "effort": mapped_level_value(config, &resolved.level),
        "summary": "auto",
    });
    match body.get_mut("include") {
        Some(Value::Array(items)) => {
            if !items
                .iter()
                .any(|item| item.as_str() == Some("reasoning.encrypted_content"))
            {
                items.push(serde_json::json!("reasoning.encrypted_content"));
            }
        }
        Some(slot) => *slot = serde_json::json!(["reasoning.encrypted_content"]),
        None => body["include"] = serde_json::json!(["reasoning.encrypted_content"]),
    }
}

/// The clamped thinking-token budget for openai-completions:
/// the level budget capped to leave answer room under the
/// body's token ceiling (the model cap when the body sets none).
fn clamped_thinking_budget(config: &ModelEffortConfig, level: &str, body: &Value) -> Option<u64> {
    let budget = thinking_budget_for_level(level);
    let ceiling = body
        .get("max_tokens")
        .or_else(|| body.get("max_completion_tokens"))
        .and_then(Value::as_u64)
        .or_else(|| config.max_tokens.map(u64::from));
    let budget = match ceiling {
        Some(ceiling) => budget.min(ceiling.saturating_sub(1024)),
        None => budget,
    };
    (budget > 0).then_some(budget)
}

/// Merge fields into an object field, creating it when absent.
fn merge_object_field(body: &mut Value, key: &str, fields: Value) {
    if !body[key].is_object() {
        body[key] = serde_json::json!({});
    }
    if let (Some(slot), Some(fields)) = (
        body.get_mut(key).and_then(Value::as_object_mut),
        fields.as_object(),
    ) {
        for (field, value) in fields {
            slot.insert(field.clone(), value.clone());
        }
    }
}

fn resolve_chat_template_value(
    config: &ModelEffortConfig,
    value: &Value,
    level: &str,
    enabled: bool,
    thinking_budget: Option<u64>,
) -> Option<Value> {
    if !value.is_object() {
        return Some(value.clone());
    }
    if !enabled && value.get("omitWhenOff").and_then(Value::as_bool) == Some(true) {
        return None;
    }
    match value.get("$var").and_then(Value::as_str) {
        Some("thinking.enabled") => Some(Value::Bool(enabled)),
        Some("thinking.budget") => thinking_budget.map(|budget| serde_json::json!(budget)),
        _ => {
            let mapped = if enabled {
                config
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.get(level))
            } else {
                config
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.get("off"))
            };
            match mapped {
                None => {
                    if enabled {
                        Some(Value::String(level.to_string()))
                    } else {
                        None
                    }
                }
                Some(Value::String(text)) => Some(Value::String(text.clone())),
                Some(_) => None,
            }
        }
    }
}

fn resolve_chat_template_values(
    config: &ModelEffortConfig,
    values: Option<&Value>,
    level: &str,
    enabled: bool,
    thinking_budget: Option<u64>,
) -> Option<Value> {
    let object = values?.as_object()?;
    let mut resolved = Map::new();
    for (key, value) in object {
        if let Some(value) =
            resolve_chat_template_value(config, value, level, enabled, thinking_budget)
        {
            resolved.insert(key.clone(), value);
        }
    }
    if resolved.is_empty() {
        None
    } else {
        Some(Value::Object(resolved))
    }
}

/// Serialize effort onto openai-completions bodies. The thinking
/// format resolves from `compat.thinkingFormat` (with `ant-ling`
/// folding into `deepseek`, upstream), else from provider/base
/// detection; `supportsReasoningEffort` likewise falls back to
/// the detected default (false for xAI, ZAI, Moonshot, Together,
/// Nvidia, Ant-Ling, and Cloudflare AI Gateway).
fn apply_openai_completions_effort(
    body: &mut Value,
    effort: Option<&ModelEffortConfig>,
    provider: &str,
    base_url: &str,
) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    let level = resolved.level.as_str();
    let enabled = level != "off";
    let base_lower = base_url.to_lowercase();
    let provider_lower = provider.to_ascii_lowercase();
    // An explicitly configured provider is authoritative: a
    // gateway base url fronting a named provider must not veto
    // it (upstream Pi urls are catalog-fixed per provider, but
    // here the base url is user-configurable). Base-url matching
    // is case-insensitive for the same reason.
    let known_provider = matches!(
        provider_lower.as_str(),
        "openai"
            | "zai"
            | "zai-coding-cn"
            | "together"
            | "openrouter"
            | "deepseek"
            | "ant-ling"
            | "xai"
            | "moonshotai"
            | "moonshotai-cn"
            | "cloudflare-ai-gateway"
            | "nvidia"
    );
    let pick =
        |by_provider: bool, by_base: bool| if known_provider { by_provider } else { by_base };
    let is_zai = pick(
        provider_lower == "zai" || provider_lower == "zai-coding-cn",
        base_lower.contains("api.z.ai") || base_lower.contains("open.bigmodel.cn"),
    );
    let is_together = pick(
        provider_lower == "together",
        base_lower.contains("api.together.ai") || base_lower.contains("api.together.xyz"),
    );
    let is_openrouter = pick(
        provider_lower == "openrouter",
        base_lower.contains("openrouter.ai"),
    );
    let is_deepseek = pick(
        provider_lower == "deepseek",
        base_lower.contains("deepseek.com"),
    );
    let is_ant_ling = pick(
        provider_lower == "ant-ling",
        base_lower.contains("api.ant-ling.com"),
    );
    let is_grok = pick(provider_lower == "xai", base_lower.contains("api.x.ai"));
    let is_moonshot = pick(
        provider_lower == "moonshotai" || provider_lower == "moonshotai-cn",
        base_lower.contains("api.moonshot."),
    );
    let is_cloudflare_gateway = pick(
        provider_lower == "cloudflare-ai-gateway",
        base_lower.contains("gateway.ai.cloudflare.com"),
    );
    let is_nvidia = pick(
        provider_lower == "nvidia",
        base_lower.contains("integrate.api.nvidia.com"),
    );
    let detected_supports = !(is_grok
        || is_zai
        || is_moonshot
        || is_together
        || is_cloudflare_gateway
        || is_nvidia
        || is_ant_ling);
    let supports = compat_bool(config, "supportsReasoningEffort").unwrap_or(detected_supports);
    let mut format = compat_str(config, "thinkingFormat")
        .unwrap_or("")
        .to_string();
    if format == "ant-ling" {
        format = "deepseek".to_string();
    }
    if format.is_empty() {
        format = if is_deepseek || is_ant_ling {
            "deepseek"
        } else if is_zai {
            "zai"
        } else if is_together {
            "together"
        } else if is_openrouter {
            "openrouter"
        } else {
            "openai"
        }
        .to_string();
    }
    let mapped = mapped_level_value(config, level);
    let budget_field = compat_str(config, "thinkingTokenBudgetField")
        .map(str::to_string)
        .or_else(|| {
            (compat_bool(config, "supportsThinkingTokenBudget") == Some(true))
                .then(|| "thinking_token_budget".to_string())
        });
    let thinking_budget = if enabled {
        clamped_thinking_budget(config, level, body)
    } else {
        None
    };
    match format.as_str() {
        "openrouter" => {
            if enabled {
                body["reasoning"] = serde_json::json!({ "effort": mapped });
            } else if !off_is_null(config) {
                body["reasoning"] =
                    serde_json::json!({ "effort": off_level_value(config, "none") });
            }
        }
        "deepseek" => {
            if enabled {
                body["thinking"] = serde_json::json!({ "type": "enabled" });
                if supports {
                    body["reasoning_effort"] = mapped;
                }
            } else if !off_is_null(config) {
                body["thinking"] = serde_json::json!({ "type": "disabled" });
            }
        }
        "zai" => {
            if enabled {
                body["thinking"] =
                    serde_json::json!({ "type": "enabled", "clear_thinking": false });
                if supports && mapped.is_string() {
                    body["reasoning_effort"] = mapped;
                }
            } else {
                body["thinking"] = serde_json::json!({ "type": "disabled" });
            }
        }
        "together" => {
            body["reasoning"] = serde_json::json!({ "enabled": enabled });
            if enabled && supports {
                body["reasoning_effort"] = mapped;
            }
        }
        "qwen" => {
            body["enable_thinking"] = serde_json::json!(enabled);
            if enabled && supports && mapped.is_string() {
                body["reasoning_effort"] = mapped;
            }
        }
        "qwen-chat-template" => {
            merge_object_field(
                body,
                "chat_template_kwargs",
                serde_json::json!({
                    "enable_thinking": enabled,
                    "preserve_thinking": true,
                }),
            );
        }
        "string-thinking" => {
            if enabled {
                body["thinking"] = mapped;
            } else if !off_is_null(config) {
                body["thinking"] = off_level_value(config, "none");
            }
        }
        "chat-template" => {
            let values = compat_object(config).and_then(|compat| compat.get("chatTemplateKwargs"));
            if let Some(kwargs) =
                resolve_chat_template_values(config, values, level, enabled, thinking_budget)
            {
                body["chat_template_kwargs"] = kwargs;
            }
        }
        "baseten" => {
            let values = compat_object(config).and_then(|compat| compat.get("chatTemplateArgs"));
            if let Some(args) =
                resolve_chat_template_values(config, values, level, enabled, thinking_budget)
            {
                body["chat_template_args"] = args;
            }
            if supports {
                let off_value = config
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.get("off"));
                let candidate = if enabled { Some(&mapped) } else { off_value };
                if let Some(Value::String(text)) = candidate {
                    body["reasoning_effort"] = serde_json::json!(text);
                }
            }
        }
        _ => {
            if enabled {
                if supports {
                    body["reasoning_effort"] = mapped;
                }
            } else if supports
                && let Some(Value::String(text)) = config
                    .thinking_level_map
                    .as_ref()
                    .and_then(|map| map.get("off"))
            {
                body["reasoning_effort"] = serde_json::json!(text);
            }
        }
    }
    if let (Some(field), Some(budget)) = (budget_field, thinking_budget) {
        body[field] = serde_json::json!(budget);
    }
}

/// Whether a Google model id uses the discrete `thinkingLevel`
/// control instead of `thinkingBudget` (upstream
/// `usesGoogleThinkingLevel`): Gemini 3 Pro/Flash (with or
/// without minor version), Gemini 4+, the flash-latest aliases,
/// and Gemma 4 in either spelling.
fn google_uses_thinking_level(model: &str) -> bool {
    let id = model.to_lowercase();
    if id == "gemini-flash-latest"
        || id == "gemini-flash-lite-latest"
        || id.contains("gemma4")
        || id.contains("gemma-4")
    {
        return true;
    }
    let mut search_from = 0;
    while let Some(found) = id[search_from..].find("gemini-3") {
        let rest = &id[search_from + found + "gemini-3".len()..];
        let after_minor = if let Some(minor) = rest.strip_prefix('.') {
            let digits = minor.chars().take_while(|ch| ch.is_ascii_digit()).count();
            if digits == 0 {
                search_from += found + 1;
                continue;
            }
            &minor[digits..]
        } else {
            rest
        };
        if after_minor.starts_with("-pro") || after_minor.starts_with("-flash") {
            return true;
        }
        search_from += found + 1;
    }
    if let Some(start) = id.find("gemini-") {
        let digits: String = id[start + "gemini-".len()..]
            .chars()
            .take_while(|ch| ch.is_ascii_digit())
            .collect();
        if let Ok(major) = digits.parse::<u32>() {
            return major >= 4;
        }
    }
    false
}

/// Per-model `thinkingBudget` defaults (upstream
/// `getGoogleBudget`): budgets stop at high, so xhigh/max share
/// the high budget; unrecognized models get the dynamic `-1`.
fn google_thinking_budget(model: &str, level: &str) -> i64 {
    let level = if level == "xhigh" || level == "max" {
        "high"
    } else {
        level
    };
    let budgets: [&str; 4] = if model.contains("2.5-pro") {
        ["128", "2048", "8192", "32768"]
    } else if model.contains("2.5-flash-lite") {
        ["512", "2048", "8192", "24576"]
    } else if model.contains("2.5-flash") {
        ["128", "2048", "8192", "24576"]
    } else {
        return -1;
    };
    let index = match level {
        "minimal" => 0,
        "low" => 1,
        "medium" => 2,
        _ => 3,
    };
    budgets[index].parse().unwrap_or(-1)
}

/// Serialize effort onto Google generateContent bodies: a merged
/// `generationConfig.thinkingConfig` that is either the discrete
/// `thinkingLevel` form or the `thinkingBudget` form, with the
/// off shapes upstream sends for a requested-off level.
fn apply_google_effort(body: &mut Value, effort: Option<&ModelEffortConfig>, model: &str) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    let level = resolved.level.as_str();
    let discrete = google_uses_thinking_level(model);
    // Upstream keeps an absent request distinct from an explicit
    // "off": absent (or clamped to off) takes the disabled-helper
    // shapes, while an explicit off that clamping lifts takes the
    // enabled path below with includeThoughts.
    let absent = config.effort.as_deref().is_none_or(str::is_empty);
    let thinking_config = if level == "off" {
        serde_json::json!({ "thinkingBudget": 0 })
    } else if absent {
        if discrete {
            let mapped = mapped_level_string(config, level).unwrap_or_else(|| level.to_string());
            serde_json::json!({ "thinkingLevel": mapped.to_ascii_uppercase() })
        } else {
            serde_json::json!({ "thinkingBudget": 0 })
        }
    } else if discrete {
        let mapped = mapped_level_string(config, level).unwrap_or_else(|| level.to_string());
        serde_json::json!({
            "includeThoughts": true,
            "thinkingLevel": mapped.to_ascii_uppercase(),
        })
    } else {
        serde_json::json!({
            "includeThoughts": true,
            "thinkingBudget": google_thinking_budget(model, level),
        })
    };
    if !body["generationConfig"].is_object() {
        body["generationConfig"] = serde_json::json!({});
    }
    body["generationConfig"]["thinkingConfig"] = thinking_config;
}

/// Models with native adaptive thinking on Bedrock Converse
/// (upstream `supportsAdaptiveThinking`; matched on the model
/// id, the only identity the wire request carries).
fn bedrock_supports_adaptive(model: &str) -> bool {
    let id = model.to_lowercase();
    [
        "opus-4-6",
        "opus-4-7",
        "opus-4-8",
        "opus-5",
        "sonnet-4-6",
        "sonnet-5",
        "haiku-5",
        "fable-5",
    ]
    .iter()
    .any(|needle| id.contains(needle))
}

/// Serialize effort onto Bedrock Converse bodies as
/// `additionalModelRequestFields`: adaptive or budget Claude
/// thinking (display omitted on GovCloud targets), flat
/// `reasoning_effort` for gpt-oss and map-driven families, and
/// nested `reasoning.effort` for other GPT models. Claude/GPT
/// off sends nothing; other families send their mapped off
/// string when the map defines one.
fn apply_bedrock_effort(body: &mut Value, effort: Option<&ModelEffortConfig>, model: &str) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    let level = resolved.level.as_str();
    let id = model.to_lowercase();
    let is_claude = id.contains("claude");
    let is_gpt = id.contains("gpt-");
    if !is_claude && !is_gpt {
        if let Some(Value::String(text)) = config
            .thinking_level_map
            .as_ref()
            .and_then(|map| map.get(level))
        {
            body["additionalModelRequestFields"] = serde_json::json!({ "reasoning_effort": text });
        }
        return;
    }
    if level == "off" {
        return;
    }
    if is_claude {
        let gov_cloud = id.starts_with("us-gov.") || id.contains("arn:aws-us-gov:");
        let mut thinking = Map::new();
        if bedrock_supports_adaptive(model) {
            thinking.insert("type".into(), Value::String("adaptive".to_string()));
            if !gov_cloud {
                thinking.insert("display".into(), Value::String("summarized".to_string()));
            }
            body["additionalModelRequestFields"] = serde_json::json!({
                "thinking": Value::Object(thinking),
                "output_config": { "effort": anthropic_mapped_effort(config, level) },
            });
        } else {
            // Budget thinking shares the response ceiling: raise
            // inferenceConfig.maxTokens by the budget (capped at
            // the model cap when known), then clamp the budget
            // to leave answer room, mirroring the
            // anthropic-messages path. Without the raise, high
            // effort emits budget_tokens == maxTokens, which
            // Bedrock rejects.
            let mut budget = thinking_budget_for_level(level);
            let current_max = body
                .pointer("/inferenceConfig/maxTokens")
                .and_then(Value::as_u64)
                .unwrap_or(16384);
            let mut new_max = current_max.saturating_add(budget);
            if let Some(cap) = config.max_tokens {
                new_max = new_max.min(u64::from(cap));
            }
            budget = budget.min(new_max.saturating_sub(1024));
            if !body["inferenceConfig"].is_object() {
                body["inferenceConfig"] = serde_json::json!({});
            }
            body["inferenceConfig"]["maxTokens"] = serde_json::json!(new_max);
            // Mirror the anthropic-messages guard: when the cap
            // leaves no room (budget clamped to 0), emit no
            // thinking at all instead of an invalid enabled
            // budget below the API minimum.
            if budget > 0 {
                thinking.insert("type".into(), Value::String("enabled".to_string()));
                thinking.insert("budget_tokens".into(), serde_json::json!(budget));
                if !gov_cloud {
                    thinking.insert("display".into(), Value::String("summarized".to_string()));
                }
                body["additionalModelRequestFields"] = serde_json::json!({
                    "thinking": Value::Object(thinking),
                    "anthropic_beta": ["interleaved-thinking-2025-05-14"],
                });
            }
        }
        return;
    }
    if id.contains("gpt-oss") {
        let effort_str = match level {
            "minimal" | "low" => "low",
            "medium" => "medium",
            _ => "high",
        };
        body["additionalModelRequestFields"] =
            serde_json::json!({ "reasoning_effort": effort_str });
        return;
    }
    let mapped = match config
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(level))
    {
        Some(Value::String(text)) => text.clone(),
        _ => match level {
            "minimal" | "low" => "low".to_string(),
            "medium" => "medium".to_string(),
            "high" => "high".to_string(),
            "xhigh" => "xhigh".to_string(),
            "max" => "max".to_string(),
            _ => "low".to_string(),
        },
    };
    body["additionalModelRequestFields"] = serde_json::json!({ "reasoning": { "effort": mapped } });
}

/// Serialize effort onto Mistral bodies: `reasoning_effort` from
/// the thinkingLevelMap when the model has one (default `high`
/// when enabled, the mapped off value when off), else
/// `prompt_mode = "reasoning"` when enabled.
fn apply_mistral_effort(body: &mut Value, effort: Option<&ModelEffortConfig>) {
    let Some(resolved) = resolve_effort(effort) else {
        return;
    };
    let config = resolved.config;
    let level = resolved.level.as_str();
    if config.effort.is_none() {
        // Absent request (upstream keeps it distinct): send only
        // the map's off entry when one exists, omit otherwise.
        // Clamping an absent request up would send an effort the
        // user never asked for.
        if let Some(map) = &config.thinking_level_map
            && let Some(value) = map.get("off").filter(|value| !value.is_null())
        {
            body["reasoning_effort"] = value.clone();
        }
        return;
    }
    if let Some(map) = &config.thinking_level_map {
        if level == "off" {
            if let Some(value) = map.get("off").filter(|value| !value.is_null()) {
                body["reasoning_effort"] = value.clone();
            }
        } else {
            body["reasoning_effort"] = map
                .get(level)
                .filter(|value| !value.is_null())
                .cloned()
                .unwrap_or_else(|| serde_json::json!("high"));
        }
    } else if level != "off" {
        body["prompt_mode"] = serde_json::json!("reasoning");
    }
}

pub(crate) fn anthropic_tools_body(request: &ChatCompletionRequest) -> Value {
    let mut messages: Vec<Value> = Vec::new();
    let mut pending_results: Vec<Value> = Vec::new();
    let flush_results = |messages: &mut Vec<Value>, pending: &mut Vec<Value>| {
        if !pending.is_empty() {
            messages.push(serde_json::json!({
                "role": "user",
                "content": std::mem::take(pending),
            }));
        }
    };
    for message in &request.messages {
        match message {
            ChatMessage::Tool {
                tool_call_id,
                content,
                is_error,
                ..
            } => {
                pending_results.push(serde_json::json!({
                    "type": "tool_result",
                    "tool_use_id": tool_call_id,
                    "content": content,
                    "is_error": is_error,
                }));
            }
            ChatMessage::User(text) => {
                flush_results(&mut messages, &mut pending_results);
                messages.push(serde_json::json!({
                    "role": "user",
                    "content": [{ "type": "text", "text": text }],
                }));
            }
            ChatMessage::UserAudio { text, fallback, .. } => {
                flush_results(&mut messages, &mut pending_results);
                messages.push(serde_json::json!({
                    "role": "user",
                    "content": [{ "type": "text", "text": degraded_audio_text(text, fallback) }],
                }));
            }
            ChatMessage::Assistant {
                text, tool_calls, ..
            } => {
                flush_results(&mut messages, &mut pending_results);
                let mut content: Vec<Value> = Vec::new();
                if !text.is_empty() {
                    content.push(serde_json::json!({ "type": "text", "text": text }));
                }
                for call in tool_calls {
                    content.push(serde_json::json!({
                        "type": "tool_use",
                        "id": call.id,
                        "name": call.name,
                        "input": call.arguments,
                    }));
                }
                messages.push(serde_json::json!({ "role": "assistant", "content": content }));
            }
        }
    }
    flush_results(&mut messages, &mut pending_results);
    let mut body = serde_json::json!({
        "model": request.model,
        "max_tokens": capped_output_limit(request.max_tokens, 16384),
        "system": request.system,
        "messages": messages,
    });
    if !request.tools.is_empty() {
        body["tools"] = serde_json::json!(
            request
                .tools
                .iter()
                .map(|tool| serde_json::json!({
                    "name": tool.name,
                    "description": tool.description,
                    "input_schema": tool.parameters,
                }))
                .collect::<Vec<_>>()
        );
        body["tool_choice"] = match &request.tool_choice {
            ToolChoice::Auto => serde_json::json!({ "type": "auto" }),
            ToolChoice::None => serde_json::json!({ "type": "none" }),
            ToolChoice::Required => serde_json::json!({ "type": "any" }),
            ToolChoice::Named(name) => serde_json::json!({ "type": "tool", "name": name }),
        };
    }
    apply_anthropic_effort(&mut body, request.effort.as_ref());
    body
}

pub(crate) fn parse_anthropic_tools_response(parsed: &Value) -> ChatCompletionResponse {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    if let Some(blocks) = parsed.get("content").and_then(Value::as_array) {
        for block in blocks {
            match block.get("type").and_then(Value::as_str) {
                Some("text") => {
                    if let Some(chunk) = block.get("text").and_then(Value::as_str) {
                        text.push_str(chunk);
                    }
                }
                Some("tool_use") => {
                    tool_calls.push(ToolCallReq {
                        id: block
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        name: block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        arguments: block
                            .get("input")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({})),
                    });
                }
                _ => {}
            }
        }
    }
    let finish_reason = match parsed.get("stop_reason").and_then(Value::as_str) {
        Some("tool_use") => FinishReason::ToolCalls,
        Some("end_turn") | Some("stop_sequence") => FinishReason::Stop,
        _ if !tool_calls.is_empty() => FinishReason::ToolCalls,
        _ => FinishReason::Other,
    };
    let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
    ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: None,
        usage: CompletionUsage {
            input_tokens: u64_field(&usage, "input_tokens").unwrap_or(0),
            output_tokens: u64_field(&usage, "output_tokens").unwrap_or(0),
            cache_read_tokens: u64_field(&usage, "cache_read_input_tokens").unwrap_or(0),
            cache_write_tokens: u64_field(&usage, "cache_creation_input_tokens").unwrap_or(0),
        },
    }
}

fn chat_tools_body(request: &ChatCompletionRequest, provider: &str, base_url: &str) -> Value {
    let mut body = chat_tools_body_base(request);
    apply_openai_completions_effort(&mut body, request.effort.as_ref(), provider, base_url);
    body
}

fn chat_tools_body_base(request: &ChatCompletionRequest) -> Value {
    let mut messages: Vec<Value> =
        vec![serde_json::json!({ "role": "system", "content": request.system })];
    for message in &request.messages {
        match message {
            ChatMessage::User(text) => {
                messages.push(serde_json::json!({ "role": "user", "content": text }));
            }
            ChatMessage::UserAudio {
                text,
                fallback,
                audio,
            } => {
                if audio.is_empty() {
                    messages.push(serde_json::json!({
                        "role": "user",
                        "content": degraded_audio_text(text, fallback),
                    }));
                } else {
                    // Native-audio injection (upstream
                    // `nativeAudioRequest`): text part plus one
                    // `input_audio` part per normalized WAV.
                    // The caller gates this on
                    // `reads_native_audio` and enforces the caps.
                    let mut parts: Vec<Value> = Vec::new();
                    if !text.is_empty() {
                        parts.push(serde_json::json!({ "type": "text", "text": text }));
                    }
                    for file in audio {
                        parts.push(serde_json::json!({
                            "type": "input_audio",
                            "input_audio": { "data": file.wav_base64, "format": "wav" },
                        }));
                    }
                    messages.push(serde_json::json!({ "role": "user", "content": parts }));
                }
            }
            ChatMessage::Assistant {
                text, tool_calls, ..
            } => {
                let mut entry = serde_json::json!({ "role": "assistant", "content": text });
                if !tool_calls.is_empty() {
                    entry["tool_calls"] = serde_json::json!(
                        tool_calls
                            .iter()
                            .map(|call| serde_json::json!({
                                "id": call.id,
                                "type": "function",
                                "function": {
                                    "name": call.name,
                                    "arguments": arguments_to_string(&call.arguments),
                                },
                            }))
                            .collect::<Vec<_>>()
                    );
                }
                messages.push(entry);
            }
            ChatMessage::Tool {
                tool_call_id,
                content,
                ..
            } => {
                messages.push(serde_json::json!({
                    "role": "tool",
                    "tool_call_id": tool_call_id,
                    "content": content,
                }));
            }
        }
    }
    let mut body = serde_json::json!({ "model": request.model, "messages": messages });
    // Upstream sends `modalities: ['text']` alongside native
    // audio parts so the model treats the recording as the
    // input modality; text-only requests stay unchanged.
    let has_native_audio = request.messages.iter().any(
        |message| matches!(message, ChatMessage::UserAudio { audio, .. } if !audio.is_empty()),
    );
    if has_native_audio {
        body["modalities"] = serde_json::json!(["text"]);
    }
    if !request.tools.is_empty() {
        body["tools"] = serde_json::json!(
            request
                .tools
                .iter()
                .map(|tool| serde_json::json!({
                    "type": "function",
                    "function": {
                        "name": tool.name,
                        "description": tool.description,
                        "parameters": tool.parameters,
                    },
                }))
                .collect::<Vec<_>>()
        );
        body["tool_choice"] = match &request.tool_choice {
            ToolChoice::Auto => serde_json::json!("auto"),
            ToolChoice::None => serde_json::json!("none"),
            ToolChoice::Required => serde_json::json!("required"),
            ToolChoice::Named(name) => serde_json::json!({
                "type": "function",
                "function": { "name": name },
            }),
        };
    }
    // Observer cap (f5be4dec): only ever set the field when the
    // caller asked for a ceiling, so unconstrained requests keep
    // the provider default exactly as before.
    if let Some(cap) = request.max_tokens {
        body["max_tokens"] = serde_json::json!(cap);
    }
    body
}

fn parse_chat_tools_response(parsed: &Value) -> Result<ChatCompletionResponse, ProviderError> {
    let choice = parsed
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .cloned()
        .unwrap_or(Value::Null);
    let message = choice.get("message").cloned().unwrap_or(Value::Null);
    let text = text_content(&message.get("content").cloned().unwrap_or(Value::Null));
    let mut tool_calls = Vec::new();
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            let function = call.get("function").cloned().unwrap_or(Value::Null);
            let name = function
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let raw_args = function
                .get("arguments")
                .and_then(Value::as_str)
                .unwrap_or("");
            let arguments = parse_arguments_string(raw_args, &name)?;
            tool_calls.push(ToolCallReq {
                id: call
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                name,
                arguments,
            });
        }
    }
    let finish_reason = match choice.get("finish_reason").and_then(Value::as_str) {
        Some("tool_calls") => FinishReason::ToolCalls,
        Some("stop") => FinishReason::Stop,
        _ if !tool_calls.is_empty() => FinishReason::ToolCalls,
        _ => FinishReason::Other,
    };
    let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
    let details = usage
        .get("prompt_tokens_details")
        .cloned()
        .unwrap_or(Value::Null);
    Ok(ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: None,
        usage: CompletionUsage {
            input_tokens: u64_field(&usage, "prompt_tokens").unwrap_or(0),
            output_tokens: u64_field(&usage, "completion_tokens").unwrap_or(0),
            cache_read_tokens: u64_field(&details, "cached_tokens").unwrap_or(0),
            cache_write_tokens: 0,
        },
    })
}

fn responses_tools_body(request: &ChatCompletionRequest, provider: &str) -> Value {
    let mut input: Vec<Value> = Vec::new();
    for message in &request.messages {
        match message {
            ChatMessage::User(text) => {
                input.push(serde_json::json!({ "role": "user", "content": text }));
            }
            ChatMessage::UserAudio { text, fallback, .. } => {
                input.push(serde_json::json!({
                    "role": "user",
                    "content": degraded_audio_text(text, fallback),
                }));
            }
            ChatMessage::Assistant {
                text, tool_calls, ..
            } => {
                if !text.is_empty() {
                    input.push(serde_json::json!({ "role": "assistant", "content": text }));
                }
                for call in tool_calls {
                    input.push(serde_json::json!({
                        "type": "function_call",
                        "call_id": call.id,
                        "name": call.name,
                        "arguments": arguments_to_string(&call.arguments),
                    }));
                }
            }
            ChatMessage::Tool {
                tool_call_id,
                content,
                ..
            } => {
                input.push(serde_json::json!({
                    "type": "function_call_output",
                    "call_id": tool_call_id,
                    "output": content,
                }));
            }
        }
    }
    let mut body = serde_json::json!({
        "model": request.model,
        "instructions": request.system,
        "input": input,
    });
    if !request.tools.is_empty() {
        body["tools"] = serde_json::json!(
            request
                .tools
                .iter()
                .map(|tool| serde_json::json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                    "strict": false,
                }))
                .collect::<Vec<_>>()
        );
        body["tool_choice"] = match &request.tool_choice {
            ToolChoice::Auto => serde_json::json!("auto"),
            ToolChoice::None => serde_json::json!("none"),
            ToolChoice::Required => serde_json::json!("required"),
            ToolChoice::Named(name) => serde_json::json!({
                "type": "function",
                "name": name,
            }),
        };
    }
    if let Some(cap) = request.max_tokens {
        body["max_output_tokens"] = serde_json::json!(cap);
    }
    apply_responses_effort(&mut body, request.effort.as_ref(), provider);
    body
}

fn parse_responses_tools_response(parsed: &Value) -> Result<ChatCompletionResponse, ProviderError> {
    let mut text = parsed
        .get("output_text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut tool_calls = Vec::new();
    if let Some(outputs) = parsed.get("output").and_then(Value::as_array) {
        for item in outputs {
            if item.get("type").and_then(Value::as_str) == Some("function_call") {
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let raw_args = item.get("arguments").and_then(Value::as_str).unwrap_or("");
                let arguments = parse_arguments_string(raw_args, &name)?;
                tool_calls.push(ToolCallReq {
                    id: item
                        .get("call_id")
                        .or_else(|| item.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    name,
                    arguments,
                });
            } else if let Some(parts) = item.get("content").and_then(Value::as_array) {
                for part in parts {
                    if let Some(chunk) = part.get("text").and_then(Value::as_str) {
                        text.push_str(chunk);
                    }
                }
            }
        }
    }
    let finish_reason = if tool_calls.is_empty() {
        FinishReason::Stop
    } else {
        FinishReason::ToolCalls
    };
    let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
    let details = usage
        .get("input_tokens_details")
        .cloned()
        .unwrap_or(Value::Null);
    Ok(ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: None,
        usage: CompletionUsage {
            input_tokens: u64_field(&usage, "input_tokens").unwrap_or(0),
            output_tokens: u64_field(&usage, "output_tokens").unwrap_or(0),
            cache_read_tokens: u64_field(&details, "cached_tokens").unwrap_or(0),
            cache_write_tokens: 0,
        },
    })
}

fn google_tools_body(request: &ChatCompletionRequest) -> Value {
    let mut contents: Vec<Value> = Vec::new();
    let mut pending_results = Vec::new();
    let mut provider_ids = std::collections::HashMap::new();
    for message in &request.messages {
        if !matches!(message, ChatMessage::Tool { .. }) && !pending_results.is_empty() {
            contents.push(serde_json::json!({
                "role": "user",
                "parts": std::mem::take(&mut pending_results),
            }));
        }
        match message {
            ChatMessage::User(text) => {
                contents.push(serde_json::json!({
                    "role": "user",
                    "parts": [{ "text": text }],
                }));
            }
            ChatMessage::UserAudio { text, fallback, .. } => {
                contents.push(serde_json::json!({
                    "role": "user",
                    "parts": [{ "text": degraded_audio_text(text, fallback) }],
                }));
            }
            ChatMessage::Assistant {
                text,
                tool_calls,
                google_parts,
            } => {
                provider_ids.clear();
                if let Some(parts) = google_parts {
                    // Gemini signatures are bound to their original parts and their order.
                    for (call, part) in tool_calls
                        .iter()
                        .zip(parts.iter().filter_map(|part| part.get("functionCall")))
                    {
                        if let Some(id) = part.get("id").and_then(Value::as_str) {
                            provider_ids.insert(call.id.as_str(), id);
                        }
                    }
                    contents.push(serde_json::json!({ "role": "model", "parts": parts }));
                    continue;
                }
                let mut parts: Vec<Value> = Vec::new();
                if !text.is_empty() {
                    parts.push(serde_json::json!({ "text": text }));
                }
                for call in tool_calls {
                    parts.push(serde_json::json!({
                        "functionCall": { "name": call.name, "args": call.arguments },
                    }));
                }
                contents.push(serde_json::json!({ "role": "model", "parts": parts }));
            }
            ChatMessage::Tool {
                tool_call_id,
                name,
                content,
                is_error,
            } => {
                let response_value: Value = serde_json::from_str(content)
                    .unwrap_or_else(|_| Value::String(content.clone()));
                let response = if *is_error {
                    serde_json::json!({ "error": response_value })
                } else {
                    serde_json::json!({ "result": response_value })
                };
                let mut function_response =
                    serde_json::json!({ "name": name, "response": response });
                if let Some(id) = provider_ids.get(tool_call_id.as_str()) {
                    function_response["id"] = serde_json::json!(id);
                }
                pending_results.push(serde_json::json!({ "functionResponse": function_response }));
            }
        }
    }
    if !pending_results.is_empty() {
        contents.push(serde_json::json!({ "role": "user", "parts": pending_results }));
    }
    let mut body = serde_json::json!({
        "systemInstruction": { "parts": [{ "text": request.system }] },
        "contents": contents,
    });
    if !request.tools.is_empty() {
        body["tools"] = serde_json::json!([{
            "functionDeclarations": request
                .tools
                .iter()
                .map(|tool| serde_json::json!({
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                }))
                .collect::<Vec<_>>(),
        }]);
        let mut function_config = serde_json::json!({
            "mode": match &request.tool_choice {
                ToolChoice::Auto => "AUTO",
                ToolChoice::None => "NONE",
                ToolChoice::Required | ToolChoice::Named(_) => "ANY",
            },
        });
        if let ToolChoice::Named(name) = &request.tool_choice {
            function_config["allowedFunctionNames"] = serde_json::json!([name]);
        }
        body["toolConfig"] = serde_json::json!({ "functionConfig": function_config });
    }
    if let Some(cap) = request.max_tokens {
        if !body["generationConfig"].is_object() {
            body["generationConfig"] = serde_json::json!({});
        }
        body["generationConfig"]["maxOutputTokens"] = serde_json::json!(cap);
    }
    apply_google_effort(&mut body, request.effort.as_ref(), &request.model);
    body
}

fn parse_google_usage(parsed: &Value) -> CompletionUsage {
    let usage = &parsed["usageMetadata"];
    let candidates = u64_field(usage, "candidatesTokenCount").unwrap_or(0);
    let thoughts = u64_field(usage, "thoughtsTokenCount").unwrap_or(0);
    CompletionUsage {
        input_tokens: u64_field(usage, "promptTokenCount").unwrap_or(0),
        output_tokens: candidates.saturating_add(thoughts),
        cache_read_tokens: u64_field(usage, "cachedContentTokenCount").unwrap_or(0),
        cache_write_tokens: 0,
    }
}

pub(crate) fn parse_google_response(parsed: &Value) -> CompletionResponse {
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
    CompletionResponse {
        text,
        usage: parse_google_usage(parsed),
    }
}

pub(crate) fn parse_google_tools_response(parsed: &Value) -> ChatCompletionResponse {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    let parts = parsed
        .pointer("/candidates/0/content/parts")
        .and_then(Value::as_array);
    if let Some(parts) = parts {
        for part in parts {
            if part.get("thought") != Some(&Value::Bool(true))
                && let Some(chunk) = part.get("text").and_then(Value::as_str)
            {
                text.push_str(chunk);
            }
            if let Some(call) = part.get("functionCall") {
                let name = call
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let index = tool_calls.len();
                // Correlate results using the internal step ID. Any
                // provider ID remains in the original functionCall part.
                tool_calls.push(ToolCallReq {
                    id: format!("{name}:{index}"),
                    name,
                    arguments: call
                        .get("args")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({})),
                });
            }
        }
    }
    let finish_reason = if tool_calls.is_empty() {
        FinishReason::Stop
    } else {
        FinishReason::ToolCalls
    };
    ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: parts
            .filter(|_| finish_reason == FinishReason::ToolCalls)
            .cloned(),
        usage: parse_google_usage(parsed),
    }
}

/// Percent-encodes one URL path segment (Bedrock model ids are
/// ARNs carrying `/` and `:` that must not split the path).
fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

fn bedrock_tools_body(request: &ChatCompletionRequest) -> Value {
    let mut messages: Vec<Value> = Vec::new();
    let mut pending_results: Vec<Value> = Vec::new();
    let flush_results = |messages: &mut Vec<Value>, pending: &mut Vec<Value>| {
        if !pending.is_empty() {
            messages.push(serde_json::json!({
                "role": "user",
                "content": std::mem::take(pending),
            }));
        }
    };
    for message in &request.messages {
        match message {
            ChatMessage::Tool {
                tool_call_id,
                content,
                ..
            } => {
                pending_results.push(serde_json::json!({
                    "toolResult": {
                        "toolUseId": tool_call_id,
                        "content": [{ "text": content }],
                    }
                }));
            }
            ChatMessage::User(text) => {
                flush_results(&mut messages, &mut pending_results);
                messages.push(serde_json::json!({
                    "role": "user",
                    "content": [{ "text": text }],
                }));
            }
            ChatMessage::UserAudio { text, fallback, .. } => {
                flush_results(&mut messages, &mut pending_results);
                messages.push(serde_json::json!({
                    "role": "user",
                    "content": [{ "text": degraded_audio_text(text, fallback) }],
                }));
            }
            ChatMessage::Assistant {
                text, tool_calls, ..
            } => {
                flush_results(&mut messages, &mut pending_results);
                let mut content: Vec<Value> = Vec::new();
                if !text.is_empty() {
                    content.push(serde_json::json!({ "text": text }));
                }
                for call in tool_calls {
                    content.push(serde_json::json!({
                        "toolUse": {
                            "toolUseId": call.id,
                            "name": call.name,
                            "input": call.arguments,
                        }
                    }));
                }
                messages.push(serde_json::json!({ "role": "assistant", "content": content }));
            }
        }
    }
    flush_results(&mut messages, &mut pending_results);
    let mut body = serde_json::json!({
        "messages": messages,
        "inferenceConfig": { "maxTokens": capped_output_limit(request.max_tokens, 16384) },
    });
    if !request.system.is_empty() {
        body["system"] = serde_json::json!([{ "text": request.system }]);
    }
    if !request.tools.is_empty() {
        body["toolConfig"] = serde_json::json!({
            "tools": request
                .tools
                .iter()
                .map(|tool| serde_json::json!({
                    "toolSpec": {
                        "name": tool.name,
                        "description": tool.description,
                        "inputSchema": { "json": tool.parameters },
                    }
                }))
                .collect::<Vec<_>>(),
            "toolChoice": match &request.tool_choice {
                ToolChoice::Auto => serde_json::json!({ "auto": {} }),
                ToolChoice::None => serde_json::json!({ "none": {} }),
                ToolChoice::Required => serde_json::json!({ "any": {} }),
                ToolChoice::Named(name) => serde_json::json!({ "tool": { "name": name } }),
            },
        });
    }
    apply_bedrock_effort(&mut body, request.effort.as_ref(), &request.model);
    body
}

fn parse_bedrock_tools_response(parsed: &Value) -> ChatCompletionResponse {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    let blocks = parsed
        .pointer("/output/message/content")
        .and_then(Value::as_array);
    if let Some(blocks) = blocks {
        for block in blocks {
            if let Some(chunk) = block.get("text").and_then(Value::as_str) {
                text.push_str(chunk);
            }
            if let Some(tool_use) = block.get("toolUse") {
                tool_calls.push(ToolCallReq {
                    id: tool_use
                        .get("toolUseId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    name: tool_use
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    arguments: tool_use
                        .get("input")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!({})),
                });
            }
        }
    }
    let finish_reason = match parsed.get("stopReason").and_then(Value::as_str) {
        Some("tool_use") => FinishReason::ToolCalls,
        Some("end_turn") | Some("stop_sequence") => FinishReason::Stop,
        _ if !tool_calls.is_empty() => FinishReason::ToolCalls,
        _ => FinishReason::Other,
    };
    let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
    ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: None,
        usage: CompletionUsage {
            input_tokens: u64_field(&usage, "inputTokens").unwrap_or(0),
            output_tokens: u64_field(&usage, "outputTokens").unwrap_or(0),
            cache_read_tokens: u64_field(&usage, "cacheReadInputTokens").unwrap_or(0),
            cache_write_tokens: u64_field(&usage, "cacheWriteInputTokens").unwrap_or(0),
        },
    }
}

/// Mistral-native tool body: the OpenAI-chat shape with tool-call
/// `arguments` as a JSON object (Mistral's native conversations
/// API), not a JSON string. Adaptation note: the exact Pi
/// `mistral-conversations` mapping is unpinned without the Pi dist
/// (plan G5); this mirrors Mistral's documented native shape and
/// the parse side accepts both object and string arguments.
fn mistral_tools_body(request: &ChatCompletionRequest) -> Value {
    let mut body = chat_tools_body_base(request);
    if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
        for message in messages {
            if let Some(calls) = message.get_mut("tool_calls").and_then(Value::as_array_mut) {
                for call in calls {
                    if let Some(function) = call.get_mut("function") {
                        let parsed_args = function
                            .get("arguments")
                            .and_then(Value::as_str)
                            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                            .unwrap_or_else(|| serde_json::json!({}));
                        function["arguments"] = parsed_args;
                    }
                }
            }
        }
    }
    apply_mistral_effort(&mut body, request.effort.as_ref());
    body
}

fn parse_mistral_tools_response(parsed: &Value) -> Result<ChatCompletionResponse, ProviderError> {
    let choice = parsed
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .cloned()
        .unwrap_or(Value::Null);
    let message = choice.get("message").cloned().unwrap_or(Value::Null);
    let text = text_content(&message.get("content").cloned().unwrap_or(Value::Null));
    let mut tool_calls = Vec::new();
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            let function = call.get("function").cloned().unwrap_or(Value::Null);
            let name = function
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let arguments = match function.get("arguments") {
                Some(Value::String(raw)) => parse_arguments_string(raw, &name)?,
                Some(Value::Object(_)) | Some(Value::Array(_)) => {
                    function.get("arguments").cloned().unwrap_or(Value::Null)
                }
                _ => serde_json::json!({}),
            };
            tool_calls.push(ToolCallReq {
                id: call
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                name,
                arguments,
            });
        }
    }
    let finish_reason = match choice.get("finish_reason").and_then(Value::as_str) {
        Some("tool_calls") => FinishReason::ToolCalls,
        Some("stop") => FinishReason::Stop,
        _ if !tool_calls.is_empty() => FinishReason::ToolCalls,
        _ => FinishReason::Other,
    };
    let usage = parsed.get("usage").cloned().unwrap_or(Value::Null);
    let details = usage
        .get("prompt_tokens_details")
        .cloned()
        .unwrap_or(Value::Null);
    Ok(ChatCompletionResponse {
        text,
        tool_calls,
        finish_reason,
        google_parts: None,
        usage: CompletionUsage {
            input_tokens: u64_field(&usage, "prompt_tokens").unwrap_or(0),
            output_tokens: u64_field(&usage, "completion_tokens").unwrap_or(0),
            cache_read_tokens: u64_field(&details, "cached_tokens").unwrap_or(0),
            cache_write_tokens: 0,
        },
    })
}

/// A chat client bound to one connection's wire API, base URL and
/// credential. Dispatches on the Pi `api` identifier stored in the
/// model definition spec.
pub struct ChatClient {
    http: Result<reqwest::Client, reqwest::Error>,
    api: String,
    base_url: String,
    api_key: String,
    workspace_id: Option<String>,
    /// Catalog provider id when the caller knows it (upstream
    /// `model.provider`); the native-audio gate needs it because
    /// the wire `api` alone cannot distinguish OpenAI proper
    /// from OpenAI-compatible routers. `None` falls back to the
    /// api.openai.com host check in `provider_id`.
    provider: Option<String>,
}

fn anthropic_completion_body(request: &CompletionRequest) -> Value {
    let mut content: Vec<Value> = vec![json_text_block(&request.prompt)];
    for image in &request.images {
        content.push(serde_json::json!({
            "type": "image",
            "source": { "type": "base64", "media_type": image.media_type, "data": image.data },
        }));
    }
    let mut body = serde_json::json!({
        "model": request.model,
        "max_tokens": capped_output_limit(request.max_tokens, 16384),
        "system": request.system,
        "messages": [{ "role": "user", "content": content }],
    });
    if let Some(schema) = &request.schema {
        body["output_config"] = serde_json::json!({
            "format": { "type": "json_schema", "schema": schema },
        });
    }
    apply_anthropic_effort(&mut body, request.effort.as_ref());
    body
}

fn bedrock_completion_body(request: &CompletionRequest) -> Result<Value, ProviderError> {
    let mut content: Vec<Value> = vec![serde_json::json!({ "text": request.prompt })];
    for image in &request.images {
        let format = match image.media_type.as_str() {
            "image/png" => "png",
            "image/jpeg" => "jpeg",
            "image/gif" => "gif",
            "image/webp" => "webp",
            other => {
                return Err(ProviderError::Decode {
                    message: format!("unsupported bedrock image media type {other}"),
                });
            }
        };
        content.push(serde_json::json!({
            "image": { "format": format, "source": { "bytes": image.data } }
        }));
    }
    let mut body = serde_json::json!({
        "messages": [{ "role": "user", "content": content }],
        "inferenceConfig": { "maxTokens": capped_output_limit(request.max_tokens, 16384) },
    });
    if !request.system.is_empty() {
        body["system"] = serde_json::json!([{ "text": request.system }]);
    }
    apply_bedrock_effort(&mut body, request.effort.as_ref(), &request.model);
    Ok(body)
}

fn chat_completion_body(
    request: &CompletionRequest,
    provider: &str,
    base_url: &str,
    mistral: bool,
) -> Value {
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
    if let Some(cap) = request.max_tokens {
        body["max_tokens"] = serde_json::json!(cap);
    }
    if mistral {
        apply_mistral_effort(&mut body, request.effort.as_ref());
    } else {
        apply_openai_completions_effort(&mut body, request.effort.as_ref(), provider, base_url);
    }
    body
}

fn responses_completion_body(request: &CompletionRequest, provider: &str) -> Value {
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
    if let Some(cap) = request.max_tokens {
        body["max_output_tokens"] = serde_json::json!(cap);
    }
    apply_responses_effort(&mut body, request.effort.as_ref(), provider);
    body
}

fn google_completion_body(request: &CompletionRequest) -> Value {
    let mut parts: Vec<Value> = vec![serde_json::json!({ "text": request.prompt })];
    for image in &request.images {
        parts.push(serde_json::json!({
            "inlineData": { "mimeType": image.media_type, "data": image.data },
        }));
    }
    let mut generation_config = Map::new();
    if let Some(cap) = request.max_tokens {
        generation_config.insert("maxOutputTokens".into(), serde_json::json!(cap));
    }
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
    let mut body = serde_json::json!({
        "systemInstruction": { "parts": [{ "text": request.system }] },
        "contents": [{ "parts": parts }],
        "generationConfig": Value::Object(generation_config),
    });
    apply_google_effort(&mut body, request.effort.as_ref(), &request.model);
    body
}

/// Check the parsed URL, never a host prefix or DNS result. Saved endpoints
/// can predate the HTTPS default, so the sender enforces this too.
pub fn check_model_transport(address: &str, has_credentials: bool) -> Result<(), ProviderError> {
    if !has_credentials
        || url::Url::parse(address).is_ok_and(|url| {
            url.scheme() == "https" || (url.scheme() == "http" && model_url_is_loopback(&url))
        })
    {
        Ok(())
    } else {
        Err(ProviderError::InsecureEndpoint)
    }
}

fn model_url_is_loopback(url: &url::Url) -> bool {
    url.host_str()
        .is_some_and(crate::discovered::fetch::loopback_host)
}

fn model_http_client(address: &str, timeout: Duration) -> Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if url::Url::parse(address).is_ok_and(|url| model_url_is_loopback(&url)) {
        builder = builder.no_proxy();
    }
    builder.build()
}

fn model_client_error(error: &reqwest::Error) -> ProviderError {
    ProviderError::Network {
        message: format!("Could not create the model HTTP client: {error}"),
    }
}

impl ChatClient {
    pub fn new(api: &str, base_url: &str, api_key: &str, workspace_id: Option<String>) -> Self {
        let http = model_http_client(base_url, Duration::from_secs(300));
        Self {
            http,
            api: api.to_string(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            workspace_id,
            provider: None,
        }
    }

    pub fn with_http_client(
        http: reqwest::Client,
        api: &str,
        base_url: &str,
        api_key: &str,
        workspace_id: Option<String>,
    ) -> Self {
        // An injected client cannot override the direct loopback transport.
        if url::Url::parse(base_url).is_ok_and(|url| model_url_is_loopback(&url)) {
            return Self::new(api, base_url, api_key, workspace_id);
        }
        Self {
            http: Ok(http),
            api: api.to_string(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            workspace_id,
            provider: None,
        }
    }

    fn http(&self) -> Result<&reqwest::Client, ProviderError> {
        check_model_transport(&self.base_url, !self.api_key.is_empty())?;
        self.http.as_ref().map_err(model_client_error)
    }

    /// Record the catalog provider id for gate checks
    /// (`reads_native_audio`); builders elsewhere keep the
    /// host-derived fallback in `provider_id`.
    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = Some(provider.into());
        self
    }

    fn provider_id(&self) -> &str {
        if let Some(provider) = &self.provider
            && !provider.is_empty()
        {
            return provider;
        }
        // Legacy constructors carry no provider id: only the
        // api.openai.com host (incl. `<region>.api.openai.com`)
        // counts as OpenAI proper, never an arbitrary
        // OpenAI-compatible base.
        if self.base_url.contains("://api.openai.com") || self.base_url.contains(".api.openai.com")
        {
            "openai"
        } else {
            ""
        }
    }

    /// The exact wire body `complete_with_tools` would send for
    /// this request, built through the same builders (including
    /// the chat native-audio gate). `None` for unsupported wire
    /// APIs and for requests whose body cannot be built. Used to
    /// estimate a preparation reservation over the final body
    /// before dispatch; bodies are pure, so rebuilding is safe.
    pub(crate) fn prepared_tools_body(&self, request: &ChatCompletionRequest) -> Option<Value> {
        match self.api.as_str() {
            "anthropic-messages" => Some(anthropic_tools_body(request)),
            "openai-responses" | "azure-openai-responses" => {
                Some(responses_tools_body(request, self.provider_id()))
            }
            "google-generative-ai" | "google-vertex" => Some(google_tools_body(request)),
            "bedrock-converse-stream" => Some(bedrock_tools_body(request)),
            "mistral-conversations" => Some(mistral_tools_body(request)),
            "pi-messages" | "openai-codex-responses" | "openrouter-images" => None,
            _ => {
                let effective = self.effective_chat_tools_request(request).ok()?;
                Some(chat_tools_body(
                    &effective,
                    self.provider_id(),
                    &self.base_url,
                ))
            }
        }
    }

    /// The exact wire body `complete` would send (see
    /// `prepared_tools_body`). Bedrock structured output fails
    /// closed in dispatch, so it has no prepared body here.
    pub(crate) fn prepared_completion_body(&self, request: &CompletionRequest) -> Option<Value> {
        match self.api.as_str() {
            "anthropic-messages" => Some(anthropic_completion_body(request)),
            "openai-responses" | "azure-openai-responses" => {
                Some(responses_completion_body(request, self.provider_id()))
            }
            "google-generative-ai" | "google-vertex" => Some(google_completion_body(request)),
            "bedrock-converse-stream" => {
                (request.schema.is_none()).then(|| bedrock_completion_body(request).ok())?
            }
            "mistral-conversations" => Some(chat_completion_body(
                request,
                self.provider_id(),
                &self.base_url,
                true,
            )),
            "pi-messages" | "openai-codex-responses" | "openrouter-images" => None,
            _ => Some(chat_completion_body(
                request,
                self.provider_id(),
                &self.base_url,
                false,
            )),
        }
    }

    /// G12 native-audio gate for the chat tools wire (upstream
    /// `nativeAudioRequest` + `readsNativeAudio`): only the gated
    /// model receives `input_audio` parts (caps enforced with
    /// upstream's strings); every other model degrades audio
    /// messages to their fallback transcript before the mapper.
    fn effective_chat_tools_request<'a>(
        &self,
        request: &'a ChatCompletionRequest,
    ) -> Result<std::borrow::Cow<'a, ChatCompletionRequest>, ProviderError> {
        let has_audio = request.messages.iter().any(
            |message| matches!(message, ChatMessage::UserAudio { audio, .. } if !audio.is_empty()),
        );
        if has_audio && !reads_native_audio(self.provider_id(), &request.model, &self.api) {
            return Ok(std::borrow::Cow::Owned(ChatCompletionRequest {
                system: request.system.clone(),
                model: request.model.clone(),
                tools: request.tools.clone(),
                tool_choice: request.tool_choice.clone(),
                effort: request.effort.clone(),
                max_tokens: None,
                messages: request
                    .messages
                    .iter()
                    .map(|message| match message {
                        ChatMessage::UserAudio {
                            text,
                            fallback,
                            audio,
                        } if !audio.is_empty() => {
                            ChatMessage::User(degraded_audio_text(text, fallback))
                        }
                        other => other.clone(),
                    })
                    .collect(),
            }));
        }
        if has_audio {
            for message in &request.messages {
                if let ChatMessage::UserAudio { audio, .. } = message {
                    validate_native_audio(audio)?;
                }
            }
        }
        Ok(std::borrow::Cow::Borrowed(request))
    }

    fn auth_header(&self) -> String {
        format!("Bearer {}", self.api_key)
    }

    /// Adds the Bearer header only when a key is configured, so
    /// keyless local endpoints never receive a malformed
    /// `Authorization: Bearer ` (empty) header.
    fn with_auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.api_key.trim().is_empty() {
            request
        } else {
            request.header("Authorization", self.auth_header())
        }
    }

    /// Optional header pair for the Responses-style helpers: an
    /// `Authorization` header for keyed clients, `None` for
    /// keyless endpoints.
    fn auth_pair(&self) -> Option<(&'static str, String)> {
        (!self.api_key.trim().is_empty()).then(|| ("Authorization", self.auth_header()))
    }

    /// Vertex differences from the AI-Studio Google wire: the
    /// publishers path under the aiplatform `/v1` root
    /// (`POST {root}/publishers/google/models/{id}:generateContent`,
    /// `x-goog-api-key`; plan G3). Triggered by the
    /// `google-vertex` api stamp or an aiplatform base URL.
    fn google_generate_url(&self, model: &str) -> String {
        if self.api == "google-vertex" || self.base_url.contains("aiplatform.googleapis.com") {
            let root = if self.base_url.ends_with("/v1") {
                self.base_url.clone()
            } else {
                format!("{}/v1", self.base_url)
            };
            format!("{root}/publishers/google/models/{model}:generateContent")
        } else {
            format!("{}/v1beta/models/{model}:generateContent", self.base_url)
        }
    }

    /// Mistral native base may be stamped with or without `/v1`
    /// (`https://api.mistral.ai` per Pi; `/v1` in the legacy Rust
    /// generic table). Normalize to the `/v1/chat/completions` path.
    fn mistral_chat_url(&self) -> String {
        if self.base_url.ends_with("/v1") {
            format!("{}/chat/completions", self.base_url)
        } else {
            format!("{}/v1/chat/completions", self.base_url)
        }
    }

    fn mistral_models_url(&self) -> String {
        if self.base_url.ends_with("/v1") {
            format!("{}/models", self.base_url)
        } else {
            format!("{}/v1/models", self.base_url)
        }
    }

    fn bedrock_converse_url(&self, model: &str) -> String {
        format!(
            "{}/model/{}/converse",
            self.base_url,
            percent_encode_segment(model)
        )
    }

    pub(crate) fn redacted_failure_message(&self, error: &ProviderError) -> String {
        crate::model_error::model_error_text(
            &error.to_string(),
            &[
                &self.api_key,
                self.workspace_id.as_deref().unwrap_or_default(),
            ],
        )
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
            "google-generative-ai" | "google-vertex" => self.complete_google(request).await,
            "bedrock-converse-stream" => self.complete_bedrock(request).await,
            "azure-openai-responses" => self.complete_azure_responses(request).await,
            "mistral-conversations" => self.complete_mistral(request).await,
            "pi-messages" | "openai-codex-responses" | "openrouter-images" => {
                Err(unsupported_wire_api(&self.api))
            }
            _ => self.complete_chat(request).await,
        }
    }

    /// One non-streaming model step with tool definitions and prior
    /// tool exchanges (Phase 4 Slice 4). Reuses `send_json`
    /// unchanged; streaming stays out until the spike gate adopts it.
    pub async fn complete_with_tools(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        match self.api.as_str() {
            "anthropic-messages" => self.complete_tools_anthropic(request).await,
            "openai-responses" => self.complete_tools_responses(request).await,
            "google-generative-ai" | "google-vertex" => self.complete_tools_google(request).await,
            "bedrock-converse-stream" => self.complete_tools_bedrock(request).await,
            "azure-openai-responses" => self.complete_tools_azure_responses(request).await,
            "mistral-conversations" => self.complete_tools_mistral(request).await,
            "pi-messages" | "openai-codex-responses" | "openrouter-images" => {
                Err(unsupported_wire_api(&self.api))
            }
            _ => self.complete_tools_chat(request).await,
        }
    }

    async fn complete_tools_anthropic(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let body = anthropic_tools_body(request);
        let mut builder = self
            .http()?
            .post(format!("{}/v1/messages", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body);
        if let Some(workspace) = &self.workspace_id {
            builder = builder.header("anthropic-workspace-id", workspace);
        }
        let parsed = self.send_json(builder).await?;
        Ok(parse_anthropic_tools_response(&parsed))
    }

    async fn complete_tools_chat(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let effective = self.effective_chat_tools_request(request)?;
        let body = chat_tools_body(&effective, self.provider_id(), &self.base_url);
        let parsed = self
            .send_json(
                self.with_auth(
                    self.http()?
                        .post(format!("{}/chat/completions", self.base_url)),
                )
                .json(&body),
            )
            .await?;
        parse_chat_tools_response(&parsed)
    }

    async fn complete_tools_responses(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        self.complete_tools_responses_at(
            request,
            format!("{}/responses", self.base_url),
            self.auth_pair(),
        )
        .await
    }

    /// Azure OpenAI Responses (plan G5): `POST {url}/responses
    /// ?api-version=v1` with the `api-key` header and the
    /// deployment name carried as the body `model` (the request
    /// model id is the deployment for azure definitions).
    async fn complete_tools_azure_responses(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        self.complete_tools_responses_at(
            request,
            format!("{}/responses?api-version=v1", self.base_url),
            Some(("api-key", self.api_key.clone())),
        )
        .await
    }

    async fn complete_tools_responses_at(
        &self,
        request: &ChatCompletionRequest,
        url: String,
        header: Option<(&str, String)>,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let body = responses_tools_body(request, self.provider_id());
        let mut builder = self.http()?.post(url);
        if let Some((name, value)) = header {
            builder = builder.header(name, value);
        }
        let parsed = self.send_json(builder.json(&body)).await?;
        parse_responses_tools_response(&parsed)
    }

    async fn complete_tools_bedrock(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let body = bedrock_tools_body(request);
        let parsed = self
            .send_json(
                self.with_auth(self.http()?.post(self.bedrock_converse_url(&request.model)))
                    .json(&body),
            )
            .await?;
        Ok(parse_bedrock_tools_response(&parsed))
    }

    async fn complete_tools_mistral(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let body = mistral_tools_body(request);
        let parsed = self
            .send_json(
                self.with_auth(self.http()?.post(self.mistral_chat_url()))
                    .json(&body),
            )
            .await?;
        parse_mistral_tools_response(&parsed)
    }

    async fn complete_tools_google(
        &self,
        request: &ChatCompletionRequest,
    ) -> Result<ChatCompletionResponse, ProviderError> {
        let body = google_tools_body(request);
        let url = self.google_generate_url(&request.model);
        let parsed = self
            .send_json(
                self.http()?
                    .post(url)
                    .header("x-goog-api-key", &self.api_key)
                    .json(&body),
            )
            .await?;
        Ok(parse_google_tools_response(&parsed))
    }

    async fn complete_anthropic(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        let body = anthropic_completion_body(request);
        let mut builder = self
            .http()?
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

    async fn complete_bedrock(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        // Adaptation (plan G2): upstream streams
        // `bedrock-converse-stream` event-stream; Rust is
        // non-streaming everywhere, so this arm posts the same
        // Converse JSON shape to `.../model/{id}/converse` and
        // parses the JSON reply. Structured-output schemas have
        // no Converse equivalent here and fail closed.
        if request.schema.is_some() {
            return Err(ProviderError::Decode {
                message: "bedrock-converse-stream structured output is not supported".to_string(),
            });
        }
        let body = bedrock_completion_body(request)?;
        let parsed = self
            .send_json(
                self.with_auth(self.http()?.post(self.bedrock_converse_url(&request.model)))
                    .json(&body),
            )
            .await?;
        let response = parse_bedrock_tools_response(&parsed);
        Ok(CompletionResponse {
            text: response.text,
            usage: response.usage,
        })
    }

    async fn complete_mistral(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        self.complete_chat_at(request, self.mistral_chat_url(), true)
            .await
    }

    async fn complete_chat(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        self.complete_chat_at(
            request,
            format!("{}/chat/completions", self.base_url),
            false,
        )
        .await
    }

    async fn complete_chat_at(
        &self,
        request: &CompletionRequest,
        url: String,
        mistral: bool,
    ) -> Result<CompletionResponse, ProviderError> {
        let body = chat_completion_body(request, self.provider_id(), &self.base_url, mistral);
        let parsed = self
            .send_json(self.with_auth(self.http()?.post(url)).json(&body))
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
        self.complete_responses_at(
            request,
            format!("{}/responses", self.base_url),
            self.auth_pair(),
        )
        .await
    }

    async fn complete_azure_responses(
        &self,
        request: &CompletionRequest,
    ) -> Result<CompletionResponse, ProviderError> {
        self.complete_responses_at(
            request,
            format!("{}/responses?api-version=v1", self.base_url),
            Some(("api-key", self.api_key.clone())),
        )
        .await
    }

    async fn complete_responses_at(
        &self,
        request: &CompletionRequest,
        url: String,
        header: Option<(&str, String)>,
    ) -> Result<CompletionResponse, ProviderError> {
        let body = responses_completion_body(request, self.provider_id());
        let mut builder = self.http()?.post(url);
        if let Some((name, value)) = header {
            builder = builder.header(name, value);
        }
        let parsed = self.send_json(builder.json(&body)).await?;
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
        let body = google_completion_body(request);
        let url = self.google_generate_url(&request.model);
        let parsed = self
            .send_json(
                self.http()?
                    .post(url)
                    .header("x-goog-api-key", &self.api_key)
                    .json(&body),
            )
            .await?;
        Ok(parse_google_response(&parsed))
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
            "azure-openai-responses" => self.list_azure().await,
            "mistral-conversations" => self.list_mistral().await,
            "pi-messages" | "openai-codex-responses" | "openrouter-images" => {
                Err(unsupported_wire_api(&self.api))
            }
            "google-vertex" | "bedrock-converse-stream" => Err(unsupported_wire_api(&self.api)),
            _ => self.list_openai(per_million).await,
        }
    }

    async fn list_anthropic(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let mut builder = self
            .http()?
            .get(format!("{}/v1/models?limit=1000", self.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", "2023-06-01");
        if let Some(workspace) = &self.workspace_id {
            builder = builder.header("anthropic-workspace-id", workspace);
        }
        let parsed = self.send_json(builder).await?;
        let mut models = Vec::new();
        for item in model_catalog_entries(&parsed, "data")? {
            let id = model_catalog_identifier(item, "id")?;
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
        Ok(models)
    }

    async fn list_google(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(
                self.http()?
                    .get(format!("{}/v1beta/models?pageSize=1000", self.base_url))
                    .header("x-goog-api-key", &self.api_key),
            )
            .await?;
        Self::parse_google_models(&parsed)
    }

    fn parse_google_models(parsed: &Value) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let entries = model_catalog_entries(parsed, "models")?;
        let mut missing_generation_methods = false;
        let mut models = Vec::new();
        for item in entries {
            let name = model_catalog_identifier(item, "name")?;
            let id = name.strip_prefix("models/").unwrap_or(name);
            if id.is_empty() {
                return Err(invalid_catalog_field("name"));
            }
            if item.get("supportedGenerationMethods").is_none() {
                missing_generation_methods = true;
                continue;
            }
            let methods = model_catalog_entries(item, "supportedGenerationMethods")?;
            if methods.iter().any(|method| !method.is_string()) {
                return Err(invalid_catalog_field("supportedGenerationMethods"));
            }
            if !methods
                .iter()
                .any(|method| method.as_str() == Some("generateContent"))
            {
                continue;
            }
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
        if models.is_empty() && missing_generation_methods {
            return Err(invalid_catalog_field("supportedGenerationMethods"));
        }
        Ok(models)
    }

    async fn list_openai(&self, per_million: f64) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(self.with_auth(self.http()?.get(format!("{}/models", self.base_url))))
            .await?;
        Self::parse_openai_models(&parsed, per_million)
    }

    /// Parses an OpenAI-compatible model list. API-key responses
    /// use `{data: [{id, ...}]}`; ChatGPT subscription (OAuth)
    /// tokens answer `{models: [{slug, visibility, ...}]}` on the
    /// same endpoint. Upstream `catalog()` (pi/models.ts) chooses
    /// the array by login method and keeps subscription entries
    /// whose visibility is absent or `list`; this parser accepts
    /// both shapes so the one OpenAI catalog arm serves API-key
    /// and subscription connections. `data` takes precedence because
    /// servers such as llama.cpp also include their own `models` array.
    /// Ids are trimmed and deduped in order, and a malformed catalog
    /// returns `ProviderError::Decode` instead of wiping saved models.
    fn parse_openai_models(
        parsed: &Value,
        per_million: f64,
    ) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let field = if parsed.get("data").is_some() {
            "data"
        } else if parsed.get("models").is_some() {
            "models"
        } else {
            return Err(ProviderError::Decode {
                message: "model catalog response is missing a 'data' or 'models' array".to_string(),
            });
        };
        let mut models = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for item in model_catalog_entries(parsed, field)? {
            let id_field = if field == "models" && item.get("slug").is_some() {
                "slug"
            } else {
                "id"
            };
            let id = model_catalog_identifier(item, id_field)?;
            if field == "models"
                && let Some(visibility) = item.get("visibility")
                && visibility
                    .as_str()
                    .ok_or_else(|| invalid_catalog_field("visibility"))?
                    != "list"
            {
                continue;
            }
            if seen.insert(id) {
                models.push(Self::discovered_openai_model(item, id, per_million));
            }
        }
        Ok(models)
    }

    fn discovered_openai_model(item: &Value, id: &str, per_million: f64) -> DiscoveredModel {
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
        DiscoveredModel {
            id: id.to_string(),
            name: item
                .get("name")
                .or_else(|| item.get("displayName"))
                .or_else(|| item.get("display_name"))
                .and_then(Value::as_str)
                .map(str::to_string),
            context_window,
            max_tokens: None,
            cost,
            input_modalities: modalities,
            reasoning,
        }
    }

    /// Azure catalog probe (upstream `azureCatalog`): GET
    /// `{url}/models` with the `api-key` header. The caller keeps
    /// the single deployment model; this returns the full list.
    async fn list_azure(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(
                self.http()?
                    .get(format!("{}/models", self.base_url))
                    .header("api-key", &self.api_key),
            )
            .await?;
        let mut models = Vec::new();
        for item in model_catalog_entries(&parsed, "data")? {
            let id = model_catalog_identifier(item, "id")?;
            models.push(DiscoveredModel {
                id: id.to_string(),
                name: item.get("name").and_then(Value::as_str).map(str::to_string),
                context_window: u64_field(item, "context_length")
                    .or_else(|| u64_field(item, "context_window"))
                    .or_else(|| u64_field(item, "max_model_len")),
                max_tokens: None,
                cost: None,
                input_modalities: Vec::new(),
                reasoning: false,
            });
        }
        Ok(models)
    }

    /// Mistral catalog (upstream `model-catalog.ts` mistral
    /// branch): GET `/v1/models` Bearer, keep non-archived chat +
    /// function-calling models, and patch vision capability into
    /// input modalities (`capabilities.vision`).
    async fn list_mistral(&self) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let parsed = self
            .send_json(self.with_auth(self.http()?.get(self.mistral_models_url())))
            .await?;
        Self::parse_mistral_models(&parsed)
    }

    fn parse_mistral_models(parsed: &Value) -> Result<Vec<DiscoveredModel>, ProviderError> {
        let mut models = Vec::new();
        let mut missing_capabilities = BTreeSet::new();
        for item in model_catalog_entries(parsed, "data")? {
            let id = model_catalog_identifier(item, "id")?;
            let archived = optional_catalog_flag(item, "archived")?.unwrap_or(false);
            let capabilities = item.get("capabilities").unwrap_or(&Value::Null);
            if !capabilities.is_null() && !capabilities.is_object() {
                return Err(invalid_catalog_field("capabilities"));
            }
            let chat = optional_catalog_flag(capabilities, "completion_chat")?;
            let functions = optional_catalog_flag(capabilities, "function_calling")?;
            let vision = optional_catalog_flag(capabilities, "vision")?.unwrap_or(false);
            let reasoning = optional_catalog_flag(capabilities, "reasoning")?.unwrap_or(false);
            if archived || chat == Some(false) || functions == Some(false) {
                continue;
            }
            if capabilities.is_null() {
                missing_capabilities.insert("capabilities");
                continue;
            }
            if chat.is_none() || functions.is_none() {
                if chat.is_none() {
                    missing_capabilities.insert("capabilities.completion_chat");
                }
                if functions.is_none() {
                    missing_capabilities.insert("capabilities.function_calling");
                }
                continue;
            }
            let modalities = if vision {
                vec!["text".to_string(), "image".to_string()]
            } else {
                vec!["text".to_string()]
            };
            models.push(DiscoveredModel {
                id: id.to_string(),
                name: item.get("name").and_then(Value::as_str).map(str::to_string),
                context_window: u64_field(item, "context_length")
                    .or_else(|| u64_field(item, "context_window"))
                    .or_else(|| u64_field(item, "max_model_len")),
                max_tokens: u64_field(item, "max_tokens"),
                cost: None,
                input_modalities: modalities,
                reasoning,
            });
        }
        if models.is_empty() && !missing_capabilities.is_empty() {
            return Err(ProviderError::Decode {
                message: format!(
                    "model catalog entries are missing capability fields: {}",
                    missing_capabilities
                        .into_iter()
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            });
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
    check_model_transport(url, !headers.is_empty())?;
    let http = model_http_client(url, Duration::from_secs(30))
        .map_err(|error| model_client_error(&error))?;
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

pub fn model_catalog_entries<'a>(
    response: &'a Value,
    field: &str,
) -> Result<&'a [Value], ProviderError> {
    response
        .get(field)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| invalid_catalog_field(field))
}

pub fn model_catalog_identifier<'a>(
    item: &'a Value,
    field: &str,
) -> Result<&'a str, ProviderError> {
    item.get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| invalid_catalog_field(field))
}

fn invalid_catalog_field(field: &str) -> ProviderError {
    ProviderError::Decode {
        message: format!("model catalog has a missing or invalid '{field}' field"),
    }
}

fn optional_catalog_flag(item: &Value, field: &str) -> Result<Option<bool>, ProviderError> {
    item.get(field)
        .map(|value| value.as_bool().ok_or_else(|| invalid_catalog_field(field)))
        .transpose()
}

/// Wire APIs that can run a chat model step with tools.
pub fn supports_chat_wire_api(api: &str) -> bool {
    matches!(
        api,
        "openai-completions"
            | "openai-responses"
            | "anthropic-messages"
            | "google-generative-ai"
            | "google-vertex"
            | "bedrock-converse-stream"
            | "azure-openai-responses"
            | "mistral-conversations"
    )
}

/// Fail-closed seam error for wire APIs whose exact shape is not
/// pinned in this tree (plan G5). These are deliberate non-guesses:
///
/// - `pi-messages`: Pi's SSE event protocol (`POST {base}/messages`
///   Bearer, `{model, context:{messages…}}` body, streamed events)
///   needs a Pi-dist port plus an SSE reassembler; radius inference
///   is gated on it. The radius *catalog* fetch below is real, but
///   no inference is attempted over a wrong-shaped transport.
///   CLASSIFY-SEAM-UNPINNED (Gap-4 row 7): the SSE/event protocol
///   lives only in the Pi dist, absent on this host; trigger is
///   pinning the Pi dist, then porting the reassembler.
/// - `openai-codex-responses`: which Pi model ids carry this api,
///   and its Codex headers/body, are pin-at-impl from the Pi dist.
///   CLASSIFY-SEAM-UNPINNED (Gap-4 row 7), same trigger.
/// - `openrouter-images`: an image-generation api; upstream chat
///   filters image/specialist models out (`assistantModelId`), so
///   it is unreachable from chat and gets no transport.
///   CLASSIFY-SEAM-DESIGN (Gap-4 row 7): no transport needed unless
///   upstream ever routes chat to it; re-pin at Pi-dist time.
/// - `google-vertex` / `bedrock-converse-stream` in `list_models`:
///   those catalogs are probe/list helpers below, not list calls.
pub fn unsupported_wire_api(api: &str) -> ProviderError {
    let detail = match api {
        "pi-messages" => {
            "pi-messages transport is unimplemented (fail-closed seam; needs the Pi SSE protocol port)"
        }
        "openai-codex-responses" => {
            "openai-codex-responses is unimplemented (fail-closed seam; pin from the Pi dist at impl)"
        }
        "openrouter-images" => {
            "openrouter-images is unimplemented (fail-closed seam; image api unreachable from chat)"
        }
        "google-vertex" => {
            "google-vertex has no model-list endpoint; use the vertex_catalog countTokens probe"
        }
        "bedrock-converse-stream" => {
            "bedrock-converse-stream has no model-list endpoint; use bedrock_catalog"
        }
        _ => "unsupported wire api",
    };
    ProviderError::Decode {
        message: format!("{detail} (api: {api})"),
    }
}

/// Static wire tuple for one long-tail provider (plan G1):
/// provider-level wire api, base URL, and the models.dev provider
/// id its bundled definitions resolve against. Tuples verified
/// against upstream nod (`model-catalog.ts` ant-ling/radius) and
/// the live models.dev snapshot (`api` field) on 2026-12-10.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LongTailWire {
    pub api: &'static str,
    pub base_url: &'static str,
    pub models_dev_id: &'static str,
}

/// Long-tail providers whose definitions must never stamp an empty
/// base URL. Renamed on current models.dev: `kimi-coding` ->
/// `kimi-code-plan-cn`, `zai-coding-cn` -> `zai-coding-plan`.
/// `qwen-token-plan`, `qwen-token-plan-cn`, and
/// `qwen-token-plan-individual` are deliberately absent: they are
/// absent from the live snapshot and their endpoint tuples are
/// unverified without the Pi 1.7.0 dist (plan G1 seam) — returning
/// `None` keeps their existing fail-closed empty-base behavior
/// instead of inventing an endpoint. CLASSIFY-SEAM-UNPINNED
/// (Gap-4 row 3 sub-row): trigger is pinning the Pi 1.7.0 dist
/// and reading the three tuples. `radius` is present with its
/// real base but `pi-messages` api (inference seam above).
pub fn long_tail_wire(provider: &str) -> Option<LongTailWire> {
    let wire = match provider {
        "ant-ling" => LongTailWire {
            api: "openai-completions",
            base_url: "https://api.ant-ling.com/v1",
            models_dev_id: "ant-ling",
        },
        "kimi-coding" => LongTailWire {
            api: "openai-completions",
            base_url: "https://api.kimi.com/coding/v1",
            models_dev_id: "kimi-code-plan-cn",
        },
        "meta" => LongTailWire {
            api: "openai-completions",
            base_url: "https://api.meta.ai/v1",
            models_dev_id: "meta",
        },
        "minimax" => LongTailWire {
            api: "anthropic-messages",
            base_url: "https://api.minimax.io/anthropic",
            models_dev_id: "minimax",
        },
        "minimax-cn" => LongTailWire {
            api: "anthropic-messages",
            base_url: "https://api.minimax.chat/anthropic",
            models_dev_id: "minimax-cn",
        },
        "opencode" => LongTailWire {
            api: "openai-completions",
            base_url: "https://opencode.ai/inference/openai/v1",
            models_dev_id: "opencode",
        },
        "opencode-go" => LongTailWire {
            api: "openai-completions",
            base_url: "https://opencode.ai/inference/go/openai/v1",
            models_dev_id: "opencode-go",
        },
        "xiaomi" => LongTailWire {
            api: "openai-completions",
            base_url: "https://api.xiaomimimo.com/v1",
            models_dev_id: "xiaomi",
        },
        "xiaomi-token-plan-ams" => LongTailWire {
            api: "openai-completions",
            base_url: "https://token-plan-ams.xiaomimimo.com/v1",
            models_dev_id: "xiaomi-token-plan-ams",
        },
        "xiaomi-token-plan-cn" => LongTailWire {
            api: "openai-completions",
            base_url: "https://token-plan-cn.xiaomimimo.com/v1",
            models_dev_id: "xiaomi-token-plan-cn",
        },
        "xiaomi-token-plan-sgp" => LongTailWire {
            api: "openai-completions",
            base_url: "https://token-plan-sgp.xiaomimimo.com/v1",
            models_dev_id: "xiaomi-token-plan-sgp",
        },
        "zai-coding-cn" => LongTailWire {
            api: "openai-completions",
            base_url: "https://api.z.ai/api/coding/paas/v4",
            models_dev_id: "zai-coding-plan",
        },
        "radius" => LongTailWire {
            api: "pi-messages",
            base_url: "https://radius.pi.dev/v1",
            models_dev_id: "radius",
        },
        _ => return None,
    };
    Some(wire)
}

/// Resolves a nod provider id to its current models.dev snapshot
/// id where upstream renamed it (plan G1). `None` means "use the
/// provider id unchanged".
pub fn models_dev_provider_id(provider: &str) -> Option<&'static str> {
    match provider {
        "kimi-coding" => Some("kimi-code-plan-cn"),
        "zai-coding-cn" => Some("zai-coding-plan"),
        _ => None,
    }
}

/// Bundled-catalog models for a long-tail provider (upstream
/// `nativeCatalog` bundled semantics: definitions only, no live
/// validation call). `ant-ling` is absent from models.dev, so its
/// single upstream-hardcoded model (`model-catalog.ts:113-141`)
/// is returned directly; the others resolve through the snapshot
/// under their (possibly renamed) models.dev id.
pub fn bundled_long_tail_models(
    provider: &str,
    snapshot: Option<&Value>,
) -> Result<Vec<DiscoveredModel>, ProviderError> {
    if provider == "ant-ling" {
        return Ok(vec![DiscoveredModel {
            id: "Ling-3.1-flash".to_string(),
            name: Some("Ling 3.1 Flash".to_string()),
            context_window: Some(262_144),
            max_tokens: Some(32_768),
            cost: Some(ModelCost {
                input: 0.075,
                output: 0.225,
                cache_read: 0.015,
                cache_write: 0.0,
            }),
            input_modalities: vec!["text".to_string()],
            reasoning: true,
        }]);
    }
    let dev_id = models_dev_provider_id(provider).unwrap_or(provider);
    Ok(models_dev_provider_models(snapshot, dev_id)?
        .iter()
        .map(|(id, entry)| DiscoveredModel {
            id: id.clone(),
            name: models_dev_name(entry),
            context_window: models_dev_context_window(entry),
            max_tokens: models_dev_max_tokens(entry),
            cost: models_dev_cost(entry),
            input_modalities: models_dev_input_modalities(entry),
            reasoning: models_dev_reasoning(entry),
        })
        .collect())
}

/// Bedrock region shape (upstream `bedrockRegionPattern`:
/// `^[a-z]{2}(?:-[a-z]+)+-\d{1,2}$`).
pub fn bedrock_region_ok(region: &str) -> bool {
    let parts: Vec<&str> = region.split('-').collect();
    parts.len() >= 3
        && parts[0].len() == 2
        && parts[0].bytes().all(|b| b.is_ascii_lowercase())
        && parts[1..parts.len() - 1]
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase()))
        && !parts[parts.len() - 1].is_empty()
        && parts[parts.len() - 1].len() <= 2
        && parts[parts.len() - 1].bytes().all(|b| b.is_ascii_digit())
}

/// Runtime host for Bearer-token Bedrock inference (plan G2).
pub fn bedrock_runtime_base_url(region: &str) -> String {
    format!("https://bedrock-runtime.{region}.amazonaws.com")
}

fn catalog_http_client(address: &str) -> Result<reqwest::Client, ProviderError> {
    model_http_client(address, Duration::from_secs(15)).map_err(|error| model_client_error(&error))
}

async fn catalog_get_json(
    http: &reqwest::Client,
    url: &str,
    api_key: &str,
) -> Result<Value, ProviderError> {
    check_model_transport(url, !api_key.is_empty())?;
    let response = http
        .get(url)
        .header("Authorization", format!("Bearer {api_key}"))
        .send()
        .await
        .map_err(|error| ProviderError::Network {
            message: error_detail(&error.to_string(), api_key),
        })?;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if status >= 400 {
        return Err(ProviderError::http(status, error_detail(&body, api_key)));
    }
    serde_json::from_str(&body).map_err(|error| ProviderError::Decode {
        message: error.to_string(),
    })
}

/// Amazon Bedrock catalog (plan G2, upstream `bedrockCatalog`):
/// Bearer GET `foundation-models` (on-demand, text output) plus
/// paginated SYSTEM_DEFINED inference profiles (ACTIVE only),
/// intersected with the caller's local model ids in local order.
/// 400/401/403/404 surface as auth `Http` errors with the key
/// scrubbed. `root_override` is a test seam for loopback stubs;
/// production passes `None` for `https://bedrock.{region}…`.
/// An invalid region fails before any request is made.
pub async fn bedrock_catalog(
    api_key: &str,
    region: &str,
    local_ids: &[String],
    root_override: Option<&str>,
) -> Result<Vec<DiscoveredModel>, ProviderError> {
    if api_key.is_empty() || !bedrock_region_ok(region) {
        return Err(ProviderError::Decode {
            message: "amazon-bedrock catalog requires a key and a valid region".to_string(),
        });
    }
    let root = root_override
        .map(|root| root.trim_end_matches('/').to_string())
        .unwrap_or_else(|| format!("https://bedrock.{region}.amazonaws.com"));
    let http = catalog_http_client(&root)?;
    let mut available: Vec<String> = Vec::new();
    let foundations = catalog_get_json(
        &http,
        &format!("{root}/foundation-models?byInferenceType=ON_DEMAND&byOutputModality=TEXT"),
        api_key,
    )
    .await?;
    for item in model_catalog_entries(&foundations, "modelSummaries")? {
        available.push(model_catalog_identifier(item, "modelId")?.to_string());
    }
    let mut page: Option<String> = None;
    loop {
        let path = match &page {
            Some(token) => format!(
                "{root}/inference-profiles?type=SYSTEM_DEFINED&maxResults=1000&nextToken={}",
                percent_encode_segment(token)
            ),
            None => format!("{root}/inference-profiles?type=SYSTEM_DEFINED&maxResults=1000"),
        };
        let profiles = catalog_get_json(&http, &path, api_key).await?;
        for item in model_catalog_entries(&profiles, "inferenceProfileSummaries")? {
            let id = model_catalog_identifier(item, "inferenceProfileId")?;
            if model_catalog_identifier(item, "status")? == "ACTIVE" {
                available.push(id.to_string());
            }
        }
        let next = profiles
            .get("nextToken")
            .and_then(Value::as_str)
            .filter(|token| Some(*token) != page.as_deref())
            .map(str::to_string);
        match next {
            Some(token) => page = Some(token),
            None => break,
        }
    }
    Ok(local_ids
        .iter()
        .filter(|id| available.iter().any(|live| live == *id))
        .map(|id| DiscoveredModel {
            id: id.clone(),
            name: None,
            context_window: None,
            max_tokens: None,
            cost: None,
            input_modalities: Vec::new(),
            reasoning: false,
        })
        .collect())
}

/// Outcome of the Vertex countTokens probe (plan G3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VertexProbeOutcome {
    /// Probe answered ok — return all local models.
    Accepted,
    /// Probe answered 404 — tolerated upstream; return all local.
    NotFoundTolerated,
}

/// Google Vertex catalog probe (plan G3, upstream
/// `vertexCatalog`): POST `countTokens` for the first local model
/// with `x-goog-api-key`. 400/401/403 are auth `Http` errors,
/// 404 is tolerated, any other non-ok is a service `Http` error.
/// The caller returns its full local list on either ok outcome.
/// `root_override` is a loopback test seam; production passes
/// `None` for `https://aiplatform.googleapis.com/v1`.
pub async fn vertex_catalog(
    api_key: &str,
    first_model_id: &str,
    root_override: Option<&str>,
) -> Result<VertexProbeOutcome, ProviderError> {
    if api_key.is_empty() || first_model_id.is_empty() {
        return Err(ProviderError::Decode {
            message: "google-vertex catalog requires a key and a local model".to_string(),
        });
    }
    let root = root_override
        .map(|root| root.trim_end_matches('/').to_string())
        .unwrap_or_else(|| "https://aiplatform.googleapis.com/v1".to_string());
    check_model_transport(&root, true)?;
    let http = catalog_http_client(&root)?;
    let body = serde_json::json!({
        "contents": [{ "role": "user", "parts": [{ "text": "nod" }] }]
    });
    let response = http
        .post(format!(
            "{root}/publishers/google/models/{first_model_id}:countTokens"
        ))
        .header("x-goog-api-key", api_key)
        .header("Content-Type", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|error| ProviderError::Network {
            message: error_detail(&error.to_string(), api_key),
        })?;
    let status = response.status().as_u16();
    let text = response.text().await.unwrap_or_default();
    match status {
        200..=299 => Ok(VertexProbeOutcome::Accepted),
        404 => Ok(VertexProbeOutcome::NotFoundTolerated),
        _ => Err(ProviderError::http(status, error_detail(&text, api_key))),
    }
}

const SPECIALIST_TOKENS: [&str; 16] = [
    "image",
    "audio",
    "tts",
    "live",
    "embed",
    "embeds",
    "embedding",
    "embeddings",
    "rerank",
    "moderation",
    "safeguard",
    "guard",
    "search",
    "research",
    "computer-use",
    "voxtral",
];

/// Specialist-model id test (upstream `specialist` regex:
/// token delimited by start/end or `[-_/.:]`). Hand-rolled
/// because this crate carries no regex dependency.
pub fn specialist_model_id(id: &str) -> bool {
    let lower = id.to_lowercase();
    let bytes = lower.as_bytes();
    let is_sep = |b: u8| matches!(b, b'-' | b'_' | b'/' | b'.' | b':');
    SPECIALIST_TOKENS.iter().any(|token| {
        let mut start = 0;
        while let Some(at) = lower[start..].find(token) {
            let at = start + at;
            let end = at + token.len();
            let before_ok = at == 0 || is_sep(bytes[at - 1]);
            let after_ok = end == bytes.len() || is_sep(bytes[end]);
            if before_ok && after_ok {
                return true;
            }
            start = at + 1;
        }
        false
    })
}

/// Radius catalog (plan G1/G5, upstream `model-catalog.ts` radius
/// branch): GET `{root}/config` Bearer, pin the literal base URL
/// (a moved gateway is rejected, never followed), keep text-input
/// non-specialist models deduped by id. `root_override` is a
/// loopback test seam where the expected literal base is
/// `{override}` itself. Production root is
/// `https://radius.pi.dev/v1`. Inference over these definitions
/// is the `pi-messages` fail-closed seam above.
pub async fn radius_catalog(
    api_key: &str,
    root_override: Option<&str>,
) -> Result<Vec<DiscoveredModel>, ProviderError> {
    if api_key.is_empty() {
        return Err(ProviderError::Decode {
            message: "radius catalog requires a key".to_string(),
        });
    }
    let root = root_override
        .map(|root| root.trim_end_matches('/').to_string())
        .unwrap_or_else(|| "https://radius.pi.dev/v1".to_string());
    let headers = [("Authorization", format!("Bearer {api_key}"))];
    let config = get_json(&format!("{root}/config"), &headers, &[api_key.to_string()]).await?;
    let declared = config.get("baseUrl").and_then(Value::as_str).unwrap_or("");
    if declared != root {
        return Err(ProviderError::Decode {
            message: format!(
                "radius config declared a moved gateway base ({declared}); refusing to follow it"
            ),
        });
    }
    parse_radius_models(&config)
}

fn parse_radius_models(config: &Value) -> Result<Vec<DiscoveredModel>, ProviderError> {
    let mut models: Vec<DiscoveredModel> = Vec::new();
    for item in model_catalog_entries(config, "models")? {
        let id = model_catalog_identifier(item, "id")?;
        if id.len() > 200 {
            return Err(invalid_catalog_field("id"));
        }
        if specialist_model_id(id) {
            continue;
        }
        let name = model_catalog_identifier(item, "name")?;
        if name.chars().count() > 200 {
            return Err(invalid_catalog_field("name"));
        }
        let reasoning = item
            .get("reasoning")
            .and_then(Value::as_bool)
            .ok_or_else(|| invalid_catalog_field("reasoning"))?;
        let input = model_catalog_entries(item, "input")?
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| invalid_catalog_field("input"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if input.is_empty()
            || input.len() > 2
            || !input.iter().all(|m| m == "text" || m == "image")
            || !input.iter().any(|m| m == "text")
        {
            continue;
        }
        let limit = |field| {
            u64_field(item, field)
                .filter(|n| *n > 0 && *n <= 100_000_000)
                .ok_or_else(|| invalid_catalog_field(field))
        };
        let context_window = limit("contextWindow")?;
        let max_tokens = limit("maxTokens")?;
        let cost = item.get("cost").and_then(|cost| {
            let positive =
                |key: &str| number_field(cost, key).filter(|n| n.is_finite() && *n >= 0.0);
            match (positive("input"), positive("output")) {
                (Some(input_cost), Some(output_cost)) => Some(ModelCost {
                    input: input_cost,
                    output: output_cost,
                    cache_read: positive("cacheRead").unwrap_or(0.0),
                    cache_write: positive("cacheWrite").unwrap_or(0.0),
                }),
                _ => None,
            }
        });
        let model = DiscoveredModel {
            id: id.to_string(),
            name: Some(name.to_string()),
            context_window: Some(context_window),
            max_tokens: Some(max_tokens),
            cost,
            input_modalities: input,
            reasoning,
        };
        match models.iter_mut().find(|existing| existing.id == model.id) {
            Some(existing) => *existing = model,
            None => models.push(model),
        }
    }
    Ok(models)
}

/// One failed endpoint-catalog path attempt (plan G4; upstream
/// `ModelCatalogFailure` shape `{path, status, detail}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointListFailure {
    pub path: String,
    pub status: u16,
    pub detail: String,
}

/// All endpoint list paths failed; carries every per-path failure
/// instead of one flattened string (plan G4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointCatalogError {
    pub failures: Vec<EndpointListFailure>,
}

impl fmt::Display for EndpointCatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "model discovery failed on {} path(s)",
            self.failures.len()
        )
    }
}

impl std::error::Error for EndpointCatalogError {}

/// Endpoint model listing (plan G4, upstream `endpointCatalog`
/// list half): try `{url}/models`, then `{url}/v1/models` (only
/// the first when the credential URL already ends in `/v1`),
/// collecting `{path,status,detail}` failures. Returns the found
/// base (the candidate that answered) plus parsed entries
/// (context priority: `context_length` > `context_window` >
/// `max_model_len`; reasoning from `reasoning.supported_efforts`
/// containing a known level). Credentials never appear in
/// failure details.
pub async fn list_endpoint_models(
    credential_url: &str,
    api_key: &str,
) -> Result<(String, Vec<DiscoveredModel>), EndpointCatalogError> {
    let url = credential_url.trim_end_matches('/');
    check_model_transport(url, !api_key.is_empty()).map_err(|error| EndpointCatalogError {
        failures: vec![EndpointListFailure {
            path: "/models".to_string(),
            status: 0,
            detail: error.to_string(),
        }],
    })?;
    let candidates: Vec<(String, &'static str)> = if url.ends_with("/v1") {
        vec![(url.to_string(), "/models")]
    } else {
        vec![
            (url.to_string(), "/models"),
            (format!("{url}/v1"), "/v1/models"),
        ]
    };
    let http = catalog_http_client(url).map_err(|error| EndpointCatalogError {
        failures: vec![EndpointListFailure {
            path: "/models".to_string(),
            status: 0,
            detail: error.to_string(),
        }],
    })?;
    let mut failures: Vec<EndpointListFailure> = Vec::new();
    for (candidate, path_label) in &candidates {
        let mut builder = http.get(format!("{candidate}/models"));
        if !api_key.is_empty() {
            builder = builder.header("Authorization", format!("Bearer {api_key}"));
        }
        let response = match builder.send().await {
            Ok(response) => response,
            Err(error) => {
                failures.push(EndpointListFailure {
                    path: path_label.to_string(),
                    status: 0,
                    detail: error_detail(&error.to_string(), api_key),
                });
                continue;
            }
        };
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        if status >= 400 {
            failures.push(EndpointListFailure {
                path: path_label.to_string(),
                status,
                detail: error_detail(&body, api_key),
            });
            continue;
        }
        let parsed: Value = match serde_json::from_str(&body) {
            Ok(value) => value,
            Err(_) => {
                failures.push(EndpointListFailure {
                    path: path_label.to_string(),
                    status,
                    detail: "The server returned an invalid model list.".to_string(),
                });
                continue;
            }
        };
        let Some(items) = parsed.get("data").and_then(Value::as_array) else {
            failures.push(EndpointListFailure {
                path: path_label.to_string(),
                status,
                detail: "The server returned an invalid model list.".to_string(),
            });
            continue;
        };
        let ids = items
            .iter()
            .map(|item| {
                model_catalog_identifier(item, "id").and_then(|id| {
                    if id.chars().count() <= 200 {
                        Ok(id)
                    } else {
                        Err(invalid_catalog_field("id"))
                    }
                })
            })
            .collect::<Result<Vec<_>, _>>();
        let ids = match ids {
            Ok(ids) => ids,
            Err(error) => {
                failures.push(EndpointListFailure {
                    path: path_label.to_string(),
                    status,
                    detail: error.to_string(),
                });
                return Err(EndpointCatalogError { failures });
            }
        };
        let mut models = Vec::new();
        for (item, id) in items.iter().zip(ids) {
            let context_window = u64_field(item, "context_length")
                .filter(|n| *n > 0)
                .or_else(|| u64_field(item, "context_window").filter(|n| *n > 0))
                .or_else(|| u64_field(item, "max_model_len").filter(|n| *n > 0));
            let reasoning = item
                .get("reasoning")
                .and_then(|r| r.get("supported_efforts"))
                .and_then(Value::as_array)
                .is_some_and(|efforts| {
                    efforts.iter().any(|e| {
                        e.as_str().is_some_and(|level| {
                            matches!(
                                level,
                                "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
                            )
                        })
                    })
                });
            models.push(DiscoveredModel {
                id: id.to_string(),
                name: None,
                context_window,
                max_tokens: None,
                cost: None,
                input_modalities: Vec::new(),
                reasoning,
            });
        }
        return Ok((candidate.clone(), models));
    }
    Err(EndpointCatalogError { failures })
}

/// Best-effort JSON probe for endpoint enrichment (upstream
/// `serverJson`): ok JSON on success, `None` on any failure.
async fn endpoint_server_json(
    http: &reqwest::Client,
    root: &str,
    path: &str,
    api_key: &str,
    post_body: Option<&Value>,
) -> Option<Value> {
    let mut builder = match post_body {
        Some(body) => http
            .post(format!("{root}{path}"))
            .header("Content-Type", "application/json")
            .json(body),
        None => http.get(format!("{root}{path}")),
    };
    if !api_key.is_empty() {
        builder = builder.header("Authorization", format!("Bearer {api_key}"));
    }
    let response = builder.send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    response.json().await.ok()
}

/// Parsed Ollama `/api/show` answer (plan G4, upstream
/// `ollamaModel`): `usable` is `None` when capability data
/// cannot establish tool support, `Some(false)` when tools are unsupported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OllamaShow {
    pub usable: Option<bool>,
    pub vision: bool,
    pub context_window: Option<u64>,
    pub reasoning: bool,
}

pub fn parse_ollama_show(value: &Value) -> OllamaShow {
    let capabilities = value.get("capabilities").and_then(Value::as_array);
    let has_capability = |name| {
        capabilities.is_some_and(|items| items.iter().any(|item| item.as_str() == Some(name)))
    };
    let trained = value
        .get("model_info")
        .and_then(Value::as_object)
        .and_then(|info| {
            info.iter().find_map(|(key, entry)| {
                if key.ends_with(".context_length") {
                    entry.as_u64().filter(|n| *n > 0)
                } else {
                    None
                }
            })
        });
    let configured = value
        .get("parameters")
        .and_then(Value::as_str)
        .and_then(|parameters| {
            parameters.lines().find_map(|line| {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.first() == Some(&"num_ctx") && parts.len() == 2 {
                    parts[1].parse::<u64>().ok().filter(|n| *n > 0)
                } else {
                    None
                }
            })
        });
    let context_window = match (trained, configured) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let thinking_values: Option<Vec<String>> = value
        .get("thinking")
        .and_then(|t| t.get("values"))
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| match item {
                    Value::String(text) => Some(text.clone()),
                    Value::Bool(false) => Some("none".to_string()),
                    _ => None,
                })
                .collect()
        });
    let has_thinking_true = value
        .get("thinking")
        .and_then(|t| t.get("values"))
        .and_then(Value::as_array)
        .is_some_and(|items| items.contains(&Value::Bool(true)));
    let reasoning = match thinking_values {
        Some(_) if capabilities.is_some() && !has_capability("thinking") => false,
        Some(values) => {
            values.iter().any(|v| {
                matches!(
                    v.as_str(),
                    "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
                )
            }) || has_thinking_true
        }
        None => false,
    };
    // Only a well-formed list can establish that tools are unsupported.
    let usable = if has_capability("tools") {
        Some(true)
    } else {
        capabilities
            .filter(|items| items.iter().all(Value::is_string))
            .map(|_| false)
    };
    OllamaShow {
        usable,
        vision: has_capability("vision"),
        context_window,
        reasoning,
    }
}

/// One LM Studio catalog entry after the usable/vision/context
/// mapping (plan G4, upstream `lmStudioModel`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LmStudioListed {
    pub key: String,
    pub usable: bool,
    pub vision: bool,
    pub context_window: Option<u64>,
}

pub fn parse_lmstudio_models(value: &Value) -> Vec<LmStudioListed> {
    let mut out = Vec::new();
    if let Some(items) = value.get("models").and_then(Value::as_array) {
        for item in items {
            let Some(key) = item.get("key").and_then(Value::as_str) else {
                continue;
            };
            let Some(model_type) = item.get("type").and_then(Value::as_str) else {
                continue;
            };
            let capabilities = item.get("capabilities").cloned().unwrap_or(Value::Null);
            let trained_for_tool_use = capabilities
                .get("trained_for_tool_use")
                .and_then(Value::as_bool);
            let usable = matches!(model_type, "llm" | "vlm") && trained_for_tool_use != Some(false);
            let vision = capabilities.get("vision").and_then(Value::as_bool) == Some(true)
                || model_type == "vlm";
            let loaded = item
                .get("loaded_instances")
                .and_then(Value::as_array)
                .and_then(|instances| instances.first())
                .and_then(|instance| instance.pointer("/config/context_length"))
                .and_then(Value::as_u64)
                .filter(|n| *n > 0);
            let context_window =
                loaded.or_else(|| u64_field(item, "max_context_length").filter(|n| *n > 0));
            out.push(LmStudioListed {
                key: key.to_string(),
                usable,
                vision,
                context_window,
            });
        }
    }
    out
}

/// Default Bifrost datasheet URL (upstream `bifrostPrices`).
pub const BIFROST_DATASHEET_URL: &str = "https://getbifrost.ai/datasheet";
const BIFROST_PRICE_BYTES: usize = 20_000_000;
const BIFROST_TIERS: [u64; 4] = [100_000, 128_000, 200_000, 272_000];

/// One Bifrost datasheet price row, rates already converted to
/// USD per million tokens. Tiers are parsed for completeness;
/// `DiscoveredModel` cost has no tier surface, so enrichment
/// applies the base rates only (documented seam, plan G4).
#[derive(Debug, Clone, PartialEq)]
pub struct BifrostPrice {
    pub provider: Option<String>,
    pub mode: Option<String>,
    pub cost: ModelCost,
    pub supports_vision: bool,
    pub tiers: Vec<(u64, ModelCost)>,
}

fn bifrost_rate(value: Option<&Value>) -> Option<f64> {
    value
        .and_then(Value::as_f64)
        .filter(|n| n.is_finite() && *n >= 0.0)
}

fn bifrost_cost_at(price: &Value, suffix: &str, base: Option<&ModelCost>) -> Option<ModelCost> {
    let rate = |field: &str| -> Option<f64> {
        bifrost_rate(price.get(format!("{field}{suffix}").as_str()))
            .map(|per_token| per_token * 1_000_000.0)
    };
    let input = match (rate("input_cost_per_token"), base) {
        (Some(v), _) => v,
        (None, Some(base)) => base.input,
        (None, None) => return None,
    };
    let output = match (rate("output_cost_per_token"), base) {
        (Some(v), _) => v,
        (None, Some(base)) => base.output,
        (None, None) => return None,
    };
    Some(ModelCost {
        input,
        output,
        cache_read: rate("cache_read_input_token_cost")
            .or_else(|| base.map(|b| b.cache_read))
            .unwrap_or(0.0),
        cache_write: rate("cache_creation_input_token_cost")
            .or_else(|| base.map(|b| b.cache_write))
            .unwrap_or(0.0),
    })
}

fn bifrost_provider_name(name: &str) -> String {
    if name.contains("together") {
        return "together_ai".to_string();
    }
    if name.contains("vertex_ai") || name == "google-vertex" {
        return "vertex".to_string();
    }
    for (part, normalized) in [
        ("bedrock", "bedrock"),
        ("cohere", "cohere"),
        ("runwayml", "runway"),
        ("fireworks_ai", "fireworks"),
        ("github_copilot", "github-copilot"),
    ] {
        if name.contains(part) {
            return normalized.to_string();
        }
    }
    name.to_string()
}

fn bifrost_rank(mode: Option<&str>, source: u32) -> u32 {
    let mode = mode.map(str::to_lowercase);
    let chat = match mode.as_deref() {
        None | Some("chat") | Some("responses") => 0,
        _ => 1,
    };
    let kind = match mode.as_deref() {
        Some("chat") => 0,
        Some("responses") => 1,
        None => 2,
        _ => 3,
    };
    chat * 16 + source * 4 + kind
}

/// Builds the Bifrost price index (plan G4, upstream
/// `bifrostPriceIndex`): full-id keys plus provider-normalized
/// `provider/name` keys, best rank wins.
pub fn parse_bifrost_price_index(sheet: &Value) -> HashMap<String, BifrostPrice> {
    let mut index: HashMap<String, BifrostPrice> = HashMap::new();
    let mut ranks: HashMap<String, u32> = HashMap::new();
    let Some(entries) = sheet.as_object() else {
        return index;
    };
    for (raw_key, value) in entries {
        let Some(cost) = bifrost_cost_at(value, "", None) else {
            continue;
        };
        let provider = value
            .get("provider")
            .and_then(Value::as_str)
            .map(str::to_lowercase);
        let mode = value
            .get("mode")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut tiers = Vec::new();
        for tokens in BIFROST_TIERS {
            let suffix = format!("_above_{}k_tokens", tokens / 1000);
            if let Some(tier_cost) = bifrost_cost_at(value, &suffix, Some(&cost))
                && bifrost_rate(value.get(format!("input_cost_per_token{suffix}").as_str()))
                    .is_some()
            {
                tiers.push((tokens, tier_cost));
            }
        }
        let price = BifrostPrice {
            provider: provider.clone(),
            mode: mode.clone(),
            cost,
            supports_vision: value
                .get("supports_vision")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            tiers,
        };
        let key = raw_key.to_lowercase();
        let rank = bifrost_rank(mode.as_deref(), 0);
        if ranks.get(&key).is_none_or(|best| rank < *best) {
            ranks.insert(key.clone(), rank);
            index.insert(key.clone(), price.clone());
        }
        if let Some(provider) = provider {
            let normalized = bifrost_provider_name(&provider);
            let name = key
                .strip_prefix(&format!("{provider}/"))
                .unwrap_or(&key)
                .to_string();
            let provider_key = format!("{normalized}/{name}");
            let source = if normalized == provider { 1 } else { 2 };
            let rank = bifrost_rank(mode.as_deref(), source);
            if ranks.get(&provider_key).is_none_or(|best| rank < *best) {
                ranks.insert(provider_key.clone(), rank);
                index.insert(provider_key, price);
            }
        }
    }
    index
}

/// Looks up a model id in a Bifrost price index (upstream
/// `bifrostPrice`): exact (lowercased) id, else provider part
/// normalized.
pub fn bifrost_price_for<'a>(
    index: &'a HashMap<String, BifrostPrice>,
    model: &str,
) -> Option<&'a BifrostPrice> {
    let id = model.to_lowercase();
    if let Some(price) = index.get(&id) {
        return Some(price);
    }
    let slash = id.find('/')?;
    let provider = bifrost_provider_name(&id[..slash]);
    index.get(&format!("{provider}/{}", &id[slash + 1..]))
}

/// Fetches and indexes the Bifrost datasheet (30s timeout, 20MB
/// cap; any failure yields an empty index, upstream behavior).
pub async fn fetch_bifrost_price_index(datasheet_url: &str) -> HashMap<String, BifrostPrice> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default();
    let Ok(response) = http.get(datasheet_url).send().await else {
        return HashMap::new();
    };
    if !response.status().is_success() {
        return HashMap::new();
    }
    let text = response.text().await.unwrap_or_default();
    if text.len() > BIFROST_PRICE_BYTES {
        return HashMap::new();
    }
    let Ok(sheet) = serde_json::from_str::<Value>(&text) else {
        return HashMap::new();
    };
    parse_bifrost_price_index(&sheet)
}

fn ensure_text_image(modalities: &mut Vec<String>, image: bool) {
    if modalities.iter().all(|m| m != "text") {
        modalities.push("text".to_string());
    }
    if image && modalities.iter().all(|m| m != "image") {
        modalities.push("image".to_string());
    }
}

/// Endpoint enrichment (plan G4): applies the Ollama / LM Studio
/// probes (compatible endpoints only) and, for Bifrost, the
/// datasheet price feed to already-listed models.
///
/// Rules ported from upstream `endpointCatalog`: Ollama is
/// detected via `GET /api/version`, running models via
/// `GET /api/ps`, per-model data via `POST /api/show`;
/// LM Studio via `GET /api/v1/models` (a studio match wins over
/// Ollama show). Unusable models (Ollama without tools, LM Studio
/// non-llm/untrained) are dropped. Context is the known/reported
/// context capped by any loaded-instance context, defaulting to
/// 128k; `max_tokens` becomes `min(32768, context/2)`. Bifrost
/// rows gain base-rate cost and vision modality from the sheet.
pub async fn enrich_endpoint_models(
    found_base_url: &str,
    api_key: &str,
    listed: Vec<DiscoveredModel>,
    bifrost: bool,
    datasheet_url: Option<&str>,
) -> Vec<DiscoveredModel> {
    // Enrichment is optional. Never send a probe when called directly
    // with an endpoint that discovery would have refused.
    if check_model_transport(found_base_url, !api_key.is_empty()).is_err() {
        return listed;
    }
    let base = found_base_url.trim_end_matches('/');
    let root = base.strip_suffix("/v1").unwrap_or(base).to_string();
    // Keep the discovered catalog if direct transport is unavailable.
    // A fallback client could route the optional probes through a proxy.
    let Ok(http) = catalog_http_client(&root) else {
        return listed;
    };
    let (ollama, loaded_ps, studio_models) = if bifrost {
        (false, Vec::new(), Vec::new())
    } else {
        let version = endpoint_server_json(&http, &root, "/api/version", api_key, None).await;
        let ollama = version
            .as_ref()
            .is_some_and(|v| v.get("version").and_then(Value::as_str).is_some());
        let running = if ollama {
            endpoint_server_json(&http, &root, "/api/ps", api_key, None).await
        } else {
            None
        };
        let loaded_ps: Vec<(Option<String>, Option<String>, u64)> = running
            .as_ref()
            .and_then(|v| v.get("models"))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        let ctx = u64_field(item, "context_length").filter(|n| *n > 0)?;
                        Some((
                            item.get("name").and_then(Value::as_str).map(str::to_string),
                            item.get("model")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            ctx,
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let studio = endpoint_server_json(&http, &root, "/api/v1/models", api_key, None).await;
        let studio_models = studio
            .as_ref()
            .map(parse_lmstudio_models)
            .unwrap_or_default();
        (ollama, loaded_ps, studio_models)
    };
    let prices = if bifrost {
        fetch_bifrost_price_index(datasheet_url.unwrap_or(BIFROST_DATASHEET_URL)).await
    } else {
        HashMap::new()
    };
    let mut out = Vec::new();
    for mut model in listed {
        let studio = studio_models.iter().find(|s| s.key == model.id);
        let shown = if ollama && studio.is_none() {
            let body = serde_json::json!({ "model": model.id });
            endpoint_server_json(&http, &root, "/api/show", api_key, Some(&body))
                .await
                .map(|value| parse_ollama_show(&value))
        } else {
            None
        };
        let (known_usable, known_vision, known_context, known_reasoning) =
            if let Some(studio) = studio {
                (
                    Some(studio.usable),
                    studio.vision,
                    studio.context_window,
                    None,
                )
            } else if let Some(shown) = &shown {
                (
                    shown.usable,
                    shown.vision,
                    shown.context_window,
                    Some(shown.reasoning),
                )
            } else {
                (None, false, None, None)
            };
        if known_usable == Some(false) {
            continue;
        }
        if let Some(reasoning) = known_reasoning {
            model.reasoning = reasoning;
        }
        let reported = known_context.or(model.context_window).unwrap_or(128_000);
        let mut context_window = reported;
        if studio.is_none() {
            for (name, model_name, ctx) in &loaded_ps {
                if name.as_deref() == Some(model.id.as_str())
                    || model_name.as_deref() == Some(model.id.as_str())
                {
                    context_window = context_window.min(*ctx);
                }
            }
        }
        model.context_window = Some(context_window);
        model.max_tokens = Some(32_768.min(context_window / 2));
        if bifrost {
            if let Some(price) = bifrost_price_for(&prices, &model.id) {
                model.cost = Some(price.cost.clone());
                ensure_text_image(&mut model.input_modalities, price.supports_vision);
            } else {
                ensure_text_image(&mut model.input_modalities, false);
            }
        } else {
            ensure_text_image(&mut model.input_modalities, known_vision);
        }
        out.push(model);
    }
    out
}

const MODELS_DEV_URL: &str = "https://models.dev/api.json";
const MODELS_DEV_TTL: Duration = Duration::from_secs(3600);

/// Fetches (and caches for one hour) the public models.dev catalog.
/// Returns the raw snapshot: `{ providerId: { models: { id: entry } } }`.
pub async fn fetch_models_dev() -> Result<Value, ProviderError> {
    static CACHE: Mutex<Option<(Instant, Value)>> = Mutex::new(None);
    cached_models_dev(&CACHE, download_models_dev()).await
}

async fn cached_models_dev(
    cache: &Mutex<Option<(Instant, Value)>>,
    download: impl Future<Output = Result<String, ProviderError>>,
) -> Result<Value, ProviderError> {
    {
        let cache = cache.lock().expect("models.dev cache lock");
        if let Some((fetched_at, snapshot)) = &*cache
            && fetched_at.elapsed() < MODELS_DEV_TTL
        {
            return Ok(snapshot.clone());
        }
    }
    let body = download.await?;
    // Require the provider map envelope, then validate each provider when requested.
    let snapshot = serde_json::from_str(&body)
        .map(Value::Object)
        .map_err(|error| ProviderError::Decode {
            message: error.to_string(),
        })?;
    let mut cache = cache.lock().expect("models.dev cache lock");
    *cache = Some((Instant::now(), snapshot.clone()));
    Ok(snapshot)
}

async fn download_models_dev() -> Result<String, ProviderError> {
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
    Ok(body)
}

pub fn models_dev_provider_models<'a>(
    snapshot: Option<&'a Value>,
    provider: &str,
) -> Result<&'a serde_json::Map<String, Value>, ProviderError> {
    let models = snapshot
        .and_then(|snapshot| snapshot.get(provider))
        .and_then(|entry| entry.get("models"))
        .and_then(Value::as_object)
        .ok_or_else(|| invalid_catalog_field("models"))?;
    if models
        .iter()
        .any(|(id, entry)| id.trim().is_empty() || !entry.is_object())
    {
        return Err(ProviderError::Decode {
            message: "models.dev catalog contains an invalid model definition".to_string(),
        });
    }
    Ok(models)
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

    #[test]
    fn loopback_model_clients_disable_proxy_routing() {
        // Reqwest reports a proxies field only when the built client has
        // proxy matchers, including its automatic system matcher. Check the
        // positive control too, without logging any proxy configuration.
        let has_proxy = |http: &reqwest::Client| format!("{http:?}").contains("proxies:");
        assert!(has_proxy(&reqwest::Client::new()));
        for url in [
            "http://localhost:8080",
            "http://127.0.0.2/v1",
            "http://[::1]/v1",
        ] {
            let client = ChatClient::new("openai-completions", url, "test-key", None);
            assert!(
                !has_proxy(client.http().unwrap()),
                "proxy enabled for {url}"
            );
            assert!(
                !has_proxy(&catalog_http_client(url).unwrap()),
                "catalog proxy enabled for {url}"
            );
        }
    }

    #[test]
    fn model_transport_allows_keyless_http_and_limits_keyed_http_to_loopback() {
        for host in ["localhost", "127.0.0.1", "127.42.0.2", "[::1]"] {
            assert!(check_model_transport(&format!("http://{host}:8080/v1"), true).is_ok());
        }
        for host in [
            "models.example",
            "localhost.example",
            "192.168.1.1",
            "[2001:db8::1]",
        ] {
            let address = format!("http://{host}:8080/v1");
            assert!(check_model_transport(&address, false).is_ok());
            assert!(matches!(
                check_model_transport(&address, true),
                Err(ProviderError::InsecureEndpoint)
            ));
            assert!(check_model_transport(&format!("https://{host}:8080/v1"), true).is_ok());
        }
    }

    #[tokio::test]
    async fn remote_http_key_is_refused_before_discovery_and_inference() {
        // The transport itself rejects HTTP without opening a socket. If
        // reached, it would give a retryable network error instead.
        let http = reqwest::Client::builder().https_only(true).build().unwrap();
        let client = ChatClient::with_http_client(
            http,
            "openai-completions",
            "http://models.invalid/v1",
            "test-key",
            None,
        );
        let catalog_error = client.list_models(1.0).await.unwrap_err();
        let chat_error = client
            .complete_with_tools(&sample_tools_request())
            .await
            .unwrap_err();
        let completion_error = client
            .complete(&CompletionRequest {
                system: "sys".into(),
                prompt: "hi".into(),
                model: "m1".into(),
                schema: None,
                images: vec![],
                effort: None,
                max_tokens: None,
            })
            .await
            .unwrap_err();
        for error in [catalog_error, chat_error, completion_error] {
            assert!(matches!(error, ProviderError::InsecureEndpoint));
            assert!(error.to_string().contains("HTTPS"), "{error}");
            assert!(!error.retryable());
            assert!(!error.to_string().contains("test-key"));
        }
        let failure = list_endpoint_models("http://models.invalid", "test-key")
            .await
            .unwrap_err();
        assert_eq!(failure.failures.len(), 1);
        assert_eq!(
            failure.failures[0].detail,
            ProviderError::InsecureEndpoint.to_string()
        );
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
                effort: None,
                max_tokens: None,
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
    fn openai_subscription_listing_parses_slug_shape() {
        // ChatGPT subscription tokens answer {models:[{slug,
        // visibility}]} on GET /models; API-key tokens answer
        // {data:[{id}]}. Both shapes must parse, with the
        // upstream visibility gate on subscription entries.
        let subscription = json!({
            "models": [
                { "slug": "gpt-5-codex", "visibility": "list", "display_name": "GPT-5 Codex" },
                { "slug": "gpt-5", "visibility": "list" },
                { "slug": "gpt-hidden", "visibility": "hide" },
                { "id": "gpt-legacy" },
            ],
        });
        let models = ChatClient::parse_openai_models(&subscription, 1_000_000.0).unwrap();
        let ids: Vec<&str> = models.iter().map(|model| model.id.as_str()).collect();
        assert_eq!(ids, ["gpt-5-codex", "gpt-5", "gpt-legacy"]);
        assert_eq!(models[0].name.as_deref(), Some("GPT-5 Codex"));

        let api_key = json!({ "data": [{ "id": "m1", "context_length": 128000 }] });
        let models = ChatClient::parse_openai_models(&api_key, 1_000_000.0).unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "m1");
        assert_eq!(models[0].context_window, Some(128_000));
    }

    #[test]
    fn llama_cpp_listing_uses_openai_data_and_ignores_native_models() {
        let listing = json!({
            "object": "list",
            "data": [{"id": "local.gguf", "object": "model"}],
            "models": [{"name": "local.gguf", "model": "local.gguf"}]
        });
        let models = ChatClient::parse_openai_models(&listing, 1.0).unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "local.gguf");
    }

    #[test]
    fn openai_catalog_rejects_malformed_entries_but_accepts_empty_and_deduplicates() {
        for malformed in [
            json!({"error": "bad"}),
            json!(null),
            json!({"data": [{"id": 42}]}),
            json!({"data": [{"id": "  "}]}),
            json!({"data": [{"id": "valid"}, {"id": null}]}),
            json!({"data": null, "models": [{"slug": "usable"}]}),
            json!({"models": [{"slug": "bad", "visibility": 42}]}),
            json!({"models": [{"slug": 42, "visibility": "hide"}]}),
        ] {
            assert!(
                ChatClient::parse_openai_models(&malformed, 1.0).is_err(),
                "{malformed}"
            );
        }
        for empty in [
            json!({"data": []}),
            json!({"data": [], "models": {"slug": "wrong-container"}}),
            json!({"models": []}),
            json!({"models": [{"slug": "private-model", "visibility": "hide"}]}),
        ] {
            assert!(
                ChatClient::parse_openai_models(&empty, 1.0)
                    .unwrap()
                    .is_empty()
            );
        }
        let mixed = json!({"data": [{"id": " a "}, {"id": "a"}, {"id": "b"}]});
        let models = ChatClient::parse_openai_models(&mixed, 1.0).unwrap();
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
    }

    #[test]
    fn google_catalog_skips_missing_generation_methods_and_rejects_malformed_methods() {
        let listing = json!({"models": [
            {"name": "models/missing-methods"},
            {"name": "models/embedding", "supportedGenerationMethods": ["embedContent"]},
            {"name": "models/chat", "supportedGenerationMethods": ["generateContent"]}
        ]});
        let models = ChatClient::parse_google_models(&listing).unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "chat");
        for methods in [json!(null), json!([42])] {
            let mut malformed = listing.clone();
            malformed["models"][0]["supportedGenerationMethods"] = methods;
            assert!(matches!(
                ChatClient::parse_google_models(&malformed),
                Err(ProviderError::Decode { .. })
            ));
        }
    }

    #[test]
    fn google_catalog_rejects_undecidable_entries_when_no_model_is_eligible() {
        for listing in [
            json!({"models": [
                {"name": "models/first"},
                {"name": "models/second"}
            ]}),
            json!({"models": [
                {"name": "models/unknown"},
                {"name": "models/embedding", "supportedGenerationMethods": ["embedContent"]}
            ]}),
        ] {
            let result = ChatClient::parse_google_models(&listing);
            assert!(
                matches!(&result, Err(ProviderError::Decode { message })
                    if message.contains("supportedGenerationMethods")),
                "{listing}: {result:?}"
            );
        }
    }

    #[test]
    fn google_catalog_accepts_empty_and_explicitly_non_chat_lists() {
        for listing in [
            json!({"models": []}),
            json!({"models": [
                {"name": "models/embedding", "supportedGenerationMethods": ["embedContent"]},
                {"name": "models/retired", "supportedGenerationMethods": []}
            ]}),
        ] {
            assert!(
                ChatClient::parse_google_models(&listing)
                    .unwrap()
                    .is_empty(),
                "{listing}"
            );
        }
    }

    #[test]
    fn mistral_catalog_rejects_undecidable_entries_when_no_model_is_eligible() {
        for (entries, fields) in [
            (
                json!([{"id": "a"}, {"id": "b", "capabilities": null}]),
                &["capabilities"][..],
            ),
            (
                json!([{"id": "a", "capabilities": {"function_calling": true}}]),
                &["completion_chat"][..],
            ),
            (
                json!([{"id": "a", "capabilities": {"completion_chat": true}}]),
                &["function_calling"][..],
            ),
            (
                json!([{"id": "a", "capabilities": {}}, {
                    "id": "b", "capabilities": {"completion_chat": true}
                }]),
                &["completion_chat", "function_calling"][..],
            ),
            (
                json!([
                    {"id": "unknown"},
                    {"id": "no-tools", "capabilities": {"function_calling": false}}
                ]),
                &["capabilities"][..],
            ),
        ] {
            let listing = json!({"data": entries});
            let result = ChatClient::parse_mistral_models(&listing);
            assert!(
                matches!(&result, Err(ProviderError::Decode { message })
                    if fields.iter().all(|field| message.contains(field))),
                "{listing}: {result:?}"
            );
        }
    }

    #[test]
    fn mistral_catalog_accepts_empty_and_explicitly_ineligible_lists() {
        for entries in [
            json!([]),
            json!([
                {"id": "embedding", "capabilities": {"completion_chat": false}},
                {"id": "no-tools", "capabilities": {"completion_chat": true, "function_calling": false}},
                {"id": "archived", "archived": true}
            ]),
        ] {
            let listing = json!({"data": entries});
            let models = ChatClient::parse_mistral_models(&listing).unwrap();
            assert!(models.is_empty(), "{listing}");
        }
    }

    #[test]
    fn mistral_catalog_keeps_an_eligible_model_alongside_incomplete_entries() {
        let listing = json!({"data": [
            {"id": "unknown"},
            {"id": "chat", "capabilities": {"completion_chat": true, "function_calling": true}}
        ]});
        let models = ChatClient::parse_mistral_models(&listing).unwrap();
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "chat");
    }

    #[tokio::test]
    async fn provider_catalogs_reject_malformed_entries_and_accept_explicit_empty_arrays() {
        for (api, field, malformed) in [
            ("anthropic-messages", "data", json!({"id": 42})),
            ("azure-openai-responses", "data", json!({"id": " "})),
            (
                "mistral-conversations",
                "data",
                json!({
                    "id": "m", "capabilities": {"completion_chat": "yes"}
                }),
            ),
            (
                "google-generative-ai",
                "models",
                json!({
                    "name": "models/m", "supportedGenerationMethods": [42]
                }),
            ),
        ] {
            let bad_listing = json!({(field): [malformed]});
            let empty_listing = json!({(field): []});
            let (base, _, handle) = serve_captured(vec![
                http_response(&bad_listing.to_string()),
                http_response(&empty_listing.to_string()),
            ])
            .await;
            let client = ChatClient::new(api, &base, "test-key", None);
            let bad = client.list_models(1.0).await;
            let empty = client.list_models(1.0).await;
            handle.await.unwrap();
            assert!(
                matches!(bad, Err(ProviderError::Decode { .. })),
                "{api}: {bad:?}"
            );
            assert!(empty.unwrap().is_empty(), "{api}");
        }
    }

    #[tokio::test]
    async fn bedrock_catalog_rejects_a_malformed_profile_page() {
        let (base, _, handle) = serve_captured(vec![
            http_response(r#"{"modelSummaries":[{"modelId":"m"}]}"#),
            http_response(
                r#"{"inferenceProfileSummaries":[{"inferenceProfileId":42,"status":"ACTIVE"}]}"#,
            ),
        ])
        .await;
        let result = bedrock_catalog("test-key", "us-east-1", &["m".into()], Some(&base)).await;
        handle.await.unwrap();
        assert!(
            matches!(result, Err(ProviderError::Decode { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn models_dev_fetch_keeps_valid_providers_when_another_provider_is_malformed() {
        let listing = json!({
            "openai": {"models": {"gpt-test": {}}},
            "empty": {"models": {}},
            "broken-list": {"models": []},
            "broken-entry": {"models": {"ok": {}, "bad": 42}},
        });
        let cache = Mutex::new(None);
        assert!(matches!(
            cached_models_dev(&cache, async { Ok("[]".to_string()) }).await,
            Err(ProviderError::Decode { .. })
        ));
        let snapshot = cached_models_dev(&cache, async { Ok(listing.to_string()) })
            .await
            .unwrap();
        assert!(
            models_dev_provider_models(Some(&snapshot), "openai")
                .unwrap()
                .contains_key("gpt-test")
        );
        assert!(
            models_dev_provider_models(Some(&snapshot), "empty")
                .unwrap()
                .is_empty()
        );
        for provider in ["broken-list", "broken-entry"] {
            assert!(matches!(
                models_dev_provider_models(Some(&snapshot), provider),
                Err(ProviderError::Decode { .. })
            ));
        }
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

    fn sample_tools_request() -> ChatCompletionRequest {
        ChatCompletionRequest {
            system: "sys".into(),
            messages: vec![
                ChatMessage::user("weather?"),
                ChatMessage::assistant(
                    "",
                    vec![ToolCallReq {
                        id: "call_1".into(),
                        name: "get_weather".into(),
                        arguments: json!({ "city": "Paris" }),
                    }],
                ),
                ChatMessage::tool_result("call_1", "get_weather", "sunny", false),
            ],
            model: "m1".into(),
            tools: vec![ToolDef::new(
                "get_weather",
                "Get weather",
                json!({ "type": "object", "properties": { "city": { "type": "string" } } }),
            )],
            tool_choice: ToolChoice::Auto,
            effort: None,
            max_tokens: None,
        }
    }

    #[test]
    fn anthropic_tools_body_and_parse_round_trip() {
        let body = anthropic_tools_body(&sample_tools_request());
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages[1]["content"][0]["type"], "tool_use");
        assert_eq!(messages[2]["content"][0]["type"], "tool_result");
        assert_eq!(messages[2]["content"][0]["tool_use_id"], "call_1");
        let parsed = parse_anthropic_tools_response(&json!({
            "stop_reason": "tool_use",
            "content": [
                { "type": "text", "text": "checking" },
                { "type": "tool_use", "id": "toolu_9", "name": "get_weather", "input": { "city": "Rome" } },
            ],
            "usage": { "input_tokens": 10, "output_tokens": 5 },
        }));
        assert_eq!(parsed.text, "checking");
        assert_eq!(parsed.finish_reason, FinishReason::ToolCalls);
        assert_eq!(parsed.tool_calls[0].id, "toolu_9");
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
        assert_eq!(parsed.usage.input_tokens, 10);
    }

    #[test]
    fn native_audio_gate_matches_upstream() {
        assert!(reads_native_audio(
            "openai",
            "gpt-audio-1.5",
            "openai-completions"
        ));
        assert!(!reads_native_audio(
            "openrouter",
            "gpt-audio-1.5",
            "openai-completions"
        ));
        assert!(!reads_native_audio(
            "openai",
            "gpt-4o",
            "openai-completions"
        ));
        assert!(!reads_native_audio(
            "openai",
            "gpt-audio-1.5",
            "openai-responses"
        ));
        assert!(native_audio_supported_mime("audio/webm;codecs=opus"));
        assert!(native_audio_supported_mime("audio/wav"));
        assert!(!native_audio_supported_mime("audio/flac"));
        assert!(!native_audio_supported_mime("application/octet-stream"));
    }

    #[test]
    fn chat_tools_body_emits_input_audio_and_modalities() {
        let request = ChatCompletionRequest {
            system: "sys".into(),
            model: "gpt-audio-1.5".into(),
            tools: vec![],
            tool_choice: ToolChoice::Auto,
            effort: None,
            max_tokens: None,
            messages: vec![ChatMessage::user_audio(
                "transcript caption",
                "fallback transcript",
                vec![AudioFileData::new("QUJD")],
            )],
        };
        let body = chat_tools_body(&request, "", "");
        let content = body["messages"][1]["content"].as_array().unwrap();
        assert_eq!(
            content[0],
            json!({ "type": "text", "text": "transcript caption" })
        );
        assert_eq!(
            content[1],
            json!({ "type": "input_audio", "input_audio": { "data": "QUJD", "format": "wav" } })
        );
        assert_eq!(body["modalities"], json!(["text"]));
        // Empty audio degrades to the fallback string, no modalities.
        let degraded = ChatCompletionRequest {
            messages: vec![ChatMessage::user_audio(
                "caption",
                "fallback transcript",
                vec![],
            )],
            ..ChatCompletionRequest {
                system: "sys".into(),
                model: "gpt-audio-1.5".into(),
                tools: vec![],
                tool_choice: ToolChoice::Auto,
                effort: None,
                max_tokens: None,
                messages: vec![],
            }
        };
        let body = chat_tools_body(&degraded, "", "");
        assert_eq!(body["messages"][1]["content"], json!("fallback transcript"));
        assert!(body.get("modalities").is_none());
        // Non-chat wires degrade to fallback text.
        let anthropic = anthropic_tools_body(&request);
        assert_eq!(
            anthropic["messages"][0]["content"][0]["text"],
            json!("fallback transcript")
        );
    }

    #[test]
    fn native_audio_caps_use_upstream_strings() {
        // The 20 MB total cap sits below the 25 MB per-file cap, so
        // the reachable single-file boundary is the total cap.
        assert!(validate_audio_sizes(&[AUDIO_TOTAL_MAX_BYTES]).is_ok());
        let too_big = validate_audio_sizes(&[AUDIO_FILE_MAX_BYTES + 1]).unwrap_err();
        assert_eq!(
            too_big.to_string(),
            format!("provider response was invalid: {AUDIO_FILE_TOO_LARGE_MESSAGE}")
        );
        let too_long = validate_audio_sizes(&[11 * 1024 * 1024, 10 * 1024 * 1024]).unwrap_err();
        assert_eq!(
            too_long.to_string(),
            format!("provider response was invalid: {AUDIO_TOTAL_TOO_LARGE_MESSAGE}")
        );
        assert_eq!(base64_decoded_len("QUJD"), 3);
        assert_eq!(base64_decoded_len("QUI="), 2);
        assert_eq!(base64_decoded_len("QQ=="), 1);
    }

    #[tokio::test]
    async fn native_audio_gate_wires_and_degrades_by_provider() {
        let reply = json!({
            "choices": [{ "message": { "content": "heard", "tool_calls": null }, "finish_reason": "stop" }],
            "usage": { "prompt_tokens": 3, "completion_tokens": 1 },
        })
        .to_string();
        let (base, captured, handle) =
            serve_captured(vec![http_response(&reply), http_response(&reply)]).await;
        let audio_request = |model: &str| ChatCompletionRequest {
            system: "sys".into(),
            model: model.to_string(),
            tools: vec![],
            tool_choice: ToolChoice::Auto,
            effort: None,
            max_tokens: None,
            messages: vec![ChatMessage::user_audio(
                "caption",
                "fallback transcript",
                vec![AudioFileData::new("QUJD")],
            )],
        };
        let native =
            ChatClient::new("openai-completions", &base, "test-key", None).with_provider("openai");
        let heard = native
            .complete_with_tools(&audio_request("gpt-audio-1.5"))
            .await
            .unwrap();
        assert_eq!(heard.text, "heard");
        let other = ChatClient::new("openai-completions", &base, "test-key", None)
            .with_provider("openrouter");
        other
            .complete_with_tools(&audio_request("gpt-audio-1.5"))
            .await
            .unwrap();
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(requests[0].contains("\"input_audio\""), "{}", requests[0]);
        assert!(
            requests[0].contains("\"modalities\":[\"text\"]"),
            "{}",
            requests[0]
        );
        assert!(!requests[1].contains("input_audio"), "{}", requests[1]);
        assert!(
            requests[1].contains("fallback transcript"),
            "{}",
            requests[1]
        );
        handle.await.unwrap();
    }

    #[test]
    fn chat_tools_body_and_parse_round_trip() {
        let body = chat_tools_body(&sample_tools_request(), "", "");
        assert_eq!(body["tools"][0]["function"]["name"], "get_weather");
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages[2]["tool_calls"][0]["id"], "call_1");
        assert_eq!(messages[3]["role"], "tool");
        let parsed = parse_chat_tools_response(&json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": {
                    "content": null,
                    "tool_calls": [{
                        "id": "call_9",
                        "type": "function",
                        "function": { "name": "get_weather", "arguments": "{\"city\":\"Rome\"}" },
                    }],
                },
            }],
            "usage": { "prompt_tokens": 7, "completion_tokens": 3 },
        }))
        .unwrap();
        assert_eq!(parsed.finish_reason, FinishReason::ToolCalls);
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
    }

    #[test]
    fn chat_tools_malformed_arguments_are_decode_errors() {
        let err = parse_chat_tools_response(&json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": { "content": null, "tool_calls": [{
                    "id": "c1", "type": "function",
                    "function": { "name": "get_weather", "arguments": "not json" },
                }] },
            }],
        }))
        .unwrap_err();
        assert!(matches!(err, ProviderError::Decode { .. }), "{err:?}");
    }

    #[test]
    fn responses_tools_body_and_parse_round_trip() {
        let body = responses_tools_body(&sample_tools_request(), "");
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["input"][1]["type"], "function_call");
        assert_eq!(body["input"][2]["type"], "function_call_output");
        let parsed = parse_responses_tools_response(&json!({
            "status": "completed",
            "output": [{
                "type": "function_call",
                "call_id": "fc_9",
                "name": "get_weather",
                "arguments": "{\"city\":\"Rome\"}",
            }],
            "usage": { "input_tokens": 8, "output_tokens": 4 },
        }))
        .unwrap();
        assert_eq!(parsed.finish_reason, FinishReason::ToolCalls);
        assert_eq!(parsed.tool_calls[0].id, "fc_9");
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
    }

    #[test]
    fn google_tools_body_and_parse_round_trip() {
        let body = google_tools_body(&sample_tools_request());
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["name"],
            "get_weather"
        );
        let contents = body["contents"].as_array().unwrap();
        assert_eq!(
            contents[1]["parts"][0]["functionCall"]["name"],
            "get_weather"
        );
        assert_eq!(
            contents[2]["parts"][0]["functionResponse"]["response"]["result"],
            "sunny"
        );
        let parsed = parse_google_tools_response(&json!({
            "candidates": [{ "content": { "parts": [
                { "functionCall": { "name": "get_weather", "args": { "city": "Rome" } } },
            ] } }],
            "usageMetadata": { "promptTokenCount": 6, "candidatesTokenCount": 2 },
        }));
        assert_eq!(parsed.finish_reason, FinishReason::ToolCalls);
        assert_eq!(parsed.tool_calls[0].id, "get_weather:0");
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
    }

    #[test]
    fn google_thinking_tokens_count_in_both_parsers() {
        let response = json!({
            "candidates": [{ "content": { "parts": [{ "text": "hello" }] } }],
            "usageMetadata": {
                "promptTokenCount": 10,
                "candidatesTokenCount": 5,
                "thoughtsTokenCount": 12,
            },
        });
        let completions = [
            parse_google_response(&response).usage,
            parse_google_tools_response(&response).usage,
        ];
        for usage in completions {
            assert_eq!(usage.input_tokens, 10);
            assert_eq!(usage.output_tokens, 17);
        }
    }

    fn http_response_status(status: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .into_bytes()
    }

    /// Stub server that captures each raw request (head + body) so
    /// tests can assert method/path/headers/body on the wire.
    async fn serve_captured(
        responses: Vec<Vec<u8>>,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let captured = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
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

    fn captured_text(captured: &std::sync::Arc<std::sync::Mutex<Vec<String>>>) -> Vec<String> {
        captured.lock().unwrap().clone()
    }

    #[test]
    fn long_tail_wire_never_empty_base_except_qwen_seam() {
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
            let wire =
                long_tail_wire(provider).unwrap_or_else(|| panic!("{provider} miscategorized"));
            assert!(!wire.base_url.is_empty(), "{provider} empty base");
            assert!(wire.base_url.starts_with("https://"), "{provider} base");
        }
        // Unverified tuples stay fail-closed (plan G1 seam).
        for provider in [
            "qwen-token-plan",
            "qwen-token-plan-cn",
            "qwen-token-plan-individual",
        ] {
            assert!(long_tail_wire(provider).is_none(), "{provider}");
        }
        assert_eq!(
            models_dev_provider_id("kimi-coding"),
            Some("kimi-code-plan-cn")
        );
        assert_eq!(
            models_dev_provider_id("zai-coding-cn"),
            Some("zai-coding-plan")
        );
        assert_eq!(
            long_tail_wire("ant-ling").unwrap().base_url,
            "https://api.ant-ling.com/v1"
        );
        let ant = bundled_long_tail_models("ant-ling", None).unwrap();
        assert_eq!(ant.len(), 1);
        assert_eq!(ant[0].id, "Ling-3.1-flash");
        assert_eq!(ant[0].context_window, Some(262_144));
        let snapshot = json!({
            "kimi-code-plan-cn": { "models": {
                "k-test": { "name": "K Test", "limit": { "context": 128000, "output": 8192 } },
            }},
        });
        let kimi = bundled_long_tail_models("kimi-coding", Some(&snapshot)).unwrap();
        assert_eq!(kimi.len(), 1);
        assert_eq!(kimi[0].id, "k-test");
        assert_eq!(kimi[0].context_window, Some(128_000));
    }

    #[test]
    fn bedrock_tools_body_and_parse_round_trip() {
        let body = bedrock_tools_body(&sample_tools_request());
        assert_eq!(
            body["toolConfig"]["tools"][0]["toolSpec"]["name"],
            "get_weather"
        );
        assert_eq!(
            body["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"]["type"],
            "object"
        );
        assert_eq!(
            body["messages"][2]["content"][0]["toolResult"]["toolUseId"],
            "call_1"
        );
        let parsed = parse_bedrock_tools_response(&json!({
            "stopReason": "tool_use",
            "output": { "message": { "role": "assistant", "content": [
                { "text": "checking" },
                { "toolUse": { "toolUseId": "tu_9", "name": "get_weather", "input": { "city": "Rome" } } },
            ] } },
            "usage": { "inputTokens": 11, "outputTokens": 5 },
        }));
        assert_eq!(parsed.text, "checking");
        assert_eq!(parsed.finish_reason, FinishReason::ToolCalls);
        assert_eq!(parsed.tool_calls[0].id, "tu_9");
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
        assert_eq!(parsed.usage.input_tokens, 11);
    }

    fn effort_cfg(level: &str) -> ModelEffortConfig {
        ModelEffortConfig {
            effort: Some(level.to_string()),
            reasoning: true,
            thinking_level_map: None,
            compat: None,
            max_tokens: None,
        }
    }

    fn effort_cfg_map(level: &str, map: Value) -> ModelEffortConfig {
        let thinking_level_map = match map {
            Value::Object(map) => Some(map),
            other => panic!("thinkingLevelMap fixture must be an object, got {other}"),
        };
        ModelEffortConfig {
            effort: Some(level.to_string()),
            reasoning: true,
            thinking_level_map,
            compat: None,
            max_tokens: None,
        }
    }

    fn effort_cfg_compat(level: &str, compat: Value) -> ModelEffortConfig {
        ModelEffortConfig {
            effort: Some(level.to_string()),
            reasoning: true,
            thinking_level_map: None,
            compat: Some(compat),
            max_tokens: None,
        }
    }

    fn tools_request(model: &str, effort: Option<ModelEffortConfig>) -> ChatCompletionRequest {
        let mut request = sample_tools_request();
        request.model = model.to_string();
        request.effort = effort;
        request
    }

    #[test]
    fn observer_cap_clamps_every_wire_output_limit() {
        // f5be4dec: restricted requests carry a 16,000-token output
        // ceiling on every wire shape; unset requests keep the
        // builders' previous defaults (no new fields).
        let mut capped = tools_request("m1", None);
        capped.max_tokens = Some(16_000);
        assert_eq!(
            anthropic_tools_body(&capped)["max_tokens"],
            serde_json::json!(16_000)
        );
        assert_eq!(
            bedrock_tools_body(&capped)["inferenceConfig"]["maxTokens"],
            serde_json::json!(16_000)
        );
        assert_eq!(
            chat_tools_body(&capped, "openai", "https://api.openai.com")["max_tokens"],
            serde_json::json!(16_000)
        );
        assert_eq!(
            responses_tools_body(&capped, "openai")["max_output_tokens"],
            serde_json::json!(16_000)
        );
        assert_eq!(
            google_tools_body(&capped)["generationConfig"]["maxOutputTokens"],
            serde_json::json!(16_000)
        );
        let plain = tools_request("m1", None);
        assert_eq!(
            anthropic_tools_body(&plain)["max_tokens"],
            serde_json::json!(16384)
        );
        assert!(
            chat_tools_body(&plain, "openai", "https://api.openai.com")
                .get("max_tokens")
                .is_none()
        );
        assert!(
            responses_tools_body(&plain, "openai")
                .get("max_output_tokens")
                .is_none()
        );
    }

    #[test]
    fn restricted_max_tokens_unset_keeps_every_wire_default() {
        // Unrestricted counterpart of the observer-cap test above:
        // with no ceiling requested, the capped builders keep their
        // 16384 default and the pass-through builders omit the
        // field entirely (Google also omits generationConfig when
        // no effort creates it).
        let plain = tools_request("m1", None);
        assert_eq!(plain.max_tokens, None);
        assert_eq!(
            anthropic_tools_body(&plain)["max_tokens"],
            serde_json::json!(16384)
        );
        assert_eq!(
            bedrock_tools_body(&plain)["inferenceConfig"]["maxTokens"],
            serde_json::json!(16384)
        );
        assert!(
            chat_tools_body(&plain, "openai", "https://api.openai.com")
                .get("max_tokens")
                .is_none()
        );
        assert!(
            responses_tools_body(&plain, "openai")
                .get("max_output_tokens")
                .is_none()
        );
        let google = google_tools_body(&plain);
        assert!(google.get("generationConfig").is_none());
    }

    #[test]
    fn restricted_max_tokens_capped_output_limit_clamps_to_default() {
        // `capped_output_limit(requested, default)` is
        // `min(requested, default)` with the default filling an
        // unset request — the clamp behind the anthropic/bedrock
        // wire bodies.
        assert_eq!(capped_output_limit(None, 16384), 16384);
        assert_eq!(capped_output_limit(Some(16_000), 16384), 16_000);
        assert_eq!(capped_output_limit(Some(16384), 16384), 16384);
        assert_eq!(capped_output_limit(Some(32768), 16384), 16384);
        assert_eq!(capped_output_limit(Some(0), 16384), 0);
        assert_eq!(capped_output_limit(Some(1024), 16384), 1024);
    }

    #[test]
    fn restricted_max_tokens_above_default_clamps_only_on_capped_wires() {
        // Above the 16384 builder default, anthropic/bedrock clamp
        // through `capped_output_limit` while chat/responses/google
        // pass the caller's ceiling through verbatim. The observer
        // cap (16000) never reaches this branch; this pins the
        // current divergence so a change is a deliberate review.
        let mut over = tools_request("m1", None);
        over.max_tokens = Some(32768);
        assert_eq!(
            anthropic_tools_body(&over)["max_tokens"],
            serde_json::json!(16384)
        );
        assert_eq!(
            bedrock_tools_body(&over)["inferenceConfig"]["maxTokens"],
            serde_json::json!(16384)
        );
        assert_eq!(
            chat_tools_body(&over, "openai", "https://api.openai.com")["max_tokens"],
            serde_json::json!(32768)
        );
        assert_eq!(
            responses_tools_body(&over, "openai")["max_output_tokens"],
            serde_json::json!(32768)
        );
        assert_eq!(
            google_tools_body(&over)["generationConfig"]["maxOutputTokens"],
            serde_json::json!(32768)
        );

        // Below the default every wire carries the exact ceiling.
        let mut under = tools_request("m1", None);
        under.max_tokens = Some(1024);
        assert_eq!(
            anthropic_tools_body(&under)["max_tokens"],
            serde_json::json!(1024)
        );
        assert_eq!(
            bedrock_tools_body(&under)["inferenceConfig"]["maxTokens"],
            serde_json::json!(1024)
        );
        assert_eq!(
            chat_tools_body(&under, "openai", "https://api.openai.com")["max_tokens"],
            serde_json::json!(1024)
        );
        assert_eq!(
            responses_tools_body(&under, "openai")["max_output_tokens"],
            serde_json::json!(1024)
        );
        assert_eq!(
            google_tools_body(&under)["generationConfig"]["maxOutputTokens"],
            serde_json::json!(1024)
        );
    }

    #[test]
    fn anthropic_effort_serialization() {
        // Adaptive thinking merges output_config.effort and omits
        // temperature; minimal folds into low without a map entry.
        let adaptive = effort_cfg_compat("xhigh", json!({ "forceAdaptiveThinking": true }));
        let mut adaptive = adaptive;
        adaptive.thinking_level_map = Some(match json!({ "xhigh": "xhigh" }) {
            Value::Object(map) => map,
            other => panic!("fixture map must be an object, got {other}"),
        });
        let body = anthropic_tools_body(&tools_request("claude-x", Some(adaptive)));
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert_eq!(body["thinking"]["display"], "summarized");
        assert_eq!(body["output_config"]["effort"], "xhigh");
        assert!(body.get("temperature").is_none());

        let folded = anthropic_tools_body(&tools_request(
            "claude-x",
            Some(effort_cfg_compat(
                "minimal",
                json!({ "forceAdaptiveThinking": true }),
            )),
        ));
        assert_eq!(folded["output_config"]["effort"], "low");

        // A schema format in output_config survives the merge.
        let mut merged_body = json!({
            "model": "claude-x",
            "max_tokens": 16384,
            "temperature": 0.5,
            "output_config": { "format": { "type": "json_schema" } },
        });
        apply_anthropic_effort(
            &mut merged_body,
            Some(&effort_cfg_compat(
                "medium",
                json!({ "forceAdaptiveThinking": true }),
            )),
        );
        assert_eq!(merged_body["output_config"]["effort"], "medium");
        assert_eq!(
            merged_body["output_config"]["format"],
            json!({ "type": "json_schema" })
        );
        assert!(merged_body.get("temperature").is_none());

        // Budget thinking for older Claude: budget raised
        // max_tokens (16384 base + 2048 low budget).
        let budget = anthropic_tools_body(&tools_request("claude-x", Some(effort_cfg("low"))));
        assert_eq!(budget["thinking"]["type"], "enabled");
        assert_eq!(budget["thinking"]["budget_tokens"], 2048);
        assert_eq!(budget["max_tokens"], 18432);
        assert!(budget.get("output_config").is_none());

        let high = anthropic_tools_body(&tools_request("claude-x", Some(effort_cfg("high"))));
        assert_eq!(high["thinking"]["budget_tokens"], 16384);
        assert_eq!(high["max_tokens"], 32768);

        // Off disables thinking (no output_config.effort).
        let off = anthropic_tools_body(&tools_request("claude-x", Some(effort_cfg("off"))));
        assert_eq!(off["thinking"], json!({ "type": "disabled" }));
        assert!(off.get("output_config").is_none());

        // Off mapped to null clamps up to minimal budget thinking.
        let lifted = anthropic_tools_body(&tools_request(
            "claude-x",
            Some(effort_cfg_map("off", json!({ "off": null }))),
        ));
        assert_eq!(lifted["thinking"]["type"], "enabled");
        assert_eq!(lifted["thinking"]["budget_tokens"], 1024);

        // Non-reasoning models emit nothing.
        let mut non_reasoning = effort_cfg("high");
        non_reasoning.reasoning = false;
        let plain = anthropic_tools_body(&tools_request("claude-x", Some(non_reasoning)));
        assert!(plain.get("thinking").is_none());
        assert!(plain.get("output_config").is_none());
        assert_eq!(plain["max_tokens"], 16384);
    }

    #[test]
    fn requested_output_reads_final_body_in_upstream_order() {
        assert_eq!(
            requested_output_tokens(
                &json!({ "max_tokens": 11, "max_completion_tokens": 22, "maxTokens": 33 }),
                99
            ),
            11
        );
        assert_eq!(
            requested_output_tokens(&json!({ "max_completion_tokens": 22, "maxTokens": 33 }), 99),
            22
        );
        assert_eq!(
            requested_output_tokens(&json!({ "max_output_tokens": 33 }), 99),
            33
        );
        assert_eq!(
            requested_output_tokens(&json!({ "inferenceConfig": { "maxTokens": 44 } }), 99),
            44
        );
        assert_eq!(
            requested_output_tokens(&json!({ "config": { "maxOutputTokens": 55 } }), 99),
            55
        );
        assert_eq!(
            requested_output_tokens(
                &json!({ "generationConfig": { "maxOutputTokens": 66 } }),
                99
            ),
            66
        );
        // Zero, negative, fractional, and unsafe values are skipped.
        assert_eq!(
            requested_output_tokens(&json!({ "max_tokens": 0, "max_output_tokens": 77 }), 99),
            77
        );
        assert_eq!(
            requested_output_tokens(&json!({ "max_tokens": -5, "maxTokens": 1.5 }), 99),
            99
        );
        assert_eq!(requested_output_tokens(&json!({}), 0), 0);
    }

    #[test]
    fn preparation_estimate_uses_upstream_formula_and_bounded_price() {
        let pricing = PreparationPricing::new(1.0, 2.0, 0.25, 1.5, Some(1000));
        let body = json!({ "model": "m", "prompt": "hello" });
        let bytes = serde_json::to_vec(&body).unwrap().len() as f64;
        // max(input*2, cacheWrite, cacheRead) = max(2, 1.5, 0.25) = 2;
        // no explicit output in the body, so the pricing fallback 1000.
        let expected = (bytes * 2.0 + 1000.0 * 2.0) / 1_000_000.0;
        assert_eq!(estimate_preparation_usd(&body, &pricing), Some(expected));
        // Unbounded pricing (all-zero, negative, non-finite) is null.
        assert_eq!(
            estimate_preparation_usd(&body, &PreparationPricing::default()),
            None
        );
        assert_eq!(
            estimate_preparation_usd(&body, &PreparationPricing::new(1.0, -2.0, 0.0, 0.0, None)),
            None
        );
        assert_eq!(
            estimate_preparation_usd(
                &body,
                &PreparationPricing::new(f64::NAN, 2.0, 0.0, 0.0, None)
            ),
            None
        );
        assert!(bounded_model_cost(&ModelCost {
            input: 1.0,
            output: 2.0,
            cache_read: 0.0,
            cache_write: 0.0,
        }));
        assert!(!bounded_model_cost(&ModelCost::default()));
    }

    #[test]
    fn preparation_estimate_captures_anthropic_thinking_budget_raise() {
        // Upstream pin: under reasoning the sent max_tokens exceeds
        // the requested cap; the reserve must cover the sent value.
        let pricing = PreparationPricing::new(3.0, 15.0, 0.3, 3.75, Some(16384));
        let raised = anthropic_tools_body(&tools_request("claude-x", Some(effort_cfg("low"))));
        assert_eq!(raised["max_tokens"], 18432);
        assert_eq!(requested_output_tokens(&raised, 16384), 18432);
        let bytes = serde_json::to_vec(&raised).unwrap().len() as f64;
        let expected = (bytes * 6.0 + 18432.0 * 15.0) / 1_000_000.0;
        assert_eq!(estimate_preparation_usd(&raised, &pricing), Some(expected));

        let mut capped = tools_request("claude-x", None);
        capped.max_tokens = Some(16_000);
        let observer = anthropic_tools_body(&capped);
        assert_eq!(requested_output_tokens(&observer, 16384), 16_000);
    }

    #[test]
    fn usage_cost_settles_from_reported_tokens_only() {
        let pricing = PreparationPricing::new(1.0, 2.0, 0.1, 0.2, None);
        let usage = CompletionUsage {
            input_tokens: 1000,
            output_tokens: 500,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
        };
        // (1000*1 + 500*2) / 1e6
        assert_eq!(usage_cost_usd(&usage, &pricing), Some(0.002));
        assert_eq!(usage_cost_usd(&CompletionUsage::default(), &pricing), None);
        assert_eq!(usage_cost_usd(&usage, &PreparationPricing::default()), None);
    }

    #[test]
    fn responses_effort_serialization() {
        let enabled = responses_tools_body(&tools_request("m1", Some(effort_cfg("high"))), "");
        assert_eq!(enabled["reasoning"]["effort"], "high");
        assert_eq!(enabled["reasoning"]["summary"], "auto");
        assert_eq!(enabled["include"], json!(["reasoning.encrypted_content"]));

        let mapped = responses_tools_body(
            &tools_request(
                "m1",
                Some(effort_cfg_map("high", json!({ "high": "custom" }))),
            ),
            "",
        );
        assert_eq!(mapped["reasoning"]["effort"], "custom");

        let off = responses_tools_body(&tools_request("m1", Some(effort_cfg("off"))), "");
        assert_eq!(off["reasoning"], json!({ "effort": "none" }));
        assert!(off.get("include").is_none());

        let copilot_off = responses_tools_body(
            &tools_request("m1", Some(effort_cfg("off"))),
            "github-copilot",
        );
        assert!(copilot_off.get("reasoning").is_none());

        // Null off mapping clamps the request up to minimal.
        let lifted = responses_tools_body(
            &tools_request("m1", Some(effort_cfg_map("off", json!({ "off": null })))),
            "",
        );
        assert_eq!(lifted["reasoning"]["effort"], "minimal");

        let mut non_reasoning = effort_cfg("high");
        non_reasoning.reasoning = false;
        let plain = responses_tools_body(&tools_request("m1", Some(non_reasoning)), "");
        assert!(plain.get("reasoning").is_none());
        assert!(plain.get("include").is_none());
    }

    #[test]
    fn provider_id_prefers_explicit_provider_and_falls_back_to_openai_host() {
        let copilot = ChatClient::new(
            "openai-responses",
            "https://api.githubcopilot.com",
            "",
            None,
        )
        .with_provider("github-copilot");
        assert_eq!(copilot.provider_id(), "github-copilot");
        let openai = ChatClient::new("openai-responses", "https://api.openai.com/v1", "", None);
        assert_eq!(openai.provider_id(), "openai");
        let blank = ChatClient::new("openai-responses", "https://api.openai.com/v1", "", None)
            .with_provider("");
        assert_eq!(blank.provider_id(), "openai");
    }

    #[test]
    fn chat_completions_effort_formats() {
        // OpenRouter nested reasoning object.
        let openrouter = |level: &str| {
            chat_tools_body(
                &tools_request(
                    "m1",
                    Some(effort_cfg_compat(
                        level,
                        json!({ "thinkingFormat": "openrouter" }),
                    )),
                ),
                "openrouter",
                "https://openrouter.ai/api/v1",
            )
        };
        assert_eq!(openrouter("medium")["reasoning"]["effort"], "medium");
        assert_eq!(openrouter("off")["reasoning"]["effort"], "none");

        // DeepSeek detection from provider: thinking object plus
        // reasoning_effort (supported by default there).
        let deepseek = chat_tools_body(
            &tools_request("deepseek-chat", Some(effort_cfg("high"))),
            "deepseek",
            "https://api.deepseek.com",
        );
        assert_eq!(deepseek["thinking"]["type"], "enabled");
        assert_eq!(deepseek["reasoning_effort"], "high");
        let deepseek_off = chat_tools_body(
            &tools_request("deepseek-chat", Some(effort_cfg("off"))),
            "deepseek",
            "https://api.deepseek.com",
        );
        assert_eq!(deepseek_off["thinking"]["type"], "disabled");

        // ZAI: clear_thinking false, and no reasoning_effort
        // unless compat opts in (detection defaults it off).
        let zai = chat_tools_body(
            &tools_request("glm-x", Some(effort_cfg("high"))),
            "zai",
            "https://api.z.ai/api/paas/v4",
        );
        assert_eq!(zai["thinking"]["clear_thinking"], false);
        assert!(zai.get("reasoning_effort").is_none());
        let zai_supported = chat_tools_body(
            &tools_request(
                "glm-x",
                Some(effort_cfg_compat(
                    "high",
                    json!({ "supportsReasoningEffort": true }),
                )),
            ),
            "zai",
            "https://api.z.ai/api/paas/v4",
        );
        assert_eq!(zai_supported["reasoning_effort"], "high");

        // Qwen toggle, Together reasoning object, string thinking.
        let qwen = chat_tools_body(
            &tools_request(
                "qwen-x",
                Some(effort_cfg_compat(
                    "low",
                    json!({ "thinkingFormat": "qwen" }),
                )),
            ),
            "",
            "",
        );
        assert_eq!(qwen["enable_thinking"], true);
        let together = chat_tools_body(
            &tools_request(
                "m1",
                Some(effort_cfg_compat(
                    "high",
                    json!({ "thinkingFormat": "together" }),
                )),
            ),
            "",
            "",
        );
        assert_eq!(together["reasoning"]["enabled"], true);
        let string_thinking = chat_tools_body(
            &tools_request(
                "m1",
                Some(effort_cfg_compat(
                    "medium",
                    json!({ "thinkingFormat": "string-thinking" }),
                )),
            ),
            "",
            "",
        );
        assert_eq!(string_thinking["thinking"], "medium");

        // Default OpenAI reasoning_effort; xAI detection turns the
        // support default off, so nothing is emitted there.
        let openai = chat_tools_body(
            &tools_request("gpt-x", Some(effort_cfg("xhigh"))),
            "openai",
            "https://api.openai.com/v1",
        );
        // xhigh without a map entry clamps down to high.
        assert_eq!(openai["reasoning_effort"], "high");
        let grok = chat_tools_body(
            &tools_request("grok-x", Some(effort_cfg("high"))),
            "xai",
            "https://api.x.ai/v1",
        );
        assert!(grok.get("reasoning_effort").is_none());
        let openai_off = chat_tools_body(
            &tools_request(
                "gpt-x",
                Some(effort_cfg_map("off", json!({ "off": "none" }))),
            ),
            "openai",
            "https://api.openai.com/v1",
        );
        assert_eq!(openai_off["reasoning_effort"], "none");

        // An explicit provider wins over a gateway base url: the
        // Cloudflare-substring veto must not silence OpenAI
        // reasoning_effort. Unknown providers still detect from
        // the base url, case-insensitively.
        let proxied = chat_tools_body(
            &tools_request("gpt-x", Some(effort_cfg("high"))),
            "openai",
            "https://gateway.ai.cloudflare.com/v1/accounts/x/openai",
        );
        assert_eq!(proxied["reasoning_effort"], "high");
        let zai_upper = chat_tools_body(
            &tools_request("glm-x", Some(effort_cfg("high"))),
            "custom",
            "https://API.Z.AI/api/paas/v4",
        );
        assert_eq!(zai_upper["thinking"]["clear_thinking"], false);
        assert!(zai_upper.get("reasoning_effort").is_none());

        // Thinking-token budget field rides alongside the format.
        let budgeted = chat_tools_body(
            &tools_request(
                "deepseek-chat",
                Some(effort_cfg_compat(
                    "medium",
                    json!({
                        "thinkingFormat": "deepseek",
                        "thinkingTokenBudgetField": "thinking_token_budget",
                    }),
                )),
            ),
            "deepseek",
            "https://api.deepseek.com",
        );
        assert_eq!(budgeted["thinking_token_budget"], 8192);
        assert_eq!(budgeted["thinking"]["type"], "enabled");

        // Chat-template vars resolve from compat.
        let templated = chat_tools_body(
            &tools_request(
                "m1",
                Some(effort_cfg_compat(
                    "low",
                    json!({
                        "thinkingFormat": "chat-template",
                        "chatTemplateKwargs": {
                            "enable_thinking": { "$var": "thinking.enabled" },
                            "thinking_budget": { "$var": "thinking.budget" },
                        },
                    }),
                )),
            ),
            "",
            "",
        );
        assert_eq!(templated["chat_template_kwargs"]["enable_thinking"], true);
        assert_eq!(templated["chat_template_kwargs"]["thinking_budget"], 2048);

        // Non-reasoning models emit no thinking fields at all.
        let mut non_reasoning = effort_cfg("high");
        non_reasoning.reasoning = false;
        let plain = chat_tools_body(
            &tools_request("gpt-x", Some(non_reasoning)),
            "openai",
            "https://api.openai.com/v1",
        );
        assert!(plain.get("reasoning_effort").is_none());
        assert!(plain.get("thinking").is_none());
        assert!(plain.get("reasoning").is_none());
    }

    #[test]
    fn google_effort_serialization() {
        // Discrete thinkingLevel model (Gemini 3 Pro).
        let discrete = google_tools_body(&tools_request(
            "gemini-3-pro-preview",
            Some(effort_cfg("high")),
        ));
        assert_eq!(
            discrete["generationConfig"]["thinkingConfig"],
            json!({ "includeThoughts": true, "thinkingLevel": "HIGH" })
        );
        let discrete_off = google_tools_body(&tools_request(
            "gemini-3-pro-preview",
            Some(effort_cfg("off")),
        ));
        assert_eq!(
            discrete_off["generationConfig"]["thinkingConfig"],
            json!({ "thinkingBudget": 0 })
        );
        // Explicit off clamped up (off mapped to null) takes the
        // enabled path upstream: includeThoughts with the clamped
        // level. An absent request instead takes the disabled
        // helper shape (level only, no includeThoughts).
        let lifted = google_tools_body(&tools_request(
            "gemini-3.1-flash-preview",
            Some(effort_cfg_map("off", json!({ "off": null }))),
        ));
        assert_eq!(
            lifted["generationConfig"]["thinkingConfig"],
            json!({ "includeThoughts": true, "thinkingLevel": "MINIMAL" })
        );
        let mut absent_cfg = effort_cfg_map("off", json!({ "off": null }));
        absent_cfg.effort = None;
        let absent =
            google_tools_body(&tools_request("gemini-3.1-flash-preview", Some(absent_cfg)));
        assert_eq!(
            absent["generationConfig"]["thinkingConfig"],
            json!({ "thinkingLevel": "MINIMAL" })
        );

        // Token-budget model (2.5 Flash): per-model budget table.
        let budgeted =
            google_tools_body(&tools_request("gemini-2.5-flash", Some(effort_cfg("low"))));
        assert_eq!(
            budgeted["generationConfig"]["thinkingConfig"],
            json!({ "includeThoughts": true, "thinkingBudget": 2048 })
        );
        let pro_high =
            google_tools_body(&tools_request("gemini-2.5-pro", Some(effort_cfg("high"))));
        assert_eq!(
            pro_high["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            32768
        );
        let budgeted_off =
            google_tools_body(&tools_request("gemini-2.5-flash", Some(effort_cfg("off"))));
        assert_eq!(
            budgeted_off["generationConfig"]["thinkingConfig"],
            json!({ "thinkingBudget": 0 })
        );

        // Non-reasoning models create no generationConfig.
        let mut non_reasoning = effort_cfg("high");
        non_reasoning.reasoning = false;
        let plain = google_tools_body(&tools_request("gemini-2.5-flash", Some(non_reasoning)));
        assert!(plain.get("generationConfig").is_none());
    }

    #[test]
    fn bedrock_effort_serialization() {
        // Adaptive Claude (Opus 4.6): adaptive thinking + effort.
        let adaptive = bedrock_tools_body(&tools_request(
            "anthropic.claude-opus-4-6",
            Some(effort_cfg("medium")),
        ));
        let fields = &adaptive["additionalModelRequestFields"];
        assert_eq!(fields["thinking"]["type"], "adaptive");
        assert_eq!(fields["thinking"]["display"], "summarized");
        assert_eq!(fields["output_config"]["effort"], "medium");

        // GovCloud adaptive omits display.
        let gov = bedrock_tools_body(&tools_request(
            "us-gov.anthropic.claude-opus-4-6",
            Some(effort_cfg("medium")),
        ));
        assert!(
            gov["additionalModelRequestFields"]["thinking"]
                .get("display")
                .is_none()
        );

        // Older Claude: budget thinking + interleaved beta.
        let older = bedrock_tools_body(&tools_request(
            "anthropic.claude-3-5-sonnet-20241022-v2:0",
            Some(effort_cfg("low")),
        ));
        let fields = &older["additionalModelRequestFields"];
        assert_eq!(fields["thinking"]["type"], "enabled");
        assert_eq!(fields["thinking"]["budget_tokens"], 2048);
        assert_eq!(
            fields["anthropic_beta"],
            json!(["interleaved-thinking-2025-05-14"])
        );
        assert_eq!(older["inferenceConfig"]["maxTokens"], 18432);

        // High budget stays below the raised maxTokens ceiling
        // (budget == maxTokens is rejected by Bedrock).
        let older_high = bedrock_tools_body(&tools_request(
            "anthropic.claude-3-5-sonnet-20241022-v2:0",
            Some(effort_cfg("high")),
        ));
        assert_eq!(
            older_high["additionalModelRequestFields"]["thinking"]["budget_tokens"],
            16384
        );
        assert_eq!(older_high["inferenceConfig"]["maxTokens"], 32768);

        // A tight model cap leaves no room for a valid budget:
        // no thinking is emitted instead of budget_tokens=0.
        let mut capped = effort_cfg("high");
        capped.max_tokens = Some(1024);
        let capped_body = bedrock_tools_body(&tools_request(
            "anthropic.claude-3-5-sonnet-20241022-v2:0",
            Some(capped),
        ));
        assert!(capped_body.get("additionalModelRequestFields").is_none());
        assert_eq!(capped_body["inferenceConfig"]["maxTokens"], 1024);
        // A cap with exactly room for the minimum budget emits it.
        let mut roomy = effort_cfg("minimal");
        roomy.max_tokens = Some(4096);
        let roomy_body = bedrock_tools_body(&tools_request(
            "anthropic.claude-3-5-sonnet-20241022-v2:0",
            Some(roomy),
        ));
        assert_eq!(
            roomy_body["additionalModelRequestFields"]["thinking"]["budget_tokens"],
            1024
        );
        assert_eq!(roomy_body["inferenceConfig"]["maxTokens"], 4096);

        // Claude off sends no additional fields.
        let off = bedrock_tools_body(&tools_request(
            "anthropic.claude-opus-4-6",
            Some(effort_cfg("off")),
        ));
        assert!(off.get("additionalModelRequestFields").is_none());

        // gpt-oss takes the flat low/medium/high ladder (max
        // folds to high once the map makes max supported).
        let gpt_oss = bedrock_tools_body(&tools_request(
            "openai.gpt-oss-120b",
            Some(effort_cfg_map("max", json!({ "max": "max" }))),
        ));
        assert_eq!(
            gpt_oss["additionalModelRequestFields"]["reasoning_effort"],
            "high"
        );

        // Other GPT models take nested reasoning.effort.
        let gpt = bedrock_tools_body(&tools_request("openai.gpt-5", Some(effort_cfg("medium"))));
        assert_eq!(
            gpt["additionalModelRequestFields"]["reasoning"]["effort"],
            "medium"
        );

        // Other families only send map-listed string values.
        let mapped = bedrock_tools_body(&tools_request(
            "moonshot.kimi-k2",
            Some(effort_cfg_map("high", json!({ "high": "high" }))),
        ));
        assert_eq!(
            mapped["additionalModelRequestFields"]["reasoning_effort"],
            "high"
        );
        let unmapped =
            bedrock_tools_body(&tools_request("moonshot.kimi-k2", Some(effort_cfg("high"))));
        assert!(unmapped.get("additionalModelRequestFields").is_none());
    }

    #[test]
    fn mistral_effort_serialization() {
        // No level map: prompt_mode when enabled, nothing when off.
        let enabled = mistral_tools_body(&tools_request("mistral-large", Some(effort_cfg("high"))));
        assert_eq!(enabled["prompt_mode"], "reasoning");
        assert!(enabled.get("reasoning_effort").is_none());
        let off = mistral_tools_body(&tools_request("mistral-large", Some(effort_cfg("off"))));
        assert!(off.get("prompt_mode").is_none());
        assert!(off.get("reasoning_effort").is_none());

        // With a level map: reasoning_effort from the map.
        let mapped = mistral_tools_body(&tools_request(
            "mistral-large",
            Some(effort_cfg_map(
                "high",
                json!({ "high": "high", "off": "none" }),
            )),
        ));
        assert_eq!(mapped["reasoning_effort"], "high");
        assert!(mapped.get("prompt_mode").is_none());
        let mapped_off = mistral_tools_body(&tools_request(
            "mistral-large",
            Some(effort_cfg_map(
                "off",
                json!({ "high": "high", "off": "none" }),
            )),
        ));
        assert_eq!(mapped_off["reasoning_effort"], "none");

        // Absent request: only a non-null map off entry is sent;
        // with off:null nothing is emitted (no clamped-up effort,
        // no prompt_mode).
        let mut absent_null = effort_cfg_map("off", json!({ "high": "high", "off": null }));
        absent_null.effort = None;
        let absent_null_body =
            mistral_tools_body(&tools_request("mistral-large", Some(absent_null)));
        assert!(absent_null_body.get("reasoning_effort").is_none());
        assert!(absent_null_body.get("prompt_mode").is_none());
        let mut absent_none = effort_cfg_map("off", json!({ "high": "high", "off": "none" }));
        absent_none.effort = None;
        let absent_none_body =
            mistral_tools_body(&tools_request("mistral-large", Some(absent_none)));
        assert_eq!(absent_none_body["reasoning_effort"], "none");
        assert!(absent_none_body.get("prompt_mode").is_none());
    }

    #[tokio::test]
    async fn bedrock_catalog_intersects_and_paginates() {
        let foundations = json!({ "modelSummaries": [
            { "modelId": "m1" }, { "modelId": "m2" },
        ] })
        .to_string();
        let page1 = json!({
            "inferenceProfileSummaries": [
                { "inferenceProfileId": "m3", "status": "ACTIVE" },
                { "inferenceProfileId": "m5", "status": "ACTIVE" },
            ],
            "nextToken": "tok2",
        })
        .to_string();
        let page2 = json!({ "inferenceProfileSummaries": [
            { "inferenceProfileId": "m4", "status": "ACTIVE" },
            { "inferenceProfileId": "m5", "status": "INACTIVE" },
        ] })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![
            http_response(&foundations),
            http_response(&page1),
            http_response(&page2),
        ])
        .await;
        let locals: Vec<String> = ["m1", "m3", "m4", "m5", "missing"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let models = bedrock_catalog("test-key", "us-east-1", &locals, Some(&base))
            .await
            .unwrap();
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["m1", "m3", "m4", "m5"]);
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert!(requests[0].contains("/foundation-models?byInferenceType=ON_DEMAND"));
        assert!(
            requests[0]
                .to_lowercase()
                .contains("authorization: bearer test-key")
        );
        assert!(requests[2].contains("nextToken=tok2"), "{}", requests[2]);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn bedrock_catalog_bad_region_makes_no_requests() {
        let (base, captured, handle) = serve_captured(vec![]).await;
        let err = bedrock_catalog("test-key", "not a region", &["m1".to_string()], Some(&base))
            .await
            .unwrap_err();
        assert!(matches!(err, ProviderError::Decode { .. }), "{err:?}");
        assert!(captured_text(&captured).is_empty());
        handle.abort();
    }

    #[tokio::test]
    async fn bedrock_catalog_403_redacts_key() {
        let (base, _captured, handle) = serve_captured(vec![http_response_status(
            "403 Forbidden",
            "{\"message\":\"denied for SECRETKEY123\"}",
        )])
        .await;
        let err = bedrock_catalog("SECRETKEY123", "us-east-1", &[], Some(&base))
            .await
            .unwrap_err();
        match &err {
            ProviderError::Http { status, detail } => {
                assert_eq!(*status, 403);
                assert!(!detail.contains("SECRETKEY123"), "{detail}");
            }
            other => panic!("expected Http error, got {other:?}"),
        }
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn vertex_catalog_status_matrix() {
        for (status_line, ok_outcome) in [
            ("200 OK", Some(VertexProbeOutcome::Accepted)),
            ("404 Not Found", Some(VertexProbeOutcome::NotFoundTolerated)),
            ("403 Forbidden", None),
            ("429 Too Many Requests", None),
        ] {
            let (base, captured, handle) = serve_captured(vec![http_response_status(
                status_line,
                "{\"error\":\"probe SECRETKEY123\"}",
            )])
            .await;
            let result =
                vertex_catalog("SECRETKEY123", "gemini-x", Some(&format!("{base}/v1"))).await;
            match ok_outcome {
                Some(expected) => assert_eq!(result.unwrap(), expected, "{status_line}"),
                None => {
                    let err = result.unwrap_err();
                    assert!(!format!("{err:?}").contains("SECRETKEY123"), "{err:?}");
                }
            }
            let requests = captured_text(&captured);
            assert_eq!(requests.len(), 1, "{status_line}");
            assert!(
                requests[0].contains("/v1/publishers/google/models/gemini-x:countTokens"),
                "{}",
                requests[0]
            );
            assert!(
                requests[0]
                    .to_lowercase()
                    .contains("x-goog-api-key: secretkey123"),
                "{}",
                requests[0]
            );
            assert!(requests[0].contains("\"nod\""), "{}", requests[0]);
            handle.await.unwrap();
        }
    }

    #[test]
    fn google_generate_urls_split_publishers_and_v1beta() {
        let vertex = ChatClient::new(
            "google-vertex",
            "https://aiplatform.googleapis.com/v1",
            "k",
            None,
        );
        assert_eq!(
            vertex.google_generate_url("gemini-x"),
            "https://aiplatform.googleapis.com/v1/publishers/google/models/gemini-x:generateContent"
        );
        let vertex_bare = ChatClient::new(
            "google-generative-ai",
            "https://aiplatform.googleapis.com",
            "k",
            None,
        );
        assert!(
            vertex_bare
                .google_generate_url("gemini-x")
                .contains("/v1/publishers/google/models/gemini-x:generateContent")
        );
        let studio = ChatClient::new(
            "google-generative-ai",
            "https://generativelanguage.googleapis.com",
            "k",
            None,
        );
        assert_eq!(
            studio.google_generate_url("gemini-x"),
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-x:generateContent"
        );
        let bedrock = ChatClient::new(
            "bedrock-converse-stream",
            "https://bedrock-runtime.us-east-1.amazonaws.com",
            "k",
            None,
        );
        assert_eq!(
            bedrock.bedrock_converse_url("arn:aws:bedrock:us/model/x"),
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/arn%3Aaws%3Abedrock%3Aus%2Fmodel%2Fx/converse"
        );
    }

    #[tokio::test]
    async fn azure_tools_call_uses_api_key_and_deployment_model() {
        let reply = json!({
            "output": [{
                "type": "function_call", "call_id": "fc_1",
                "name": "get_weather", "arguments": "{\"city\":\"Rome\"}",
            }],
            "usage": { "input_tokens": 9, "output_tokens": 3 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&reply)]).await;
        let client = ChatClient::new("azure-openai-responses", &base, "test-key", None);
        let mut req = sample_tools_request();
        req.model = "my-deployment".to_string();
        let parsed = client.complete_with_tools(&req).await.unwrap();
        assert_eq!(parsed.tool_calls[0].name, "get_weather");
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].starts_with("POST /responses?api-version=v1"),
            "{}",
            requests[0]
        );
        assert!(
            requests[0].to_lowercase().contains("api-key: test-key"),
            "{}",
            requests[0]
        );
        assert!(
            requests[0].contains("\"model\":\"my-deployment\""),
            "{}",
            requests[0]
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn mistral_tools_and_list_over_stub() {
        let reply = json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": { "content": null, "tool_calls": [{
                    "id": "call_9", "type": "function",
                    "function": { "name": "get_weather", "arguments": { "city": "Rome" } },
                }] },
            }],
            "usage": { "prompt_tokens": 7, "completion_tokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&reply)]).await;
        let client = ChatClient::new("mistral-conversations", &base, "test-key", None);
        let parsed = client
            .complete_with_tools(&sample_tools_request())
            .await
            .unwrap();
        assert_eq!(parsed.tool_calls[0].arguments, json!({ "city": "Rome" }));
        let requests = captured_text(&captured);
        assert!(
            requests[0].starts_with("POST /v1/chat/completions"),
            "{}",
            requests[0]
        );
        assert!(
            requests[0].contains("\"arguments\":{\"city\":\"Paris\"}"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();

        let listing = json!({ "data": [
            { "id": "m-vision", "capabilities": { "completion_chat": true, "function_calling": true, "vision": true } },
            { "id": "m-text", "capabilities": { "completion_chat": true, "function_calling": true, "vision": false } },
            { "id": "m-archived", "archived": true, "capabilities": { "completion_chat": true, "function_calling": true } },
            { "id": "m-nofc", "capabilities": { "completion_chat": true, "function_calling": false } },
        ] })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&listing)]).await;
        let client = ChatClient::new(
            "mistral-conversations",
            &format!("{base}/v1"),
            "test-key",
            None,
        );
        let models = client.list_models(1.0).await.unwrap();
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["m-vision", "m-text"]);
        assert!(models[0].input_modalities.iter().any(|m| m == "image"));
        assert!(!models[1].input_modalities.iter().any(|m| m == "image"));
        let requests = captured_text(&captured);
        assert!(requests[0].starts_with("GET /v1/models"), "{}", requests[0]);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn bedrock_tools_call_over_stub() {
        let reply = json!({
            "stopReason": "tool_use",
            "output": { "message": { "content": [
                { "toolUse": { "toolUseId": "tu_1", "name": "get_weather", "input": { "city": "Rome" } } },
            ] } },
            "usage": { "inputTokens": 5, "outputTokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&reply)]).await;
        let client = ChatClient::new("bedrock-converse-stream", &base, "test-key", None);
        let parsed = client
            .complete_with_tools(&sample_tools_request())
            .await
            .unwrap();
        assert_eq!(parsed.tool_calls[0].id, "tu_1");
        let requests = captured_text(&captured);
        assert!(
            requests[0].starts_with("POST /model/m1/converse"),
            "{}",
            requests[0]
        );
        assert!(
            requests[0]
                .to_lowercase()
                .contains("authorization: bearer test-key"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn keyless_endpoints_omit_authorization_header() {
        // Plain chat completion over the chat wire.
        let completion = json!({
            "choices": [{ "message": { "content": "ok" } }],
            "usage": { "prompt_tokens": 1, "completion_tokens": 1 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&completion)]).await;
        let client = ChatClient::new("openai-completions", &base, "", None);
        let reply = client
            .complete(&CompletionRequest {
                system: "sys".into(),
                prompt: "hi".into(),
                model: "m1".into(),
                schema: None,
                images: vec![],
                effort: None,
                max_tokens: None,
            })
            .await
            .unwrap();
        assert_eq!(reply.text, "ok");
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 1);
        assert!(
            !requests[0].to_lowercase().contains("authorization:"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();

        // Tool completion over the chat wire.
        let tools_reply = json!({
            "choices": [{
                "finish_reason": "tool_calls",
                "message": { "content": null, "tool_calls": [{
                    "id": "call_1", "type": "function",
                    "function": { "name": "get_weather", "arguments": "{\"city\":\"Rome\"}" },
                }] },
            }],
            "usage": { "prompt_tokens": 7, "completion_tokens": 2 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&tools_reply)]).await;
        let client = ChatClient::new("openai-completions", &base, "", None);
        let parsed = client
            .complete_with_tools(&sample_tools_request())
            .await
            .unwrap();
        assert_eq!(parsed.tool_calls[0].name, "get_weather");
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 1);
        assert!(
            !requests[0].to_lowercase().contains("authorization:"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();

        // Responses wire completion.
        let responses_reply = json!({
            "output_text": "ok",
            "usage": { "input_tokens": 1, "output_tokens": 1 },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&responses_reply)]).await;
        let client = ChatClient::new("openai-responses", &base, "", None);
        let reply = client
            .complete(&CompletionRequest {
                system: "sys".into(),
                prompt: "hi".into(),
                model: "m1".into(),
                schema: None,
                images: vec![],
                effort: None,
                max_tokens: None,
            })
            .await
            .unwrap();
        assert_eq!(reply.text, "ok");
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 1);
        assert!(
            !requests[0].to_lowercase().contains("authorization:"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();

        // Model listing.
        let listing = json!({ "data": [{ "id": "m1" }] }).to_string();
        let (base, captured, handle) = serve_captured(vec![http_response(&listing)]).await;
        let client = ChatClient::new("openai-completions", &base, "", None);
        let models = client.list_models(1.0).await.unwrap();
        assert_eq!(models.len(), 1);
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 1);
        assert!(
            !requests[0].to_lowercase().contains("authorization:"),
            "{}",
            requests[0]
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn unsupported_wire_apis_fail_closed_without_http() {
        let (base, captured, handle) = serve_captured(vec![]).await;
        for api in ["pi-messages", "openai-codex-responses", "openrouter-images"] {
            let client = ChatClient::new(api, &base, "test-key", None);
            let err = client
                .complete(&CompletionRequest {
                    system: "s".into(),
                    prompt: "p".into(),
                    model: "m".into(),
                    schema: None,
                    images: vec![],
                    effort: None,
                    max_tokens: None,
                })
                .await
                .unwrap_err();
            assert!(
                matches!(err, ProviderError::Decode { .. }),
                "{api}: {err:?}"
            );
            let err = client.list_models(1.0).await.unwrap_err();
            assert!(
                matches!(err, ProviderError::Decode { .. }),
                "{api}: {err:?}"
            );
        }
        assert!(captured_text(&captured).is_empty());
        handle.abort();
    }

    #[test]
    fn radius_catalog_rejects_malformed_models_and_accepts_an_explicit_empty_list() {
        assert!(
            parse_radius_models(&json!({"models": []}))
                .unwrap()
                .is_empty()
        );
        assert!(parse_radius_models(&json!({"models": [{"id": 42}]})).is_err());
        assert!(
            parse_radius_models(&json!({"models": [{
                "id": "chat", "name": "Chat", "reasoning": true,
                "input": ["text", 42], "contextWindow": 128_000, "maxTokens": 8192
            }]}))
            .is_err()
        );
    }

    #[tokio::test]
    async fn radius_catalog_pins_literal_base_and_filters() {
        // The declared literal base must equal the override root;
        // the stub builds its config from its own bound address.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let root = format!("http://{address}/v1");
        let config = json!({
            "baseUrl": root.clone(),
            "models": [
                { "id": "r-model", "name": "R Model", "reasoning": true,
                  "input": ["text", "image"],
                  "cost": { "input": 1.0, "output": 2.0, "cacheRead": 0.1, "cacheWrite": 0.2 },
                  "contextWindow": 200000, "maxTokens": 8192 },
                { "id": "r-image-model", "name": "Img", "reasoning": false,
                  "input": ["text"], "contextWindow": 1000, "maxTokens": 100 },
                { "id": "r-model", "name": "R Model v2", "reasoning": false,
                  "input": ["text"], "contextWindow": 210000, "maxTokens": 9000 },
            ],
        });
        let body = config.to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0u8; 8192];
            let _ = socket.read(&mut buffer).await;
            let _ = socket.write_all(&http_response(&body)).await;
            let _ = socket.shutdown().await;
        });
        let models = radius_catalog("test-key", Some(&root)).await.unwrap();
        assert_eq!(models.len(), 1, "{models:?}");
        assert_eq!(models[0].name.as_deref(), Some("R Model v2"));
        assert_eq!(models[0].context_window, Some(210_000));
        server.await.unwrap();

        // Moved gateway: declared base differs from the pinned root.
        let moved = json!({ "baseUrl": "https://elsewhere.example/v1", "models": [] });
        let (base4, _c4, handle4) = serve_captured(vec![http_response(&moved.to_string())]).await;
        let err = radius_catalog("test-key", Some(&format!("{base4}/v1")))
            .await
            .unwrap_err();
        assert!(matches!(err, ProviderError::Decode { .. }), "{err:?}");
        handle4.await.unwrap();
    }

    #[tokio::test]
    async fn endpoint_catalog_rejects_a_mixed_valid_and_malformed_list() {
        let (base, _, handle) = serve_captured(vec![http_response(
            r#"{"data":[{"id":"valid"},{"id":42}]}"#,
        )])
        .await;
        let result = list_endpoint_models(&format!("{base}/v1"), "test-key").await;
        handle.await.unwrap();
        let failure = result.unwrap_err();
        assert_eq!(failure.failures.len(), 1);
        assert!(failure.failures[0].detail.contains("invalid 'id'"));
    }

    #[tokio::test]
    async fn endpoint_list_failure_aggregation() {
        let (base, _captured, handle) = serve_captured(vec![
            http_response_status("500 Internal Server Error", "boom SECRETKEY123"),
            http_response_status("404 Not Found", "missing"),
        ])
        .await;
        let err = list_endpoint_models(&base, "SECRETKEY123")
            .await
            .unwrap_err();
        assert_eq!(err.failures.len(), 2);
        assert_eq!(err.failures[0].path, "/models");
        assert_eq!(err.failures[0].status, 500);
        assert!(!err.failures[0].detail.contains("SECRETKEY123"));
        assert_eq!(err.failures[1].path, "/v1/models");
        assert_eq!(err.failures[1].status, 404);
        handle.await.unwrap();
    }

    fn discovered(id: &str, ctx: Option<u64>) -> DiscoveredModel {
        DiscoveredModel {
            id: id.to_string(),
            name: None,
            context_window: ctx,
            max_tokens: None,
            cost: None,
            input_modalities: Vec::new(),
            reasoning: false,
        }
    }

    #[test]
    fn ollama_show_parse_rules() {
        let shown = parse_ollama_show(&json!({
            "capabilities": ["completion", "tools", "vision", "thinking"],
            "model_info": { "llama.context_length": 131072 },
            "parameters": "num_ctx 32768\ntemperature 0.5",
            "thinking": { "values": ["high"] },
        }));
        assert_eq!(shown.usable, Some(true));
        assert!(shown.vision);
        assert_eq!(shown.context_window, Some(32_768));
        assert!(shown.reasoning);
        let no_tools = parse_ollama_show(&json!({
            "capabilities": ["completion"],
            "model_info": {},
            "parameters": "",
        }));
        assert_eq!(no_tools.usable, Some(false));
        assert_eq!(no_tools.context_window, None);
        let unknown = parse_ollama_show(&json!({ "model_info": {}, "parameters": "" }));
        assert_eq!(unknown.usable, None);
    }

    #[test]
    fn ollama_show_malformed_capabilities_leave_usability_unknown() {
        let shown = parse_ollama_show(&json!({"capabilities": ["completion", 42]}));
        assert_eq!(shown.usable, None);
    }

    #[tokio::test]
    async fn endpoint_enrichment_ollama_and_lmstudio() {
        let version = json!({ "version": "0.9.0" }).to_string();
        let ps = json!({ "models": [
            { "name": "ollama-model", "context_length": 16384 },
        ] })
        .to_string();
        let studio = json!({ "models": [
            { "key": "studio-model", "type": "vlm", "max_context_length": 32000,
              "loaded_instances": [{ "config": { "context_length": 8192 } }],
              "capabilities": { "vision": true, "trained_for_tool_use": true } },
            { "key": "dropme", "type": "llm", "max_context_length": 32000,
              "capabilities": { "vision": false, "trained_for_tool_use": false } },
        ] })
        .to_string();
        let show = json!({
            "capabilities": ["completion", "tools", "vision", "thinking"],
            "model_info": { "llama.context_length": 131072 },
            "parameters": "num_ctx 32768",
            "thinking": { "values": ["high"] },
        })
        .to_string();
        let (base, captured, handle) = serve_captured(vec![
            http_response(&version),
            http_response(&ps),
            http_response(&studio),
            http_response(&show),
        ])
        .await;
        let listed = vec![
            discovered("ollama-model", Some(999_999)),
            discovered("studio-model", None),
            discovered("dropme", None),
        ];
        let enriched = enrich_endpoint_models(&base, "", listed, false, None).await;
        let ids: Vec<&str> = enriched.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["ollama-model", "studio-model"]);
        let ollama = &enriched[0];
        // min(show 32768, loaded ps 16384) wins over listed 999999.
        assert_eq!(ollama.context_window, Some(16_384));
        assert_eq!(ollama.max_tokens, Some(8_192));
        assert!(ollama.input_modalities.iter().any(|m| m == "image"));
        assert!(ollama.reasoning);
        let studio_model = &enriched[1];
        // Loaded LM Studio context wins over max_context_length.
        assert_eq!(studio_model.context_window, Some(8_192));
        assert_eq!(studio_model.max_tokens, Some(4_096));
        assert!(studio_model.input_modalities.iter().any(|m| m == "image"));
        let requests = captured_text(&captured);
        assert_eq!(requests.len(), 4, "{requests:?}");
        assert!(requests[0].contains("/api/version"), "{}", requests[0]);
        assert!(requests[1].contains("/api/ps"), "{}", requests[1]);
        assert!(requests[2].contains("/api/v1/models"), "{}", requests[2]);
        assert!(requests[3].contains("/api/show"), "{}", requests[3]);
        assert!(
            requests[3].contains("\"model\":\"ollama-model\""),
            "{}",
            requests[3]
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn bifrost_index_tiers_and_enrichment() {
        let sheet = json!({
            "openai/gpt-x": {
                "provider": "openai", "mode": "chat",
                "input_cost_per_token": 0.000003,
                "output_cost_per_token": 0.000015,
                "input_cost_per_token_above_100k_tokens": 0.000006,
                "supports_vision": true,
            },
        });
        let index = parse_bifrost_price_index(&sheet);
        let price = bifrost_price_for(&index, "openai/gpt-x").unwrap();
        assert!(
            (price.cost.input - 3.0).abs() < 1e-9,
            "{}",
            price.cost.input
        );
        assert_eq!(price.tiers.len(), 1);
        assert_eq!(price.tiers[0].0, 100_000);
        assert!(
            (price.tiers[0].1.input - 6.0).abs() < 1e-9,
            "{}",
            price.tiers[0].1.input
        );

        let (datasheet_base, _c, handle) =
            serve_captured(vec![http_response(&sheet.to_string())]).await;
        let enriched = enrich_endpoint_models(
            "http://127.0.0.1:1",
            "",
            vec![discovered("openai/gpt-x", Some(200_000))],
            true,
            Some(&datasheet_base),
        )
        .await;
        assert_eq!(enriched.len(), 1);
        assert!((enriched[0].cost.as_ref().unwrap().input - 3.0).abs() < 1e-9);
        assert!(enriched[0].input_modalities.iter().any(|m| m == "image"));
        assert_eq!(enriched[0].max_tokens, Some(32_768));
        handle.await.unwrap();
    }
}
