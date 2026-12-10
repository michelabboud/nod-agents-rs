//! Cloud speech providers (port of upstream `src/providers/speech.ts`,
//! `openai/speech.ts`, `elevenlabs/speech.ts`, `openrouter/speech.ts`):
//! OpenAI TTS+STT, ElevenLabs direct TTS+STT+voice catalog, and the two
//! OpenRouter factories (TTS, STT-only).
//!
//! Wire invariants shared by all three vendors (plan §6.1): redirects
//! are errors (never followed), every response is fully buffered under
//! a hard size cap (no streaming anywhere), per-call timeouts race the
//! caller's `CancellationToken`, and usage is reported exactly once per
//! operation from a `measured`-style finally path. Vendor error
//! wrapping differs and is preserved per provider: OpenAI and the
//! OpenRouter STT factory propagate errors as-is; ElevenLabs and
//! OpenRouter TTS preserve typed provider errors and wrap everything
//! else as a generation/transcription failure.
//!
//! Identity headers upstream adds via the unvendored `nodFetch` are
//! not reproduced (plan V-attribution): requests go through the
//! injected `reqwest::Client` exactly as `llm.rs` does.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio_util::sync::CancellationToken;

use nod_ports::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechResult,
    SpeechSynthesisOptions, SpeechUsageEvent, SpeechUsageOperation, SpeechUsagePricing,
    SpeechUsageReporter, SpeechUsageStatus,
};
use nod_shared::speech::{SPEECH_VOICES, SpeechVoice, SpeechVoiceEngine, SpeechVoiceSource};

use crate::model_error::{ServiceErrorInfo, model_error_text, service_error};
use crate::telegram::shorten;

/// `appPages['/settings/voice']` literal (plan V-apppage-1, resolved
/// from upstream `src/shared/app-pages.json`).
const VOICE_SETTINGS_PAGE: &str = "Settings > Voice & audio";

const STT_TIMEOUT: Duration = Duration::from_secs(120);
const TTS_TIMEOUT: Duration = Duration::from_secs(120);
const OPENAI_TTS_TIMEOUT: Duration = Duration::from_secs(600);
const VOICES_TIMEOUT: Duration = Duration::from_secs(15);
const STT_RESPONSE_LIMIT: usize = 1024 * 1024;
const TTS_RESPONSE_LIMIT: usize = 50 * 1024 * 1024;
const VOICES_PAGE_LIMIT: usize = 2 * 1024 * 1024;
const ERROR_BODY_LIMIT: usize = 16_384;
const DETAIL_FIELDS: &[&str] = &["message", "type", "code", "status", "param"];

/// Client construction copies `ChatClient` (`llm.rs`): redirects are
/// failures, never followed (upstream `redirect: 'error'`).
fn default_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_default()
}

fn check_cancelled(token: &CancellationToken) -> SpeechResult<()> {
    if token.is_cancelled() {
        Err(SpeechProviderError::Cancelled)
    } else {
        Ok(())
    }
}

/// Map a reqwest failure: caller cancellation wins, otherwise a plain
/// message with any secret redacted (upstream fetch errors carry no
/// typed status; vendor wrappers re-phrase them where upstream does).
fn network_error(
    error: reqwest::Error,
    token: &CancellationToken,
    secrets: &[&str],
) -> SpeechProviderError {
    if token.is_cancelled() {
        return SpeechProviderError::Cancelled;
    }
    SpeechProviderError::message(model_error_text(&error.to_string(), secrets))
}

async fn send_request(
    request: reqwest::RequestBuilder,
    token: &CancellationToken,
    secrets: &[&str],
) -> SpeechResult<reqwest::Response> {
    tokio::select! {
        biased;
        _ = token.cancelled() => Err(SpeechProviderError::Cancelled),
        sent = request.send() => sent.map_err(|error| network_error(error, token, secrets)),
    }
}

/// Append one chunk under the hard cap (pure core of the buffered
/// reader; upstream throws as soon as the running size exceeds it).
fn append_chunk(buffer: &mut Vec<u8>, chunk: &[u8], limit: usize) -> SpeechResult<()> {
    if buffer.len() + chunk.len() > limit {
        return Err(SpeechProviderError::message(
            "The speech response is too large.",
        ));
    }
    buffer.extend_from_slice(chunk);
    Ok(())
}

fn take_chars(text: &str, limit: usize) -> String {
    text.chars().take(limit).collect()
}

fn is_json_content_type(response: &reqwest::Response) -> bool {
    let Some(value) = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let media = value.split(';').next().unwrap_or("").trim().to_lowercase();
    let Some((media_type, subtype)) = media.split_once('/') else {
        return false;
    };
    let _ = media_type;
    if subtype == "json" {
        return true;
    }
    // `[\w.-]+\+json`
    match subtype.strip_suffix("+json") {
        Some(prefix) => {
            !prefix.is_empty()
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        }
        None => false,
    }
}

/// Buffered error-body read + `service_error` construction (upstream
/// `modelServiceError`, `src/providers/model-error.ts:34-90`): only a
/// JSON error body contributes detail, read at most 16,384 bytes;
/// anything else falls back to the status text.
async fn model_service_error(
    response: &mut reqwest::Response,
    service: &str,
    secrets: &[&str],
    token: &CancellationToken,
) -> ServiceErrorInfo {
    let status = response.status().as_u16();
    let status_text = response
        .status()
        .canonical_reason()
        .unwrap_or_default()
        .to_string();
    let body = if is_json_content_type(response) {
        let mut collected: Vec<u8> = Vec::new();
        loop {
            let chunk = tokio::select! {
                biased;
                _ = token.cancelled() => None,
                next = response.chunk() => next.unwrap_or_default(),
            };
            match chunk {
                Some(chunk) => {
                    if collected.len() + chunk.len() > ERROR_BODY_LIMIT {
                        break;
                    }
                    collected.extend_from_slice(&chunk);
                }
                None => break,
            }
        }
        serde_json::from_slice::<Value>(&collected).ok()
    } else {
        None
    };
    service_error(
        service,
        status,
        &status_text,
        body.as_ref(),
        secrets,
        DETAIL_FIELDS,
    )
}

/// Port of upstream `readSpeechResponse` (`src/providers/speech.ts`):
/// non-OK responses map through the exact §7 wording into a typed
/// `Provider` error; OK responses are buffered whole under `limit`,
/// oversize surfacing as the plain too-large message. The caller's
/// token races every read.
pub(crate) async fn read_speech_response(
    mut response: reqwest::Response,
    limit: usize,
    provider: &str,
    secrets: &[&str],
    token: &CancellationToken,
) -> SpeechResult<Vec<u8>> {
    let status = response.status();
    if !status.is_success() {
        let code = status.as_u16();
        if code == 401 || code == 403 {
            // Body is dropped unread, as upstream cancels it.
            return Err(SpeechProviderError::provider(if code == 401 {
                format!("{provider} needs to be reconnected. Open {VOICE_SETTINGS_PAGE}.")
            } else {
                format!(
                    "{provider} did not allow this audio request. \
                     Check the connection’s speech permissions."
                )
            }));
        }
        let failure = model_service_error(&mut response, provider, secrets, token).await;
        return Err(SpeechProviderError::provider(match code {
            429 => match &failure.reason {
                Some(reason) => format!(
                    "{provider} rate-limited this request: {}",
                    shorten(reason, 300)
                ),
                None => format!("{provider} rate-limited this request."),
            },
            402 => format!("{} Check its credits.", failure.message),
            _ => failure.message.clone(),
        }));
    }
    let mut buffer: Vec<u8> = Vec::new();
    loop {
        let chunk = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(SpeechProviderError::Cancelled),
            next = response.chunk() => next.map_err(|error| network_error(error, token, secrets))?,
        };
        match chunk {
            Some(chunk) => append_chunk(&mut buffer, &chunk, limit)?,
            None => return Ok(buffer),
        }
    }
}

/// `Content-Type` before any `;` parameter, trimmed (upstream
/// `headers.get('content-type')?.split(';')[0].trim()`).
fn content_type_is(response: &reqwest::Response, expected: &str) -> bool {
    response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(';').next().unwrap_or("").trim() == expected)
        .unwrap_or(false)
}

fn file_part(audio: &SpeechAudioInput) -> SpeechResult<reqwest::multipart::Part> {
    reqwest::multipart::Part::bytes(audio.bytes.clone())
        .file_name(audio.name.clone())
        .mime_str(&audio.mime_type)
        .map_err(|error| SpeechProviderError::message(error.to_string()))
}

/// The `measured` wrapper core: builds the starting usage event,
/// times the operation, and reports exactly once — `cancelled`
/// whenever the caller token fired, else the outcome. Vendor error
/// re-wrapping stays at the call sites (it differs per vendor).
struct UsageTimer {
    event: SpeechUsageEvent,
    started: Instant,
    token: CancellationToken,
    report: Option<SpeechUsageReporter>,
}

impl UsageTimer {
    fn new(
        provider: &str,
        operation: SpeechUsageOperation,
        model: String,
        token: CancellationToken,
        report: Option<SpeechUsageReporter>,
    ) -> Self {
        Self {
            event: SpeechUsageEvent::new(
                uuid::Uuid::new_v4().to_string(),
                provider,
                operation,
                model,
            ),
            started: Instant::now(),
            token,
            report,
        }
    }

    fn finish(self, succeeded: bool) {
        let Self {
            mut event,
            started,
            token,
            report,
        } = self;
        if token.is_cancelled() {
            event.status = SpeechUsageStatus::Cancelled;
        } else if succeeded {
            event.status = SpeechUsageStatus::Succeeded;
        }
        event.duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(report) = report {
            report(event);
        }
    }
}

/// ElevenLabs/OpenRouter-TTS error mapping (upstream `measured`
/// catch): cancellation wins, typed provider errors pass through,
/// everything else becomes the vendor's plain failure message.
fn wrap_failure(
    error: SpeechProviderError,
    token: &CancellationToken,
    fallback: &str,
) -> SpeechProviderError {
    if token.is_cancelled() {
        return SpeechProviderError::Cancelled;
    }
    match error {
        SpeechProviderError::Provider { .. } | SpeechProviderError::Cancelled => error,
        _ => SpeechProviderError::message(fallback.to_string()),
    }
}

fn finite_nonnegative(usage: Option<&Value>, field: &str) -> Option<f64> {
    usage?
        .get(field)
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite() && *value >= 0.0)
}

// ---------------------------------------------------------------------
// OpenAI (upstream `src/providers/openai/speech.ts`)
// ---------------------------------------------------------------------

/// OpenAI credential snapshot (upstream `SpeechConnection`,
/// `speech.ts:11`): key plus optional data-residency region.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiConnection {
    pub key: String,
    pub region: Option<String>,
}

impl OpenAiConnection {
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            region: None,
        }
    }
}

/// OpenAI region ids (upstream `openAIRegions`, `shared/models.ts:53-65`;
/// mirrors the server list in `models.rs`). A region outside this list
/// is never interpolated into a hostname.
const OPENAI_REGIONS: &[&str] = &[
    "global", "eu", "us", "au", "ca", "in", "jp", "sg", "kr", "ae", "gb",
];

const OPENAI_TTS1_VOICES: &[&str] = &[
    "openai:alloy",
    "openai:ash",
    "openai:coral",
    "openai:echo",
    "openai:fable",
    "openai:onyx",
    "openai:nova",
    "openai:sage",
    "openai:shimmer",
];

fn openai_voices_for_model(speech_model: &str) -> Vec<SpeechVoice> {
    let restrict = speech_model == "tts-1" || speech_model == "tts-1-hd";
    SPEECH_VOICES
        .iter()
        .filter(|voice| matches!(voice.engine, SpeechVoiceEngine::OpenAI))
        .filter(|voice| !restrict || OPENAI_TTS1_VOICES.contains(&voice.id.as_str()))
        .cloned()
        .collect()
}

/// Hand-checked equivalent of `/^gpt-4o-mini-transcribe(-\d{4}-\d{2}-\d{2})?$/`.
fn is_gpt4o_mini_transcribe(model: &str) -> bool {
    let Some(suffix) = model.strip_prefix("gpt-4o-mini-transcribe") else {
        return false;
    };
    if suffix.is_empty() {
        return true;
    }
    let Some(date) = suffix.strip_prefix('-') else {
        return false;
    };
    let bytes = date.as_bytes();
    bytes.len() == 10
        && bytes.iter().enumerate().all(|(index, byte)| match index {
            4 | 7 => *byte == b'-',
            _ => byte.is_ascii_digit(),
        })
}

/// OpenAI STT usage pricing (upstream `speech.ts:118-150`), verbatim:
/// duration billing for `gpt-transcribe`/`whisper-1`, token billing
/// for the gpt-4o transcribe family. Returns
/// `(cost, pricing, input_tokens, output_tokens)`.
fn openai_transcription_usage(
    model: &str,
    usage: Option<&Value>,
) -> (Option<f64>, SpeechUsagePricing, Option<u64>, Option<u64>) {
    let usage_type = usage.and_then(|u| u.get("type")).and_then(Value::as_str);
    if usage_type == Some("duration") {
        if let Some(seconds) = finite_nonnegative(usage, "seconds")
            && (model == "gpt-transcribe" || model == "whisper-1")
        {
            let rate = if model == "gpt-transcribe" {
                0.0045
            } else {
                0.006
            };
            return (
                Some(seconds / 60.0 * rate),
                SpeechUsagePricing::SdkEstimate,
                None,
                None,
            );
        }
        return (None, SpeechUsagePricing::Unavailable, None, None);
    }
    if usage_type == Some("tokens") {
        let (Some(input), Some(output)) = (
            finite_nonnegative(usage, "input_tokens"),
            finite_nonnegative(usage, "output_tokens"),
        ) else {
            return (None, SpeechUsagePricing::Unavailable, None, None);
        };
        let details = usage.and_then(|u| u.get("input_token_details"));
        let audio = finite_nonnegative(details, "audio_tokens");
        let text = finite_nonnegative(details, "text_tokens");
        let mini = is_gpt4o_mini_transcribe(model);
        let priced = (mini || model == "gpt-4o-transcribe" || model == "gpt-4o-transcribe-diarize")
            && audio.is_some()
            && text.is_some();
        let cost = if priced {
            Some(
                (audio.unwrap() * if mini { 3.0 } else { 6.0 }
                    + text.unwrap() * if mini { 1.25 } else { 2.5 }
                    + output * if mini { 5.0 } else { 10.0 })
                    / 1e6,
            )
        } else {
            None
        };
        return (
            cost,
            if cost.is_some() {
                SpeechUsagePricing::SdkEstimate
            } else {
                SpeechUsagePricing::Unavailable
            },
            Some(input as u64),
            Some(output as u64),
        );
    }
    (None, SpeechUsagePricing::Unavailable, None, None)
}

/// OpenAI speech provider (`id() == "openai"`). Construction mirrors
/// upstream `createOpenAISpeechProvider` options (`speech.ts:13-20`),
/// with synchronous snapshot-backed credential access (plan §9.1).
pub struct OpenAiSpeechProvider {
    connection: Arc<dyn Fn() -> Option<OpenAiConnection> + Send + Sync>,
    configured_predicate: Arc<dyn Fn() -> bool + Send + Sync>,
    speech_model: String,
    transcription_model: String,
    default_voice: String,
    voices: Vec<SpeechVoice>,
    http: reqwest::Client,
    base_url_override: Option<String>,
}

impl OpenAiSpeechProvider {
    pub fn new(
        connection: Arc<dyn Fn() -> Option<OpenAiConnection> + Send + Sync>,
        configured: Arc<dyn Fn() -> bool + Send + Sync>,
        speech_model: Option<String>,
        transcription_model: Option<String>,
        voice: Option<String>,
    ) -> Self {
        let speech_model = speech_model
            .filter(|model| !model.is_empty())
            .unwrap_or_else(|| "gpt-4o-mini-tts".to_string());
        let voices = openai_voices_for_model(&speech_model);
        let default_voice = format!(
            "openai:{}",
            voice
                .filter(|voice| !voice.is_empty())
                .unwrap_or_else(|| "coral".to_string())
        );
        Self {
            connection,
            configured_predicate: configured,
            transcription_model: transcription_model
                .filter(|model| !model.is_empty())
                .unwrap_or_else(|| "gpt-transcribe".to_string()),
            speech_model,
            default_voice,
            voices,
            http: default_http_client(),
            base_url_override: None,
        }
    }

    /// Inject a prebuilt client (ChatClient `with_http_client` pattern).
    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Override the API base URL (telegram `with_api_url` pattern);
    /// used by stub-server tests in place of region resolution.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url_override = Some(base_url.into().trim_end_matches('/').to_string());
        self
    }

    fn connection(&self) -> SpeechResult<(String, String)> {
        let connection = (self.connection)().filter(|connection| !connection.key.is_empty());
        let Some(connection) = connection else {
            return Err(SpeechProviderError::not_configured(
                "Speech is not configured.",
            ));
        };
        if let Some(base) = &self.base_url_override {
            return Ok((connection.key, base.clone()));
        }
        let base = match connection.region.as_deref() {
            None | Some("global") => "https://api.openai.com/v1".to_string(),
            Some(region) if OPENAI_REGIONS.contains(&region) => {
                format!("https://{region}.api.openai.com/v1")
            }
            Some(_) => {
                return Err(SpeechProviderError::message("Choose an OpenAI API region."));
            }
        };
        Ok((connection.key, base))
    }

    /// Upstream `openAIRequestError`: generic service wording, never
    /// the buffered reader's reconnect phrasing (plan E1).
    async fn request_error(
        response: &mut reqwest::Response,
        key: &str,
        token: &CancellationToken,
    ) -> SpeechProviderError {
        let failure = model_service_error(response, "OpenAI API request", &[key], token).await;
        SpeechProviderError::provider(failure.message)
    }
}

#[async_trait]
impl SpeechProvider for OpenAiSpeechProvider {
    fn id(&self) -> &str {
        "openai"
    }

    fn configured(&self) -> bool {
        (self.configured_predicate)()
    }

    fn voices(&self) -> Vec<SpeechVoice> {
        self.voices.clone()
    }

    fn default_voice(&self) -> Option<String> {
        Some(self.default_voice.clone())
    }

    async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
    ) -> SpeechResult<String> {
        check_cancelled(&signal)?;
        let model = self.transcription_model.clone();
        let mut timer = UsageTimer::new(
            "openai",
            SpeechUsageOperation::Transcribe,
            model.clone(),
            signal.clone(),
            report,
        );
        let result: SpeechResult<String> = async {
            let mut form = reqwest::multipart::Form::new()
                .text("model", model.clone())
                .text("response_format", "json");
            if model == "gpt-transcribe" || model == "gpt-4o-transcribe-diarize" {
                form = form.text("chunking_strategy", "auto");
            }
            let form = form.part("file", file_part(&audio)?);
            let (key, base) = self.connection()?;
            let request = self
                .http
                .post(format!("{base}/audio/transcriptions"))
                .timeout(STT_TIMEOUT)
                .header(reqwest::header::AUTHORIZATION, format!("Bearer {key}"))
                .multipart(form);
            let mut response = send_request(request, &signal, &[&key]).await?;
            if !response.status().is_success() {
                return Err(Self::request_error(&mut response, &key, &signal).await);
            }
            let bytes =
                read_speech_response(response, STT_RESPONSE_LIMIT, "OpenAI", &[], &signal).await?;
            let parsed: Value = serde_json::from_slice(&bytes)
                .map_err(|error| SpeechProviderError::message(error.to_string()))?;
            let (cost, pricing, input_tokens, output_tokens) =
                openai_transcription_usage(model.as_str(), parsed.get("usage"));
            timer.event.cost_usd = cost;
            timer.event.pricing = pricing;
            timer.event.input_tokens = input_tokens;
            timer.event.output_tokens = output_tokens;
            match parsed.get("text").and_then(Value::as_str) {
                Some(text) => Ok(text.to_string()),
                None => Err(SpeechProviderError::message("Voice transcription failed.")),
            }
        }
        .await;
        let succeeded = result.is_ok();
        timer.finish(succeeded);
        result
    }

    async fn synthesize(
        &self,
        text: &str,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio> {
        check_cancelled(&signal)?;
        let selected_id = options
            .voice
            .clone()
            .unwrap_or_else(|| self.default_voice.clone());
        let Some(selected) = self.voices.iter().find(|voice| voice.id == selected_id) else {
            return Err(SpeechProviderError::not_configured(
                "That voice is unavailable.",
            ));
        };
        let wire_voice = selected
            .id
            .split(':')
            .nth(1)
            .unwrap_or(selected.id.as_str())
            .to_string();
        let model = self.speech_model.clone();
        let mut timer = UsageTimer::new(
            "openai",
            SpeechUsageOperation::Synthesize,
            model.clone(),
            signal.clone(),
            report,
        );
        let result: SpeechResult<GeneratedAudio> = async {
            let (key, base) = self.connection()?;
            check_cancelled(&signal)?;
            let body = serde_json::json!({
                "model": model.as_str(),
                "input": text,
                "voice": wire_voice.as_str(),
                "response_format": "opus",
            });
            let request = self
                .http
                .post(format!("{base}/audio/speech"))
                .timeout(OPENAI_TTS_TIMEOUT)
                .header(reqwest::header::AUTHORIZATION, format!("Bearer {key}"))
                .json(&body);
            let mut response = send_request(request, &signal, &[&key]).await?;
            if !response.status().is_success() {
                return Err(Self::request_error(&mut response, &key, &signal).await);
            }
            // No Content-Type validation for OpenAI TTS (upstream).
            let bytes =
                read_speech_response(response, TTS_RESPONSE_LIMIT, "OpenAI", &[], &signal).await?;
            if model == "tts-1" || model == "tts-1-hd" {
                let chars = text.chars().count() as f64;
                timer.event.cost_usd =
                    Some(chars * if model == "tts-1" { 15.0 } else { 30.0 } / 1e6);
                timer.event.pricing = SpeechUsagePricing::SdkEstimate;
            }
            check_cancelled(&signal)?;
            Ok(GeneratedAudio {
                bytes,
                mime_type: "audio/ogg".to_string(),
                file_name: "reply.ogg".to_string(),
            })
        }
        .await;
        let succeeded = result.is_ok();
        timer.finish(succeeded);
        result
    }
}

// ---------------------------------------------------------------------
// ElevenLabs direct (upstream `src/providers/elevenlabs/speech.ts`)
// ---------------------------------------------------------------------

const ELEVENLABS_VOICES_TTL: Duration = Duration::from_secs(300);

#[derive(Default)]
struct ElevenLabsCache {
    voices: Vec<SpeechVoice>,
    catalog_key: Option<String>,
    loaded_at: Option<Instant>,
    load_generation: u64,
    catalog_generation: u64,
}

/// `^[A-Za-z0-9_-]{1,64}$`, hand-checked (no regex dependency).
fn valid_elevenlabs_voice_id(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

/// Upstream description derivation (`speech.ts:67-76`): trimmed
/// description, else `descriptive · accent` labels, else
/// `"Multilingual"`; slices are 240 chars (Rust char count; upstream
/// slices UTF-16 code units — plan V-truncate-1).
fn elevenlabs_description(
    description: Option<&str>,
    labels: Option<&Map<String, Value>>,
) -> String {
    let trimmed = description.unwrap_or("").trim();
    if !trimmed.is_empty() {
        return take_chars(trimmed, 240);
    }
    let parts: Vec<&str> = ["descriptive", "accent"]
        .iter()
        .filter_map(|key| {
            labels
                .and_then(|labels| labels.get(*key))
                .and_then(Value::as_str)
        })
        .filter(|part| !part.is_empty())
        .collect();
    let joined = parts.join(" · ");
    if joined.is_empty() {
        "Multilingual".to_string()
    } else {
        take_chars(&joined, 240)
    }
}

/// Per-voice page schema (`speech.ts:12-17`): invalid entries are
/// skipped by the caller, never fatal.
fn parse_elevenlabs_voice(entry: &Value) -> Option<SpeechVoice> {
    let object = entry.as_object()?;
    let voice_id = object.get("voice_id")?.as_str()?;
    if !valid_elevenlabs_voice_id(voice_id) {
        return None;
    }
    let name = object.get("name")?.as_str()?.trim();
    if name.is_empty() || name.chars().count() > 120 {
        return None;
    }
    let description = match object.get("description") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let text = value.as_str()?;
            if text.chars().count() > 4000 {
                return None;
            }
            Some(text)
        }
    };
    let labels = match object.get("labels") {
        None | Some(Value::Null) => None,
        Some(value) => {
            let map = value.as_object()?;
            for label in map.values() {
                let text = label.as_str()?;
                if text.chars().count() > 500 {
                    return None;
                }
            }
            Some(map)
        }
    };
    Some(SpeechVoice {
        id: format!("elevenlabs-direct:{voice_id}"),
        name: name.to_string(),
        description: elevenlabs_description(description, labels),
        engine: SpeechVoiceEngine::ElevenLabs,
        language: None,
        source: SpeechVoiceSource::ElevenLabs,
    })
}

/// ElevenLabs direct speech provider (`id() == "elevenlabs"`). Auth
/// is the `xi-api-key` header on every call, never Bearer.
pub struct ElevenLabsSpeechProvider {
    api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    configured_predicate: Arc<dyn Fn() -> bool + Send + Sync>,
    http: reqwest::Client,
    base_url: String,
    cache: Mutex<ElevenLabsCache>,
}

impl ElevenLabsSpeechProvider {
    /// Mirrors upstream `createElevenLabsSpeechProvider` options
    /// (`speech.ts:99-103`).
    pub fn new(
        api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        configured: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        Self {
            api_key,
            configured_predicate: configured,
            http: default_http_client(),
            base_url: "https://api.elevenlabs.io".to_string(),
            cache: Mutex::new(ElevenLabsCache::default()),
        }
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Override the API base URL (stub-server tests).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    fn lock_cache(&self) -> MutexGuard<'_, ElevenLabsCache> {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Upstream `key()` (`speech.ts:119-129`): fetch per call; a
    /// missing key clears the cached catalog.
    fn fetch_key(&self, token: &CancellationToken) -> SpeechResult<String> {
        check_cancelled(token)?;
        let value = (self.api_key)().filter(|key| !key.is_empty());
        check_cancelled(token)?;
        match value {
            Some(key) => Ok(key),
            None => {
                let mut cache = self.lock_cache();
                cache.voices.clear();
                cache.catalog_key = None;
                Err(SpeechProviderError::not_configured(
                    "ElevenLabs is not connected.",
                ))
            }
        }
    }

    /// Upstream `refresh()` (`speech.ts:130-148`): reload when forced,
    /// on key change, or after the 300 s TTL; generation counters stop
    /// a stale concurrent load from overwriting a newer catalog.
    async fn refresh(&self, token: &CancellationToken, force: bool) -> SpeechResult<String> {
        let value = self.fetch_key(token)?;
        let generation = {
            let mut cache = self.lock_cache();
            let stale = cache
                .loaded_at
                .map(|loaded_at| loaded_at.elapsed() > ELEVENLABS_VOICES_TTL)
                .unwrap_or(true);
            if force || cache.catalog_key.as_deref() != Some(value.as_str()) || stale {
                cache.load_generation += 1;
                let generation = cache.load_generation;
                if cache.catalog_key.as_deref() != Some(value.as_str()) {
                    cache.voices.clear();
                    cache.catalog_key = None;
                }
                Some(generation)
            } else {
                None
            }
        };
        if let Some(generation) = generation {
            let loaded = self.read_voices(&value, token).await?;
            if self.fetch_key(token)? != value {
                return Err(SpeechProviderError::message(
                    "The ElevenLabs connection changed.",
                ));
            }
            let mut cache = self.lock_cache();
            if cache.catalog_key.as_deref() != Some(value.as_str())
                || generation > cache.catalog_generation
            {
                cache.voices = loaded;
                cache.catalog_key = Some(value.clone());
                cache.catalog_generation = generation;
                cache.loaded_at = Some(Instant::now());
            }
        }
        Ok(value)
    }

    /// Outer voice-catalog error mapping (`speech.ts:88-96`):
    /// cancellation wins, typed provider errors keep their message,
    /// everything else becomes the generic connection message. The
    /// typed connection errors are carried as `Provider` here — the
    /// server needs only message + 400 (plan §6.3).
    async fn read_voices(
        &self,
        key: &str,
        token: &CancellationToken,
    ) -> SpeechResult<Vec<SpeechVoice>> {
        match self.read_voices_inner(key, token).await {
            Ok(voices) => Ok(voices),
            Err(error) => {
                if token.is_cancelled() {
                    Err(SpeechProviderError::Cancelled)
                } else if error.is_provider() {
                    Err(error)
                } else {
                    Err(SpeechProviderError::provider(
                        "ElevenLabs voices could not be loaded. Try again.",
                    ))
                }
            }
        }
    }

    async fn read_voices_inner(
        &self,
        key: &str,
        token: &CancellationToken,
    ) -> SpeechResult<Vec<SpeechVoice>> {
        let deadline = Instant::now() + VOICES_TIMEOUT;
        let mut voices: Vec<SpeechVoice> = Vec::new();
        let mut positions: HashMap<String, usize> = HashMap::new();
        let mut seen_tokens: HashSet<String> = HashSet::new();
        let mut next: Option<String> = None;
        for page in 0..10 {
            check_cancelled(token)?;
            let remaining = deadline.checked_duration_since(Instant::now());
            let Some(remaining) = remaining.filter(|d| !d.is_zero()) else {
                return Err(SpeechProviderError::message("Invalid voice pagination."));
            };
            let mut url = url::Url::parse(&format!("{}/v2/voices", self.base_url))
                .map_err(|error| SpeechProviderError::message(error.to_string()))?;
            url.query_pairs_mut()
                .append_pair("page_size", "100")
                .append_pair("include_total_count", "false");
            if let Some(token_value) = &next {
                url.query_pairs_mut()
                    .append_pair("next_page_token", token_value);
            }
            let request = self
                .http
                .get(url)
                .timeout(remaining)
                .header("xi-api-key", key);
            let response = send_request(request, token, &[key]).await?;
            let status = response.status().as_u16();
            if status == 401 || status == 403 {
                return Err(SpeechProviderError::provider(if status == 401 {
                    "ElevenLabs didn’t accept this API key. Check it and try again."
                } else {
                    "Give this ElevenLabs API key Voices read access, then try again."
                }));
            }
            let bytes =
                read_speech_response(response, VOICES_PAGE_LIMIT, "ElevenLabs", &[key], token)
                    .await?;
            let parsed: Value = serde_json::from_slice(&bytes)
                .map_err(|error| SpeechProviderError::message(error.to_string()))?;
            let page_object = parsed
                .as_object()
                .ok_or_else(|| SpeechProviderError::message("Invalid ElevenLabs voices page."))?;
            let entries = page_object
                .get("voices")
                .and_then(Value::as_array)
                .ok_or_else(|| SpeechProviderError::message("Invalid ElevenLabs voices page."))?;
            let max_entries = if page == 0 { 500 } else { 100 };
            let has_more = page_object
                .get("has_more")
                .and_then(Value::as_bool)
                .ok_or_else(|| SpeechProviderError::message("Invalid ElevenLabs voices page."))?;
            let next_page_token = match page_object.get("next_page_token") {
                None | Some(Value::Null) => None,
                Some(value) => {
                    let text = value.as_str().ok_or_else(|| {
                        SpeechProviderError::message("Invalid ElevenLabs voices page.")
                    })?;
                    if text.is_empty() || text.chars().count() > 2048 {
                        return Err(SpeechProviderError::message(
                            "Invalid ElevenLabs voices page.",
                        ));
                    }
                    Some(text.to_string())
                }
            };
            if entries.len() > max_entries {
                return Err(SpeechProviderError::message(
                    "Invalid ElevenLabs voices page.",
                ));
            }
            for entry in entries {
                if let Some(voice) = parse_elevenlabs_voice(entry) {
                    match positions.get(&voice.id) {
                        Some(&index) => voices[index] = voice,
                        None => {
                            positions.insert(voice.id.clone(), voices.len());
                            voices.push(voice);
                        }
                    }
                }
            }
            if !has_more {
                if voices.is_empty() {
                    return Err(SpeechProviderError::provider(
                        "Add a voice in ElevenLabs, then try again.",
                    ));
                }
                return Ok(voices);
            }
            match next_page_token {
                None => break,
                Some(token_value) if seen_tokens.contains(&token_value) => break,
                Some(token_value) => {
                    seen_tokens.insert(token_value.clone());
                    next = Some(token_value);
                }
            }
        }
        Err(SpeechProviderError::message("Invalid voice pagination."))
    }

    /// Upstream `checkResponse` (`speech.ts:110-118`) for TTS/STT.
    fn check_response(status: u16, operation: SpeechUsageOperation) -> SpeechResult<()> {
        if status != 401 && status != 403 {
            return Ok(());
        }
        Err(SpeechProviderError::provider(if status == 401 {
            format!(
                "ElevenLabs did not accept this API key. \
                 Reconnect ElevenLabs in {VOICE_SETTINGS_PAGE}."
            )
        } else {
            let permission = match operation {
                SpeechUsageOperation::Synthesize => "Text to speech",
                SpeechUsageOperation::Transcribe => "Speech to text",
            };
            format!("Give this ElevenLabs API key {permission} permission, then try again.")
        }))
    }
}

#[async_trait]
impl SpeechProvider for ElevenLabsSpeechProvider {
    fn id(&self) -> &str {
        "elevenlabs"
    }

    fn configured(&self) -> bool {
        (self.configured_predicate)()
    }

    fn voices(&self) -> Vec<SpeechVoice> {
        if !self.configured() {
            return Vec::new();
        }
        self.lock_cache().voices.clone()
    }

    fn default_voice(&self) -> Option<String> {
        if !self.configured() {
            return None;
        }
        self.lock_cache()
            .voices
            .first()
            .map(|voice| voice.id.clone())
    }

    async fn refresh_voices(&self, signal: CancellationToken, force: bool) -> SpeechResult<()> {
        if self.configured() {
            self.refresh(&signal, force).await?;
        } else {
            let mut cache = self.lock_cache();
            cache.voices.clear();
            cache.catalog_key = None;
        }
        Ok(())
    }

    async fn synthesize(
        &self,
        text: &str,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio> {
        // Refresh/catalog/key checks happen before the measured
        // wrapper upstream, so their errors are not re-wrapped.
        let authorization = self.refresh(&signal, false).await?;
        let catalog = self.lock_cache().voices.clone();
        let selected_id = options
            .voice
            .clone()
            .or_else(|| catalog.first().map(|voice| voice.id.clone()));
        let Some(selected_id) =
            selected_id.filter(|id| catalog.iter().any(|voice| &voice.id == id))
        else {
            return Err(SpeechProviderError::not_configured(
                "That voice is unavailable.",
            ));
        };
        let voice_id = selected_id
            .strip_prefix("elevenlabs-direct:")
            .unwrap_or(selected_id.as_str())
            .to_string();
        if self.fetch_key(&signal)? != authorization {
            return Err(SpeechProviderError::message(
                "The ElevenLabs connection changed.",
            ));
        }
        let timer = UsageTimer::new(
            "elevenlabs",
            SpeechUsageOperation::Synthesize,
            "eleven_v4".to_string(),
            signal.clone(),
            report,
        );
        let result: SpeechResult<GeneratedAudio> = async {
            let body = serde_json::json!({ "text": text, "model_id": "eleven_v4" });
            let request = self
                .http
                .post(format!(
                    "{}/v1/text-to-speech/{voice_id}?output_format=mp3_44100_128",
                    self.base_url
                ))
                .timeout(TTS_TIMEOUT)
                .header("xi-api-key", &authorization)
                .json(&body);
            let response = send_request(request, &signal, &[&authorization]).await?;
            Self::check_response(response.status().as_u16(), SpeechUsageOperation::Synthesize)?;
            if response.status().is_success() && !content_type_is(&response, "audio/mpeg") {
                return Err(SpeechProviderError::message("Invalid audio response."));
            }
            let bytes = read_speech_response(
                response,
                TTS_RESPONSE_LIMIT,
                "ElevenLabs",
                &[&authorization],
                &signal,
            )
            .await?;
            if bytes.is_empty() {
                return Err(SpeechProviderError::message("Invalid audio response."));
            }
            Ok(GeneratedAudio {
                bytes,
                mime_type: "audio/mpeg".to_string(),
                file_name: "reply.mp3".to_string(),
            })
        }
        .await;
        let result = match result {
            Ok(_audio) if signal.is_cancelled() => Err(SpeechProviderError::Cancelled),
            other => other,
        };
        let succeeded = result.is_ok();
        let result =
            result.map_err(|error| wrap_failure(error, &signal, "Speech generation failed."));
        timer.finish(succeeded);
        result
    }

    async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
    ) -> SpeechResult<String> {
        let authorization = self.fetch_key(&signal)?;
        let timer = UsageTimer::new(
            "elevenlabs",
            SpeechUsageOperation::Transcribe,
            "scribe_v2".to_string(),
            signal.clone(),
            report,
        );
        let result: SpeechResult<String> = async {
            let form = reqwest::multipart::Form::new()
                .text("model_id", "scribe_v2")
                .text("tag_audio_events", "false")
                .text("diarize", "false")
                .text("timestamps_granularity", "none")
                .part("file", file_part(&audio)?);
            let request = self
                .http
                .post(format!("{}/v1/speech-to-text", self.base_url))
                .timeout(STT_TIMEOUT)
                .header("xi-api-key", &authorization)
                .multipart(form);
            let response = send_request(request, &signal, &[&authorization]).await?;
            Self::check_response(response.status().as_u16(), SpeechUsageOperation::Transcribe)?;
            let bytes = read_speech_response(
                response,
                STT_RESPONSE_LIMIT,
                "ElevenLabs",
                &[&authorization],
                &signal,
            )
            .await?;
            let parsed: Value = serde_json::from_slice(&bytes)
                .map_err(|error| SpeechProviderError::message(error.to_string()))?;
            let text = parsed
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| SpeechProviderError::message("Invalid ElevenLabs transcription."))?;
            // Schema cap: text ≤100,000 chars (upstream Zod `.max` on
            // JS string length; Rust counts chars — plan V-truncate-1).
            if text.chars().count() > 100_000 {
                return Err(SpeechProviderError::message(
                    "Invalid ElevenLabs transcription.",
                ));
            }
            Ok(text.to_string())
        }
        .await;
        let result = match result {
            Ok(_text) if signal.is_cancelled() => Err(SpeechProviderError::Cancelled),
            other => other,
        };
        let succeeded = result.is_ok();
        let result =
            result.map_err(|error| wrap_failure(error, &signal, "Voice transcription failed."));
        timer.finish(succeeded);
        result
    }
}

// ---------------------------------------------------------------------
// OpenRouter (upstream `src/providers/openrouter/speech.ts`)
// ---------------------------------------------------------------------

fn openrouter_voices() -> Vec<SpeechVoice> {
    SPEECH_VOICES
        .iter()
        .filter(|voice| {
            matches!(voice.engine, SpeechVoiceEngine::ElevenLabs)
                || matches!(voice.engine, SpeechVoiceEngine::Kokoro)
        })
        .cloned()
        .collect()
}

/// OpenRouter TTS model/voice resolution (upstream `speech.ts:26-41`):
/// a selected voice pins the model by engine; otherwise the configured
/// speech model (or the ElevenLabs default) and the configured/default
/// wire voice apply.
fn openrouter_tts_resolution(
    voices: &[SpeechVoice],
    requested: Option<&str>,
    configured_model: Option<&str>,
    configured_voice: Option<&str>,
) -> SpeechResult<(String, String)> {
    let selected = requested.and_then(|id| voices.iter().find(|voice| voice.id == id));
    if requested.is_some() && selected.is_none() {
        return Err(SpeechProviderError::not_configured(
            "That voice is unavailable.",
        ));
    }
    let model = match selected {
        Some(voice) if matches!(voice.engine, SpeechVoiceEngine::Kokoro) => {
            "hexgrad/kokoro-82m".to_string()
        }
        Some(_) => "elevenlabs/eleven-v4-turbo".to_string(),
        None => configured_model
            .filter(|model| !model.is_empty())
            .unwrap_or("elevenlabs/eleven-v4-turbo")
            .to_string(),
    };
    let wire_voice = match selected {
        Some(voice) => voice
            .id
            .split(':')
            .nth(1)
            .unwrap_or(voice.id.as_str())
            .to_string(),
        None => match configured_voice {
            Some(voice) => voice.to_string(),
            None => {
                if model == "hexgrad/kokoro-82m" {
                    "af_heart".to_string()
                } else {
                    "sarah".to_string()
                }
            }
        },
    };
    Ok((model, wire_voice))
}

/// OpenRouter TTS provider (`id() == "openrouter"`, no transcribe).
pub struct OpenRouterSpeechProvider {
    api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    configured_predicate: Arc<dyn Fn() -> bool + Send + Sync>,
    speech_model: Option<String>,
    voice: Option<String>,
    voices: Vec<SpeechVoice>,
    http: reqwest::Client,
    base_url: String,
}

impl OpenRouterSpeechProvider {
    /// Mirrors upstream `createOpenRouterSpeechProvider` options
    /// (`speech.ts:8-14`); composition passes only credential access,
    /// with model/voice overridable via the setters below.
    pub fn new(
        api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        configured: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Self {
        Self {
            api_key,
            configured_predicate: configured,
            speech_model: None,
            voice: None,
            voices: openrouter_voices(),
            http: default_http_client(),
            base_url: "https://openrouter.ai/api/v1".to_string(),
        }
    }

    pub fn with_speech_model(mut self, speech_model: Option<String>) -> Self {
        self.speech_model = speech_model;
        self
    }

    pub fn with_voice(mut self, voice: Option<String>) -> Self {
        self.voice = voice;
        self
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Override the API base URL (stub-server tests).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }
}

#[async_trait]
impl SpeechProvider for OpenRouterSpeechProvider {
    fn id(&self) -> &str {
        "openrouter"
    }

    fn configured(&self) -> bool {
        (self.configured_predicate)()
    }

    fn voices(&self) -> Vec<SpeechVoice> {
        self.voices.clone()
    }

    fn default_voice(&self) -> Option<String> {
        let kokoro = self.speech_model.as_deref() == Some("hexgrad/kokoro-82m");
        let prefix = if kokoro { "kokoro" } else { "elevenlabs" };
        let voice = self
            .voice
            .clone()
            .unwrap_or_else(|| if kokoro { "af_heart" } else { "sarah" }.to_string());
        Some(format!("{prefix}:{voice}"))
    }

    async fn synthesize(
        &self,
        text: &str,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio> {
        check_cancelled(&signal)?;
        let (model, wire_voice) = openrouter_tts_resolution(
            &self.voices,
            options.voice.as_deref(),
            self.speech_model.as_deref(),
            self.voice.as_deref(),
        )?;
        let key = (self.api_key)().filter(|key| !key.is_empty());
        let Some(key) = key else {
            return Err(SpeechProviderError::not_configured(
                "Speech is not configured.",
            ));
        };
        check_cancelled(&signal)?;
        let timer = UsageTimer::new(
            "openrouter",
            SpeechUsageOperation::Synthesize,
            model.clone(),
            signal.clone(),
            report,
        );
        let result: SpeechResult<GeneratedAudio> = async {
            let body = serde_json::json!({
                "model": model.as_str(),
                "input": text,
                "voice": wire_voice.as_str(),
                "response_format": "mp3",
            });
            let request = self
                .http
                .post(format!("{}/audio/speech", self.base_url))
                .timeout(TTS_TIMEOUT)
                .header(reqwest::header::AUTHORIZATION, format!("Bearer {key}"))
                .json(&body);
            let response = send_request(request, &signal, &[&key]).await?;
            // No non-OK pre-check: the buffered reader maps every
            // status (401/403 get reconnect wording here, unlike OpenAI).
            if response.status().is_success() && !content_type_is(&response, "audio/mpeg") {
                return Err(SpeechProviderError::message("Invalid audio response."));
            }
            let bytes =
                read_speech_response(response, TTS_RESPONSE_LIMIT, "OpenRouter", &[&key], &signal)
                    .await?;
            if bytes.is_empty() {
                return Err(SpeechProviderError::message("Invalid audio response."));
            }
            check_cancelled(&signal)?;
            Ok(GeneratedAudio {
                bytes,
                mime_type: "audio/mpeg".to_string(),
                file_name: "reply.mp3".to_string(),
            })
        }
        .await;
        let result = match result {
            Ok(_audio) if signal.is_cancelled() => Err(SpeechProviderError::Cancelled),
            other => other,
        };
        let succeeded = result.is_ok();
        let result =
            result.map_err(|error| wrap_failure(error, &signal, "Speech generation failed."));
        timer.finish(succeeded);
        result
    }
}

/// Safe non-negative integer token count (upstream
/// `Number.isSafeInteger(x) && x >= 0`).
fn safe_token_count(value: Option<&Value>) -> Option<u64> {
    let number = value.and_then(Value::as_f64)?;
    if number.fract() == 0.0 && (0.0..9_007_199_254_740_992.0).contains(&number) {
        Some(number as u64)
    } else {
        None
    }
}

/// OpenRouter STT-only provider (`id() == "openrouter"`; upstream
/// partial factory `{configured, transcribe}`). `synthesize` is the
/// trait's not-supported default and the router never calls it.
pub struct OpenRouterTranscriptionProvider {
    api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    configured_predicate: Arc<dyn Fn() -> bool + Send + Sync>,
    model: Option<String>,
    http: reqwest::Client,
    base_url: String,
}

impl OpenRouterTranscriptionProvider {
    /// Mirrors upstream `createOpenRouterTranscriptionProvider`
    /// options (`speech.ts:90-95`).
    pub fn new(
        api_key: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        configured: Arc<dyn Fn() -> bool + Send + Sync>,
        model: Option<String>,
    ) -> Self {
        Self {
            api_key,
            configured_predicate: configured,
            model,
            http: default_http_client(),
            base_url: "https://openrouter.ai/api/v1".to_string(),
        }
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    /// Override the API base URL (stub-server tests).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }
}

#[async_trait]
impl SpeechProvider for OpenRouterTranscriptionProvider {
    fn id(&self) -> &str {
        "openrouter"
    }

    fn configured(&self) -> bool {
        (self.configured_predicate)()
    }

    fn transcription_configured(&self) -> bool {
        (self.configured_predicate)()
    }

    async fn synthesize(
        &self,
        _text: &str,
        _signal: CancellationToken,
        _report: Option<SpeechUsageReporter>,
        _options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio> {
        Err(SpeechProviderError::message(
            "Speech synthesis is not supported by this provider.",
        ))
    }

    async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
    ) -> SpeechResult<String> {
        check_cancelled(&signal)?;
        let key = (self.api_key)().filter(|key| !key.is_empty());
        let Some(key) = key else {
            return Err(SpeechProviderError::not_configured(
                "Voice transcription is not configured.",
            ));
        };
        check_cancelled(&signal)?;
        let model = self
            .model
            .clone()
            .filter(|model| !model.is_empty())
            .unwrap_or_else(|| "openai/gpt-transcribe".to_string());
        let mut timer = UsageTimer::new(
            "openrouter",
            SpeechUsageOperation::Transcribe,
            model.clone(),
            signal.clone(),
            report,
        );
        // Finally-only reporting upstream: errors propagate as-is.
        let result: SpeechResult<String> = async {
            let form = reqwest::multipart::Form::new()
                .text("model", model.clone())
                .text("response_format", "json")
                .part("file", file_part(&audio)?);
            let request = self
                .http
                .post(format!("{}/audio/transcriptions", self.base_url))
                .timeout(STT_TIMEOUT)
                .header(reqwest::header::AUTHORIZATION, format!("Bearer {key}"))
                .multipart(form);
            let response = send_request(request, &signal, &[&key]).await?;
            let bytes =
                read_speech_response(response, STT_RESPONSE_LIMIT, "OpenRouter", &[&key], &signal)
                    .await?;
            let parsed: Value = serde_json::from_slice(&bytes)
                .map_err(|error| SpeechProviderError::message(error.to_string()))?;
            let text = parsed
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| SpeechProviderError::message("Voice transcription failed."))?;
            let counts = parsed.get("usage");
            if let Some(cost) = finite_nonnegative(counts, "cost") {
                timer.event.cost_usd = Some(cost);
                timer.event.pricing = SpeechUsagePricing::Reported;
            }
            if let Some(tokens) = counts.and_then(|u| safe_token_count(u.get("input_tokens"))) {
                timer.event.input_tokens = Some(tokens);
            }
            if let Some(tokens) = counts.and_then(|u| safe_token_count(u.get("output_tokens"))) {
                timer.event.output_tokens = Some(tokens);
            }
            check_cancelled(&signal)?;
            Ok(text.to_string())
        }
        .await;
        let succeeded = result.is_ok();
        timer.finish(succeeded);
        result
    }
}

/// Slice 7 local speech seam (upstream `local-speech/index.ts` +
/// `worker.ts`), GAP-2 B1/B2: upstream forks a Node ONNX worker over
/// IPC (`{id, method, …}` ⇄ `{id, type: ready|audio|text|progress|
/// failed}`), which has no Rust equivalent in this workspace. This
/// provider keeps the same contract against an external sidecar
/// binary speaking the JSON-lines adaptation used here: request
/// lines `{id, method: prepare|synthesize|transcribe|decode,
/// transcription?, text?, voice?, bytesBase64?, mimeType?}` on
/// stdin, response lines on stdout until the terminal line for that
/// id. The binary receives the cache dir as its single argv
/// (upstream `fork(workerPath, [cacheDir])`) with cwd = cache dir
/// and an allowlisted environment only (upstream
/// `{PATH, SystemRoot, TMPDIR, TMP, TEMP, LANG}`).
///
/// GAP-2 B2 replaces the former spawn-per-request runner with a
/// persistent-sidecar manager: the child is spawned lazily and
/// reused across jobs (one active job, bounded queue — the 5th
/// concurrent caller fails busy), progress lines drive the
/// `LocalSpeechStatus` state machine, timeout/cancellation kills
/// the child (upstream `stop()` SIGKILL path), a dead child fails
/// queued jobs and respawns for the next caller, and an idle child
/// is recycled after 300 s. `configured()` is cache-ready status
/// (seeded from the sidecar's `ready.json`/`input-ready.json`
/// markers at construction), not binary-exists; the sidecar still
/// owns download + hash verification inside the cache dir
/// (upstream `worker.ts` prepare manifest) and fails closed on a
/// corrupt cache. Policy divergence from the GAP-2 pin: the initial
/// status comes from marker presence only (no file-size/full-sha256
/// re-verification at startup — that manifest lives sidecar-side).
/// Queued jobs behind a child death fail with "Local speech
/// stopped. Try again." via a death-epoch check; the next fresh
/// caller respawns the sidecar.
/// On-device preparation state (upstream `LocalSpeechControls`
/// status shape, `ports/speech.ts:41-50`). GAP-2 B2 pins this type
/// in `nod-ports`; this slice's file ownership keeps it beside its
/// only implementation in `nod-providers` with the identical
/// wire shape (`state` plus optional `progress` while
/// downloading), consumed by the server from here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LocalSpeechState {
    #[serde(rename = "not_downloaded")]
    NotDownloaded,
    #[serde(rename = "downloading")]
    Downloading,
    #[serde(rename = "ready")]
    Ready,
    #[serde(rename = "failed")]
    Failed,
}

/// Upstream `status()` / `transcriptionStatus()` return shape:
/// `{state, progress?}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalSpeechStatus {
    pub state: LocalSpeechState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<u8>,
}

impl LocalSpeechStatus {
    pub fn new(state: LocalSpeechState) -> Self {
        Self {
            state,
            progress: None,
        }
    }

    /// Downloading at `progress` percent (clamped to 0..=100, as
    /// upstream progress lines are byte ratios).
    pub fn downloading(progress: u8) -> Self {
        Self {
            state: LocalSpeechState::Downloading,
            progress: Some(progress.min(100)),
        }
    }

    pub fn is_ready(&self) -> bool {
        self.state == LocalSpeechState::Ready
    }
}

/// Local-speech control surface (upstream `LocalSpeechControls`,
/// `ports/speech.ts:41-50`): prepare/status/close for the on-device
/// models, separate from the `SpeechProvider` synthesize/transcribe
/// surface exactly as upstream.
#[async_trait]
pub trait LocalSpeechControls: Send + Sync {
    /// Download + verify the full model set (TTS + input); a full
    /// prepare also marks transcription ready (upstream coupling).
    async fn prepare(&self, token: CancellationToken) -> SpeechResult<()>;
    /// Download + verify only the Whisper input models.
    async fn prepare_transcription(&self, token: CancellationToken) -> SpeechResult<()>;
    fn status(&self) -> LocalSpeechStatus;
    fn transcription_status(&self) -> LocalSpeechStatus;
    /// Stop the sidecar child (upstream `close()`).
    async fn close(&self);
    /// Recent sidecar stderr (failure logging only; never sent to
    /// clients). Default empty for non-sidecar implementations.
    fn stderr_tail(&self) -> String {
        String::new()
    }
}

/// One in-flight sidecar job: its reply channel plus the optional
/// progress callback (prepare jobs only).
struct PendingJob {
    tx: tokio::sync::oneshot::Sender<Value>,
    on_progress: Option<Arc<dyn Fn(u8) + Send + Sync>>,
    /// Spawn generation of the child this job was sent to: a stale
    /// reader's EOF drain must never fail a respawned child's job.
    generation: u64,
}

/// State shared between the job runner and the stdout/stderr
/// reader tasks: pending replies demultiplexed by request id, the
/// stderr tail kept for failure logging, and the child-death epoch
/// (bumped on stdout EOF so jobs queued behind a death fail
/// instead of silently retrying).
struct SidecarShared {
    pending: Mutex<HashMap<u64, PendingJob>>,
    stderr_tail: Mutex<String>,
    death_epoch: std::sync::atomic::AtomicU64,
    /// Incremented per child spawn; readers act only for their own
    /// generation (see `PendingJob::generation`).
    generation: std::sync::atomic::AtomicU64,
}

/// Child-side state behind the job gate: at most one child, spawned
/// lazily on the first job and reused until it dies, is killed, or
/// idles out.
struct LocalSpeechInner {
    child: Option<tokio::process::Child>,
    stdin: Option<tokio::process::ChildStdin>,
    next_id: u64,
    last_activity: Option<Instant>,
}

pub struct LocalSpeechProvider {
    binary: std::path::PathBuf,
    cache_dir: std::path::PathBuf,
    shared: Arc<SidecarShared>,
    inner: Arc<tokio::sync::Mutex<LocalSpeechInner>>,
    /// Serialises sidecar jobs: one active job at a time (the
    /// upstream worker `busy` flag); waiters count against
    /// `LOCAL_QUEUE_CAP`.
    gate: Arc<tokio::sync::Mutex<()>>,
    /// Active + queued jobs, for the busy bound.
    job_count: Arc<std::sync::atomic::AtomicUsize>,
    /// Serialises concurrent prepares so coalesced callers share
    /// one download instead of racing the sidecar.
    prepare_gate: Arc<tokio::sync::Mutex<()>>,
    status: Arc<Mutex<LocalSpeechStatus>>,
    input_status: Arc<Mutex<LocalSpeechStatus>>,
}

const LOCAL_REQUEST_TIMEOUT: Duration = Duration::from_secs(180);
const LOCAL_PREPARE_TIMEOUT: Duration = Duration::from_secs(900);
const LOCAL_IDLE_EXIT: Duration = Duration::from_secs(300);
const LOCAL_AUDIO_LIMIT: usize = 50 * 1024 * 1024;
/// GAP-2 C1: decoded-WAV output cap (upstream joins to ≤20 MiB).
const LOCAL_DECODE_LIMIT: usize = 20 * 1024 * 1024;
/// Active job + queue bound: the caller that would exceed this
/// concurrent count fails busy (upstream busy message).
const LOCAL_QUEUE_CAP: usize = 4;
/// Stderr tail retained for prepare-failure logging.
const LOCAL_STDERR_TAIL_CHARS: usize = 2_000;

/// Poison-tolerant lock for the sidecar shared state (a panicked
/// reader task must not wedge every later speech job).
fn lock_shared<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Cache-readiness probe (upstream `cached` promise): the sidecar
/// writes `ready.json` (full model set) and `input-ready.json`
/// (Whisper only) after downloading and hash-verifying the pinned
/// files, so marker presence is the Rust-side readiness signal.
/// Marker contents are the sidecar's manifest contract (cache
/// compatibility with upstream is preserved by construction).
fn probe_cache_status(cache_dir: &std::path::Path, transcription_only: bool) -> LocalSpeechStatus {
    let marker = if transcription_only {
        "input-ready.json"
    } else {
        "ready.json"
    };
    if cache_dir.join(marker).is_file() {
        LocalSpeechStatus::new(LocalSpeechState::Ready)
    } else {
        LocalSpeechStatus::new(LocalSpeechState::NotDownloaded)
    }
}

impl LocalSpeechProvider {
    pub fn new(binary: std::path::PathBuf, cache_dir: std::path::PathBuf) -> Self {
        Self {
            status: Arc::new(Mutex::new(probe_cache_status(&cache_dir, false))),
            input_status: Arc::new(Mutex::new(probe_cache_status(&cache_dir, true))),
            binary,
            cache_dir,
            shared: Arc::new(SidecarShared {
                pending: Mutex::new(HashMap::new()),
                stderr_tail: Mutex::new(String::new()),
                death_epoch: std::sync::atomic::AtomicU64::new(0),
                generation: std::sync::atomic::AtomicU64::new(0),
            }),
            inner: Arc::new(tokio::sync::Mutex::new(LocalSpeechInner {
                child: None,
                stdin: None,
                next_id: 0,
                last_activity: None,
            })),
            gate: Arc::new(tokio::sync::Mutex::new(())),
            job_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            prepare_gate: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    fn binary_present(&self) -> bool {
        self.binary.metadata().is_ok_and(|meta| meta.is_file())
    }

    fn current_status(&self) -> LocalSpeechStatus {
        *lock_shared(&self.status)
    }

    fn current_input_status(&self) -> LocalSpeechStatus {
        *lock_shared(&self.input_status)
    }

    /// Upstream `prepare`: download + verify the pinned Whisper/Kokoro
    /// models into the cache dir (900 s budget). Not part of the
    /// `SpeechProvider` port; the server's prepare route calls it
    /// through `LocalSpeechControls` when the sidecar is installed.
    pub async fn prepare(&self, token: CancellationToken) -> SpeechResult<()> {
        self.prepare_inner(token, false).await
    }

    /// Upstream `prepareTranscription`: download + verify only the
    /// Whisper input models (`transcription: true` on the wire).
    pub async fn prepare_transcription(&self, token: CancellationToken) -> SpeechResult<()> {
        self.prepare_inner(token, true).await
    }

    async fn prepare_inner(
        &self,
        token: CancellationToken,
        transcription_only: bool,
    ) -> SpeechResult<()> {
        if !self.binary_present() {
            return Err(SpeechProviderError::not_configured(
                "Local speech could not start.",
            ));
        }
        let ready = |provider: &Self| {
            if transcription_only {
                provider.current_input_status().is_ready()
            } else {
                provider.current_status().is_ready()
            }
        };
        if ready(self) {
            return Ok(());
        }
        // Coalesce concurrent prepares: serialise on the prepare
        // gate, then re-check — a caller that waited behind a
        // successful prepare returns without re-downloading. A
        // cancelled waiter abandons the queue; the shared prepare
        // is not caller-counted (divergence from upstream's
        // last-caller abort: cancelling one route caller leaves
        // the download running for the next).
        let _prepare_guard = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(SpeechProviderError::Cancelled),
            guard = self.prepare_gate.lock() => guard,
        };
        if ready(self) {
            return Ok(());
        }
        check_cancelled(&token)?;
        let progress_arc = if transcription_only {
            self.input_status.clone()
        } else {
            self.status.clone()
        };
        let input_arc = self.input_status.clone();
        *lock_shared(&progress_arc) = LocalSpeechStatus::downloading(0);
        if !transcription_only {
            *lock_shared(&input_arc) = LocalSpeechStatus::downloading(0);
        }
        let on_progress: Arc<dyn Fn(u8) + Send + Sync> = {
            let progress_arc = progress_arc.clone();
            let input_arc = input_arc.clone();
            Arc::new(move |progress: u8| {
                *lock_shared(&progress_arc) = LocalSpeechStatus::downloading(progress);
                if !transcription_only {
                    *lock_shared(&input_arc) = LocalSpeechStatus::downloading(progress);
                }
            })
        };
        let result = self
            .run_sidecar(
                serde_json::json!({
                    "method": "prepare",
                    "transcription": transcription_only,
                }),
                LOCAL_PREPARE_TIMEOUT,
                &token,
                Some(on_progress),
            )
            .await;
        let mark = |arc: &Arc<Mutex<LocalSpeechStatus>>, state: LocalSpeechState| {
            *lock_shared(arc) = LocalSpeechStatus::new(state);
        };
        match result {
            Ok(response) if response.get("type").and_then(Value::as_str) == Some("ready") => {
                if transcription_only {
                    mark(&self.input_status, LocalSpeechState::Ready);
                } else {
                    // Upstream coupling: a full prepare also flips
                    // the input status ready.
                    mark(&self.status, LocalSpeechState::Ready);
                    mark(&self.input_status, LocalSpeechState::Ready);
                }
                Ok(())
            }
            Ok(_) => {
                mark(&progress_arc, LocalSpeechState::Failed);
                if !transcription_only {
                    mark(&input_arc, LocalSpeechState::Failed);
                }
                Err(SpeechProviderError::provider("Local speech failed."))
            }
            Err(error) => {
                mark(&progress_arc, LocalSpeechState::Failed);
                if !transcription_only {
                    mark(&input_arc, LocalSpeechState::Failed);
                }
                Err(error)
            }
        }
    }

    /// GAP-2 C1 protocol half: ask the sidecar to decode arbitrary
    /// recorded audio (browser WebM/Opus etc.) to a finished
    /// 16 kHz WAV (`method: "decode"`, reply `type: "wav"`), reusing
    /// the sidecar's bundled decoders. The model-facing native-audio
    /// request wiring (llm.rs audio part, retention projection)
    /// lives outside this slice's files and remains deferred; this
    /// method only exposes the verified decode step. Output is
    /// capped at `LOCAL_DECODE_LIMIT`.
    pub async fn decode_audio(
        &self,
        bytes: &[u8],
        mime_type: &str,
        token: CancellationToken,
    ) -> SpeechResult<Vec<u8>> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        if !self.binary_present() {
            return Err(SpeechProviderError::not_configured(
                "Local speech could not start.",
            ));
        }
        let response = self
            .run_sidecar(
                serde_json::json!({
                    "method": "decode",
                    "bytesBase64": STANDARD.encode(bytes),
                    "mimeType": mime_type,
                }),
                LOCAL_REQUEST_TIMEOUT,
                &token,
                None,
            )
            .await?;
        let encoded = response
            .get("bytesBase64")
            .and_then(Value::as_str)
            .ok_or_else(|| SpeechProviderError::provider("Local speech failed."))?;
        if encoded.len() > LOCAL_DECODE_LIMIT / 3 * 4 + 4 {
            return Err(SpeechProviderError::message(
                "The speech response is too large.",
            ));
        }
        let decoded = STANDARD
            .decode(encoded)
            .map_err(|_| SpeechProviderError::provider("Local speech failed."))?;
        if decoded.is_empty() || decoded.len() > LOCAL_DECODE_LIMIT {
            return Err(SpeechProviderError::message(
                "The speech response is too large.",
            ));
        }
        Ok(decoded)
    }

    /// Ensure a live sidecar child exists (called with the job
    /// gate held). An idle (>300 s) or exited child is recycled;
    /// stdout/stderr reader tasks demultiplex replies by id.
    async fn ensure_child(&self) -> SpeechResult<()> {
        let mut inner = self.inner.lock().await;
        let idle = inner
            .last_activity
            .is_some_and(|last| last.elapsed() > LOCAL_IDLE_EXIT);
        if idle {
            inner.stdin = None;
            inner.child = None;
        }
        let exited = match inner.child.as_mut() {
            Some(child) => !matches!(child.try_wait(), Ok(None)),
            None => false,
        };
        if exited {
            inner.stdin = None;
            inner.child = None;
        }
        if inner.child.is_some() {
            return Ok(());
        }
        std::fs::create_dir_all(&self.cache_dir)
            .map_err(|_| SpeechProviderError::provider("Local speech could not start."))?;
        let mut command = tokio::process::Command::new(&self.binary);
        command
            .arg(&self.cache_dir)
            .current_dir(&self.cache_dir)
            .env_clear()
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        for key in ["PATH", "SystemRoot", "TMPDIR", "TMP", "TEMP", "LANG"] {
            if let Ok(value) = std::env::var(key) {
                command.env(key, value);
            }
        }
        let mut child = command
            .spawn()
            .map_err(|_| SpeechProviderError::provider("Local speech could not start."))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| SpeechProviderError::provider("Local speech could not start."))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| SpeechProviderError::provider("Local speech could not start."))?;
        let stderr = child.stderr.take();
        inner.child = Some(child);
        inner.stdin = Some(stdin);
        inner.last_activity = Some(Instant::now());
        let generation = self
            .shared
            .generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        tokio::spawn(read_sidecar_stdout(stdout, self.shared.clone(), generation));
        if let Some(stderr) = stderr {
            tokio::spawn(read_sidecar_stderr(stderr, self.shared.clone()));
        }
        Ok(())
    }

    /// Kill the sidecar child (upstream `stop()` SIGKILL path):
    /// dropping stdin + child (kill_on_drop) ends the process; the
    /// stdout reader then fails any pending reply.
    async fn kill_child(&self) {
        let mut inner = self.inner.lock().await;
        inner.stdin = None;
        if let Some(mut child) = inner.child.take() {
            child.start_kill().ok();
            let _ = child.wait().await;
        }
    }

    /// Last stderr output retained from the sidecar (failure
    /// logging; never returned to callers verbatim).
    pub fn stderr_tail(&self) -> String {
        lock_shared(&self.shared.stderr_tail).clone()
    }

    /// Run one sidecar job against the persistent child: bounded
    /// queue (busy past `LOCAL_QUEUE_CAP` concurrent callers),
    /// single active job under the gate, reply demultiplexed by
    /// id, progress forwarded to `on_progress`. Timeout or caller
    /// cancellation kills the child, as upstream `stop()` does.
    async fn run_sidecar(
        &self,
        mut request: Value,
        timeout: Duration,
        token: &CancellationToken,
        on_progress: Option<Arc<dyn Fn(u8) + Send + Sync>>,
    ) -> SpeechResult<Value> {
        use std::sync::atomic::Ordering;
        use tokio::io::AsyncWriteExt;
        check_cancelled(token)?;
        let queued = self.job_count.fetch_add(1, Ordering::SeqCst) + 1;
        if queued > LOCAL_QUEUE_CAP {
            self.job_count.fetch_sub(1, Ordering::SeqCst);
            return Err(SpeechProviderError::provider(
                "Local speech is busy. Try again shortly.",
            ));
        }
        let epoch_at_entry = self.shared.death_epoch.load(Ordering::SeqCst);
        let gate_guard = tokio::select! {
            biased;
            _ = token.cancelled() => {
                self.job_count.fetch_sub(1, Ordering::SeqCst);
                return Err(SpeechProviderError::Cancelled);
            }
            guard = self.gate.lock() => guard,
        };
        let result: SpeechResult<Value> = async {
            // Queued behind a child death: fail like upstream
            // `stop()` instead of retrying on a fresh child.
            if self.shared.death_epoch.load(Ordering::SeqCst) != epoch_at_entry {
                return Err(SpeechProviderError::provider(
                    "Local speech stopped. Try again.",
                ));
            }
            check_cancelled(token)?;
            self.ensure_child().await?;
            let request_id = {
                let mut inner = self.inner.lock().await;
                inner.next_id += 1;
                inner.next_id
            };
            let object = request
                .as_object_mut()
                .ok_or_else(|| SpeechProviderError::provider("Local speech could not start."))?;
            object.insert("id".to_string(), serde_json::json!(request_id));
            let (tx, rx) = tokio::sync::oneshot::channel::<Value>();
            let generation = self.shared.generation.load(Ordering::SeqCst);
            lock_shared(&self.shared.pending).insert(
                request_id,
                PendingJob {
                    tx,
                    on_progress,
                    generation,
                },
            );
            let mut request_line = serde_json::to_string(&request)
                .map_err(|_| SpeechProviderError::provider("Local speech could not start."))?;
            request_line.push('\n');
            let write_result = {
                let mut inner = self.inner.lock().await;
                match inner.stdin.as_mut() {
                    Some(stdin) => match stdin.write_all(request_line.as_bytes()).await {
                        Ok(()) => stdin.flush().await,
                        Err(error) => Err(error),
                    },
                    None => Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "sidecar stdin closed",
                    )),
                }
            };
            if write_result.is_err() {
                lock_shared(&self.shared.pending).remove(&request_id);
                self.kill_child().await;
                return Err(SpeechProviderError::provider(
                    "Local speech stopped. Try again.",
                ));
            }
            let deadline = Instant::now() + timeout;
            let response = tokio::select! {
                biased;
                _ = token.cancelled() => {
                    lock_shared(&self.shared.pending).remove(&request_id);
                    self.kill_child().await;
                    return Err(SpeechProviderError::Cancelled);
                }
                next = tokio::time::timeout(
                    deadline.saturating_duration_since(Instant::now()), rx) => {
                    match next {
                        Ok(Ok(value)) => value,
                        Ok(Err(_)) | Err(_) => {
                            lock_shared(&self.shared.pending).remove(&request_id);
                            self.kill_child().await;
                            return Err(SpeechProviderError::provider(
                                "Local speech stopped. Try again.",
                            ));
                        }
                    }
                }
            };
            {
                let mut inner = self.inner.lock().await;
                inner.last_activity = Some(Instant::now());
            }
            match response.get("type").and_then(Value::as_str) {
                Some("failed") => Err(SpeechProviderError::provider(local_failure_message(
                    &response,
                ))),
                _ => Ok(response),
            }
        }
        .await;
        self.job_count.fetch_sub(1, Ordering::SeqCst);
        drop(gate_guard);
        result
    }
}

/// Stdout reader for one sidecar child: forwards progress lines to
/// the job's callback (non-terminal) and terminal replies to the
/// waiting job. On EOF (child death/exit) it bumps the death epoch
/// and fails every pending reply with the stopped message.
async fn read_sidecar_stdout(
    stdout: tokio::process::ChildStdout,
    shared: Arc<SidecarShared>,
    generation: u64,
) {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut lines = BufReader::new(stdout).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let parsed: Value = match serde_json::from_str(&line) {
            Ok(value) => value,
            Err(_) => continue,
        };
        let Some(id) = parsed.get("id").and_then(Value::as_u64) else {
            continue;
        };
        if parsed.get("type").and_then(Value::as_str) == Some("progress") {
            let progress = parsed
                .get("progress")
                .and_then(Value::as_u64)
                .unwrap_or(0)
                .min(100) as u8;
            let callback = lock_shared(&shared.pending)
                .get(&id)
                .and_then(|job| job.on_progress.clone());
            if let Some(callback) = callback {
                callback(progress);
            }
            continue;
        }
        let job = lock_shared(&shared.pending).remove(&id);
        if let Some(job) = job {
            let _ = job.tx.send(parsed);
        }
    }
    // Generation-scoped EOF handling: only the CURRENT child's
    // reader bumps the death epoch, and only jobs sent to this
    // generation are failed — a stale reader draining after a
    // respawn must not disturb the new child's pending job.
    if generation == shared.generation.load(Ordering::SeqCst) {
        shared.death_epoch.fetch_add(1, Ordering::SeqCst);
    }
    let stopped: Vec<PendingJob> = {
        let mut pending = lock_shared(&shared.pending);
        pending
            .extract_if(|_, job| job.generation <= generation)
            .map(|(_, job)| job)
            .collect()
    };
    for job in stopped {
        let _ = job.tx.send(serde_json::json!({
            "type": "failed",
            "reason": "failed",
            "detail": "Local speech stopped. Try again.",
        }));
    }
}

/// Stderr reader: retains only the last `LOCAL_STDERR_TAIL_CHARS`
/// characters for failure logging (previously stderr was nulled).
async fn read_sidecar_stderr(stderr: tokio::process::ChildStderr, shared: Arc<SidecarShared>) {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let mut lines = BufReader::new(stderr).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let mut tail = lock_shared(&shared.stderr_tail);
        tail.push_str(&line);
        tail.push('\n');
        let excess = tail.chars().count().saturating_sub(LOCAL_STDERR_TAIL_CHARS);
        if excess > 0 {
            *tail = tail.chars().skip(excess).collect();
        }
    }
}

fn local_failure_message(response: &Value) -> String {
    match response.get("reason").and_then(Value::as_str) {
        Some("silence") => {
            "No speech was detected. Check your microphone and record again.".to_string()
        }
        Some("length") => "That text is too long for on-device voices.".to_string(),
        Some("tokens") => "That text is too long for on-device voices.".to_string(),
        Some("format") => "The recording cannot be transcribed on this device.".to_string(),
        _ => response
            .get("detail")
            .and_then(Value::as_str)
            .filter(|detail| !detail.is_empty())
            .unwrap_or("Local speech failed.")
            .to_string(),
    }
}

#[async_trait]
impl SpeechProvider for LocalSpeechProvider {
    fn id(&self) -> &str {
        "local"
    }

    fn configured(&self) -> bool {
        // GAP-2 B2: configured = cache-ready (upstream
        // `index.ts` semantics), not binary-exists — local voices
        // must not list before the models exist.
        self.binary_present() && self.current_status().is_ready()
    }

    fn transcription_configured(&self) -> bool {
        self.binary_present() && self.current_input_status().is_ready()
    }

    fn voices(&self) -> Vec<SpeechVoice> {
        if !self.configured() {
            return Vec::new();
        }
        SPEECH_VOICES
            .iter()
            .filter(|voice| voice.source == SpeechVoiceSource::Local)
            .cloned()
            .collect()
    }

    fn default_voice(&self) -> Option<String> {
        self.configured().then(|| "local:af_heart".to_string())
    }

    async fn synthesize(
        &self,
        text: &str,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let mut timer = UsageTimer::new(
            "local",
            SpeechUsageOperation::Synthesize,
            "kokoro-82m".to_string(),
            signal.clone(),
            report,
        );
        let result = async {
            if !self.binary_present() {
                return Err(SpeechProviderError::not_configured(
                    "Local speech could not start.",
                ));
            }
            if !self.current_status().is_ready() {
                // GAP-2 C2: a not-prepared local install fails with
                // upstream's own message, never a cloud substitute.
                return Err(SpeechProviderError::provider("Enable local speech first."));
            }
            let voice = options
                .voice
                .as_deref()
                .map(|voice| voice.strip_prefix("local:").unwrap_or(voice))
                .unwrap_or("af_heart")
                .to_string();
            let response = self
                .run_sidecar(
                    serde_json::json!({
                        "method": "synthesize",
                        "text": text,
                        "voice": voice,
                    }),
                    LOCAL_REQUEST_TIMEOUT,
                    &signal,
                    None,
                )
                .await?;
            let encoded = response
                .get("bytesBase64")
                .and_then(Value::as_str)
                .ok_or_else(|| SpeechProviderError::provider("Local speech failed."))?;
            if encoded.len() > LOCAL_AUDIO_LIMIT / 3 * 4 + 4 {
                return Err(SpeechProviderError::message(
                    "The speech response is too large.",
                ));
            }
            let bytes = STANDARD
                .decode(encoded)
                .map_err(|_| SpeechProviderError::provider("Local speech failed."))?;
            if bytes.is_empty() || bytes.len() > LOCAL_AUDIO_LIMIT {
                return Err(SpeechProviderError::message(
                    "The speech response is too large.",
                ));
            }
            timer.event.cost_usd = Some(0.0);
            timer.event.pricing = SpeechUsagePricing::Reported;
            check_cancelled(&signal)?;
            Ok(GeneratedAudio {
                bytes,
                mime_type: "audio/ogg".to_string(),
                file_name: "reply.ogg".to_string(),
            })
        }
        .await;
        let succeeded = result.is_ok();
        timer.finish(succeeded);
        result
    }

    async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
    ) -> SpeechResult<String> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        let mut timer = UsageTimer::new(
            "local",
            SpeechUsageOperation::Transcribe,
            "whisper-base".to_string(),
            signal.clone(),
            report,
        );
        let result = async {
            if !self.binary_present() {
                return Err(SpeechProviderError::not_configured(
                    "Local speech could not start.",
                ));
            }
            if !self.current_input_status().is_ready() {
                return Err(SpeechProviderError::provider("Enable local speech first."));
            }
            let response = self
                .run_sidecar(
                    serde_json::json!({
                        "method": "transcribe",
                        "bytesBase64": STANDARD.encode(&audio.bytes),
                        "mimeType": audio.mime_type,
                    }),
                    LOCAL_REQUEST_TIMEOUT,
                    &signal,
                    None,
                )
                .await?;
            let text = response
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| SpeechProviderError::provider("Local speech failed."))?;
            timer.event.cost_usd = Some(0.0);
            timer.event.pricing = SpeechUsagePricing::Reported;
            check_cancelled(&signal)?;
            Ok(text.to_string())
        }
        .await;
        let succeeded = result.is_ok();
        timer.finish(succeeded);
        result
    }
}

#[async_trait]
impl LocalSpeechControls for LocalSpeechProvider {
    async fn prepare(&self, token: CancellationToken) -> SpeechResult<()> {
        LocalSpeechProvider::prepare(self, token).await
    }

    async fn prepare_transcription(&self, token: CancellationToken) -> SpeechResult<()> {
        LocalSpeechProvider::prepare_transcription(self, token).await
    }

    fn status(&self) -> LocalSpeechStatus {
        if !self.binary_present() {
            return LocalSpeechStatus::new(LocalSpeechState::NotDownloaded);
        }
        self.current_status()
    }

    fn transcription_status(&self) -> LocalSpeechStatus {
        if !self.binary_present() {
            return LocalSpeechStatus::new(LocalSpeechState::NotDownloaded);
        }
        self.current_input_status()
    }

    async fn close(&self) {
        // Kill the child directly (not via the job gate): the
        // stdout reader's EOF drain fails any in-flight reply with
        // the stopped message, and the next caller respawns.
        self.kill_child().await;
    }

    fn stderr_tail(&self) -> String {
        LocalSpeechProvider::stderr_tail(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn append_chunk_enforces_limit() {
        let mut buffer: Vec<u8> = Vec::new();
        append_chunk(&mut buffer, b"12345", 5).unwrap();
        let err = append_chunk(&mut buffer, b"6", 5).expect_err("over limit");
        assert_eq!(err.message_text(), "The speech response is too large.");
        assert!(matches!(err, SpeechProviderError::Message(_)));
        assert_eq!(buffer, b"12345", "overflowing chunk is not appended");
    }

    #[test]
    fn tts1_voice_filter_restricts_to_nine() {
        let all = openai_voices_for_model("gpt-4o-mini-tts");
        assert_eq!(all.len(), 13);
        assert!(all.iter().all(|v| v.id.starts_with("openai:")));

        for model in ["tts-1", "tts-1-hd"] {
            let voices = openai_voices_for_model(model);
            let ids: Vec<&str> = voices.iter().map(|v| v.id.as_str()).collect();
            assert_eq!(ids.len(), 9, "{model}");
            assert!(ids.contains(&"openai:coral"));
            assert!(!ids.contains(&"openai:verse"), "{model} excludes verse");
            assert!(!ids.contains(&"openai:marin"), "{model} excludes marin");
        }
    }

    #[test]
    fn mini_transcribe_model_match_boundaries() {
        assert!(is_gpt4o_mini_transcribe("gpt-4o-mini-transcribe"));
        assert!(is_gpt4o_mini_transcribe(
            "gpt-4o-mini-transcribe-2025-03-20"
        ));
        assert!(!is_gpt4o_mini_transcribe(
            "gpt-4o-mini-transcribe-2025-3-20"
        ));
        assert!(!is_gpt4o_mini_transcribe("gpt-4o-mini-transcribe-x"));
        assert!(!is_gpt4o_mini_transcribe("gpt-4o-mini-transcribex"));
        assert!(!is_gpt4o_mini_transcribe("gpt-4o-transcribe"));
    }

    #[test]
    fn openai_duration_cost_formulas() {
        let usage = json!({"type": "duration", "seconds": 120.0});
        let (cost, pricing, _, _) = openai_transcription_usage("gpt-transcribe", Some(&usage));
        assert_eq!(pricing, SpeechUsagePricing::SdkEstimate);
        assert!((cost.unwrap() - 2.0 * 0.0045).abs() < 1e-12);

        let (cost, pricing, _, _) = openai_transcription_usage("whisper-1", Some(&usage));
        assert_eq!(pricing, SpeechUsagePricing::SdkEstimate);
        assert!((cost.unwrap() - 2.0 * 0.006).abs() < 1e-12);

        // Other models get no duration cost.
        let (cost, pricing, _, _) = openai_transcription_usage("gpt-4o-transcribe", Some(&usage));
        assert_eq!(cost, None);
        assert_eq!(pricing, SpeechUsagePricing::Unavailable);

        // Negative seconds are not finite-nonnegative.
        let bad = json!({"type": "duration", "seconds": -5.0});
        let (cost, _, _, _) = openai_transcription_usage("gpt-transcribe", Some(&bad));
        assert_eq!(cost, None);
    }

    #[test]
    fn openai_token_cost_formulas() {
        let usage = json!({
            "type": "tokens",
            "input_tokens": 100,
            "output_tokens": 10,
            "input_token_details": {"audio_tokens": 80, "text_tokens": 20}
        });
        // Mini rates 3 / 1.25 / 5 per 1M.
        let (cost, pricing, input, output) =
            openai_transcription_usage("gpt-4o-mini-transcribe-2025-03-20", Some(&usage));
        assert_eq!(pricing, SpeechUsagePricing::SdkEstimate);
        assert_eq!(input, Some(100));
        assert_eq!(output, Some(10));
        assert!((cost.unwrap() - (80.0 * 3.0 + 20.0 * 1.25 + 10.0 * 5.0) / 1e6).abs() < 1e-12);

        // Full rates 6 / 2.5 / 10 per 1M.
        let (cost, _, _, _) = openai_transcription_usage("gpt-4o-transcribe-diarize", Some(&usage));
        assert!((cost.unwrap() - (80.0 * 6.0 + 20.0 * 2.5 + 10.0 * 10.0) / 1e6).abs() < 1e-12);

        // Tokens recorded without a priced model family.
        let (cost, pricing, input, _) = openai_transcription_usage("whisper-1", Some(&usage));
        assert_eq!(cost, None);
        assert_eq!(pricing, SpeechUsagePricing::Unavailable);
        assert_eq!(input, Some(100));
    }

    #[test]
    fn elevenlabs_description_fallbacks() {
        assert_eq!(
            elevenlabs_description(Some("  Warm voice  "), None),
            "Warm voice"
        );
        let labels = json!({"descriptive": "Deep", "accent": "British"})
            .as_object()
            .cloned();
        assert_eq!(
            elevenlabs_description(Some("   "), labels.as_ref()),
            "Deep · British"
        );
        assert_eq!(elevenlabs_description(None, None), "Multilingual");
        let long = "x".repeat(300);
        assert_eq!(
            elevenlabs_description(Some(&long), None).chars().count(),
            240
        );
    }

    #[test]
    fn elevenlabs_voice_entry_validation() {
        let valid = json!({
            "voice_id": "abc-XYZ_123",
            "name": "  Sarah  ",
            "description": "Warm",
            "labels": {"accent": "American"}
        });
        let voice = parse_elevenlabs_voice(&valid).expect("valid entry");
        assert_eq!(voice.id, "elevenlabs-direct:abc-XYZ_123");
        assert_eq!(voice.name, "Sarah");
        assert_eq!(voice.description, "Warm");
        assert!(matches!(voice.engine, SpeechVoiceEngine::ElevenLabs));
        assert!(matches!(voice.source, SpeechVoiceSource::ElevenLabs));
        assert_eq!(voice.language, None);

        for invalid in [
            json!({"voice_id": "bad id!", "name": "X"}),
            json!({"voice_id": "", "name": "X"}),
            json!({"voice_id": "ok", "name": "   "}),
            json!({"voice_id": "ok", "name": "x".repeat(121)}),
            json!({"voice_id": "ok", "name": "X", "description": 5}),
            json!({"voice_id": "ok", "name": "X", "labels": {"a": 5}}),
            json!({"voice_id": "ok", "name": "X", "labels": {"a": "y".repeat(501)}}),
            json!({"name": "X"}),
        ] {
            assert!(
                parse_elevenlabs_voice(&invalid).is_none(),
                "must skip: {invalid}"
            );
        }
    }

    #[test]
    fn openrouter_resolution_matrix() {
        let voices = openrouter_voices();
        assert_eq!(voices.len(), 21, "4 elevenlabs presets + 17 kokoro");
        // Kokoro voice pins kokoro model + suffix.
        let (model, voice) =
            openrouter_tts_resolution(&voices, Some("kokoro:jf_alpha"), None, None).unwrap();
        assert_eq!(
            (model.as_str(), voice.as_str()),
            ("hexgrad/kokoro-82m", "jf_alpha")
        );
        // ElevenLabs voice pins turbo model + suffix.
        let (model, voice) =
            openrouter_tts_resolution(&voices, Some("elevenlabs:brian"), None, None).unwrap();
        assert_eq!(
            (model.as_str(), voice.as_str()),
            ("elevenlabs/eleven-v4-turbo", "brian")
        );
        // No voice: configured model/voice win.
        let (model, voice) =
            openrouter_tts_resolution(&voices, None, Some("hexgrad/kokoro-82m"), Some("zm_yunxi"))
                .unwrap();
        assert_eq!(
            (model.as_str(), voice.as_str()),
            ("hexgrad/kokoro-82m", "zm_yunxi")
        );
        // No voice, no config: elevenlabs defaults.
        let (model, voice) = openrouter_tts_resolution(&voices, None, None, None).unwrap();
        assert_eq!(
            (model.as_str(), voice.as_str()),
            ("elevenlabs/eleven-v4-turbo", "sarah")
        );
        // Kokoro model configured without voice: af_heart default.
        let (model, voice) =
            openrouter_tts_resolution(&voices, None, Some("hexgrad/kokoro-82m"), None).unwrap();
        assert_eq!(
            (model.as_str(), voice.as_str()),
            ("hexgrad/kokoro-82m", "af_heart")
        );
        // Unknown explicit voice errors.
        let err = openrouter_tts_resolution(&voices, Some("openai:coral"), None, None)
            .expect_err("openai voice not in openrouter catalog");
        assert_eq!(err.message_text(), "That voice is unavailable.");
    }

    #[test]
    fn safe_token_counts_require_safe_integers() {
        assert_eq!(safe_token_count(Some(&json!(42))), Some(42));
        assert_eq!(safe_token_count(Some(&json!(0))), Some(0));
        assert_eq!(safe_token_count(Some(&json!(-1))), None);
        assert_eq!(safe_token_count(Some(&json!(1.5))), None);
        assert_eq!(safe_token_count(Some(&json!("42"))), None);
        assert_eq!(safe_token_count(None), None);
    }

    // GAP-2 B2: status wire shape mirrors upstream
    // `LocalSpeechControls` (`{state, progress?}`).
    #[test]
    fn local_speech_status_serializes_upstream_names() {
        let value =
            serde_json::to_value(LocalSpeechStatus::new(LocalSpeechState::NotDownloaded)).unwrap();
        assert_eq!(value, json!({"state": "not_downloaded"}));
        let value = serde_json::to_value(LocalSpeechStatus::downloading(250)).unwrap();
        assert_eq!(value, json!({"state": "downloading", "progress": 100}));
        let value = serde_json::to_value(LocalSpeechStatus::new(LocalSpeechState::Ready)).unwrap();
        assert_eq!(value, json!({"state": "ready"}));
        assert!(LocalSpeechStatus::new(LocalSpeechState::Ready).is_ready());
        assert!(!LocalSpeechStatus::downloading(10).is_ready());
    }

    #[test]
    fn local_failure_message_maps_reasons_and_detail() {
        assert_eq!(
            local_failure_message(&json!({"reason": "silence"})),
            "No speech was detected. Check your microphone and record again."
        );
        assert_eq!(
            local_failure_message(&json!({"reason": "tokens"})),
            "That text is too long for on-device voices."
        );
        assert_eq!(
            local_failure_message(&json!({"reason": "format"})),
            "The recording cannot be transcribed on this device."
        );
        // Busy/stopped detail passes through (Rust-side generated
        // failures ride the same detail field).
        assert_eq!(
            local_failure_message(&json!({
                "reason": "failed",
                "detail": "Local speech is busy. Try again shortly.",
            })),
            "Local speech is busy. Try again shortly."
        );
        assert_eq!(
            local_failure_message(&json!({"reason": "failed"})),
            "Local speech failed."
        );
    }

    fn unique_temp_dir(label: &str) -> std::path::PathBuf {
        static COUNTER: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::env::temp_dir().join(format!(
            "nod-local-speech-test-{}-{label}-{n}",
            std::process::id()
        ))
    }

    #[test]
    fn cache_probe_reads_ready_markers() {
        let dir = unique_temp_dir("probe");
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(
            probe_cache_status(&dir, false).state,
            LocalSpeechState::NotDownloaded
        );
        std::fs::write(dir.join("input-ready.json"), b"{}").unwrap();
        assert_eq!(
            probe_cache_status(&dir, true).state,
            LocalSpeechState::Ready
        );
        assert_eq!(
            probe_cache_status(&dir, false).state,
            LocalSpeechState::NotDownloaded,
            "input marker must not satisfy the full status"
        );
        std::fs::write(dir.join("ready.json"), b"{}").unwrap();
        assert_eq!(
            probe_cache_status(&dir, false).state,
            LocalSpeechState::Ready
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Fake sidecar: speaks the JSON-lines protocol for
    /// prepare (progress + ready), synthesize, transcribe, decode.
    /// The first synthesize sleeps so queue/busy and cancellation
    /// behaviour are observable (marker file in the cache dir,
    /// which is also the child cwd).
    #[cfg(unix)]
    fn write_fake_sidecar(cache: &std::path::Path) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(cache).unwrap();
        let binary = cache.join("fake-sidecar");
        let script = r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id": *\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *prepare*)
      printf '{"id":%s,"type":"progress","progress":42}\n' "$id"
      printf '{"id":%s,"type":"ready"}\n' "$id" ;;
    *synthesize*)
      if [ -f .fake-slept ]; then :; else touch .fake-slept; sleep 2; fi
      printf '{"id":%s,"type":"audio","bytesBase64":"UklGRg=="}\n' "$id" ;;
    *transcribe*)
      printf '{"id":%s,"type":"text","text":"hello from fake"}\n' "$id" ;;
    *decode*)
      printf '{"id":%s,"type":"wav","bytesBase64":"UklGRg=="}\n' "$id" ;;
    *)
      printf '{"id":%s,"type":"failed","reason":"failed","detail":"unknown method"}\n' "$id" ;;
  esac
done
"#;
        std::fs::write(&binary, script).unwrap();
        let mut perms = std::fs::metadata(&binary).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&binary, perms).unwrap();
        binary
    }

    // GAP-2 B2 Tier-1: persistent sidecar lifecycle against a fake
    // binary — prepare progress plumbing, cache-ready gating,
    // decode (C1), busy queue bound, cancel-kills-child.
    #[cfg(unix)]
    #[tokio::test]
    async fn fake_sidecar_prepare_decode_and_busy_queue() {
        let cache = unique_temp_dir("fake");
        let binary = write_fake_sidecar(&cache);
        let provider = std::sync::Arc::new(LocalSpeechProvider::new(binary, cache.clone()));
        // Not prepared: voices hidden, synthesize/transcribe fail
        // with upstream's enable-first message (C2).
        assert!(!provider.configured());
        assert!(provider.voices().is_empty());
        let err = provider
            .synthesize(
                "hi",
                CancellationToken::new(),
                None,
                SpeechSynthesisOptions::default(),
            )
            .await
            .expect_err("not-ready must fail closed");
        assert_eq!(err.message_text(), "Enable local speech first.");

        // Prepare drives progress then ready on both statuses.
        provider
            .prepare(CancellationToken::new())
            .await
            .expect("fake prepare");
        assert_eq!(provider.status().state, LocalSpeechState::Ready);
        assert_eq!(
            provider.transcription_status().state,
            LocalSpeechState::Ready,
            "full prepare flips input ready (upstream coupling)"
        );
        assert!(provider.configured());
        assert!(provider.transcription_configured());
        assert!(!provider.voices().is_empty());

        // Decode (C1 protocol) returns the fake WAV bytes.
        let wav = provider
            .decode_audio(b"webm-bytes", "audio/webm", CancellationToken::new())
            .await
            .expect("fake decode");
        assert_eq!(wav, b"RIFF");

        // Transcribe rides the same persistent child.
        let text = provider
            .transcribe(
                SpeechAudioInput {
                    bytes: vec![1, 2, 3],
                    mime_type: "audio/webm".to_string(),
                    name: "v.webm".to_string(),
                },
                CancellationToken::new(),
                None,
            )
            .await
            .expect("fake transcribe");
        assert_eq!(text, "hello from fake");

        // Busy bound: 5 concurrent synthesizes against a sidecar
        // whose first job sleeps — at least one caller must fail
        // busy, and the persistent child must survive the queue.
        let mut handles = Vec::new();
        for _ in 0..5 {
            let provider = provider.clone();
            handles.push(tokio::spawn(async move {
                provider
                    .synthesize(
                        "hello",
                        CancellationToken::new(),
                        None,
                        SpeechSynthesisOptions::default(),
                    )
                    .await
                    .map(|audio| audio.bytes)
            }));
        }
        let mut busy = 0usize;
        let mut ok = 0usize;
        for handle in handles {
            match handle.await.expect("task panicked") {
                Ok(_) => ok += 1,
                Err(error) => {
                    assert_eq!(
                        error.message_text(),
                        "Local speech is busy. Try again shortly.",
                        "only busy failures expected, got: {error:?}"
                    );
                    busy += 1;
                }
            }
        }
        assert!(
            busy >= 1,
            "queue bound must reject someone: ok={ok} busy={busy}"
        );
        assert!(ok >= 1, "first job must complete: ok={ok} busy={busy}");

        provider.close().await;
        let _ = std::fs::remove_dir_all(&cache);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn fake_sidecar_cancel_kills_child_and_respawns() {
        let cache = unique_temp_dir("cancel");
        let binary = write_fake_sidecar(&cache);
        std::fs::write(cache.join("ready.json"), b"{}").unwrap();
        std::fs::write(cache.join("input-ready.json"), b"{}").unwrap();
        let provider = LocalSpeechProvider::new(binary, cache.clone());
        assert!(provider.configured(), "markers seed ready status");

        let token = CancellationToken::new();
        let canceller = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            canceller.cancel();
        });
        let err = provider
            .synthesize("hello", token, None, SpeechSynthesisOptions::default())
            .await
            .expect_err("cancelled synthesize");
        assert!(matches!(err, SpeechProviderError::Cancelled));

        // The killed child respawns for the next caller.
        let text = provider
            .transcribe(
                SpeechAudioInput {
                    bytes: vec![9],
                    mime_type: "audio/webm".to_string(),
                    name: "v.webm".to_string(),
                },
                CancellationToken::new(),
                None,
            )
            .await
            .expect("respawned sidecar transcribes");
        assert_eq!(text, "hello from fake");
        provider.close().await;
        let _ = std::fs::remove_dir_all(&cache);
    }
}
