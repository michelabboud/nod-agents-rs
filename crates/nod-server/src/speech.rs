//! Speech service, router and settings routes (port of upstream
//! `src/server/speech.ts`, `speech-router.ts` and
//! `speech-settings.ts`): cloud STT/TTS validation wrapper, vendor
//! dispatch, and the `/api/speech*` HTTP surface.
//!
//! Checkpoint 1.19.0 decisions carried here (plan §12/§13):
//! - D-local-1: no local speech engine. The router's local slot is
//!   absent; `local:*` synthesis fails loud, transcription falls
//!   through to the cloud chain, and prepare 404s cloud-only.
//! - D-inputfmt-1: no `transcriptionFormat` field in payloads.
//! - D-ledger-1: ledger is record-only (no synchronous spending
//!   check exists in Rust `ledger.rs`); the preparation-block
//!   clause belongs to Phase 4 thread plumbing.
//! - D-audiomsg-1 (Phase 3 gate): `POST /api/messages/audio` is
//!   deferred. The `audio_messages` table exists (db.rs), but the
//!   Rust submit path (`thread::submit_user_message`) has no
//!   attachment-preparation, persistence-hook, verification or
//!   intake-signal equivalents to host it without thread surgery;
//!   per plan §8.5 it splits out explicitly instead of landing a
//!   divergent shape.
//! - `automatic_speech_voice` is stubbed to the router default
//!   (Phase 4 owns language matching, plan §8.2).
//! - Char counts use Rust scalar counts, not upstream UTF-16
//!   lengths (V-truncate-1 conscious choice; differs only for
//!   astral-plane characters at the caps).

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
pub use nod_ports::speech::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechSynthesisOptions,
    SpeechUsageEvent, SpeechUsageReporter,
};
pub use tokio_util::sync::CancellationToken;

use nod_shared::speech::SpeechVoice;
use serde_json::{Map, Value, json};
use sqlx::PgPool;

use crate::account::Preferences;
use crate::{ApiError, AppState};

/// Upstream `appPages['/settings/voice']` literal
/// (`src/shared/app-pages.json`), used by the setup error.
pub const VOICE_SETTINGS_PAGE: &str = "Settings > Voice & audio";
pub const SPEECH_SETUP_MESSAGE: &str =
    "Set up audio in Settings > Voice & audio. Choose free voices or connect a voice service.";
pub const TRANSCRIPTION_TOO_LONG_MESSAGE: &str =
    "This voice message is too long. Record a shorter message.";
const NO_SPEECH_MESSAGE: &str = "No speech was detected. Check your microphone and record again.";
const TRANSCRIBE_REWRAP_MESSAGE: &str =
    "The recording could not be transcribed. Try again or send a text message.";
const SYNTHESIZE_REWRAP_MESSAGE: &str =
    "Audio could not be generated. Try again or choose another voice.";
const VOICE_UNAVAILABLE_MESSAGE: &str = "That voice is unavailable.";
const CANNOT_TRANSCRIBE_MESSAGE: &str = "The voice message cannot be transcribed.";
const GENERIC_SUPPLIED_MESSAGE: &str = "Check the supplied values.";
const VOICES_LOAD_GENERIC_MESSAGE: &str = "ElevenLabs voices could not be loaded. Try again.";

const MAX_RECORDING_BYTES: usize = 25 * 1024 * 1024;
const MAX_AUDIO_BYTES: usize = 50 * 1024 * 1024;
const MAX_SYNTHESIS_CHARS: usize = 4096;
const MAX_TRANSCRIPT_CHARS: usize = 100_000;

/// Upstream `SpeechSetupError` (a `SpeechProviderError` subclass):
/// raised when no speech provider is configured for the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpeechSetupError;

impl std::fmt::Display for SpeechSetupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(SPEECH_SETUP_MESSAGE)
    }
}
impl std::error::Error for SpeechSetupError {}

/// Upstream `TranscriptionLengthError`: transcript over the cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TranscriptionLengthError;

impl std::fmt::Display for TranscriptionLengthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(TRANSCRIPTION_TOO_LONG_MESSAGE)
    }
}
impl std::error::Error for TranscriptionLengthError {}

/// Service-layer speech failure. `Setup`, `TooLong` and `Provider`
/// map to HTTP 400 at the route boundary (upstream
/// `SpeechProviderError.statusCode = 400`); `Validation` is the
/// upstream Zod-rejection shape; `Message` is a plain upstream
/// `Error` (only the spending-limit message passes the service
/// synthesize wrapper unchanged); `Cancelled` mirrors the abort
/// rethrow in upstream catches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpeechError {
    Setup,
    TooLong,
    Validation,
    Provider(String),
    Message(String),
    Cancelled,
}

impl SpeechError {
    fn provider_message(&self) -> Option<&str> {
        match self {
            SpeechError::Setup => Some(SPEECH_SETUP_MESSAGE),
            SpeechError::TooLong => Some(TRANSCRIPTION_TOO_LONG_MESSAGE),
            SpeechError::Provider(message) => Some(message),
            _ => None,
        }
    }
}

impl std::fmt::Display for SpeechError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.provider_message() {
            Some(message) => f.write_str(message),
            None => match self {
                SpeechError::Validation => f.write_str(GENERIC_SUPPLIED_MESSAGE),
                SpeechError::Message(message) => f.write_str(message),
                SpeechError::Cancelled => f.write_str("Speech stopped."),
                _ => unreachable!("provider_message covers the rest"),
            },
        }
    }
}
impl std::error::Error for SpeechError {}

/// Vendor dispatch (port of `speech-router.ts` with the local slot
/// removed, D-local-1). Holds the three TTS providers plus the
/// separate OpenRouter STT-only provider.
pub struct SpeechRouter {
    openai: Arc<dyn SpeechProvider>,
    openrouter_tts: Arc<dyn SpeechProvider>,
    openrouter_stt: Arc<dyn SpeechProvider>,
    elevenlabs: Arc<dyn SpeechProvider>,
}

impl SpeechRouter {
    pub fn new(
        openai: Arc<dyn SpeechProvider>,
        openrouter_tts: Arc<dyn SpeechProvider>,
        openrouter_stt: Arc<dyn SpeechProvider>,
        elevenlabs: Arc<dyn SpeechProvider>,
    ) -> Self {
        Self {
            openai,
            openrouter_tts,
            openrouter_stt,
            elevenlabs,
        }
    }

    pub fn configured(&self) -> bool {
        self.openrouter_tts.configured() || self.openai.configured() || self.elevenlabs.configured()
    }

    pub fn transcription_configured(&self) -> bool {
        self.openai.configured() || self.openrouter_stt.configured() || self.elevenlabs.configured()
    }

    /// Concatenation order: ElevenLabs-direct, OpenRouter, OpenAI —
    /// each only when configured (upstream getter order).
    pub fn voices(&self) -> Vec<SpeechVoice> {
        let mut voices = Vec::new();
        if self.elevenlabs.configured() {
            voices.extend(self.elevenlabs.voices());
        }
        if self.openrouter_tts.configured() {
            voices.extend(self.openrouter_tts.voices());
        }
        if self.openai.configured() {
            voices.extend(self.openai.voices());
        }
        voices
    }

    /// Priority: OpenRouter, then OpenAI, then ElevenLabs (each
    /// only when configured).
    pub fn default_voice(&self) -> Option<String> {
        if self.openrouter_tts.configured() {
            self.openrouter_tts.default_voice()
        } else if self.openai.configured() {
            self.openai.default_voice()
        } else if self.elevenlabs.configured() {
            self.elevenlabs.default_voice()
        } else {
            None
        }
    }

    pub async fn refresh_voices(
        &self,
        token: CancellationToken,
        force: bool,
    ) -> Result<(), SpeechProviderError> {
        self.elevenlabs.refresh_voices(token, force).await
    }

    pub async fn synthesize(
        &self,
        text: &str,
        token: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> Result<GeneratedAudio, SpeechProviderError> {
        let selected: &dyn SpeechProvider = match options.voice.as_deref() {
            Some(voice) if voice.starts_with("local:") => {
                // D-localvoice-1: fail loud, never silently route a
                // local voice to a cloud vendor.
                return Err(SpeechProviderError::Message(
                    VOICE_UNAVAILABLE_MESSAGE.to_string(),
                ));
            }
            Some(voice) if voice.starts_with("elevenlabs-direct:") => &*self.elevenlabs,
            Some(voice) if voice.starts_with("openai:") => &*self.openai,
            Some(_) => &*self.openrouter_tts,
            None => {
                if self.openrouter_tts.configured() {
                    &*self.openrouter_tts
                } else if self.openai.configured() {
                    &*self.openai
                } else if self.elevenlabs.configured() {
                    &*self.elevenlabs
                } else {
                    return Err(SpeechProviderError::Message(
                        VOICE_UNAVAILABLE_MESSAGE.to_string(),
                    ));
                }
            }
        };
        selected.synthesize(text, token, report, options).await
    }

    pub async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        token: CancellationToken,
        saved_voice: Option<&str>,
        report: Option<SpeechUsageReporter>,
    ) -> Result<String, SpeechProviderError> {
        // `local:` saved voice uses the cloud chain (D-localvoice-1):
        // a saved on-device voice must not break transcription when
        // a cloud key exists.
        let selected: &dyn SpeechProvider =
            if saved_voice.is_some_and(|v| v.starts_with("elevenlabs-direct:")) {
                &*self.elevenlabs
            } else if self.openai.configured() {
                &*self.openai
            } else if self.openrouter_stt.configured() {
                &*self.openrouter_stt
            } else if self.elevenlabs.configured() {
                &*self.elevenlabs
            } else {
                return Err(SpeechProviderError::NotConfigured {
                    message: "Voice transcription is not configured.".to_string(),
                });
            };
        selected.transcribe(audio, token, report).await
    }
}

/// Map a port speech usage event onto the ledger row shape:
/// id/cost become columns, the rest lands in details minus
/// id/costUsd/turnId (upstream `record()` destructure). Speech has
/// no turn attribution at this layer, so `turn_id` stays `None`.
fn usage_event_to_ledger(event: &SpeechUsageEvent) -> crate::ledger::UsageEvent {
    let mut details = Map::new();
    details.insert("provider".to_string(), json!(event.provider));
    details.insert("category".to_string(), json!(event.category.as_str()));
    details.insert("operation".to_string(), json!(event.operation.as_str()));
    details.insert("model".to_string(), json!(event.model));
    details.insert("status".to_string(), json!(event.status.as_str()));
    details.insert("durationMs".to_string(), json!(event.duration_ms));
    details.insert("pricing".to_string(), json!(event.pricing.as_str()));
    if let Some(tokens) = event.input_tokens {
        details.insert("inputTokens".to_string(), json!(tokens));
    }
    if let Some(tokens) = event.output_tokens {
        details.insert("outputTokens".to_string(), json!(tokens));
    }
    crate::ledger::UsageEvent {
        id: event.id.to_string(),
        turn_id: None,
        cost_usd: event.cost_usd,
        run_id: None,
        parent_run_id: None,
        session_id: None,
        browser_id: None,
        details: Value::Object(details),
    }
}

/// Ledger usage sink (D-ledger-1, record-only): the reporter is
/// synchronous by port design, so each event spawns its insert;
/// failures are logged, never swallowed silently.
fn ledger_reporter(pool: PgPool, owner_id: String) -> SpeechUsageReporter {
    Arc::new(move |event: SpeechUsageEvent| {
        let usage = usage_event_to_ledger(&event);
        let pool = pool.clone();
        let owner_id = owner_id.clone();
        tokio::spawn(async move {
            if let Err(error) = crate::ledger::record_usage(&pool, &owner_id, &usage).await {
                tracing::error!(
                    event = "speech_usage_record_failed",
                    usage_id = %usage.id,
                    error = %error,
                    "speech usage was not recorded"
                );
            }
        });
    })
}

fn lock_slot(
    slot: &Mutex<Option<Arc<CancellationToken>>>,
) -> std::sync::MutexGuard<'_, Option<Arc<CancellationToken>>> {
    match slot.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Single-flight preview slot (upstream `preview` controller):
/// holding the guard owns the slot; dropping it cancels the token
/// and frees the slot (D-preview-cancel: client-disconnect cancel
/// rides the handler future's drop).
pub struct PreviewGuard {
    token: CancellationToken,
    slot_token: Arc<CancellationToken>,
    slot: Arc<Mutex<Option<Arc<CancellationToken>>>>,
}

impl PreviewGuard {
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }
}

impl Drop for PreviewGuard {
    fn drop(&mut self) {
        {
            let mut slot = lock_slot(&self.slot);
            if slot
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.slot_token))
            {
                *slot = None;
            }
        }
        self.token.cancel();
    }
}

/// Validation wrapper (port of `createSpeech`): setup gates, input
/// validation, result validation, and upstream error re-wrapping.
pub struct SpeechService {
    router: Arc<SpeechRouter>,
    ledger: Option<SpeechUsageReporter>,
    preview_slot: Arc<Mutex<Option<Arc<CancellationToken>>>>,
}

impl SpeechService {
    pub fn new(router: SpeechRouter) -> Self {
        Self {
            router: Arc::new(router),
            ledger: None,
            preview_slot: Arc::new(Mutex::new(None)),
        }
    }

    /// Record-only ledger wiring (D-ledger-1).
    pub fn with_ledger(router: SpeechRouter, pool: PgPool, owner_id: String) -> Self {
        Self {
            router: Arc::new(router),
            ledger: Some(ledger_reporter(pool, owner_id)),
            preview_slot: Arc::new(Mutex::new(None)),
        }
    }

    fn merged_reporter(
        &self,
        external: Option<SpeechUsageReporter>,
    ) -> Option<SpeechUsageReporter> {
        match (&self.ledger, external) {
            (Some(ledger), Some(external)) => {
                let ledger = ledger.clone();
                Some(Arc::new(move |event: SpeechUsageEvent| {
                    ledger(event.clone());
                    external(event);
                }))
            }
            (Some(ledger), None) => Some(ledger.clone()),
            (None, external) => external,
        }
    }

    pub fn configured(&self) -> bool {
        self.router.configured()
    }

    pub fn transcription_configured(&self) -> bool {
        self.router.transcription_configured()
    }

    pub fn voices(&self) -> Vec<SpeechVoice> {
        self.router.voices()
    }

    pub fn default_voice(&self) -> Option<String> {
        self.router.default_voice()
    }

    pub async fn refresh_voices(
        &self,
        token: CancellationToken,
        force: bool,
    ) -> Result<(), SpeechError> {
        if token.is_cancelled() {
            return Err(SpeechError::Cancelled);
        }
        self.router
            .refresh_voices(token.clone(), force)
            .await
            .map_err(|error| match error {
                SpeechProviderError::Provider { message } => SpeechError::Provider(message),
                SpeechProviderError::Cancelled => SpeechError::Cancelled,
                SpeechProviderError::NotConfigured { message }
                | SpeechProviderError::Message(message) => SpeechError::Message(message),
            })?;
        if token.is_cancelled() {
            return Err(SpeechError::Cancelled);
        }
        Ok(())
    }

    pub async fn transcribe(
        &self,
        audio: SpeechAudioInput,
        token: CancellationToken,
        saved_voice: Option<&str>,
        report: Option<SpeechUsageReporter>,
    ) -> Result<String, SpeechError> {
        if token.is_cancelled() {
            return Err(SpeechError::Cancelled);
        }
        if !self.router.transcription_configured() {
            return Err(SpeechError::Setup);
        }
        if audio.bytes.is_empty()
            || audio.bytes.len() > MAX_RECORDING_BYTES
            || !audio.mime_type.starts_with("audio/")
        {
            return Err(SpeechError::Message(CANNOT_TRANSCRIBE_MESSAGE.to_string()));
        }
        let report = self.merged_reporter(report);
        match self
            .router
            .transcribe(audio, token.clone(), saved_voice, report)
            .await
        {
            Ok(text) => {
                if token.is_cancelled() {
                    return Err(SpeechError::Cancelled);
                }
                let text = text.trim().to_string();
                if text.is_empty() {
                    return Err(SpeechError::Provider(NO_SPEECH_MESSAGE.to_string()));
                }
                if text.chars().count() > MAX_TRANSCRIPT_CHARS {
                    return Err(SpeechError::TooLong);
                }
                Ok(text)
            }
            Err(error) => {
                if token.is_cancelled() {
                    return Err(SpeechError::Cancelled);
                }
                Err(match error {
                    SpeechProviderError::Provider { message } => SpeechError::Provider(message),
                    SpeechProviderError::Cancelled => SpeechError::Cancelled,
                    SpeechProviderError::NotConfigured { .. } | SpeechProviderError::Message(_) => {
                        SpeechError::Provider(TRANSCRIBE_REWRAP_MESSAGE.to_string())
                    }
                })
            }
        }
    }

    /// Voice resolution mirrors upstream composition: explicit
    /// option, else saved preference, else the Phase 2 stub for
    /// `automatic_speech_voice` (router default, §8.2).
    pub async fn synthesize(
        &self,
        text: &str,
        token: CancellationToken,
        saved_voice: Option<&str>,
        options: SpeechSynthesisOptions,
        report: Option<SpeechUsageReporter>,
    ) -> Result<GeneratedAudio, SpeechError> {
        if token.is_cancelled() {
            return Err(SpeechError::Cancelled);
        }
        if !self.router.configured() {
            return Err(SpeechError::Setup);
        }
        let text = text.trim();
        if text.is_empty() || text.chars().count() > MAX_SYNTHESIS_CHARS {
            return Err(SpeechError::Validation);
        }
        let voice = options
            .voice
            .clone()
            .or_else(|| saved_voice.map(str::to_string))
            .or_else(|| self.router.default_voice());
        let options = SpeechSynthesisOptions { voice };
        let report = self.merged_reporter(report);
        match self
            .router
            .synthesize(text, token.clone(), report, options)
            .await
        {
            Ok(result) => {
                if token.is_cancelled() {
                    return Err(SpeechError::Cancelled);
                }
                if !valid_generated_audio(&result) {
                    // Upstream throws inside the try, so its catch
                    // re-wraps this into the generic provider error.
                    return Err(SpeechError::Provider(SYNTHESIZE_REWRAP_MESSAGE.to_string()));
                }
                Ok(result)
            }
            Err(error) => {
                if token.is_cancelled() {
                    return Err(SpeechError::Cancelled);
                }
                Err(match error {
                    SpeechProviderError::Provider { message } => SpeechError::Provider(message),
                    SpeechProviderError::Message(message)
                        if message == crate::ledger::SPENDING_LIMIT_REACHED =>
                    {
                        SpeechError::Message(message)
                    }
                    SpeechProviderError::Cancelled => SpeechError::Cancelled,
                    SpeechProviderError::NotConfigured { .. } | SpeechProviderError::Message(_) => {
                        SpeechError::Provider(SYNTHESIZE_REWRAP_MESSAGE.to_string())
                    }
                })
            }
        }
    }

    /// Begin the single-flight preview; `None` when one is already
    /// in flight (route maps that to 409).
    pub fn try_begin_preview(&self) -> Option<PreviewGuard> {
        let mut slot = lock_slot(&self.preview_slot);
        if slot.is_some() {
            return None;
        }
        let token = Arc::new(CancellationToken::new());
        *slot = Some(token.clone());
        Some(PreviewGuard {
            token: (*token).clone(),
            slot_token: token,
            slot: Arc::clone(&self.preview_slot),
        })
    }
}

fn valid_generated_audio(audio: &GeneratedAudio) -> bool {
    !audio.bytes.is_empty()
        && audio.bytes.len() <= MAX_AUDIO_BYTES
        && [
            "audio/mpeg",
            "audio/wav",
            "audio/webm",
            "audio/ogg",
            "audio/mp4",
        ]
        .contains(&audio.mime_type.as_str())
        && valid_audio_filename(&audio.file_name)
}

/// Upstream filename shape `^[\w.-]{1,100}$` with ASCII `[\w]`.
fn valid_audio_filename(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
}

/// Preview greetings, verbatim from upstream
/// `speech-settings.ts` previews table.
const PREVIEWS: &[(&str, &str)] = &[
    (
        "en",
        "Hello, I’m nod. Here’s how I sound. What would you like to work on?",
    ),
    (
        "pt",
        "Olá, sou o nod. Esta é a minha voz. Em que posso ajudar?",
    ),
    (
        "es",
        "Hola, soy nod. Así suena mi voz. ¿En qué puedo ayudarte?",
    ),
    (
        "fr",
        "Bonjour, je suis nod. Voici ma voix. Comment puis-je vous aider ?",
    ),
    (
        "de",
        "Hallo, ich bin nod. So klingt meine Stimme. Wobei kann ich helfen?",
    ),
    (
        "it",
        "Ciao, sono nod. Questa è la mia voce. Come posso aiutarti?",
    ),
    (
        "ja",
        "こんにちは、nodです。これが私の声です。何をお手伝いしましょうか。",
    ),
    ("zh", "你好，我是nod。这是我的声音。有什么我可以帮你的吗？"),
    (
        "hi",
        "नमस्ते, मैं nod हूँ। मेरी आवाज़ ऐसी है। मैं आपकी क्या मदद कर सकता हूँ?",
    ),
    ("ar", "مرحباً، أنا نود. هذا هو صوتي. كيف يمكنني مساعدتك؟"),
    (
        "ko",
        "안녕하세요, 저는 nod입니다. 제 목소리는 이렇습니다. 무엇을 도와드릴까요?",
    ),
    (
        "ru",
        "Здравствуйте, я nod. Так звучит мой голос. Чем я могу помочь?",
    ),
];

fn preview_greeting(voice_language: Option<&str>, locale: Option<&str>) -> &'static str {
    let language = voice_language.or(locale).unwrap_or("en").to_lowercase();
    let primary = language.split('-').next().unwrap_or("en");
    PREVIEWS
        .iter()
        .find(|(key, _)| *key == primary)
        .map(|(_, text)| *text)
        .unwrap_or(PREVIEWS[0].1)
}

/// Speech error → HTTP mapping (upstream global handler: typed
/// provider errors are 400 `{error}`; validation is 400 with the
/// generic supplied-values message). The spending-limit plain
/// error passes through at 400 with its message; other plain
/// errors surface as the generic 500, as upstream.
fn route_error(error: SpeechError) -> ApiError {
    match error {
        SpeechError::Setup => ApiError::new(crate::status_code(400), SPEECH_SETUP_MESSAGE),
        SpeechError::TooLong => {
            ApiError::new(crate::status_code(400), TRANSCRIPTION_TOO_LONG_MESSAGE)
        }
        SpeechError::Validation => ApiError::new(crate::status_code(400), GENERIC_SUPPLIED_MESSAGE),
        SpeechError::Provider(message) => ApiError::new(crate::status_code(400), &message),
        SpeechError::Message(message) if message == crate::ledger::SPENDING_LIMIT_REACHED => {
            ApiError::new(crate::status_code(400), &message)
        }
        SpeechError::Message(_) | SpeechError::Cancelled => {
            ApiError::internal("speech", "speech operation failed")
        }
    }
}

fn require_service(state: &AppState) -> Result<Arc<SpeechService>, ApiError> {
    state
        .speech
        .clone()
        .ok_or_else(|| route_error(SpeechError::Setup))
}

async fn read_prefs(state: &AppState) -> Result<Preferences, ApiError> {
    match &state.pool {
        Some(pool) => crate::account::read_preferences(pool, &state.owner_id)
            .await
            .map_err(|e| ApiError::internal("speech_prefs", e)),
        None => Ok(Preferences::default()),
    }
}

/// Strict JSON object body: unknown fields and malformed values
/// are the upstream Zod-strict rejection (400 generic message).
/// An empty body reads as `{}` where upstream parses
/// `request.body ?? {}`.
fn strict_body(body: &Bytes, allowed: &[&str]) -> Result<Map<String, Value>, ApiError> {
    let invalid = || ApiError::new(crate::status_code(400), GENERIC_SUPPLIED_MESSAGE);
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_slice(body).map_err(|_| invalid())?;
    let object = value.as_object().ok_or_else(invalid)?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid());
    }
    Ok(object.clone())
}

fn body_string<'a>(
    body: &'a Map<String, Value>,
    key: &str,
    max_chars: usize,
) -> Result<Option<&'a str>, ApiError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.chars().count() <= max_chars => Ok(Some(value)),
        _ => Err(ApiError::new(
            crate::status_code(400),
            GENERIC_SUPPLIED_MESSAGE,
        )),
    }
}

async fn current_speech(state: &AppState, force: bool) -> Result<Response, ApiError> {
    let service = require_service(state)?;
    let mut voices_error: Option<String> = None;
    match service
        .refresh_voices(CancellationToken::new(), force)
        .await
    {
        Ok(()) => {}
        Err(error @ SpeechError::Cancelled) => return Err(route_error(error)),
        Err(error) => {
            voices_error = Some(match error.provider_message() {
                Some(message) => message.to_string(),
                None => VOICES_LOAD_GENERIC_MESSAGE.to_string(),
            });
        }
    }
    let prefs = read_prefs(state).await?;
    let mut payload = Map::new();
    payload.insert(
        "transcription".to_string(),
        json!(service.transcription_configured()),
    );
    payload.insert("synthesis".to_string(), json!(service.configured()));
    payload.insert(
        "voices".to_string(),
        serde_json::to_value(service.voices()).unwrap_or_else(|_| json!([])),
    );
    payload.insert("speechVoice".to_string(), json!(prefs.speech_voice));
    if let Some(default_voice) = service.default_voice() {
        payload.insert("defaultVoice".to_string(), json!(default_voice));
    }
    payload.insert("speechReply".to_string(), json!(prefs.speech_reply));
    if let Some(error) = voices_error {
        payload.insert("voicesError".to_string(), json!(error));
    }
    let mut response = Json(Value::Object(payload)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

async fn get_speech(State(state): State<AppState>) -> Result<Response, ApiError> {
    current_speech(&state, false).await
}

async fn refresh_voices_handler(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    strict_body(&body, &[])?;
    current_speech(&state, true).await
}

async fn prepare_handler(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    let object = strict_body(&body, &["locale", "inputOnly"])?;
    body_string(&object, "locale", 35)?;
    let input_only = match object.get("inputOnly") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => {
            return Err(ApiError::new(
                crate::status_code(400),
                GENERIC_SUPPLIED_MESSAGE,
            ));
        }
    };
    let prefs = read_prefs(&state).await?;
    let saved_local = prefs
        .speech_voice
        .as_deref()
        .is_some_and(|voice| voice.starts_with("local:"));
    let cloud_ready = state
        .speech
        .as_ref()
        .is_some_and(|service| service.transcription_configured());
    if input_only && !saved_local && cloud_ready {
        return Ok(Json(json!({ "transcription": true })).into_response());
    }
    Err(ApiError::new(
        crate::status_code(404),
        "On-device audio is unavailable.",
    ))
}

async fn preview_handler(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    let object = strict_body(&body, &["voice", "locale"])?;
    // `voice` is required and nullable (≤128 chars); `locale` is
    // an optional ≤35-char string.
    if !object.contains_key("voice") {
        return Err(ApiError::new(
            crate::status_code(400),
            GENERIC_SUPPLIED_MESSAGE,
        ));
    }
    let voice = body_string(&object, "voice", 128)?;
    let locale = body_string(&object, "locale", 35)?.map(str::to_string);
    let service = require_service(&state)?;
    let wanted = voice
        .map(str::to_string)
        .or_else(|| service.default_voice());
    let chosen =
        wanted.and_then(|wanted| service.voices().into_iter().find(|item| item.id == wanted));
    let Some(chosen) = chosen else {
        return Err(ApiError::new(
            crate::status_code(400),
            "Choose an available voice.",
        ));
    };
    let Some(guard) = service.try_begin_preview() else {
        return Err(ApiError::new(
            crate::status_code(409),
            "A voice preview is already playing.",
        ));
    };
    let greeting = preview_greeting(chosen.language.as_deref(), locale.as_deref());
    let audio = service
        .synthesize(
            greeting,
            guard.token(),
            None,
            SpeechSynthesisOptions {
                voice: Some(chosen.id.clone()),
            },
            None,
        )
        .await
        .map_err(route_error)?;
    let mut response = audio.bytes.into_response();
    let mime = HeaderValue::from_str(&audio.mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    response.headers_mut().insert(header::CONTENT_TYPE, mime);
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/speech", axum::routing::get(get_speech))
        .route(
            "/api/speech/voices/refresh",
            axum::routing::post(refresh_voices_handler),
        )
        .route("/api/speech/prepare", axum::routing::post(prepare_handler))
        .route("/api/speech/preview", axum::routing::post(preview_handler))
}

/// Credential getter shapes handed to the provider constructors.
pub type SpeechKeyGetter = Arc<dyn Fn() -> Option<String> + Send + Sync>;
pub type SpeechConfiguredProbe = Arc<dyn Fn() -> bool + Send + Sync>;

fn env_opt(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|value| !value.is_empty())
}

/// Composition (plan §8.1, upstream composition.ts speech wiring):
/// build the three vendor providers over `Models`, assemble the
/// router, and wrap it in the validation service. Builds even
/// without `Models` — getters answer `None`/false so every
/// `configured()` is uniformly false and the routes are never
/// half-registered. Ledger recording attaches only with a pool
/// (D-ledger-1 record-only).
pub fn build_service(
    models: Option<Arc<crate::models::Models>>,
    pool: Option<PgPool>,
    owner_id: String,
) -> Arc<SpeechService> {
    let key_getter = |provider: &'static str| -> SpeechKeyGetter {
        match &models {
            Some(models) => {
                let models = Arc::clone(models);
                Arc::new(move || models.speech_api_key(provider))
            }
            None => Arc::new(|| None),
        }
    };
    let configured_probe = |provider: &'static str| -> SpeechConfiguredProbe {
        match &models {
            Some(models) => {
                let models = Arc::clone(models);
                Arc::new(move || models.speech_has_api_key(provider))
            }
            None => Arc::new(|| false),
        }
    };
    let openai_connection: Arc<
        dyn Fn() -> Option<nod_providers::speech::OpenAiConnection> + Send + Sync,
    > = match &models {
        Some(models) => {
            let models = Arc::clone(models);
            Arc::new(move || {
                models
                    .speech_openai_connection()
                    .map(|(key, region)| nod_providers::speech::OpenAiConnection { key, region })
            })
        }
        None => Arc::new(|| None),
    };

    let tts_model = env_opt("TTS_MODEL");
    let stt_model = env_opt("STT_MODEL");
    let tts_voice = env_opt("TTS_VOICE");

    let openai: Arc<dyn SpeechProvider> =
        Arc::new(nod_providers::speech::OpenAiSpeechProvider::new(
            openai_connection,
            configured_probe("openai"),
            tts_model,
            stt_model.clone(),
            tts_voice,
        ));
    let openrouter_tts: Arc<dyn SpeechProvider> =
        Arc::new(nod_providers::speech::OpenRouterSpeechProvider::new(
            key_getter("openrouter"),
            configured_probe("openrouter"),
        ));
    // Upstream prefixes a bare STT_MODEL with `openai/` for the
    // OpenRouter transcription factory (composition.ts:415-416).
    let openrouter_model = stt_model.map(|model| {
        if model.contains('/') {
            model
        } else {
            format!("openai/{model}")
        }
    });
    let openrouter_stt: Arc<dyn SpeechProvider> =
        Arc::new(nod_providers::speech::OpenRouterTranscriptionProvider::new(
            key_getter("openrouter"),
            configured_probe("openrouter"),
            openrouter_model,
        ));
    let elevenlabs: Arc<dyn SpeechProvider> =
        Arc::new(nod_providers::speech::ElevenLabsSpeechProvider::new(
            key_getter("elevenlabs"),
            configured_probe("elevenlabs"),
        ));

    let router = SpeechRouter::new(openai, openrouter_tts, openrouter_stt, elevenlabs);
    Arc::new(match pool {
        Some(pool) => SpeechService::with_ledger(router, pool, owner_id),
        None => SpeechService::new(router),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nod_shared::speech::{SpeechVoiceEngine, SpeechVoiceSource};
    use std::sync::atomic::{AtomicBool, Ordering};

    type SynthCalls = Arc<Mutex<Vec<(String, Option<String>)>>>;

    #[derive(Clone, Default)]
    struct FakeState {
        configured: Arc<AtomicBool>,
        synth_calls: SynthCalls,
        transcribe_calls: Arc<Mutex<Vec<(String, String)>>>,
        synth_texts: Arc<Mutex<Vec<String>>>,
        gate: Option<Arc<tokio::sync::Notify>>,
    }

    struct Fake {
        id: &'static str,
        state: FakeState,
        voices: Vec<SpeechVoice>,
        default: Option<String>,
        synth: Result<GeneratedAudio, SpeechProviderError>,
        transcript: Result<String, SpeechProviderError>,
        refresh_error: Option<SpeechProviderError>,
    }

    fn voice(id: &str, language: Option<&str>) -> SpeechVoice {
        SpeechVoice {
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            engine: SpeechVoiceEngine::OpenAI,
            language: language.map(str::to_string),
            source: SpeechVoiceSource::OpenAI,
        }
    }

    fn audio() -> GeneratedAudio {
        GeneratedAudio {
            bytes: vec![1, 2, 3],
            mime_type: "audio/mpeg".to_string(),
            file_name: "reply.mp3".to_string(),
        }
    }

    fn fake(id: &'static str, configured: bool) -> (Fake, FakeState) {
        let state = FakeState {
            configured: Arc::new(AtomicBool::new(configured)),
            ..Default::default()
        };
        (
            Fake {
                id,
                state: state.clone(),
                voices: Vec::new(),
                default: None,
                synth: Ok(audio()),
                transcript: Ok("hello world".to_string()),
                refresh_error: None,
            },
            state,
        )
    }

    #[async_trait::async_trait]
    impl SpeechProvider for Fake {
        fn id(&self) -> &str {
            self.id
        }
        fn configured(&self) -> bool {
            self.state.configured.load(Ordering::SeqCst)
        }
        fn voices(&self) -> Vec<SpeechVoice> {
            self.voices.clone()
        }
        fn default_voice(&self) -> Option<String> {
            self.default.clone()
        }
        async fn refresh_voices(
            &self,
            _token: CancellationToken,
            _force: bool,
        ) -> Result<(), SpeechProviderError> {
            match &self.refresh_error {
                Some(error) => Err(error.clone()),
                None => Ok(()),
            }
        }
        async fn synthesize(
            &self,
            text: &str,
            _token: CancellationToken,
            _report: Option<SpeechUsageReporter>,
            options: SpeechSynthesisOptions,
        ) -> Result<GeneratedAudio, SpeechProviderError> {
            self.state
                .synth_calls
                .lock()
                .unwrap()
                .push((text.to_string(), options.voice.clone()));
            self.state
                .synth_texts
                .lock()
                .unwrap()
                .push(text.to_string());
            if let Some(gate) = &self.state.gate {
                gate.notified().await;
            }
            self.synth.clone()
        }
        async fn transcribe(
            &self,
            audio: SpeechAudioInput,
            _token: CancellationToken,
            _report: Option<SpeechUsageReporter>,
        ) -> Result<String, SpeechProviderError> {
            self.state
                .transcribe_calls
                .lock()
                .unwrap()
                .push((audio.mime_type.clone(), audio.name.clone()));
            self.transcript.clone()
        }
    }

    fn router_with(
        openai: (Fake, FakeState),
        ortts: (Fake, FakeState),
        orstt: (Fake, FakeState),
        elevenlabs: (Fake, FakeState),
    ) -> (SpeechRouter, [FakeState; 4]) {
        (
            SpeechRouter::new(
                Arc::new(openai.0),
                Arc::new(ortts.0),
                Arc::new(orstt.0),
                Arc::new(elevenlabs.0),
            ),
            [openai.1, ortts.1, orstt.1, elevenlabs.1],
        )
    }

    fn all_fakes() -> (SpeechRouter, [FakeState; 4]) {
        router_with(
            fake("openai", true),
            fake("openrouter", true),
            fake("openrouter", true),
            fake("elevenlabs", true),
        )
    }

    fn opts(voice: Option<&str>) -> SpeechSynthesisOptions {
        SpeechSynthesisOptions {
            voice: voice.map(str::to_string),
        }
    }

    fn recording() -> SpeechAudioInput {
        SpeechAudioInput {
            bytes: vec![9],
            mime_type: "audio/webm".to_string(),
            name: "voice.webm".to_string(),
        }
    }

    // T-route-7: synthesize dispatch matrix + local refusal.
    #[tokio::test]
    async fn router_synthesize_dispatches_by_prefix_and_refuses_local() {
        let (router, states) = all_fakes();
        let token = CancellationToken::new();
        // Expected counts are cumulative: kokoro and the ElevenLabs
        // preset both route to the OpenRouter TTS fake.
        for (voice_id, expected, cumulative) in [
            ("elevenlabs-direct:abc", 3usize, 1usize),
            ("openai:coral", 0, 1),
            ("kokoro:af_heart", 1, 1),
            ("elevenlabs:sarah", 1, 2),
        ] {
            router
                .synthesize("hi", token.clone(), None, opts(Some(voice_id)))
                .await
                .unwrap();
            assert_eq!(
                states[expected].synth_calls.lock().unwrap().len(),
                cumulative,
                "{voice_id} should hit fake {expected}"
            );
        }
        let refused = router
            .synthesize("hi", token.clone(), None, opts(Some("local:af_heart")))
            .await;
        assert!(matches!(
            refused,
            Err(SpeechProviderError::Message(ref message)) if message == "That voice is unavailable."
        ));
        let total: usize = states
            .iter()
            .map(|s| s.synth_calls.lock().unwrap().len())
            .sum();
        assert_eq!(total, 4, "local voice must not reach any provider");
    }

    #[tokio::test]
    async fn router_synthesize_without_voice_uses_configured_chain() {
        // OpenRouter unconfigured: fall to OpenAI.
        let (mut oai, oai_state) = fake("openai", true);
        oai.default = Some("openai:coral".to_string());
        let (router, states) = router_with(
            (oai, oai_state),
            fake("openrouter", false),
            fake("openrouter", false),
            fake("elevenlabs", true),
        );
        router
            .synthesize("hi", CancellationToken::new(), None, opts(None))
            .await
            .unwrap();
        assert_eq!(states[0].synth_calls.lock().unwrap().len(), 1);
        assert_eq!(states[1].synth_calls.lock().unwrap().len(), 0);
        assert_eq!(states[3].synth_calls.lock().unwrap().len(), 0);
    }

    // T-route-8: transcribe dispatch, incl. saved local voice using
    // the cloud chain (documented divergence, D-localvoice-1).
    #[tokio::test]
    async fn router_transcribe_dispatches_by_saved_voice() {
        let (router, states) = all_fakes();
        let token = CancellationToken::new();
        router
            .transcribe(
                recording(),
                token.clone(),
                Some("elevenlabs-direct:x"),
                None,
            )
            .await
            .unwrap();
        assert_eq!(states[3].transcribe_calls.lock().unwrap().len(), 1);
        router
            .transcribe(recording(), token.clone(), Some("local:af_heart"), None)
            .await
            .unwrap();
        assert_eq!(states[0].transcribe_calls.lock().unwrap().len(), 1);
        router
            .transcribe(recording(), token.clone(), None, None)
            .await
            .unwrap();
        assert_eq!(states[0].transcribe_calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn router_transcribe_falls_back_when_openai_unconfigured() {
        let (router, states) = router_with(
            fake("openai", false),
            fake("openrouter", false),
            fake("openrouter", true),
            fake("elevenlabs", true),
        );
        router
            .transcribe(recording(), CancellationToken::new(), None, None)
            .await
            .unwrap();
        assert_eq!(states[2].transcribe_calls.lock().unwrap().len(), 1);
    }

    // T-route-2 (router half): voices order EL→OR→OAI configured
    // only; defaultVoice priority OR→OAI→EL.
    #[test]
    fn router_voices_order_and_default_priority() {
        let (mut el, _) = fake("elevenlabs", true);
        el.voices = vec![voice("elevenlabs-direct:a", None)];
        el.default = Some("elevenlabs-direct:a".to_string());
        let (mut or, _) = fake("openrouter", true);
        or.voices = vec![voice("kokoro:af_heart", None)];
        or.default = Some("elevenlabs:sarah".to_string());
        let (mut oai, _) = fake("openai", true);
        oai.voices = vec![voice("openai:coral", None)];
        oai.default = Some("openai:coral".to_string());
        let (router, _) = router_with(
            (oai, FakeState::default()),
            (or, FakeState::default()),
            fake("openrouter", true),
            (el, FakeState::default()),
        );
        // Rebuild states properly: voices come from the fakes above.
        let ids: Vec<String> = router.voices().into_iter().map(|v| v.id).collect();
        assert_eq!(
            ids,
            ["elevenlabs-direct:a", "kokoro:af_heart", "openai:coral"]
        );
        assert_eq!(router.default_voice().as_deref(), Some("elevenlabs:sarah"));
        assert!(router.configured());
        assert!(router.transcription_configured());
    }

    #[test]
    fn router_unconfigured_hides_voices_and_defaults() {
        let (mut el, el_state) = fake("elevenlabs", false);
        el.voices = vec![voice("elevenlabs-direct:a", None)];
        el.default = Some("elevenlabs-direct:a".to_string());
        let (router, _) = router_with(
            fake("openai", false),
            fake("openrouter", false),
            fake("openrouter", false),
            (el, el_state),
        );
        assert!(router.voices().is_empty());
        assert_eq!(router.default_voice(), None);
        assert!(!router.configured());
        assert!(!router.transcription_configured());
    }

    fn service_with_openai(
        configured: bool,
        synth: Result<GeneratedAudio, SpeechProviderError>,
        transcript: Result<String, SpeechProviderError>,
    ) -> (SpeechService, FakeState) {
        let (mut fake_openai, state) = fake("openai", configured);
        fake_openai.synth = synth;
        fake_openai.transcript = transcript;
        fake_openai.default = Some("openai:coral".to_string());
        let (router, _) = router_with(
            (fake_openai, state.clone()),
            fake("openrouter", false),
            fake("openrouter", false),
            fake("elevenlabs", false),
        );
        (SpeechService::new(router), state)
    }

    // T-svc-1: transcribe gates and re-wrapping.
    #[tokio::test]
    async fn service_transcribe_gates_and_rewraps() {
        let token = CancellationToken::new();
        let (service, _) = service_with_openai(false, Ok(audio()), Ok("hi".to_string()));
        assert_eq!(
            service
                .transcribe(recording(), token.clone(), None, None)
                .await,
            Err(SpeechError::Setup)
        );

        let (service, _) = service_with_openai(true, Ok(audio()), Ok("hi".to_string()));
        let empty = SpeechAudioInput {
            bytes: Vec::new(),
            mime_type: "audio/webm".to_string(),
            name: "v.webm".to_string(),
        };
        assert_eq!(
            service.transcribe(empty, token.clone(), None, None).await,
            Err(SpeechError::Message(
                "The voice message cannot be transcribed.".to_string()
            ))
        );
        let oversize = SpeechAudioInput {
            bytes: vec![0u8; MAX_RECORDING_BYTES + 1],
            mime_type: "audio/webm".to_string(),
            name: "v.webm".to_string(),
        };
        assert!(matches!(
            service
                .transcribe(oversize, token.clone(), None, None)
                .await,
            Err(SpeechError::Message(_))
        ));
        let wrong_mime = SpeechAudioInput {
            bytes: vec![1],
            mime_type: "video/mp4".to_string(),
            name: "v.mp4".to_string(),
        };
        assert!(matches!(
            service
                .transcribe(wrong_mime, token.clone(), None, None)
                .await,
            Err(SpeechError::Message(_))
        ));

        let (service, _) = service_with_openai(true, Ok(audio()), Ok("  ".to_string()));
        assert_eq!(
            service
                .transcribe(recording(), token.clone(), None, None)
                .await,
            Err(SpeechError::Provider(
                "No speech was detected. Check your microphone and record again.".to_string()
            ))
        );
        let (service, _) =
            service_with_openai(true, Ok(audio()), Ok("a".repeat(MAX_TRANSCRIPT_CHARS + 1)));
        assert_eq!(
            service
                .transcribe(recording(), token.clone(), None, None)
                .await,
            Err(SpeechError::TooLong)
        );
        let (service, _) = service_with_openai(
            true,
            Ok(audio()),
            Err(SpeechProviderError::Message("boom".to_string())),
        );
        assert_eq!(
            service
                .transcribe(recording(), token.clone(), None, None)
                .await,
            Err(SpeechError::Provider(
                "The recording could not be transcribed. Try again or send a text message."
                    .to_string()
            ))
        );
        // Typed provider errors pass through unchanged.
        let (service, _) = service_with_openai(
            true,
            Ok(audio()),
            Err(SpeechProviderError::Provider {
                message: "typed".to_string(),
            }),
        );
        assert_eq!(
            service
                .transcribe(recording(), token.clone(), None, None)
                .await,
            Err(SpeechError::Provider("typed".to_string()))
        );
        // Trimming on success.
        let (service, _) = service_with_openai(true, Ok(audio()), Ok("  hello  ".to_string()));
        assert_eq!(
            service.transcribe(recording(), token, None, None).await,
            Ok("hello".to_string())
        );
    }

    // T-svc-2: synthesize validation. Bad provider results throw
    // upstream inside the try, so the surface error is the generic
    // rewrap (see service code comment).
    #[tokio::test]
    async fn service_synthesize_validates_text_and_result() {
        let token = CancellationToken::new();
        let (service, state) = service_with_openai(true, Ok(audio()), Ok("hi".to_string()));
        assert_eq!(
            service
                .synthesize("   ", token.clone(), None, opts(None), None)
                .await,
            Err(SpeechError::Validation)
        );
        assert_eq!(
            service
                .synthesize(
                    &"a".repeat(MAX_SYNTHESIS_CHARS + 1),
                    token.clone(),
                    None,
                    opts(None),
                    None
                )
                .await,
            Err(SpeechError::Validation)
        );
        // Saved voice resolution when no explicit option.
        service
            .synthesize("hello", token.clone(), Some("openai:ash"), opts(None), None)
            .await
            .unwrap();
        {
            let calls = state.synth_calls.lock().unwrap();
            assert_eq!(calls.last().unwrap().1.as_deref(), Some("openai:ash"));
        }
        // Explicit option beats saved voice.
        service
            .synthesize(
                "hello",
                token.clone(),
                Some("openai:ash"),
                opts(Some("openai:echo")),
                None,
            )
            .await
            .unwrap();
        {
            let calls = state.synth_calls.lock().unwrap();
            assert_eq!(calls.last().unwrap().1.as_deref(), Some("openai:echo"));
        }

        let bad_mime = GeneratedAudio {
            bytes: vec![1],
            mime_type: "text/plain".to_string(),
            file_name: "reply.txt".to_string(),
        };
        let (service, _) = service_with_openai(true, Ok(bad_mime), Ok("hi".to_string()));
        assert_eq!(
            service
                .synthesize("hello", token.clone(), None, opts(None), None)
                .await,
            Err(SpeechError::Provider(
                "Audio could not be generated. Try again or choose another voice.".to_string()
            ))
        );
        let long_name = GeneratedAudio {
            file_name: "a".repeat(101),
            ..audio()
        };
        let (service, _) = service_with_openai(true, Ok(long_name), Ok("hi".to_string()));
        assert!(matches!(
            service
                .synthesize("hello", token.clone(), None, opts(None), None)
                .await,
            Err(SpeechError::Provider(_))
        ));
        let hundred_name = GeneratedAudio {
            file_name: format!("{}.ogg", "a".repeat(96)),
            mime_type: "audio/ogg".to_string(),
            ..audio()
        };
        let (service, _) = service_with_openai(true, Ok(hundred_name), Ok("hi".to_string()));
        assert!(
            service
                .synthesize("hello", token.clone(), None, opts(None), None)
                .await
                .is_ok()
        );
        let slash_name = GeneratedAudio {
            file_name: "a/b.mp3".to_string(),
            ..audio()
        };
        let (service, _) = service_with_openai(true, Ok(slash_name), Ok("hi".to_string()));
        assert!(matches!(
            service
                .synthesize("hello", token.clone(), None, opts(None), None)
                .await,
            Err(SpeechError::Provider(_))
        ));
        // Spending-limit plain errors pass through; setup gate first.
        let (service, _) = service_with_openai(
            true,
            Err(SpeechProviderError::Message(
                crate::ledger::SPENDING_LIMIT_REACHED.to_string(),
            )),
            Ok("hi".to_string()),
        );
        assert_eq!(
            service
                .synthesize("hello", token.clone(), None, opts(None), None)
                .await,
            Err(SpeechError::Message(
                crate::ledger::SPENDING_LIMIT_REACHED.to_string()
            ))
        );
        let (service, _) = service_with_openai(false, Ok(audio()), Ok("hi".to_string()));
        assert_eq!(
            service
                .synthesize("hello", token, None, opts(None), None)
                .await,
            Err(SpeechError::Setup)
        );
    }

    #[test]
    fn preview_slot_is_single_flight() {
        let (router, _) = all_fakes();
        let service = SpeechService::new(router);
        let first = service.try_begin_preview().expect("first preview begins");
        assert!(service.try_begin_preview().is_none());
        let token = first.token();
        drop(first);
        assert!(token.is_cancelled(), "drop cancels the preview token");
        assert!(service.try_begin_preview().is_some());
    }

    #[test]
    fn preview_greeting_picks_language() {
        assert_eq!(
            preview_greeting(Some("pt-BR"), None),
            "Olá, sou o nod. Esta é a minha voz. Em que posso ajudar?"
        );
        assert!(preview_greeting(None, Some("de-DE")).starts_with("Hallo"));
        assert!(preview_greeting(None, Some("xx-YY")).starts_with("Hello"));
        assert!(preview_greeting(Some("zh-CN"), Some("es")).starts_with("你好"));
    }

    #[test]
    fn filename_shape_boundaries() {
        assert!(valid_audio_filename("reply.mp3"));
        assert!(valid_audio_filename(&"a".repeat(100)));
        assert!(!valid_audio_filename(&"a".repeat(101)));
        assert!(!valid_audio_filename(""));
        assert!(!valid_audio_filename("a/b.mp3"));
        assert!(!valid_audio_filename("a b.mp3"));
    }
}
