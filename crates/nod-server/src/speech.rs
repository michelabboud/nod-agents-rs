//! Speech service, router and settings routes (port of upstream
//! `src/server/speech.ts`, `speech-router.ts` and
//! `speech-settings.ts`): cloud STT/TTS validation wrapper, vendor
//! dispatch, and the `/api/speech*` HTTP surface.
//!
//! Checkpoint 1.19.0 decisions carried here (plan §12/§13), as
//! amended by Phase 4 Slice 7 (channels + audio) and GAP-2 (B2/B3):
//! - D-local-1 superseded: the router has an optional local slot
//!   (`SpeechRouter::with_local`) holding the sidecar provider from
//!   `nod-providers` (`LocalSpeechProvider`). Absent the slot,
//!   `local:*` synthesis still fails loud and transcription uses the
//!   cloud chain; with the slot installed, `local:*` is forced to it
//!   (fail-closed, never a silent cloud substitute). The same
//!   provider is threaded into `SpeechService` as
//!   `LocalSpeechControls` so the prepare route and the
//!   `local`/`localInput` status fields reach the persistent
//!   sidecar (GAP-2 B2; absent-binary divergence D-localvoice-1
//!   stays documented on the router).
//! - D-inputfmt-1 reversed by GAP-2 B3: `transcriptionFormat` is
//!   emitted (`"wav"`) iff the selected model reads native audio,
//!   the saved voice is `local:`, or no cloud transcription is
//!   configured — upstream `composition.ts` `speechInputFormat`.
//! - D-ledger-1: ledger is record-only (no synchronous spending
//!   check exists in Rust `ledger.rs`); the preparation-block
//!   clause belongs to Phase 4 thread plumbing.
//! - D-audiomsg-1 superseded: `POST /api/messages/audio` lands here
//!   (Slice 7 research upstream §5.1 / rust §3.4) over the landed
//!   `prepare_attachments`/`persist_submission` intake hooks. The
//!   verification-code pre-submit path is diverted fail-closed on
//!   this route (see `submit_audio_message`): a code-bearing
//!   transcript never submits as an ordinary message.
//! - `automatic_speech_voice` is stubbed to the router default
//!   (Phase 4 owns language matching, plan §8.2). GAP-2 C3
//!   CLASSIFY-DEFER: this is upstream's own fallback when its
//!   decisions-model review fails; implementing the review is
//!   gated on the G15 decisions provider landing.
//! - Char counts use Rust scalar counts, not upstream UTF-16
//!   lengths (V-truncate-1 conscious choice; differs only for
//!   astral-plane characters at the caps).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Multipart, State};
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
pub use nod_ports::speech::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechSynthesisOptions,
    SpeechUsageEvent, SpeechUsageReporter,
};
use sha2::{Digest, Sha256};
pub use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use nod_providers::speech::{LocalSpeechControls, LocalSpeechState, LocalSpeechStatus};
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
/// rethrow in upstream catches. `NotConfigured` preserves the
/// provider-layer pre-send refusal (missing key, unavailable
/// voice) instead of collapsing it into a post-send provider
/// failure, so synthesis callers can tell "never sent" apart
/// from "sent, outcome unknown".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpeechError {
    Setup,
    TooLong,
    Validation,
    Provider(String),
    Message(String),
    NotConfigured(String),
    Cancelled,
}

impl SpeechError {
    fn provider_message(&self) -> Option<&str> {
        match self {
            SpeechError::Setup => Some(SPEECH_SETUP_MESSAGE),
            SpeechError::TooLong => Some(TRANSCRIPTION_TOO_LONG_MESSAGE),
            SpeechError::Provider(message) | SpeechError::NotConfigured(message) => Some(message),
            _ => None,
        }
    }

    /// True only when the failure is definitely pre-send for a
    /// synthesis request: setup/validation gates and preserved
    /// not-configured or spending-limit refusals never reached a
    /// provider. `Cancelled` is excluded because post-send
    /// cancellation surfaces identically; callers that must
    /// distinguish check their token before dispatch. `TooLong`
    /// is a post-recognition length gate and is never produced
    /// by synthesize.
    pub fn is_not_run(&self) -> bool {
        match self {
            SpeechError::Setup | SpeechError::Validation | SpeechError::NotConfigured(_) => true,
            SpeechError::Message(message) => message == crate::ledger::SPENDING_LIMIT_REACHED,
            SpeechError::Provider(_) | SpeechError::TooLong | SpeechError::Cancelled => false,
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

/// Vendor dispatch (port of `speech-router.ts`). Holds the three
/// TTS providers plus the separate OpenRouter STT-only provider and
/// the optional Slice 7 local sidecar slot.
pub struct SpeechRouter {
    openai: Arc<dyn SpeechProvider>,
    openrouter_tts: Arc<dyn SpeechProvider>,
    openrouter_stt: Arc<dyn SpeechProvider>,
    elevenlabs: Arc<dyn SpeechProvider>,
    local: Option<Arc<dyn SpeechProvider>>,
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
            local: None,
        }
    }

    /// Install the local sidecar provider (Slice 7 seam B). Without
    /// it, `local:*` voices keep the pre-Slice-7 fail-loud/cloud
    /// behavior exactly.
    pub fn with_local(mut self, local: Arc<dyn SpeechProvider>) -> Self {
        self.local = Some(local);
        self
    }

    pub fn configured(&self) -> bool {
        self.openrouter_tts.configured()
            || self.openai.configured()
            || self.elevenlabs.configured()
            || self.local.as_ref().is_some_and(|local| local.configured())
    }

    pub fn transcription_configured(&self) -> bool {
        self.openai.configured()
            || self.openrouter_stt.configured()
            || self.elevenlabs.configured()
            || self
                .local
                .as_ref()
                .is_some_and(|local| local.transcription_configured())
    }

    /// Cloud-only transcription configured (OpenAI, OpenRouter-STT
    /// and ElevenLabs), excluding the local slot. Used by the
    /// GAP-2 B3 `transcriptionFormat` rule's "no cloud speech
    /// configured" clause (upstream `composition.ts` checks exactly
    /// these three providers).
    pub fn cloud_transcription_configured(&self) -> bool {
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
        if let Some(local) = &self.local
            && local.configured()
        {
            voices.extend(local.voices());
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
        } else if let Some(local) = &self.local
            && local.configured()
        {
            local.default_voice()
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
                // Upstream dispatch: `local:` goes to the local
                // provider only. With no local slot installed it
                // fails loud (D-localvoice-1) — never silently route
                // a local voice to a cloud vendor.
                match &self.local {
                    Some(local) => &**local,
                    None => {
                        return Err(SpeechProviderError::NotConfigured {
                            message: VOICE_UNAVAILABLE_MESSAGE.to_string(),
                        });
                    }
                }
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
                } else if let Some(local) = &self.local
                    && local.configured()
                {
                    &**local
                } else {
                    return Err(SpeechProviderError::NotConfigured {
                        message: VOICE_UNAVAILABLE_MESSAGE.to_string(),
                    });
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
        // Upstream: a saved `local:` voice forces the local provider
        // (its setup error surfaces, no silent cloud fallback). That
        // forcing applies only when a local slot is installed; with
        // none, the saved voice uses the cloud chain (D-localvoice-1)
        // so a stale preference cannot break transcription.
        if saved_voice.is_some_and(|v| v.starts_with("local:"))
            && let Some(local) = &self.local
        {
            return local.transcribe(audio, token, report).await;
        }
        let selected: &dyn SpeechProvider =
            if saved_voice.is_some_and(|v| v.starts_with("elevenlabs-direct:")) {
                &*self.elevenlabs
            } else if self.openai.configured() {
                &*self.openai
            } else if self.openrouter_stt.configured() {
                &*self.openrouter_stt
            } else if self.elevenlabs.configured() {
                &*self.elevenlabs
            } else if let Some(local) = &self.local
                && local.transcription_configured()
            {
                &**local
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
    /// GAP-2 B2: on-device prepare/status controls (upstream
    /// `options.local` in `speech-settings.ts`), the same
    /// `LocalSpeechProvider` instance installed in the router's
    /// local slot. `None` keeps the prepare route on its 404
    /// branch and omits `local`/`localInput` from payloads, byte
    /// for byte as before.
    local_controls: Option<Arc<dyn LocalSpeechControls>>,
    /// In-flight prepare tokens (upstream `preparations` set):
    /// `pause()` cancels them at shutdown; the prepare handler
    /// unregisters on completion.
    prepare_tokens: Arc<Mutex<Vec<Arc<CancellationToken>>>>,
    preview_slot: Arc<Mutex<Option<Arc<CancellationToken>>>>,
    /// Slice 7 audio `pause()` registry (upstream
    /// `audio-messages.ts:55-76`): in-flight audio submissions hold
    /// a token here; `pause()` cancels them all (route maps the
    /// cancellation to 409) and rejects new submissions while
    /// suspended. Wired to process shutdown in `main.rs`.
    audio_tokens: Arc<Mutex<Vec<Arc<CancellationToken>>>>,
    audio_suspended: Arc<std::sync::atomic::AtomicBool>,
}

impl SpeechService {
    pub fn new(router: SpeechRouter) -> Self {
        Self {
            router: Arc::new(router),
            ledger: None,
            local_controls: None,
            prepare_tokens: Arc::new(Mutex::new(Vec::new())),
            preview_slot: Arc::new(Mutex::new(None)),
            audio_tokens: Arc::new(Mutex::new(Vec::new())),
            audio_suspended: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Record-only ledger wiring (D-ledger-1).
    pub fn with_ledger(router: SpeechRouter, pool: PgPool, owner_id: String) -> Self {
        Self {
            router: Arc::new(router),
            ledger: Some(ledger_reporter(pool, owner_id)),
            local_controls: None,
            prepare_tokens: Arc::new(Mutex::new(Vec::new())),
            preview_slot: Arc::new(Mutex::new(None)),
            audio_tokens: Arc::new(Mutex::new(Vec::new())),
            audio_suspended: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Install the on-device controls (GAP-2 B2): the same
    /// provider instance that occupies the router's local slot.
    /// Without it the prepare route answers upstream's 404 and
    /// status payloads omit `local`/`localInput`.
    pub fn with_local_controls(mut self, controls: Arc<dyn LocalSpeechControls>) -> Self {
        self.local_controls = Some(controls);
        self
    }

    pub fn local_controls(&self) -> Option<&Arc<dyn LocalSpeechControls>> {
        self.local_controls.as_ref()
    }

    /// Register one in-flight prepare token (shutdown cancels
    /// every registered token via `pause()`).
    fn register_prepare_token(&self) -> Arc<CancellationToken> {
        let token = Arc::new(CancellationToken::new());
        let mut tokens = match self.prepare_tokens.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tokens.push(token.clone());
        token
    }

    fn unregister_prepare_token(&self, token: &Arc<CancellationToken>) {
        let mut tokens = match self.prepare_tokens.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tokens.retain(|current| !Arc::ptr_eq(current, token));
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

    pub fn cloud_transcription_configured(&self) -> bool {
        self.router.cloud_transcription_configured()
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
                    // Pre-send refusals keep their identity instead
                    // of collapsing into the post-send provider
                    // rewrap: the request never reached a provider.
                    SpeechProviderError::NotConfigured { message } => {
                        SpeechError::NotConfigured(message)
                    }
                    SpeechProviderError::Message(message)
                        if message == VOICE_UNAVAILABLE_MESSAGE =>
                    {
                        SpeechError::NotConfigured(message)
                    }
                    SpeechProviderError::Cancelled => SpeechError::Cancelled,
                    SpeechProviderError::Message(_) => {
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

    /// Suspend audio intake (upstream audio `pause()`): cancels
    /// every in-flight transcription token and rejects new audio
    /// submissions until the process ends (shutdown wiring in
    /// `main.rs`). Idempotent.
    pub fn pause(&self) {
        self.audio_suspended
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let tokens = match self.audio_tokens.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        for token in tokens.iter() {
            token.cancel();
        }
        // GAP-2 B2: abort in-flight prepares at shutdown too
        // (upstream `preparations` set on `preClose`). The local
        // sidecar child itself is process-lifetime state owned by
        // the provider; cancelling the prepare token kills its
        // active job, and process exit reaps the child.
        let prepare_tokens = match self.prepare_tokens.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        for token in prepare_tokens.iter() {
            token.cancel();
        }
    }

    pub fn audio_paused(&self) -> bool {
        self.audio_suspended
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Begin one audio submission; `None` while suspended (route
    /// maps that to 409). The guard unregisters on drop without
    /// cancelling — only `pause()` cancels.
    pub fn begin_audio(&self) -> Option<AudioGuard> {
        if self.audio_paused() {
            return None;
        }
        let token = Arc::new(CancellationToken::new());
        {
            let mut tokens = match self.audio_tokens.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            // Re-check under the lock so a racing `pause()` either
            // sees this token in its sweep or this call refuses.
            if self.audio_paused() {
                return None;
            }
            tokens.push(token.clone());
        }
        Some(AudioGuard {
            token: (*token).clone(),
            slot_token: token,
            tokens: Arc::clone(&self.audio_tokens),
        })
    }
}

/// Registration handle for one in-flight audio submission (see
/// `SpeechService::begin_audio`).
pub struct AudioGuard {
    token: CancellationToken,
    slot_token: Arc<CancellationToken>,
    tokens: Arc<Mutex<Vec<Arc<CancellationToken>>>>,
}

impl AudioGuard {
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }
}

impl Drop for AudioGuard {
    fn drop(&mut self) {
        let mut tokens = match self.tokens.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        tokens.retain(|current| !Arc::ptr_eq(current, &self.slot_token));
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
        // Pre-send refusals surface exactly like the provider
        // rewrap they used to collapse into, so HTTP clients see
        // no change; only in-process callers distinguish them.
        SpeechError::NotConfigured(_) => {
            ApiError::new(crate::status_code(400), SYNTHESIZE_REWRAP_MESSAGE)
        }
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

/// GAP-2 B3 `transcriptionFormat` rule (upstream
/// `composition.ts` `speechInputFormat`, reversing D-inputfmt-1):
/// `"wav"` iff the selected model reads native audio, or the
/// saved voice is `local:`, or no cloud transcription provider is
/// configured; otherwise the field is omitted (`None`). The
/// client records WAV whenever the local STT or a native-audio
/// model will consume the recording.
fn transcription_format(
    model_audio: bool,
    saved_voice: Option<&str>,
    cloud_configured: bool,
) -> Option<&'static str> {
    let saved_local = saved_voice.is_some_and(|voice| voice.starts_with("local:"));
    (model_audio || saved_local || !cloud_configured).then_some("wav")
}

/// Whether the currently selected model reads native audio
/// (upstream `selected?.audio`; Rust `ModelDefinition::audio()`),
/// read from the models snapshot — no database access.
fn selected_model_audio(state: &AppState) -> bool {
    let Some(models) = state.models.as_ref() else {
        return false;
    };
    let cache = models.snapshot();
    let Some(selection) = cache.selection.as_ref() else {
        return false;
    };
    cache
        .rows
        .iter()
        .find(|row| row.record.id == selection.connection_id)
        .and_then(|row| {
            row.record
                .models
                .iter()
                .find(|model| model.id() == selection.model_id)
        })
        .is_some_and(|model| model.audio())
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
    let saved_local = prefs
        .speech_voice
        .as_deref()
        .is_some_and(|voice| voice.starts_with("local:"));
    // GAP-2 B2 (upstream `current()`): a saved `local:` voice keys
    // transcription readiness off the local INPUT status; every
    // other saved voice uses the cloud-inclusive router flag.
    let transcription = if saved_local {
        service
            .local_controls()
            .is_some_and(|controls| controls.transcription_status().is_ready())
    } else {
        service.transcription_configured()
    };
    let mut payload = Map::new();
    payload.insert("transcription".to_string(), json!(transcription));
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
    if let Some(controls) = service.local_controls() {
        payload.insert(
            "local".to_string(),
            serde_json::to_value(controls.status())
                .unwrap_or_else(|_| json!({"state": "not_downloaded"})),
        );
        payload.insert(
            "localInput".to_string(),
            serde_json::to_value(controls.transcription_status())
                .unwrap_or_else(|_| json!({"state": "not_downloaded"})),
        );
    }
    if let Some(format) = transcription_format(
        selected_model_audio(state),
        prefs.speech_voice.as_deref(),
        service.cloud_transcription_configured(),
    ) {
        payload.insert("transcriptionFormat".to_string(), json!(format));
    }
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
    let format = transcription_format(
        selected_model_audio(&state),
        prefs.speech_voice.as_deref(),
        state
            .speech
            .as_ref()
            .is_some_and(|service| service.cloud_transcription_configured()),
    );
    // Cloud shortcut (upstream): an input-only prepare with a
    // non-local saved voice is already satisfied by cloud STT.
    if input_only && !saved_local && cloud_ready {
        let mut payload = Map::new();
        payload.insert("transcription".to_string(), json!(true));
        if let Some(format) = format {
            payload.insert("transcriptionFormat".to_string(), json!(format));
        }
        return Ok(Json(Value::Object(payload)).into_response());
    }
    // GAP-2 B2: reach the persistent local sidecar through the
    // controls port (previously this route never called
    // `prepare` at all). No controls installed = upstream's 404.
    let Some(service) = state.speech.clone() else {
        return Err(ApiError::new(
            crate::status_code(404),
            "On-device audio is unavailable.",
        ));
    };
    let Some(controls) = service.local_controls().cloned() else {
        return Err(ApiError::new(
            crate::status_code(404),
            "On-device audio is unavailable.",
        ));
    };
    // Client-disconnect cancellation rides the handler future's
    // drop upstream (`reply.raw.once('close')`); axum exposes no
    // equivalent here, so the token is tied to the shutdown
    // registry (`pause()`) and dropping this future abandons the
    // await while the provider-side job continues to its status
    // update. Documented divergence, bounded to abandoned
    // prepares.
    let token = service.register_prepare_token();
    let result = if input_only {
        controls.prepare_transcription((*token).clone()).await
    } else {
        controls.prepare((*token).clone()).await
    };
    service.unregister_prepare_token(&token);
    match result {
        Ok(()) => {
            let mut payload = Map::new();
            payload.insert(
                "local".to_string(),
                serde_json::to_value(controls.status())
                    .unwrap_or_else(|_| json!({"state": "not_downloaded"})),
            );
            payload.insert(
                "localInput".to_string(),
                serde_json::to_value(controls.transcription_status())
                    .unwrap_or_else(|_| json!({"state": "not_downloaded"})),
            );
            payload.insert("transcription".to_string(), json!(true));
            if let Some(format) = format {
                payload.insert("transcriptionFormat".to_string(), json!(format));
            }
            Ok(Json(Value::Object(payload)).into_response())
        }
        Err(error) => {
            tracing::error!(
                event = "speech_prepare_failed",
                input_only = input_only,
                error = %error.message_text(),
                stderr_tail = %controls.stderr_tail(),
                "local speech preparation failed"
            );
            if error.is_cancelled() {
                Err(ApiError::internal(
                    "speech_prepare",
                    "speech preparation was cancelled",
                ))
            } else {
                // Upstream `SpeechProviderError.statusCode = 400`.
                Err(ApiError::new(crate::status_code(400), error.message_text()))
            }
        }
    }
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

/// Upstream audio route caps (`audio-messages.ts:94-102`): one
/// audio part ≤25 MiB (the `MAX_RECORDING_BYTES` gate above), one
/// `message` field ≤8 MiB, two parts total.
const AUDIO_MESSAGE_FIELD_BYTES: usize = 8 * 1024 * 1024;
const AUDIO_TEXT_CHARS: usize = 100_000;
const AUDIO_OVERALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
const AUDIO_CHOOSE_MESSAGE: &str = "Choose an audio recording to send.";
const AUDIO_CONFLICT_MESSAGE: &str =
    "This recording may already be in the conversation. Reload before sending another recording.";
const AUDIO_CANCELLED_MESSAGE: &str = "This voice message was cancelled.";

/// Verification-accept constants for the audio diversion (design
/// 2026-12-15 §2/§7): the masked receipt text and the
/// `securityCodeOnly` 409 text. No diverted response or stored row
/// may carry the submitted text or code.
const VERIFICATION_MASKED_TEXT: &str = "Security code sent securely.";
const VERIFICATION_UNAVAILABLE_STATUS: &str = "unavailable";
const VERIFICATION_SECURITY_CODE_ONLY_MESSAGE: &str = "Send just the card's security code.";

/// Speech-side verification screening outcome. The shared accept
/// service (design §10, `chat_verification`) does not exist on
/// this base, so the audio route screens with the landed
/// classifiers and fails closed: extractable codes take the
/// masked-receipt diversion (stored text is the masked constant
/// only, `verificationStatus="unavailable"` because no entry was
/// attempted), while a presented id without an extractable code,
/// a presented id with attachments, or a code arriving as a
/// question answer takes the upstream `securityCodeOnly` 409.
/// Pending-match fall-through for ordinary prose arrives with
/// the core accept service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AudioVerificationScreen {
    Ordinary,
    MaskedUnavailable,
    SecurityCodeOnly,
}

fn screen_audio_verification(
    parts: &[&str],
    presented_id: bool,
    has_attachments: bool,
    has_question_answer: bool,
) -> AudioVerificationScreen {
    use crate::payments::VerificationReply;
    let extractable = parts.iter().any(|part| {
        matches!(
            crate::payments::classify_verification_reply(part),
            VerificationReply::Code(_) | VerificationReply::Wrapped
        ) || crate::payments::security_code_in(part).is_some()
    });
    if presented_id && (!extractable || has_attachments) {
        return AudioVerificationScreen::SecurityCodeOnly;
    }
    if extractable && has_question_answer {
        return AudioVerificationScreen::SecurityCodeOnly;
    }
    if extractable {
        return AudioVerificationScreen::MaskedUnavailable;
    }
    AudioVerificationScreen::Ordinary
}

fn audio_bad_request(message: &str) -> ApiError {
    ApiError::new(crate::status_code(400), message)
}

fn audio_conflict() -> ApiError {
    ApiError::new(crate::status_code(409), AUDIO_CONFLICT_MESSAGE)
}

/// Upstream fingerprint (`audio-messages.ts:141-145`):
/// `sha256(JSON{input, mimeType, name} ‖ 0x00 ‖ bytes)`, hex.
fn audio_fingerprint(input: &Value, mime_type: &str, name: &str, bytes: &[u8]) -> String {
    let header = json!({ "input": input, "mimeType": mime_type, "name": name }).to_string();
    let mut hasher = Sha256::new();
    hasher.update(header.as_bytes());
    hasher.update([0u8]);
    hasher.update(bytes);
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[derive(Debug, Default)]
struct AudioMessageInput {
    text: String,
    display_text: Option<String>,
    attachment_ids: Vec<Uuid>,
    reply_to_message_id: Option<Uuid>,
    reply_quote: Option<String>,
    seen_message_id: Option<Uuid>,
    question_answer: Option<Value>,
    verification_request_id: Option<Uuid>,
    client_message_id: Uuid,
    thread_id: Uuid,
    chat_cleared_at: Option<Option<time::OffsetDateTime>>,
    raw: Value,
}

/// Strict `message` field parse (upstream `messageInput` + required
/// `clientMessageId`/`threadId` extension): unknown fields, a second
/// id shape, `approvalAnswer`, `cardChoice`, or a `questionAnswer`
/// carrying `choiceIds` are all 400. `chatClearedAt` arrives as an
/// RFC3339 string; a present-but-null value pins the pre-clear NULL.
fn parse_audio_input(raw: &Value) -> Result<AudioMessageInput, ApiError> {
    let object = raw
        .as_object()
        .ok_or_else(|| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?;
    const ALLOWED: &[&str] = &[
        "text",
        "displayText",
        "attachmentIds",
        "replyToMessageId",
        "questionAnswer",
        "cardChoice",
        "approvalAnswer",
        "replyQuote",
        "seenMessageId",
        "clientMessageId",
        "threadId",
        "chatClearedAt",
        "verificationRequestId",
    ];
    if object.keys().any(|key| !ALLOWED.contains(&key.as_str())) {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    let required_uuid = |key: &str| -> Result<Uuid, ApiError> {
        object
            .get(key)
            .and_then(Value::as_str)
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or_else(|| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))
    };
    let optional_uuid = |key: &str| -> Result<Option<Uuid>, ApiError> {
        match object.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Uuid::parse_str(value)
                .map(Some)
                .map_err(|_| audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
            Some(_) => Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
        }
    };
    let optional_string = |key: &str| -> Result<Option<String>, ApiError> {
        match object.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(_) => Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
        }
    };
    if object.get("approvalAnswer").is_some_and(|v| !v.is_null()) {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    if object.get("cardChoice").is_some_and(|v| !v.is_null()) {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    let text = optional_string("text")?.unwrap_or_default();
    let text = text.trim().to_string();
    if text.chars().count() > AUDIO_TEXT_CHARS || text == "/clear" {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    let reply_quote = optional_string("replyQuote")?;
    if reply_quote
        .as_deref()
        .is_some_and(|quote| quote.chars().count() > 4000)
    {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    let mut attachment_ids = Vec::new();
    match object.get("attachmentIds") {
        None | Some(Value::Null) => {}
        Some(Value::Array(items)) => {
            for item in items {
                let id = item
                    .as_str()
                    .and_then(|value| Uuid::parse_str(value).ok())
                    .ok_or_else(|| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?;
                attachment_ids.push(id);
            }
        }
        Some(_) => return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
    }
    let question_answer = match object.get("questionAnswer") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.clone()),
    };
    let reply_to_message_id = optional_uuid("replyToMessageId")?;
    if let Some(answer) = &question_answer {
        let carries_choices = answer
            .as_object()
            .is_some_and(|map| map.get("choiceIds").is_some_and(|v| !v.is_null()));
        if carries_choices || reply_to_message_id.is_none() {
            return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
        }
    }
    let verification_request_id = optional_uuid("verificationRequestId")?;
    // Mutual exclusion parity with `POST /api/messages` (lib.rs):
    // a question answer never also presents a verification id.
    if verification_request_id.is_some() && question_answer.is_some() {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    let chat_cleared_at = match object.get("chatClearedAt") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(Value::String(value)) => Some(Some(
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                .map_err(|_| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?,
        )),
        Some(_) => return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
    };
    Ok(AudioMessageInput {
        text,
        display_text: optional_string("displayText")?,
        attachment_ids,
        reply_to_message_id,
        reply_quote,
        seen_message_id: optional_uuid("seenMessageId")?,
        question_answer,
        verification_request_id,
        client_message_id: required_uuid("clientMessageId")?,
        thread_id: required_uuid("threadId")?,
        chat_cleared_at,
        raw: raw.clone(),
    })
}

/// In-transaction audio artifact store (upstream
/// `prepareAttachments` → `storeArtifact` inside the submission tx,
/// `audio-messages.ts:270-282`). Writes the file `create_new` 0600
/// under `data_root/<owner>/` (the `artifacts::store_upload`
/// pattern) and inserts the thread-bound `artifacts` row on the
/// caller's connection, so row + file + turn + message commit or
/// roll back together. Residual: a rollback after the file write
/// leaves an orphan file no row references; the artifact expiry
/// sweep owns that class (no two-phase protocol is invented here).
struct AudioPrepare {
    owner_id: String,
    data_root: PathBuf,
    bytes: Vec<u8>,
    mime_type: String,
    name: String,
}

#[async_trait::async_trait]
impl crate::thread::PrepareAttachments for AudioPrepare {
    async fn prepare(
        &self,
        conn: &mut sqlx::PgConnection,
        thread_id: Uuid,
    ) -> Result<Vec<Value>, crate::thread::IntakeError> {
        let id = Uuid::new_v4();
        let directory = self.data_root.join(&self.owner_id);
        std::fs::create_dir_all(&directory)
            .map_err(|error| crate::thread::IntakeError::BadRequest(error.to_string()))?;
        let location = directory.join(id.to_string());
        write_audio_file(&location, &self.bytes)
            .map_err(|error| crate::thread::IntakeError::BadRequest(error.to_string()))?;
        let row: Result<(String, String, i32), sqlx::Error> = sqlx::query_as(
            "INSERT INTO artifacts(id, owner_id, thread_id, name, mime_type, size, storage_path) \
             VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING name, mime_type, size",
        )
        .bind(id)
        .bind(&self.owner_id)
        .bind(thread_id)
        .bind(&self.name)
        .bind(&self.mime_type)
        .bind(self.bytes.len() as i32)
        .bind(location.to_string_lossy().as_ref())
        .fetch_one(conn)
        .await;
        match row {
            Ok((name, mime_type, size)) => Ok(vec![json!({
                "id": id,
                "name": name,
                "mimeType": mime_type,
                "size": size,
                "url": format!("/api/artifacts/{id}"),
            })]),
            Err(error) => {
                let _ = std::fs::remove_file(&location);
                Err(crate::thread::IntakeError::Db(error))
            }
        }
    }
}

fn write_audio_file(location: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(location)?;
    file.write_all(bytes)
}

/// In-transaction replay receipt (upstream `persistSubmission`,
/// `audio-messages.ts:233-241`): stores the submit response on the
/// `audio_messages` claim row and attributes collected speech usage
/// ids to the new turn — same tx as turn + message, all-or-nothing.
struct AudioPersist {
    owner_id: String,
    message_id: Uuid,
    usage_ids: Arc<Mutex<Vec<String>>>,
    response_holder: Arc<Mutex<Option<Value>>>,
    message_text: String,
    display_text: Option<String>,
    audio_caption: Option<String>,
}

#[async_trait::async_trait]
impl crate::thread::PersistSubmission for AudioPersist {
    async fn persist(
        &self,
        conn: &mut sqlx::PgConnection,
        result: &crate::thread::SubmitOutcome,
    ) -> Result<(), crate::thread::IntakeError> {
        let response = json!({
            "messageId": result.message_id,
            "turnId": result.turn_id,
            "threadId": result.thread_id,
            "messageText": self.message_text,
            "displayText": self.display_text,
            "audioCaption": self.audio_caption,
        });
        sqlx::query("UPDATE audio_messages SET response=$3 WHERE owner_id=$1 AND message_id=$2")
            .bind(&self.owner_id)
            .bind(self.message_id)
            .bind(&response)
            .execute(&mut *conn)
            .await?;
        let usage_ids = match self.usage_ids.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        for usage_id in &usage_ids {
            sqlx::query("UPDATE model_usage SET turn_id=$2 WHERE id=$1 AND owner_id=$3")
                .bind(usage_id)
                .bind(result.turn_id)
                .bind(&self.owner_id)
                .execute(&mut *conn)
                .await?;
        }
        match self.response_holder.lock() {
            Ok(mut holder) => *holder = Some(response),
            Err(poisoned) => *poisoned.into_inner() = Some(response),
        }
        Ok(())
    }
}

/// In-transaction masked verification receipt (design §7): the
/// diverted submit stores only the masked constant as the message
/// and turn text, attributes speech usage to the turn, and stores
/// the documented receipt shape on the `audio_messages` claim row
/// for verbatim replay. No caption, display text, or transcript
/// part is persisted on this path.
struct AudioVerificationPersist {
    owner_id: String,
    message_id: Uuid,
    usage_ids: Arc<Mutex<Vec<String>>>,
    response_holder: Arc<Mutex<Option<Value>>>,
}

#[async_trait::async_trait]
impl crate::thread::PersistSubmission for AudioVerificationPersist {
    async fn persist(
        &self,
        conn: &mut sqlx::PgConnection,
        result: &crate::thread::SubmitOutcome,
    ) -> Result<(), crate::thread::IntakeError> {
        let response = json!({
            "messageId": result.message_id,
            "turnId": result.turn_id,
            "threadId": result.thread_id,
            "messageText": VERIFICATION_MASKED_TEXT,
            "verificationStatus": VERIFICATION_UNAVAILABLE_STATUS,
            "displayText": Value::Null,
            "audioCaption": Value::Null,
        });
        sqlx::query("UPDATE audio_messages SET response=$3 WHERE owner_id=$1 AND message_id=$2")
            .bind(&self.owner_id)
            .bind(self.message_id)
            .bind(&response)
            .execute(&mut *conn)
            .await?;
        let usage_ids = match self.usage_ids.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        for usage_id in &usage_ids {
            sqlx::query("UPDATE model_usage SET turn_id=$2 WHERE id=$1 AND owner_id=$3")
                .bind(usage_id)
                .bind(result.turn_id)
                .bind(&self.owner_id)
                .execute(&mut *conn)
                .await?;
        }
        match self.response_holder.lock() {
            Ok(mut holder) => *holder = Some(response),
            Err(poisoned) => *poisoned.into_inner() = Some(response),
        }
        Ok(())
    }
}

/// `POST /api/messages/audio` (upstream `audio-messages.ts`): one
/// audio part ≤25 MiB + one `message` field; fingerprint claim in
/// Phase A (replay verbatim / 409 on reuse-with-different-content),
/// transcription outside any transaction under the `pause()`
/// registry, then Phase B submit whose prepare hook stores the
/// artifact and whose persist hook stores the replay receipt — all
/// in the submission transaction. Rate limit (120/min) and auth are
/// applied by the route assembly in `lib.rs`, like `/api/messages`.
///
/// Verification diversion: the shared accept service
/// (`verification.accept`, design §10) has no Rust owner on this
/// base yet, so this route screens the caption, transcript, and
/// display text itself (`screen_audio_verification`). An
/// extractable code diverts to a masked receipt — the stored
/// message and turn text are the masked constant only, on an
/// already-cancelled turn so no worker runs — and never submits
/// as an ordinary message; the remaining presented-id and
/// question-answer cases fail closed with the upstream
/// `securityCodeOnly` 409. No code is persisted or echoed on
/// either branch. Swapping the masked branch for the core accept
/// call (pending match, fingerprint, `submitPayment`) is the
/// recorded dependency on the `chat_verification` slice. The
/// model-ready pre-check likewise defers to the worker's
/// fail-closed settle.
async fn submit_audio_message(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<Response, ApiError> {
    let pool = state.require_pool()?.clone();
    let service = require_service(&state)?;

    // --- multipart shape: exactly one file + one message field ---
    let mut audio: Option<(Vec<u8>, String, String)> = None;
    let mut message_field: Option<Bytes> = None;
    let mut parts = 0usize;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|_| audio_bad_request(AUDIO_CHOOSE_MESSAGE))?
    {
        parts += 1;
        if parts > 2 {
            return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
        }
        match field.name() {
            Some("file") => {
                if audio.is_some() {
                    return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
                }
                let mime_type = field.content_type().unwrap_or("").to_string();
                let name = field.file_name().unwrap_or("recording").to_string();
                let mut field = field;
                let mut bytes: Vec<u8> = Vec::new();
                while let Some(chunk) = field
                    .chunk()
                    .await
                    .map_err(|_| audio_bad_request(AUDIO_CHOOSE_MESSAGE))?
                {
                    if bytes.len() + chunk.len() > MAX_RECORDING_BYTES {
                        return Err(audio_bad_request(AUDIO_CHOOSE_MESSAGE));
                    }
                    bytes.extend_from_slice(&chunk);
                }
                audio = Some((bytes, mime_type, name));
            }
            Some("message") => {
                if message_field.is_some() {
                    return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
                }
                let bytes = field
                    .bytes()
                    .await
                    .map_err(|_| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?;
                if bytes.len() > AUDIO_MESSAGE_FIELD_BYTES {
                    return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
                }
                message_field = Some(bytes);
            }
            _ => return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
        }
    }
    let (bytes, mime_type, name) = audio.ok_or_else(|| audio_bad_request(AUDIO_CHOOSE_MESSAGE))?;
    if bytes.is_empty() || !mime_type.starts_with("audio/") {
        return Err(audio_bad_request(AUDIO_CHOOSE_MESSAGE));
    }
    let message_field = message_field.ok_or_else(|| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?;
    let raw_input: Value = serde_json::from_slice(&message_field)
        .map_err(|_| audio_bad_request(GENERIC_SUPPLIED_MESSAGE))?;
    let input = parse_audio_input(&raw_input)?;
    let fingerprint = audio_fingerprint(&input.raw, &mime_type, &name, &bytes);

    // --- Phase A: thread pin + fingerprint claim (commits) ---
    let active_thread_id = crate::thread::active_thread(&pool, &state.owner_id)
        .await
        .map_err(|e| ApiError::internal("audio_thread", e))?;
    if active_thread_id != input.thread_id {
        return Err(ApiError::new(
            crate::status_code(409),
            "This conversation has been reset. Reload it before continuing.",
        ));
    }
    {
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| ApiError::internal("audio_tx", e))?;
        for attachment_id in &input.attachment_ids {
            let found: Option<(i32,)> = sqlx::query_as(
                "SELECT 1 FROM artifacts WHERE id=$1 AND owner_id=$2 AND deleting_at IS NULL",
            )
            .bind(attachment_id)
            .bind(&state.owner_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| ApiError::internal("audio_attachments", e))?;
            if found.is_none() {
                return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
            }
        }
        if let Some(reply_to) = input.reply_to_message_id {
            let owner_thread: Option<(Uuid,)> =
                sqlx::query_as("SELECT thread_id FROM messages WHERE id=$1 AND owner_id=$2")
                    .bind(reply_to)
                    .bind(&state.owner_id)
                    .fetch_optional(tx.as_mut())
                    .await
                    .map_err(|e| ApiError::internal("audio_reply", e))?;
            match owner_thread {
                Some((thread_id,)) if thread_id == input.thread_id => {}
                _ => return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE)),
            }
        }
        let claimed = sqlx::query(
            "INSERT INTO audio_messages(owner_id, message_id, thread_id, fingerprint) \
             VALUES($1,$2,$3,$4) ON CONFLICT(owner_id, message_id) DO NOTHING",
        )
        .bind(&state.owner_id)
        .bind(input.client_message_id)
        .bind(input.thread_id)
        .bind(&fingerprint)
        .execute(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("audio_claim", e))?;
        if claimed.rows_affected() == 0 {
            let stored: Option<(String, Option<Value>)> = sqlx::query_as(
                "SELECT fingerprint, response FROM audio_messages \
                 WHERE owner_id=$1 AND message_id=$2",
            )
            .bind(&state.owner_id)
            .bind(input.client_message_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| ApiError::internal("audio_claim_read", e))?;
            return match stored {
                Some((stored_fingerprint, Some(response))) if stored_fingerprint == fingerprint => {
                    tx.commit()
                        .await
                        .map_err(|e| ApiError::internal("audio_commit", e))?;
                    Ok(Json(response).into_response())
                }
                _ => Err(audio_conflict()),
            };
        }
        if !service.transcription_configured() {
            // Rolling back drops the claim: safe to retry after setup.
            return Err(route_error(SpeechError::Setup));
        }
        let existing: Option<(i32,)> =
            sqlx::query_as("SELECT 1 FROM messages WHERE id=$1 AND owner_id=$2")
                .bind(input.client_message_id)
                .bind(&state.owner_id)
                .fetch_optional(tx.as_mut())
                .await
                .map_err(|e| ApiError::internal("audio_existing", e))?;
        if existing.is_some() {
            return Err(audio_conflict());
        }
        tx.commit()
            .await
            .map_err(|e| ApiError::internal("audio_commit", e))?;
    }

    // --- transcription, outside any tx, under pause() ---
    let Some(guard) = service.begin_audio() else {
        return Err(ApiError::new(
            crate::status_code(409),
            "Work is stopping. Reload and try again.",
        ));
    };
    let token = guard.token();
    let usage_ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let collector_ids = Arc::clone(&usage_ids);
    let collector: SpeechUsageReporter = Arc::new(move |event: SpeechUsageEvent| {
        let mut ids = match collector_ids.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        ids.push(event.id);
    });
    let saved_voice = read_prefs(&state).await?.speech_voice;
    let transcript = match tokio::time::timeout(
        AUDIO_OVERALL_TIMEOUT,
        service.transcribe(
            SpeechAudioInput {
                bytes: bytes.clone(),
                mime_type: mime_type.clone(),
                name: name.clone(),
            },
            token.clone(),
            saved_voice.as_deref(),
            Some(collector),
        ),
    )
    .await
    {
        Err(_) => {
            token.cancel();
            return Err(ApiError::new(
                crate::status_code(409),
                AUDIO_CANCELLED_MESSAGE,
            ));
        }
        Ok(Err(SpeechError::Cancelled)) => {
            return Err(ApiError::new(
                crate::status_code(409),
                AUDIO_CANCELLED_MESSAGE,
            ));
        }
        Ok(Err(error)) => return Err(route_error(error)),
        Ok(Ok(transcript)) => transcript,
    };

    let merged_text = [input.text.as_str(), transcript.as_str()]
        .iter()
        .filter(|part| !part.trim().is_empty())
        .copied()
        .collect::<Vec<_>>()
        .join("\n\n");
    if merged_text.chars().count() > AUDIO_TEXT_CHARS {
        return Err(route_error(SpeechError::TooLong));
    }
    let audio_caption = (!input.text.is_empty()).then(|| input.text.clone());

    // --- Verification diversion (before Phase B) ---
    // Screen every text part that Phase B would persist: the
    // typed caption, the transcript, and the display text. Any
    // extractable code diverts fail-closed; the code itself is
    // never stored, echoed, or logged on this path.
    match screen_audio_verification(
        &[
            input.text.as_str(),
            transcript.as_str(),
            input.display_text.as_deref().unwrap_or(""),
        ],
        input.verification_request_id.is_some(),
        !input.attachment_ids.is_empty(),
        input.question_answer.is_some(),
    ) {
        AudioVerificationScreen::Ordinary => {}
        AudioVerificationScreen::SecurityCodeOnly => {
            return Err(ApiError::new(
                crate::status_code(409),
                VERIFICATION_SECURITY_CODE_ONLY_MESSAGE,
            ));
        }
        AudioVerificationScreen::MaskedUnavailable => {
            let holder: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
            let stop = CancellationToken::new();
            stop.cancel();
            let options = crate::thread::SubmitUserMessageOptions {
                chat_cleared_at: input.chat_cleared_at,
                thread_id: Some(input.thread_id),
                channel: Some("web".to_string()),
                reply_to_message_id: input.reply_to_message_id,
                client_message_id: Some(input.client_message_id),
                stop: Some(stop),
                persist_submission: Some(Arc::new(AudioVerificationPersist {
                    owner_id: state.owner_id.clone(),
                    message_id: input.client_message_id,
                    usage_ids: Arc::clone(&usage_ids),
                    response_holder: Arc::clone(&holder),
                })),
                ..crate::thread::SubmitUserMessageOptions::default()
            };
            let outcome = crate::thread::submit_user_message_with_options(
                &pool,
                &state.owner_id,
                VERIFICATION_MASKED_TEXT,
                &options,
                state.burst_coalesce_ms,
            )
            .await
            .map_err(|error| match error {
                crate::thread::IntakeError::Conflict(message) => {
                    ApiError::new(crate::status_code(409), &message)
                }
                crate::thread::IntakeError::BadRequest(message) => {
                    ApiError::new(crate::status_code(400), &message)
                }
                crate::thread::IntakeError::Db(db_error) => {
                    ApiError::internal("audio_verification_submit", db_error)
                }
            })?;
            drop(guard);
            state.events.refresh();
            let response = match holder.lock() {
                Ok(holder) => holder.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            };
            return Ok(Json(response.unwrap_or_else(|| {
                json!({
                    "messageId": outcome.message_id,
                    "turnId": outcome.turn_id,
                    "threadId": outcome.thread_id,
                    "messageText": VERIFICATION_MASKED_TEXT,
                    "verificationStatus": VERIFICATION_UNAVAILABLE_STATUS,
                    "displayText": Value::Null,
                    "audioCaption": Value::Null,
                })
            }))
            .into_response());
        }
    }

    // --- Phase B: submit with in-tx prepare + persist hooks ---
    let response_holder: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let options = crate::thread::SubmitUserMessageOptions {
        chat_cleared_at: input.chat_cleared_at,
        thread_id: Some(input.thread_id),
        channel: Some("web".to_string()),
        display_text: input.display_text.clone(),
        reply_to_message_id: input.reply_to_message_id,
        reply_quote: input.reply_quote.clone(),
        seen_message_id: input.seen_message_id,
        client_message_id: Some(input.client_message_id),
        question_answer: input.question_answer.clone(),
        audio_caption: audio_caption.clone(),
        attachments: input
            .attachment_ids
            .iter()
            .map(|id| json!({ "id": id }))
            .collect(),
        prepare_attachments: Some(Arc::new(AudioPrepare {
            owner_id: state.owner_id.clone(),
            data_root: state.data_root.clone(),
            bytes: bytes.clone(),
            mime_type: mime_type.clone(),
            name: if name.is_empty() {
                "recording".to_string()
            } else {
                name.clone()
            },
        })),
        persist_submission: Some(Arc::new(AudioPersist {
            owner_id: state.owner_id.clone(),
            message_id: input.client_message_id,
            usage_ids: Arc::clone(&usage_ids),
            response_holder: Arc::clone(&response_holder),
            message_text: merged_text.clone(),
            display_text: input.display_text.clone(),
            audio_caption: audio_caption.clone(),
        })),
        ..crate::thread::SubmitUserMessageOptions::default()
    };
    let outcome = crate::thread::submit_user_message_with_options(
        &pool,
        &state.owner_id,
        &merged_text,
        &options,
        state.burst_coalesce_ms,
    )
    .await
    .map_err(|error| match error {
        crate::thread::IntakeError::Conflict(message) => {
            ApiError::new(crate::status_code(409), &message)
        }
        crate::thread::IntakeError::BadRequest(message) => {
            ApiError::new(crate::status_code(400), &message)
        }
        crate::thread::IntakeError::Db(db_error) => ApiError::internal("audio_submit", db_error),
    })?;
    drop(guard);
    state.events.refresh();
    state.wake.notify_waiters();
    let response = match response_holder.lock() {
        Ok(holder) => holder.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    Ok(Json(response.unwrap_or_else(|| {
        json!({
            "messageId": outcome.message_id,
            "turnId": outcome.turn_id,
            "threadId": outcome.thread_id,
            "messageText": merged_text,
            "displayText": input.display_text,
            "audioCaption": audio_caption,
        })
    }))
    .into_response())
}

/// Audio route assembly: body limit disabled (the handler enforces
/// the 25 MiB / 8 MiB caps itself while streaming). Auth and the
/// 120/min limiter are layered by `lib.rs` beside `/api/messages`.
pub fn audio_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/messages/audio",
            axum::routing::post(submit_audio_message),
        )
        .layer(axum::extract::DefaultBodyLimit::disable())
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
    build_service_with_local(models, pool, owner_id, None, PathBuf::new())
}

/// Slice 7 composition: `build_service` plus the optional local
/// sidecar slot. `local_bin` is the sidecar executable (composition
/// in `main.rs` resolves it from `NOD_LOCAL_SPEECH_BIN`, absent =
/// no local slot, fail-closed); `local_cache_dir` is
/// `<data_root>/speech` (upstream composition cache dir), passed to
/// the sidecar as its single argv.
pub fn build_service_with_local(
    models: Option<Arc<crate::models::Models>>,
    pool: Option<PgPool>,
    owner_id: String,
    local_bin: Option<PathBuf>,
    local_cache_dir: PathBuf,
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
    // GAP-2 B2: one `LocalSpeechProvider` instance fills both the
    // router's local slot (synthesize/transcribe) and the
    // service's controls field (prepare/status) — upstream wires
    // the same object into both (`composition.ts`).
    let mut local_provider: Option<Arc<nod_providers::speech::LocalSpeechProvider>> = None;
    let router = match local_bin {
        Some(binary) => {
            let provider = Arc::new(nod_providers::speech::LocalSpeechProvider::new(
                binary,
                local_cache_dir,
            ));
            local_provider = Some(provider.clone());
            let local_slot: Arc<dyn SpeechProvider> = provider;
            router.with_local(local_slot)
        }
        None => router,
    };
    let service = match pool {
        Some(pool) => SpeechService::with_ledger(router, pool, owner_id),
        None => SpeechService::new(router),
    };
    let service = match local_provider {
        Some(provider) => {
            let controls: Arc<dyn LocalSpeechControls> = provider;
            service.with_local_controls(controls)
        }
        None => service,
    };
    Arc::new(service)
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
            Err(SpeechProviderError::NotConfigured { ref message }) if message == "That voice is unavailable."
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
        assert!(
            SpeechError::Message(crate::ledger::SPENDING_LIMIT_REACHED.to_string()).is_not_run()
        );
        // Not-configured refusals are pre-send and keep their
        // identity instead of collapsing into the provider rewrap.
        let (service, _) = service_with_openai(
            true,
            Err(SpeechProviderError::NotConfigured {
                message: "That voice is unavailable.".to_string(),
            }),
            Ok("hi".to_string()),
        );
        let refused = service
            .synthesize("hello", token.clone(), None, opts(None), None)
            .await;
        assert_eq!(
            refused,
            Err(SpeechError::NotConfigured(
                "That voice is unavailable.".to_string()
            ))
        );
        assert!(refused.unwrap_err().is_not_run());
        assert!(SpeechError::Setup.is_not_run());
        assert!(SpeechError::Validation.is_not_run());
        assert!(!SpeechError::Provider("boom".to_string()).is_not_run());
        assert!(!SpeechError::Cancelled.is_not_run());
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

    // GAP-2 B3: `transcriptionFormat` rule table (upstream
    // `speechInputFormat`): wav iff model-audio OR saved `local:`
    // OR no cloud transcription configured.
    #[test]
    fn transcription_format_rule_table() {
        // (model_audio, saved_voice, cloud_configured) -> format
        assert_eq!(transcription_format(true, None, true), Some("wav"));
        assert_eq!(
            transcription_format(true, Some("openai:coral"), true),
            Some("wav")
        );
        assert_eq!(
            transcription_format(false, Some("local:af_heart"), true),
            Some("wav")
        );
        assert_eq!(transcription_format(false, None, false), Some("wav"));
        assert_eq!(
            transcription_format(false, Some("openai:coral"), false),
            Some("wav")
        );
        assert_eq!(transcription_format(false, None, true), None);
        assert_eq!(
            transcription_format(false, Some("openai:coral"), true),
            None
        );
        assert_eq!(
            transcription_format(false, Some("elevenlabs-direct:x"), true),
            None
        );
    }

    /// Fake local controls for the prepare-handler matrix: records
    /// which prepare ran and flips statuses like the real manager.
    struct FakeControls {
        status: Arc<Mutex<LocalSpeechStatus>>,
        input_status: Arc<Mutex<LocalSpeechStatus>>,
        calls: Arc<Mutex<Vec<&'static str>>>,
        fail_with: Option<SpeechProviderError>,
    }

    impl FakeControls {
        fn new(fail_with: Option<SpeechProviderError>) -> Self {
            Self {
                status: Arc::new(Mutex::new(LocalSpeechStatus::new(
                    LocalSpeechState::NotDownloaded,
                ))),
                input_status: Arc::new(Mutex::new(LocalSpeechStatus::new(
                    LocalSpeechState::NotDownloaded,
                ))),
                calls: Arc::new(Mutex::new(Vec::new())),
                fail_with,
            }
        }
    }

    #[async_trait::async_trait]
    impl LocalSpeechControls for FakeControls {
        async fn prepare(&self, _token: CancellationToken) -> Result<(), SpeechProviderError> {
            self.calls.lock().unwrap().push("prepare");
            if let Some(error) = &self.fail_with {
                return Err(error.clone());
            }
            *self.status.lock().unwrap() = LocalSpeechStatus::new(LocalSpeechState::Ready);
            *self.input_status.lock().unwrap() = LocalSpeechStatus::new(LocalSpeechState::Ready);
            Ok(())
        }

        async fn prepare_transcription(
            &self,
            _token: CancellationToken,
        ) -> Result<(), SpeechProviderError> {
            self.calls.lock().unwrap().push("prepare_transcription");
            if let Some(error) = &self.fail_with {
                return Err(error.clone());
            }
            *self.input_status.lock().unwrap() = LocalSpeechStatus::new(LocalSpeechState::Ready);
            Ok(())
        }

        fn status(&self) -> LocalSpeechStatus {
            *self.status.lock().unwrap()
        }

        fn transcription_status(&self) -> LocalSpeechStatus {
            *self.input_status.lock().unwrap()
        }

        async fn close(&self) {}
    }

    fn state_with_service(service: SpeechService) -> AppState {
        let mut state = AppState::new(
            None,
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.speech = Some(Arc::new(service));
        state
    }

    async fn call_prepare(state: AppState, body: &str) -> (axum::http::StatusCode, Option<Value>) {
        let result = prepare_handler(State(state), Bytes::copy_from_slice(body.as_bytes())).await;
        let response = result.unwrap_or_else(|error| error.into_response());
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        (status, serde_json::from_slice(&bytes).ok())
    }

    // GAP-2 B2 handler matrix: full prepare reaches the controls,
    // input-only with cloud ready short-circuits, no controls 404s,
    // provider failure is a typed 400 with its message.
    #[tokio::test]
    async fn prepare_handler_matrix_with_fake_controls() {
        // Full prepare (no cloud shortcut on non-inputOnly).
        let controls = Arc::new(FakeControls::new(None));
        let calls = controls.calls.clone();
        let (router, _) = all_fakes();
        let service = SpeechService::new(router).with_local_controls(controls);
        let (status, body) = call_prepare(state_with_service(service), "{}").await;
        assert_eq!(status, axum::http::StatusCode::OK);
        let body = body.expect("json body");
        assert_eq!(body["local"], json!({"state": "ready"}));
        assert_eq!(body["localInput"], json!({"state": "ready"}));
        assert_eq!(body["transcription"], json!(true));
        assert!(
            body.get("transcriptionFormat").is_none(),
            "cloud configured + no model-audio + no saved local: {body}"
        );
        assert_eq!(calls.lock().unwrap().as_slice(), ["prepare"]);

        // Input-only with cloud STT configured and no saved local
        // voice: the cloud shortcut answers without controls.
        let controls = Arc::new(FakeControls::new(None));
        let calls = controls.calls.clone();
        let (router, _) = all_fakes();
        let service = SpeechService::new(router).with_local_controls(controls);
        let (status, body) =
            call_prepare(state_with_service(service), r#"{"inputOnly":true}"#).await;
        assert_eq!(status, axum::http::StatusCode::OK);
        assert_eq!(body.expect("json body"), json!({"transcription": true}));
        assert!(
            calls.lock().unwrap().is_empty(),
            "cloud shortcut must not call prepare"
        );

        // Provider failure surfaces as 400 with the message.
        let controls = Arc::new(FakeControls::new(Some(SpeechProviderError::provider(
            "Local speech failed.",
        ))));
        let (router, _) = all_fakes();
        let service = SpeechService::new(router).with_local_controls(controls);
        let (status, body) = call_prepare(state_with_service(service), "{}").await;
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            body.expect("json body")["error"],
            json!("Local speech failed.")
        );

        // No controls installed: upstream's 404.
        let (router, _) = all_fakes();
        let service = SpeechService::new(router);
        let (status, body) = call_prepare(state_with_service(service), "{}").await;
        assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            body.expect("json body")["error"],
            json!("On-device audio is unavailable.")
        );
    }

    // GAP-2 B2: `current_speech` carries local/localInput status
    // objects only when controls are installed, and the saved
    // `local:` transcription rule keys off input readiness.
    #[tokio::test]
    async fn current_speech_includes_local_statuses_with_controls() {
        let controls = Arc::new(FakeControls::new(None));
        let (router, _) = all_fakes();
        let service = SpeechService::new(router).with_local_controls(controls);
        let state = state_with_service(service);
        let response = match current_speech(&state, false).await {
            Ok(response) => response,
            Err(_) => panic!("current_speech failed"),
        };
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["local"], json!({"state": "not_downloaded"}));
        assert_eq!(body["localInput"], json!({"state": "not_downloaded"}));
        // No saved voice (no pool): cloud-inclusive flag stands.
        assert_eq!(body["transcription"], json!(true));
        assert!(body.get("transcriptionFormat").is_none());
    }

    // Verification diversion screening (design §2 gate, speech
    // side): extractable codes in any persisted part divert to
    // the masked receipt; presented-id and question-answer cases
    // fail closed; ordinary dictation stays ordinary.
    #[test]
    fn audio_verification_screen_diverts_codes_and_preserves_prose() {
        let screen = |parts: &[&str], id: bool, att: bool, qa: bool| {
            screen_audio_verification(parts, id, att, qa)
        };
        // Bare, labelled, and wrapped codes in the transcript.
        assert_eq!(
            screen(&["", "7395", ""], false, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        assert_eq!(
            screen(&["", "CVV 987", ""], false, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        assert_eq!(
            screen(&["", "the code is 1234", ""], false, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        // A code in the typed caption or display text diverts too.
        assert_eq!(
            screen(&["7395", "hello transcript", ""], false, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        assert_eq!(
            screen(&["", "hello transcript", "7395"], false, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        // Ordinary dictation, including numbered prose, is ordinary.
        assert_eq!(
            screen(&["my caption", "hello transcript", ""], false, false, false),
            AudioVerificationScreen::Ordinary
        );
        assert_eq!(
            screen(
                &["", "invoice total is 1200 dollars", ""],
                false,
                false,
                false
            ),
            AudioVerificationScreen::Ordinary
        );
        // Presented id: prose is securityCodeOnly; attachments too.
        assert_eq!(
            screen(&["", "hello transcript", ""], true, false, false),
            AudioVerificationScreen::SecurityCodeOnly
        );
        assert_eq!(
            screen(&["", "7395", ""], true, true, false),
            AudioVerificationScreen::SecurityCodeOnly
        );
        // Presented id with an extractable code still masks.
        assert_eq!(
            screen(&["", "7395", ""], true, false, false),
            AudioVerificationScreen::MaskedUnavailable
        );
        // A code arriving as a question answer never masks.
        assert_eq!(
            screen(&["", "7395", ""], false, false, true),
            AudioVerificationScreen::SecurityCodeOnly
        );
    }

    #[test]
    fn audio_input_parses_verification_id_and_rejects_question_mix() {
        let client = Uuid::new_v4();
        let thread = Uuid::new_v4();
        let request = Uuid::new_v4();
        let parsed = match parse_audio_input(&json!({
            "text": "7395",
            "clientMessageId": client,
            "threadId": thread,
            "verificationRequestId": request,
        })) {
            Ok(parsed) => parsed,
            Err(_) => panic!("verification id parses"),
        };
        assert_eq!(parsed.verification_request_id, Some(request));
        let mixed = parse_audio_input(&json!({
            "text": "7395",
            "clientMessageId": client,
            "threadId": thread,
            "replyToMessageId": Uuid::new_v4(),
            "questionAnswer": {"custom": true},
            "verificationRequestId": request,
        }));
        assert!(mixed.is_err(), "questionAnswer + verificationRequestId");
    }
}
