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
//!   verification-code pre-submit path (`verification.accept`) is
//!   wired on this route (see `submit_audio_message`): pending
//!   snapshot before parse, id derivation, masked reserve + entry,
//!   receipt stored on the audio claim row. When payments or the
//!   vault key store is unwired it keeps the fail-closed stub
//!   shape (presented id 409s, code-like text stays ordinary).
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
use crate::payments::{Payments, VerificationReply, classify_verification_reply, security_code_in};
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
    bot_id: Option<Uuid>,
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
        "botId",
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
    let verification_request_id = optional_uuid("verificationRequestId")?;
    // Upstream audio refine: a question answer never carries a
    // verification request (the code screen owns that path).
    if question_answer.is_some() && verification_request_id.is_some() {
        return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
    }
    if let Some(answer) = &question_answer {
        let carries_choices = answer
            .as_object()
            .is_some_and(|map| map.get("choiceIds").is_some_and(|v| !v.is_null()));
        if carries_choices || reply_to_message_id.is_none() {
            return Err(audio_bad_request(GENERIC_SUPPLIED_MESSAGE));
        }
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
        bot_id: optional_uuid("botId")?,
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

// ---------------------------------------------------------------------------
// Verification-code acceptance on the audio route (upstream
// `chat-verification.ts` `pending`/`accept`, driven from
// `audio-messages.ts`): the transcript is screened before ordinary
// submission so a spoken security code is masked, stored only as
// an HMAC fingerprint, and entered against the one waiting payment
// request it matches. Self-contained here (state payments + vault
// keys); the shared text-route service extraction stays with the
// verif-accept slice and must keep these texts/SQL identical.
// ---------------------------------------------------------------------------

const VERIF_MASKED_TEXT: &str = "Security code sent securely.";
const VERIF_PENDING_TEXT: &str = "Security code received securely.";
const VERIF_CANCELLED_TEXT: &str = "Security code cancelled before sending.";
const VERIF_UNAVAILABLE_MESSAGE: &str =
    "This payment request is no longer available. Continue the task to request a new one.";
const VERIF_SECURITY_CODE_ONLY: &str = "Send just the card’s security code.";
const VERIF_KEY_UNAVAILABLE: &str = "Verification is temporarily unavailable. Try again.";
const VERIF_NO_LONGER_AVAILABLE: &str = "This verification request is no longer available.";

/// Upstream `waitingTurnSql('u', 'credentials')` (turn-chain.ts):
/// waiting on credentials, thread unarchived, not superseded by a
/// newer turn (`started_at >=`). Derived expiry: no TTL column.
fn waiting_credentials_sql() -> &'static str {
    "u.status='waiting' AND u.waiting_reason='credentials' \
     AND EXISTS(SELECT 1 FROM threads wt WHERE wt.id=u.thread_id AND wt.owner_id=u.owner_id AND wt.archived_at IS NULL) \
     AND NOT EXISTS(SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id AND newer.id<>u.id AND newer.started_at>=u.started_at)"
}

/// RFC 2104 HMAC-SHA256 over `sha2` (no new crate; same construction
/// as `traces::hmac_sha256`).
fn verif_hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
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

fn verif_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Length gate, then a constant-time XOR fold (upstream
/// `timingSafeEqual` over the hex strings; never `==`).
fn verif_fingerprint_eq(stored: &str, derived: &str) -> bool {
    let (a, b) = (stored.as_bytes(), derived.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Upstream fingerprint (`chat-verification.ts`): subkey
/// `HMAC(master, "nod:chat-verification:fingerprint:v1")`, then
/// `HMAC(subkey, JSON[owner, channel, clientMessageId, code])` hex.
/// Any key failure is the constant 503, raised before any insert
/// and before ordinary fall-through (fail-closed).
async fn verification_fingerprint(
    keys: &crate::vault::CheckedKeyStore,
    owner_id: &str,
    channel: &str,
    client_message_id: Uuid,
    code: &str,
) -> Result<String, ApiError> {
    let master = keys
        .get_key()
        .await
        .map_err(|_| ApiError::new(crate::status_code(503), VERIF_KEY_UNAVAILABLE))?;
    let subkey = verif_hmac_sha256(&master, b"nod:chat-verification:fingerprint:v1");
    let payload = serde_json::to_vec(&[
        owner_id.to_string(),
        channel.to_string(),
        client_message_id.to_string(),
        code.to_string(),
    ])
    .map_err(|_| ApiError::new(crate::status_code(503), VERIF_KEY_UNAVAILABLE))?;
    Ok(verif_hex(&verif_hmac_sha256(&subkey, &payload)))
}

/// Upstream `codeBearingPaymentReply`: a standalone 3-4 digit
/// number plus a standalone code word (code/código/pin/otp/
/// passcode/verification/cvv/cvc), boundaries not letter/number.
fn code_bearing_payment_reply(text: &str) -> bool {
    let lower: Vec<char> = text.to_lowercase().chars().collect();
    let boundary = |index: isize| -> bool {
        if index < 0 {
            return true;
        }
        match lower.get(index as usize) {
            None => true,
            Some(c) => !c.is_alphanumeric(),
        }
    };
    let mut has_digits = false;
    let mut i = 0usize;
    while i < lower.len() {
        if lower[i].is_ascii_digit() {
            let start = i;
            while i < lower.len() && lower[i].is_ascii_digit() {
                i += 1;
            }
            let run = i - start;
            if (3..=4).contains(&run)
                && boundary(start as isize - 1)
                && boundary(i as isize)
            {
                has_digits = true;
            }
        } else {
            i += 1;
        }
    }
    if !has_digits {
        return false;
    }
    const WORDS: &[&str] = &[
        "code", "código", "pin", "otp", "passcode", "verification", "cvv", "cvc",
    ];
    for word in WORDS {
        let word_chars: Vec<char> = word.chars().collect();
        if word_chars.len() > lower.len() {
            continue;
        }
        for start in 0..=(lower.len() - word_chars.len()) {
            if lower[start..start + word_chars.len()] == word_chars[..]
                && boundary(start as isize - 1)
                && boundary((start + word_chars.len()) as isize)
            {
                return true;
            }
        }
    }
    false
}

/// One row of upstream `pending('web')`.
#[derive(Debug, Clone)]
struct PendingVerification {
    id: Uuid,
    turn_id: Uuid,
    bot_id: Option<Uuid>,
}

/// Upstream `pending(channel)`: the owner's pending payments on
/// waiting-credentials turns, oldest first, capped at 50.
async fn pending_verifications(
    pool: &PgPool,
    owner_id: &str,
) -> Result<Vec<PendingVerification>, ApiError> {
    let sql = format!(
        "SELECT r.id, u.id AS turn_id, u.bot_id \
         FROM vault_payments r JOIN turns u ON u.id=r.turn_id \
         WHERE r.owner_id=$1 AND u.owner_id=$1 AND u.channel='web' \
           AND r.status='pending' AND {} \
         ORDER BY u.created_at, r.id LIMIT 50",
        waiting_credentials_sql()
    );
    let rows: Vec<(Uuid, Uuid, Option<Uuid>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(owner_id)
            .fetch_all(pool)
            .await
            .map_err(|e| ApiError::internal("audio_verify_pending", e))?;
    Ok(rows
        .into_iter()
        .map(|(id, turn_id, bot_id)| PendingVerification {
            id,
            turn_id,
            bot_id,
        })
        .collect())
}

/// Upstream audio derivation: with no presented id and snapshot
/// rows for this chat (bot filter), exactly one eligible row (the
/// reply turn's, when replying) fixes the request id; zero or
/// several eligible rows is the reply-again 409.
fn derive_verification_request_id(
    presented: Option<Uuid>,
    snapshot: &[PendingVerification],
    bot_id: Option<Uuid>,
    reply_turn_id: Option<Uuid>,
) -> Result<Option<Uuid>, ApiError> {
    if presented.is_some() {
        return Ok(presented);
    }
    let chat_requests: Vec<&PendingVerification> = snapshot
        .iter()
        .filter(|pending| pending.bot_id == bot_id)
        .collect();
    if chat_requests.is_empty() {
        return Ok(None);
    }
    let eligible: Vec<&PendingVerification> = match reply_turn_id {
        None => chat_requests,
        Some(turn_id) => chat_requests
            .into_iter()
            .filter(|pending| pending.turn_id == turn_id)
            .collect(),
    };
    if eligible.len() != 1 {
        return Err(ApiError::new(
            crate::status_code(409),
            "Reply to the verification request you want to complete and record the code again.",
        ));
    }
    Ok(Some(eligible[0].id))
}

fn verif_conflict(message: &str) -> ApiError {
    ApiError::new(crate::status_code(409), message)
}

fn verif_cancelled() -> ApiError {
    ApiError::new(crate::status_code(409), AUDIO_CANCELLED_MESSAGE)
}

/// Audio `persistVerification` on a caller connection (upstream
/// audio `persist`): store the response on the claim row and
/// attribute collected speech usage to the turn.
async fn persist_verification_on_conn(
    conn: &mut sqlx::PgConnection,
    owner_id: &str,
    client_message_id: Uuid,
    usage_ids: &[String],
    turn_id: Uuid,
    response: &Value,
) -> Result<(), ApiError> {
    sqlx::query("UPDATE audio_messages SET response=$3 WHERE owner_id=$1 AND message_id=$2")
        .bind(owner_id)
        .bind(client_message_id)
        .bind(response)
        .execute(&mut *conn)
        .await
        .map_err(|e| ApiError::internal("audio_verify_persist", e))?;
    for usage_id in usage_ids {
        sqlx::query("UPDATE model_usage SET turn_id=$2 WHERE id=$1 AND owner_id=$3")
            .bind(usage_id)
            .bind(turn_id)
            .bind(owner_id)
            .execute(&mut *conn)
            .await
            .map_err(|e| ApiError::internal("audio_verify_usage", e))?;
    }
    Ok(())
}

/// Audio verification input (upstream `VerificationInput` with
/// `channel: 'web'` fixed and `persistVerification` always present).
struct AudioVerifyInput {
    client_message_id: Uuid,
    thread_id: Uuid,
    reply_to_message_id: Option<Uuid>,
    verification_request_id: Option<Uuid>,
    bot_id: Option<Uuid>,
    has_attachments: bool,
    chat_cleared_at: Option<Option<time::OffsetDateTime>>,
    receipt_only: bool,
}

enum ReserveOutcome {
    Ordinary,
    Responded(Value),
    Reserved {
        thread_id: Uuid,
        turn_id: Uuid,
        payment_id: Uuid,
        code: String,
    },
}

/// Upstream `accept` for the audio route: gate, then one reserve
/// transaction (lock → pin → chat-cleared pin → replay dedup →
/// reply binding → pending LIMIT 2 → masked insert + submission
/// row), then entry outside any transaction via
/// `Payments::submit_code`, one status UPDATE, and the audio
/// persist hook in its own transaction. `Ok(None)` is the ordinary
/// fall-through; the code never reaches a message, turn, log, or
/// response. No numeric attempt cap: upstream parity (the
/// exactly-once entry claim bounds retries); the design-doc cap
/// decision stays with the coordinator.
async fn accept_audio_verification(
    state: &AppState,
    payments: &Payments,
    keys: &crate::vault::CheckedKeyStore,
    text: &str,
    input: &AudioVerifyInput,
    usage_ids: &[String],
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<Option<Value>, ApiError> {
    let owner_id = state.owner_id.clone();
    let pool = state.require_pool()?.clone();
    if cancelled() {
        return Err(verif_cancelled());
    }
    let bare_code = matches!(
        classify_verification_reply(text),
        VerificationReply::Code(_)
    );
    let code = security_code_in(text);
    let code_like = code.is_some() || code_bearing_payment_reply(text);
    if !bare_code && !code_like && input.verification_request_id.is_none() {
        return Ok(None);
    }
    if code.is_none() && input.verification_request_id.is_some() {
        return Err(verif_conflict(VERIF_SECURITY_CODE_ONLY));
    }
    if input.has_attachments && input.verification_request_id.is_some() {
        return Err(verif_conflict(VERIF_SECURITY_CODE_ONLY));
    }

    let outcome = {
        let mut tx = pool
            .begin()
            .await
            .map_err(|e| ApiError::internal("audio_verify_tx", e))?;
        match reserve_audio_verification(
            &mut tx, &owner_id, keys, input, code.as_deref(), code_like, usage_ids, cancelled,
        )
        .await
        {
            Ok(outcome) => {
                tx.commit()
                    .await
                    .map_err(|e| ApiError::internal("audio_verify_commit", e))?;
                outcome
            }
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error);
            }
        }
    };

    let (thread_id, turn_id, payment_id, reserved_code) = match outcome {
        ReserveOutcome::Ordinary => return Ok(None),
        ReserveOutcome::Responded(response) => return Ok(Some(response)),
        ReserveOutcome::Reserved {
            thread_id,
            turn_id,
            payment_id,
            code,
        } => (thread_id, turn_id, payment_id, code),
    };
    state.events.refresh();
    let status: &'static str = if cancelled() {
        "cancelled"
    } else {
        match payments
            .submit_code(turn_id, &reserved_code, payment_id, cancelled)
            .await
        {
            Ok(outcome) if outcome.not_entered => "cancelled",
            Ok(outcome) => outcome.status,
            Err(_) => "unavailable",
        }
    };
    let response_text = if status == "cancelled" {
        VERIF_CANCELLED_TEXT
    } else {
        VERIF_MASKED_TEXT
    };
    let wire_status = if status == "cancelled" {
        "unavailable"
    } else {
        status
    };
    let response = json!({
        "threadId": thread_id,
        "turnId": turn_id,
        "messageId": input.client_message_id,
        "messageText": response_text,
        "verificationStatus": wire_status,
    });
    sqlx::query(
        "WITH changed AS (UPDATE chat_verification_submissions SET status=$2 WHERE message_id=$1 RETURNING message_id) \
         UPDATE messages SET text=$3 WHERE id IN (SELECT message_id FROM changed)",
    )
    .bind(input.client_message_id)
    .bind(status)
    .bind(response_text)
    .execute(&pool)
    .await
    .map_err(|e| ApiError::internal("audio_verify_status", e))?;
    if status == "cancelled" {
        state.events.refresh();
        return Err(verif_cancelled());
    }
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| ApiError::internal("audio_verify_persist_tx", e))?;
    persist_verification_on_conn(
        tx.as_mut(),
        &owner_id,
        input.client_message_id,
        usage_ids,
        turn_id,
        &response,
    )
    .await?;
    tx.commit()
        .await
        .map_err(|e| ApiError::internal("audio_verify_persist_commit", e))?;
    state.events.refresh();
    Ok(Some(response))
}

/// The reserve transaction of `accept_audio_verification`. On
/// error the caller rolls back; conflict/cleared/pin outcomes are
/// raised here only after the lock, mirroring upstream ordering.
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn reserve_audio_verification(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    owner_id: &str,
    keys: &crate::vault::CheckedKeyStore,
    input: &AudioVerifyInput,
    code: Option<&str>,
    code_like: bool,
    usage_ids: &[String],
    cancelled: &(dyn Fn() -> bool + Send + Sync),
) -> Result<ReserveOutcome, ApiError> {
    crate::thread::lock_thread(tx, owner_id)
        .await
        .map_err(|e| ApiError::internal("audio_verify_lock", e))?;
    if cancelled() {
        return Err(verif_cancelled());
    }
    let active_thread_id = crate::thread::active_thread_on_conn(tx.as_mut(), owner_id)
        .await
        .map_err(|e| ApiError::internal("audio_verify_thread", e))?;
    if active_thread_id != input.thread_id {
        return Err(verif_conflict(
            "This conversation has been reset. Reload it before continuing.",
        ));
    }
    // Upstream messageIntakeSignal equivalent (lib.rs approval
    // pattern): a stale chatClearedAt 409s before any lookup.
    if let Some(expected_cleared) = input.chat_cleared_at {
        let current: (bool,) = sqlx::query_as(
            "SELECT chat_cleared_at IS NOT DISTINCT FROM $2::timestamptz \
             FROM threads WHERE id = $1 AND owner_id = $3",
        )
        .bind(active_thread_id)
        .bind(expected_cleared)
        .bind(owner_id)
        .fetch_one(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("audio_verify_cleared", e))?;
        if !current.0 {
            return Err(verif_conflict(
                "This message was cancelled when the chat was cleared.",
            ));
        }
    }
    // Replay dedup by clientMessageId (previous-branch).
    let previous: Option<(
        String,
        Option<Uuid>,
        Option<Uuid>,
        Option<Uuid>,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    )> = sqlx::query_as(
        "SELECT m.owner_id,m.thread_id,m.turn_id,m.reply_to_message_id,m.text,u.owner_id AS turn_owner_id,\
         u.channel,v.request_id,v.status,v.code_fingerprint \
         FROM messages m LEFT JOIN turns u ON u.id=m.turn_id \
         LEFT JOIN chat_verification_submissions v ON v.message_id=m.id WHERE m.id=$1",
    )
    .bind(input.client_message_id)
    .fetch_optional(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("audio_verify_previous", e))?;
    if input.receipt_only
        && previous
            .as_ref()
            .and_then(|row| row.7.as_deref())
            .is_none()
    {
        return Ok(ReserveOutcome::Ordinary);
    }
    if let Some(previous) = previous {
        if previous.7.is_none() {
            // Previous ordinary message; audio passes no
            // persistOrdinary hook, so this falls through ordinary.
            return Ok(ReserveOutcome::Ordinary);
        }
        let Some(code) = code else {
            return Err(verif_conflict(VERIF_SECURITY_CODE_ONLY));
        };
        let derived = verification_fingerprint(
            keys,
            owner_id,
            "web",
            input.client_message_id,
            code,
        )
        .await?;
        let presented_text = input
            .verification_request_id
            .map(|id| id.to_string());
        let mismatch = previous.0 != owner_id
            || previous.5.as_deref() != Some(owner_id)
            || previous.6.as_deref() != Some("web")
            || previous.1 != Some(active_thread_id)
            || previous.3 != input.reply_to_message_id
            || (presented_text.is_some()
                && previous.7.as_deref() != presented_text.as_deref())
            || input.has_attachments
            || !previous
                .9
                .as_deref()
                .is_some_and(|stored| verif_fingerprint_eq(stored, &derived));
        if mismatch {
            return Err(verif_conflict(
                "This message ID is already in use. Send this as a new message.",
            ));
        }
        let wire_status = match previous.8.as_deref() {
            Some("pending") => "pending",
            Some("submitted") => "submitted",
            _ => "unavailable",
        };
        let response = json!({
            "threadId": previous.1,
            "turnId": previous.2,
            "messageId": input.client_message_id,
            "messageText": previous.4,
            "verificationStatus": wire_status,
        });
        let turn_id = previous.2.unwrap_or(active_thread_id);
        persist_verification_on_conn(
            tx.as_mut(),
            owner_id,
            input.client_message_id,
            usage_ids,
            turn_id,
            &response,
        )
        .await?;
        return Ok(ReserveOutcome::Responded(response));
    }
    // Reply binding: a bound question fixes the request; codes
    // cannot attach to an arbitrary turn.
    let mut turn_id: Option<Uuid> = None;
    let mut request_text: Option<String> = input
        .verification_request_id
        .map(|id| id.to_string());
    if let Some(reply_to) = input.reply_to_message_id {
        let target: Option<(Uuid, Option<String>)> = sqlx::query_as(
            "SELECT u.id,q.request_id FROM messages m JOIN turns u ON u.id=m.turn_id \
             LEFT JOIN chat_verification_questions q ON q.message_id=m.id \
             WHERE m.id=$1 AND m.owner_id=$2 AND u.owner_id=$2 AND u.channel='web' AND m.thread_id=$3",
        )
        .bind(reply_to)
        .bind(owner_id)
        .bind(active_thread_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("audio_verify_reply", e))?;
        let Some((bound_turn, bound_request)) = target else {
            return Err(verif_conflict(
                "The reply is unavailable in this conversation.",
            ));
        };
        turn_id = Some(bound_turn);
        if let Some(bound) = bound_request {
            if request_text.as_deref().is_some_and(|presented| presented != bound) {
                return Err(verif_conflict(VERIF_UNAVAILABLE_MESSAGE));
            }
            request_text = Some(bound);
        } else {
            let has_payment: Option<(i32,)> = sqlx::query_as(
                "SELECT 1 FROM vault_payments WHERE owner_id=$1 AND thread_id=$2 AND turn_id=$3 LIMIT 1",
            )
            .bind(owner_id)
            .bind(active_thread_id)
            .bind(bound_turn)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| ApiError::internal("audio_verify_reply_payment", e))?;
            if request_text.is_some() || has_payment.is_some() {
                return Err(verif_conflict(VERIF_UNAVAILABLE_MESSAGE));
            }
        }
    }
    // Pending match: exactly one live request may take the code.
    let match_sql = format!(
        "SELECT r.id::text,r.turn_id FROM vault_payments r JOIN turns u ON u.id=r.turn_id \
         WHERE r.owner_id=$1 AND u.owner_id=$1 AND u.channel='web' AND r.thread_id=$5 \
           AND r.status='pending' AND u.channel='web' AND {} \
           AND ($3::uuid IS NULL OR r.turn_id=$3) AND ($4::text IS NULL OR r.id::text=$4) \
           AND u.bot_id IS NOT DISTINCT FROM $6::uuid \
         ORDER BY u.created_at,r.id LIMIT 2",
        waiting_credentials_sql()
    );
    let requests: Vec<(String, Uuid)> = sqlx::query_as(sqlx::AssertSqlSafe(match_sql.as_str()))
        .bind(owner_id)
        .bind("web")
        .bind(turn_id)
        .bind(request_text.as_deref())
        .bind(active_thread_id)
        .bind(input.bot_id)
        .fetch_all(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("audio_verify_match", e))?;
    if requests.is_empty() {
        if request_text.is_some() {
            return Err(verif_conflict(VERIF_UNAVAILABLE_MESSAGE));
        }
        let waiting: Option<(String, bool)> = sqlx::query_as(
            "SELECT u.channel,u.bot_id IS DISTINCT FROM $6::uuid AS elsewhere \
             FROM vault_payments r JOIN turns u ON u.id=r.turn_id \
             WHERE r.owner_id=$1 AND u.owner_id=$1 AND r.thread_id=$3 AND r.status='pending' \
               AND (u.status IN ('queued','running','waiting') \
                 OR COALESCE(u.finished_at,u.created_at)>now()-interval '10 minutes') \
               AND (r.turn_id=$5::uuid OR NOT EXISTS( \
                 SELECT 1 FROM turns newer WHERE newer.owner_id=u.owner_id AND newer.session_id=u.session_id \
                   AND newer.id<>u.id AND newer.created_at>u.created_at \
                   AND newer.created_at<now()-interval '10 minutes')) \
               AND ($4::boolean OR u.channel='web') \
             ORDER BY elsewhere,u.created_at DESC,r.id LIMIT 1",
        )
        .bind(owner_id)
        .bind("web")
        .bind(active_thread_id)
        .bind(code_like)
        .bind(turn_id)
        .bind(input.bot_id)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(|e| ApiError::internal("audio_verify_waiting", e))?;
        if let Some((waiting_channel, elsewhere)) = waiting {
            let directing = if waiting_channel != "web" {
                "Open the secure payment link in Nod. Nod did not use this code."
            } else if elsewhere {
                "Send this code in the chat that asked for it. Nod did not use it."
            } else {
                VERIF_SECURITY_CODE_ONLY
            };
            return Err(verif_conflict(directing));
        }
        return Ok(ReserveOutcome::Ordinary);
    }
    if requests.len() != 1 {
        return Err(verif_conflict(
            "More than one payment needs a security code. Reply to the payment request you want to complete.",
        ));
    }
    if input.has_attachments || code.is_none() {
        return Err(verif_conflict(VERIF_SECURITY_CODE_ONLY));
    }
    let code = code.unwrap().to_string();
    let (payment_text, matched_turn_id) = requests.into_iter().next().expect("exactly one");
    let fingerprint = verification_fingerprint(
        keys,
        owner_id,
        "web",
        input.client_message_id,
        &code,
    )
    .await?;
    if cancelled() {
        return Err(verif_cancelled());
    }
    sqlx::query(
        "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id,reply_to_message_id) \
         VALUES($1,$2,'user',$3,$4,$5,$6)",
    )
    .bind(input.client_message_id)
    .bind(owner_id)
    .bind(VERIF_PENDING_TEXT)
    .bind(active_thread_id)
    .bind(matched_turn_id)
    .bind(input.reply_to_message_id)
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("audio_verify_insert", e))?;
    sqlx::query(
        "INSERT INTO chat_verification_submissions(message_id,request_id,code_fingerprint) VALUES($1,$2,$3)",
    )
    .bind(input.client_message_id)
    .bind(&payment_text)
    .bind(&fingerprint)
    .execute(tx.as_mut())
    .await
    .map_err(|e| ApiError::internal("audio_verify_submission", e))?;
    if cancelled() {
        return Err(verif_cancelled());
    }
    let payment_id = payment_text
        .parse::<Uuid>()
        .map_err(|_| ApiError::internal("audio_verify_payment_id", "unparseable payment id"))?;
    Ok(ReserveOutcome::Reserved {
        thread_id: active_thread_id,
        turn_id: matched_turn_id,
        payment_id,
        code,
    })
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
/// Verification pre-submit (upstream `verification.pending` +
/// `accept` with the audio `persistVerification` hook): the
/// pending snapshot is taken before the multipart parse, the
/// request id is derived after transcription when absent, and a
/// matching code is masked + entered instead of submitted
/// ordinary. Recorded residuals: the upstream llmReady Phase A
/// bypass (snapshot non-empty) is not ported — this route keeps
/// deferring model readiness to the worker's fail-closed settle;
/// the failure-presentation message is suppressed because the
/// persist hook is present (upstream guard), so no presenter is
/// wired; and there is no numeric attempt cap (upstream parity,
/// see `accept_audio_verification`).
async fn submit_audio_message(
    State(state): State<AppState>,
    mut multipart: Multipart,
) -> Result<Response, ApiError> {
    let pool = state.require_pool()?.clone();
    let service = require_service(&state)?;
    let verification_wired = state.payments.is_some() && state.vault_keys.is_some();
    // Upstream snapshots pending('web') before the multipart parse;
    // an unwired verification service snapshots empty (the route
    // then only 409s a presented id, below).
    let verification_snapshot: Vec<PendingVerification> = if verification_wired {
        pending_verifications(&pool, &state.owner_id).await?
    } else {
        Vec::new()
    };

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
    let mut reply_turn_id: Option<Uuid> = None;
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
            let owner_thread: Option<(Uuid, Option<Uuid>)> = sqlx::query_as(
                "SELECT thread_id, turn_id FROM messages WHERE id=$1 AND owner_id=$2",
            )
            .bind(reply_to)
            .bind(&state.owner_id)
            .fetch_optional(tx.as_mut())
            .await
            .map_err(|e| ApiError::internal("audio_reply", e))?;
            match owner_thread {
                Some((thread_id, turn_id)) if thread_id == input.thread_id => {
                    reply_turn_id = turn_id;
                }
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

    // --- verification pre-submit (upstream accept before Phase B) ---
    let audio_code_like = !matches!(
        classify_verification_reply(&merged_text),
        VerificationReply::Ordinary
    ) || security_code_in(&merged_text).is_some();
    let effective_verification_id = derive_verification_request_id(
        input.verification_request_id,
        &verification_snapshot,
        input.bot_id,
        reply_turn_id,
    )?;
    if let (Some(payments), Some(keys)) = (&state.payments, &state.vault_keys) {
        let shutdown = state.shutdown_token.clone();
        let request_token = token.clone();
        let cancelled = move || request_token.is_cancelled() || shutdown.is_cancelled();
        let usage_snapshot: Vec<String> = match usage_ids.lock() {
            Ok(ids) => ids.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        let verify_input = AudioVerifyInput {
            client_message_id: input.client_message_id,
            thread_id: input.thread_id,
            reply_to_message_id: input.reply_to_message_id,
            verification_request_id: effective_verification_id,
            bot_id: input.bot_id,
            has_attachments: !input.attachment_ids.is_empty(),
            chat_cleared_at: input.chat_cleared_at,
            receipt_only: audio_code_like
                && effective_verification_id.is_none()
                && input.reply_to_message_id.is_none(),
        };
        let accepted = accept_audio_verification(
            &state,
            payments,
            keys,
            &merged_text,
            &verify_input,
            &usage_snapshot,
            &cancelled,
        )
        .await?;
        if let Some(response) = accepted {
            drop(guard);
            state.events.refresh();
            state.wake.notify_waiters();
            return Ok(Json(response).into_response());
        }
        if effective_verification_id.is_some() {
            return Err(ApiError::new(
                crate::status_code(409),
                VERIF_NO_LONGER_AVAILABLE,
            ));
        }
    } else if effective_verification_id.is_some() {
        // Unwired service: a presented id takes the no-match 409
        // (snapshot is empty, so derivation cannot add one).
        return Err(ApiError::new(
            crate::status_code(409),
            VERIF_NO_LONGER_AVAILABLE,
        ));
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
        bot_id: input.bot_id,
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

    // --- verification accept (audio route) ---

    fn audio_input_json(extra: &str) -> Value {
        serde_json::from_str(&format!(
            "{{\"text\":\"\",\"clientMessageId\":\"{}\",\"threadId\":\"{}\"{}}}",
            Uuid::new_v4(),
            Uuid::new_v4(),
            extra
        ))
        .unwrap()
    }

    #[test]
    fn audio_input_parses_verification_and_bot_fields() {
        let request_id = Uuid::new_v4();
        let bot_id = Uuid::new_v4();
        let parsed = parse_audio_input(&audio_input_json(&format!(
            ",\"verificationRequestId\":\"{request_id}\",\"botId\":\"{bot_id}\""
        )))
        .map_err(|e| e.message().to_string())
        .expect("verification fields parse");
        assert_eq!(parsed.verification_request_id, Some(request_id));
        assert_eq!(parsed.bot_id, Some(bot_id));
    }

    #[test]
    fn audio_input_question_answer_forbids_verification_id() {
        let reply = Uuid::new_v4();
        let request_id = Uuid::new_v4();
        let rejected = parse_audio_input(&audio_input_json(&format!(
            ",\"replyToMessageId\":\"{reply}\",\"questionAnswer\":{{\"custom\":true}},\"verificationRequestId\":\"{request_id}\""
        )));
        assert!(rejected.is_err(), "questionAnswer + verification id is 400");
    }

    #[test]
    fn code_bearing_payment_reply_cases() {
        assert!(code_bearing_payment_reply("my code is 739"));
        assert!(code_bearing_payment_reply("o código é 739"));
        assert!(code_bearing_payment_reply("passcode 7395 please"));
        assert!(!code_bearing_payment_reply("7395"));
        assert!(!code_bearing_payment_reply("invoice total is 1200 dollars"));
        assert!(!code_bearing_payment_reply("abc739 code"));
        assert!(!code_bearing_payment_reply("codeword 739"));
        assert!(!code_bearing_payment_reply("hello transcript"));
    }

    #[test]
    fn verification_fingerprint_matches_upstream_vector() {
        let master = [7u8; 32];
        let subkey = verif_hmac_sha256(&master, b"nod:chat-verification:fingerprint:v1");
        let payload = serde_json::to_vec(&[
            "audio-verif-test-owner".to_string(),
            "web".to_string(),
            "11111111-1111-1111-1111-111111111111".to_string(),
            "7395".to_string(),
        ])
        .unwrap();
        let derived = verif_hex(&verif_hmac_sha256(&subkey, &payload));
        assert_eq!(
            derived,
            "e684ddddfcf798cdafaa4f5ca3835fef3913bc7f31225c5f3ea8456efe3017a6"
        );
        assert!(verif_fingerprint_eq(&derived, &derived));
        assert!(!verif_fingerprint_eq(&derived, "00"));
        assert!(!verif_fingerprint_eq(&derived, &derived.to_uppercase()));
    }

    #[test]
    fn derive_verification_request_id_cases() {
        let bot = Uuid::new_v4();
        let turn_a = Uuid::new_v4();
        let turn_b = Uuid::new_v4();
        let pending_a = PendingVerification {
            id: Uuid::new_v4(),
            turn_id: turn_a,
            bot_id: None,
        };
        let pending_b = PendingVerification {
            id: Uuid::new_v4(),
            turn_id: turn_b,
            bot_id: None,
        };
        let pending_bot = PendingVerification {
            id: Uuid::new_v4(),
            turn_id: turn_b,
            bot_id: Some(bot),
        };
        let presented = Uuid::new_v4();
        let ok = |result: Result<Option<Uuid>, ApiError>| {
            result.map_err(|e| e.message().to_string()).unwrap()
        };
        assert_eq!(
            ok(derive_verification_request_id(Some(presented), &[], None, None)),
            Some(presented)
        );
        assert_eq!(
            ok(derive_verification_request_id(None, &[], None, None)),
            None
        );
        assert_eq!(
            ok(derive_verification_request_id(
                None,
                &[pending_a.clone()],
                None,
                None
            )),
            Some(pending_a.id)
        );
        assert!(derive_verification_request_id(
            None,
            &[pending_a.clone(), pending_b.clone()],
            None,
            None
        )
        .is_err());
        assert_eq!(
            ok(derive_verification_request_id(
                None,
                &[pending_a.clone(), pending_b.clone()],
                None,
                Some(turn_b)
            )),
            Some(pending_b.id)
        );
        assert!(derive_verification_request_id(
            None,
            &[pending_a.clone()],
            None,
            Some(turn_b)
        )
        .is_err());
        assert_eq!(
            ok(derive_verification_request_id(
                None,
                &[pending_bot],
                None,
                None
            )),
            None,
            "bot rows do not derive for the main chat"
        );
    }

    struct CaptureBrowser {
        entered: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl crate::payments::PaymentBrowser for CaptureBrowser {
        async fn page_origin(&self, _: &str) -> Result<String, String> {
            Ok("https://shop.example.test".to_string())
        }
        async fn destinations(
            &self,
            _: &str,
            _: &Value,
        ) -> Result<(String, Value), String> {
            Ok((
                "checkout".to_string(),
                json!({"payButton": "https://shop.example.test"}),
            ))
        }
        async fn capture(&self, _: &str) -> Result<Vec<u8>, String> {
            Ok(vec![1, 2, 3])
        }
        async fn fill(
            &self,
            fill: &crate::payments::CardFill,
            _: &(dyn Fn() -> bool + Send + Sync),
        ) -> Result<(), crate::payments::FillFailure> {
            self.entered
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(fill.security_code.clone());
            Ok(())
        }
    }

    struct SeededVerification {
        thread_id: Uuid,
        turn_id: Uuid,
        question_id: Uuid,
        payment_id: Uuid,
    }

    async fn seed_waiting_payment(
        pool: &PgPool,
        owner: &str,
        keys: &crate::vault::CheckedKeyStore,
    ) -> SeededVerification {
        crate::vault::save_card(
            pool,
            keys,
            owner,
            &json!({
                "kind": "card", "label": "Visa", "cardholder": "Fixture Owner",
                "expiryMonth": 12,
                "expiryYear": time::OffsetDateTime::now_utc().year() + 2,
                "cardNumber": "4111111111111111",
            }),
        )
        .await
        .expect("seed card");
        let (card_id,): (String,) =
            sqlx::query_as("SELECT id FROM vault_cards WHERE owner_id=$1 ORDER BY updated_at DESC LIMIT 1")
                .bind(owner)
                .fetch_one(pool)
                .await
                .expect("seeded card id");
        let seeded = SeededVerification {
            thread_id: Uuid::new_v4(),
            turn_id: Uuid::new_v4(),
            question_id: Uuid::new_v4(),
            payment_id: Uuid::new_v4(),
        };
        sqlx::query("INSERT INTO threads(id,owner_id) VALUES($1,$2)")
            .bind(seeded.thread_id)
            .bind(owner)
            .execute(pool)
            .await
            .expect("seed thread");
        sqlx::query(
            "INSERT INTO turns(id,owner_id,thread_id,session_id,source,prompt,channel,status,waiting_reason,started_at) \
             VALUES($1,$2,$3,$3,'user','Pay the invoice','web','waiting','credentials',now())",
        )
        .bind(seeded.turn_id)
        .bind(owner)
        .bind(seeded.thread_id)
        .execute(pool)
        .await
        .expect("seed waiting turn");
        sqlx::query(
            "INSERT INTO messages(id,owner_id,role,text,thread_id,turn_id) VALUES($1,$2,'assistant','Enter the security code.',$3,$4)",
        )
        .bind(seeded.question_id)
        .bind(owner)
        .bind(seeded.thread_id)
        .bind(seeded.turn_id)
        .execute(pool)
        .await
        .expect("seed question");
        sqlx::query(
            "INSERT INTO vault_payments(id,owner_id,thread_id,turn_id,origin,amount_minor,currency,card_id,fields,document,destinations,submit_selector,card_version,browser_id) \
             VALUES($1,$2,$3,$4,'https://shop.example.test',4320,'EUR',$5,$6,'',$7,NULL,NULL,$8)",
        )
        .bind(seeded.payment_id)
        .bind(owner)
        .bind(seeded.thread_id)
        .bind(seeded.turn_id)
        .bind(card_id)
        .bind(json!({"number": "#number", "expiryMonth": "#month", "expiryYear": "#year", "securityCode": "#cvv"}))
        .bind(json!({"payButton": "https://shop.example.test"}))
        .bind(seeded.thread_id.to_string())
        .execute(pool)
        .await
        .expect("seed payment");
        sqlx::query(
            "INSERT INTO chat_verification_questions(message_id,request_id) VALUES($1,$2)",
        )
        .bind(seeded.question_id)
        .bind(seeded.payment_id.to_string())
        .execute(pool)
        .await
        .expect("seed question binding");
        seeded
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn audio_verification_accept_suite() {
        use sqlx::postgres::PgPoolOptions;
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = PgPoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("audio-verif-test-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize schema");
        let keys = Arc::new(crate::vault::CheckedKeyStore::new(
            Arc::new(crate::vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
            }),
            pool.clone(),
            owner.clone(),
        ));
        let seeded = seed_waiting_payment(&pool, &owner, &keys).await;
        let entered: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let payments = crate::payments::Payments::new(
            pool.clone(),
            owner.clone(),
            Some(keys.clone()),
            Arc::new(CaptureBrowser {
                entered: entered.clone(),
            }),
            Arc::new(crate::payments::DeterministicPaymentPresenter),
            Arc::new(crate::payments::PaymentResumeAdapter::new(owner.clone())),
            Arc::new(crate::payments::NoopAnalytics),
        );
        let mut state = AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.owner_id.clone_from(&owner);
        let never = || false;
        let verify = |client_message_id: Uuid,
                      reply_to: Option<Uuid>,
                      request_id: Option<Uuid>|
         -> AudioVerifyInput {
            AudioVerifyInput {
                client_message_id,
                thread_id: seeded.thread_id,
                reply_to_message_id: reply_to,
                verification_request_id: request_id,
                bot_id: None,
                has_attachments: false,
                chat_cleared_at: None,
                receipt_only: false,
            }
        };

        // Snapshot sees the seeded waiting payment.
        let snapshot = pending_verifications(&pool, &owner)
            .await
            .map_err(|e| e.message().to_string())
            .unwrap();
        assert_eq!(snapshot.len(), 1, "pending snapshot: {snapshot:?}");
        assert_eq!(snapshot[0].id, seeded.payment_id);

        // Ordinary text without an id falls through untouched.
        let ordinary_id = Uuid::new_v4();
        let ordinary = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "hello transcript",
            &verify(ordinary_id, None, None),
            &[],
            &never,
        )
        .await
        .map_err(|e| e.message().to_string())
        .unwrap();
        assert!(ordinary.is_none(), "ordinary fall-through: {ordinary:?}");

        // Prose with a presented id never submits ordinary.
        let prose = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "hello",
            &verify(Uuid::new_v4(), None, Some(seeded.payment_id)),
            &[],
            &never,
        )
        .await
        .expect_err("prose with id conflicts");
        assert_eq!(prose.message(), VERIF_SECURITY_CODE_ONLY);

        // A code with an unknown id is the no-match 409, no rows.
        let unknown_id = Uuid::new_v4();
        let unknown = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "7395",
            &verify(unknown_id, None, Some(Uuid::new_v4())),
            &[],
            &never,
        )
        .await
        .expect_err("unknown id conflicts");
        assert_eq!(unknown.message(), VERIF_UNAVAILABLE_MESSAGE);
        let (rows,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM messages WHERE id=$1")
                .bind(unknown_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(rows, 0, "no-match writes no message");

        // Match via the bound question: masked receipt, code
        // entered exactly once, receipt persisted on the claim row.
        let match_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO audio_messages(owner_id,message_id,thread_id,fingerprint) VALUES($1,$2,$3,'seed')",
        )
        .bind(&owner)
        .bind(match_id)
        .bind(seeded.thread_id)
        .execute(&pool)
        .await
        .expect("seed audio claim");
        let matched = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "7395",
            &verify(match_id, Some(seeded.question_id), None),
            &[],
            &never,
        )
        .await
        .map_err(|e| e.message().to_string())
        .unwrap()
        .expect("match responds");
        assert_eq!(matched["messageText"], VERIF_MASKED_TEXT);
        assert_eq!(matched["verificationStatus"], "submitted");
        assert_eq!(matched["turnId"], seeded.turn_id.to_string());
        assert!(
            !matched.to_string().contains("7395"),
            "response carries no code: {matched}"
        );
        assert_eq!(
            entered.lock().unwrap_or_else(|p| p.into_inner()).clone(),
            vec!["7395".to_string()],
            "code entered exactly once"
        );
        let (stored_text,): (String,) =
            sqlx::query_as("SELECT text FROM messages WHERE id=$1")
                .bind(match_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored_text, VERIF_MASKED_TEXT);
        let (sub_status, sub_request, fingerprint): (String, String, String) = sqlx::query_as(
            "SELECT status,request_id,code_fingerprint FROM chat_verification_submissions WHERE message_id=$1",
        )
        .bind(match_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sub_status, "submitted");
        assert_eq!(sub_request, seeded.payment_id.to_string());
        assert_eq!(fingerprint.len(), 64, "hex fingerprint only");
        assert!(!fingerprint.contains("7395"));
        let (leaks,): (i64,) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM messages WHERE owner_id=$1 AND text LIKE '%7395%') \
             + (SELECT count(*) FROM turns WHERE owner_id=$1 AND prompt LIKE '%7395%')",
        )
        .bind(&owner)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(leaks, 0, "code plaintext in no message or turn prompt");
        let (stored_response,): (Option<Value>,) = sqlx::query_as(
            "SELECT response FROM audio_messages WHERE owner_id=$1 AND message_id=$2",
        )
        .bind(&owner)
        .bind(match_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let stored_response = stored_response.expect("persisted receipt");
        assert_eq!(stored_response["messageText"], VERIF_MASKED_TEXT);
        assert!(!stored_response.to_string().contains("7395"));

        // Replay: same id + same code returns the receipt without
        // re-entry; same id + different code is the in-use 409.
        let replay = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "7395",
            &verify(match_id, Some(seeded.question_id), None),
            &[],
            &never,
        )
        .await
        .map_err(|e| e.message().to_string())
        .unwrap()
        .expect("replay responds");
        assert_eq!(replay, matched);
        assert_eq!(
            entered.lock().unwrap_or_else(|p| p.into_inner()).len(),
            1,
            "replay never re-enters"
        );
        let wrong = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "7396",
            &verify(match_id, Some(seeded.question_id), None),
            &[],
            &never,
        )
        .await
        .expect_err("different code on used id conflicts");
        assert_eq!(
            wrong.message(),
            "This message ID is already in use. Send this as a new message."
        );

        // Consumed request: a fresh code with the old id is the
        // unavailable 409 and enters nothing.
        let late = accept_audio_verification(
            &state,
            &payments,
            &keys,
            "7395",
            &verify(Uuid::new_v4(), None, Some(seeded.payment_id)),
            &[],
            &never,
        )
        .await
        .expect_err("consumed request conflicts");
        assert_eq!(late.message(), VERIF_UNAVAILABLE_MESSAGE);
        assert_eq!(
            entered.lock().unwrap_or_else(|p| p.into_inner()).len(),
            1,
            "consumed request never re-enters"
        );
    }

    #[tokio::test]
    #[ignore = "needs TEST_DATABASE_URL pointing at a disposable Postgres"]
    async fn audio_route_verification_match_and_no_match() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use sqlx::postgres::PgPoolOptions;
        use tower::ServiceExt;
        let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is set");
        let pool = PgPoolOptions::new()
            .connect(&url)
            .await
            .expect("connect to disposable Postgres");
        let owner = format!("audio-verif-route-{}", Uuid::new_v4());
        crate::db::initialize_database(&pool, &owner)
            .await
            .expect("initialize schema");
        let keys = Arc::new(crate::vault::CheckedKeyStore::new(
            Arc::new(crate::vault::EnvKeyStore {
                value: Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=".to_string()),
            }),
            pool.clone(),
            owner.clone(),
        ));
        let seeded = seed_waiting_payment(&pool, &owner, &keys).await;
        let entered: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let payments = Arc::new(crate::payments::Payments::new(
            pool.clone(),
            owner.clone(),
            Some(keys.clone()),
            Arc::new(CaptureBrowser {
                entered: entered.clone(),
            }),
            Arc::new(crate::payments::DeterministicPaymentPresenter),
            Arc::new(crate::payments::PaymentResumeAdapter::new(owner.clone())),
            Arc::new(crate::payments::NoopAnalytics),
        ));
        let (mut speech_fake, _) = fake("openai", true);
        speech_fake.transcript = Ok("7395".to_string());
        let (router_speech, _) = router_with(
            (speech_fake, FakeState::default()),
            fake("openrouter", false),
            fake("openrouter", false),
            fake("elevenlabs", false),
        );
        let mut state = AppState::new(
            Some(pool.clone()),
            nod_shared::Configuration::default(),
            PathBuf::from("dist/web"),
        );
        state.owner_id.clone_from(&owner);
        state.speech = Some(Arc::new(SpeechService::new(router_speech)));
        state.payments = Some(payments);
        state.vault_keys = Some(keys);
        let data_root = std::env::temp_dir().join(format!("nod-audio-verif-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&data_root).expect("temp data root");
        state.data_root.clone_from(&data_root);
        let app = crate::router(state);

        let post_audio = |app: axum::Router, message: Value, audio: &'static [u8]| {
            let boundary = "audioveriftestboundary";
            let mut body: Vec<u8> = Vec::new();
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"note.ogg\"\r\nContent-Type: audio/ogg\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(audio);
            body.extend_from_slice(
                format!(
                    "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\n{message}\r\n--{boundary}--\r\n"
                )
                .as_bytes(),
            );
            async move {
                let request = Request::builder()
                    .method("POST")
                    .uri("/api/messages/audio")
                    .header(
                        "content-type",
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(body))
                    .unwrap();
                let response = app.oneshot(request).await.unwrap();
                let status = response.status();
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let value: Value =
                    serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                (status, value, String::from_utf8_lossy(&bytes).into_owned())
            }
        };

        let match_client = Uuid::new_v4();
        let (status, body, raw) = post_audio(
            app.clone(),
            json!({
                "text": "",
                "clientMessageId": match_client,
                "threadId": seeded.thread_id,
                "verificationRequestId": seeded.payment_id,
            }),
            b"synthetic-audio-bytes",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "audio match: {body}");
        assert_eq!(body["messageText"], VERIF_MASKED_TEXT);
        assert_eq!(body["verificationStatus"], "submitted");
        assert!(!raw.contains("7395"), "route response carries no code: {raw}");
        assert_eq!(
            entered.lock().unwrap_or_else(|p| p.into_inner()).clone(),
            vec!["7395".to_string()]
        );

        let (status, body, _raw) = post_audio(
            app,
            json!({
                "text": "",
                "clientMessageId": Uuid::new_v4(),
                "threadId": seeded.thread_id,
                "verificationRequestId": Uuid::new_v4(),
            }),
            b"synthetic-audio-bytes-2",
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "audio no-match: {body}");
        assert_eq!(body["error"], VERIF_UNAVAILABLE_MESSAGE);
        assert_eq!(
            entered.lock().unwrap_or_else(|p| p.into_inner()).len(),
            1,
            "no-match enters nothing"
        );
    }
}
