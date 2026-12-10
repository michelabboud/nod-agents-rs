//! Port of upstream `src/ports/speech.ts`: the cloud speech provider
//! surface (synthesize/transcribe, voice catalogs, usage reporting).
//!
//! Upstream optionality (`transcribe?`, `voices?`, `defaultVoice?`,
//! `refreshVoices?`) has no Rust equivalent (plan D-trait-1): the trait
//! provides defaults instead. `voices()`/`default_voice()` return owned
//! values because the ElevenLabs catalog loads asynchronously and is
//! cached behind a lock. There is deliberately no local-speech port in
//! this checkpoint (plan D-local-1); the server's local slot stays empty.
//!
//! Cancellation uses `tokio_util::sync::CancellationToken` in place of
//! `AbortSignal`. Usage reporting is a boxed callback reported exactly
//! once per operation by vendor `measured` wrappers (in `nod-providers`).

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

use nod_shared::speech::SpeechVoice;

/// Upstream `GeneratedAudio` (`ports/speech.ts:11-15`). Upstream
/// `Buffer` becomes `Vec<u8>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneratedAudio {
    pub bytes: Vec<u8>,
    pub mime_type: String,
    pub file_name: String,
}

/// Upstream `SpeechSynthesisOptions` (`ports/speech.ts:7-9`): the voice
/// id is the only synthesis option.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeechSynthesisOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub voice: Option<String>,
}

/// The inline audio shape of upstream `transcribe` (`ports/speech.ts:30-34`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeechAudioInput {
    pub bytes: Vec<u8>,
    pub mime_type: String,
    pub name: String,
}

/// Usage category (`ProviderUsageEvent.category`). Speech reports
/// `agent`; the remaining variants mirror upstream `UsageDetails`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeechUsageCategory {
    Agent,
    Memory,
    Review,
    Tasks,
    TaskClassification,
}

impl SpeechUsageCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Memory => "memory",
            Self::Review => "review",
            Self::Tasks => "tasks",
            Self::TaskClassification => "task_classification",
        }
    }
}

/// Speech usage operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeechUsageOperation {
    Synthesize,
    Transcribe,
}

impl SpeechUsageOperation {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Synthesize => "synthesize",
            Self::Transcribe => "transcribe",
        }
    }
}

/// Speech usage outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeechUsageStatus {
    Failed,
    Succeeded,
    Cancelled,
}

impl SpeechUsageStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Succeeded => "succeeded",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Speech usage pricing basis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeechUsagePricing {
    Unavailable,
    SdkEstimate,
    Reported,
}

impl SpeechUsagePricing {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::SdkEstimate => "sdk_estimate",
            Self::Reported => "reported",
        }
    }
}

/// One speech operation's usage report: the `ProviderUsageEvent` shape
/// speech providers emit (upstream `ports/provider-usage.ts` +
/// `UsageDetails`), aligned field-for-field with the server ledger's
/// `UsageEvent` (string id, optional cost) so the §8.6 mapping is a
/// projection, not a conversion. `id` stays a `String` (upstream
/// `randomUUID()` string; `nod-ports` has no `uuid` dependency).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeechUsageEvent {
    pub id: String,
    pub provider: String,
    pub category: SpeechUsageCategory,
    pub operation: SpeechUsageOperation,
    pub model: String,
    pub status: SpeechUsageStatus,
    pub duration_ms: u64,
    pub cost_usd: Option<f64>,
    pub pricing: SpeechUsagePricing,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

impl SpeechUsageEvent {
    /// Starting shape of every vendor `measured` wrapper: `failed`,
    /// no cost, `unavailable` pricing; flipped as the call resolves.
    pub fn new(
        id: impl Into<String>,
        provider: impl Into<String>,
        operation: SpeechUsageOperation,
        model: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            provider: provider.into(),
            category: SpeechUsageCategory::Agent,
            operation,
            model: model.into(),
            status: SpeechUsageStatus::Failed,
            duration_ms: 0,
            cost_usd: None,
            pricing: SpeechUsagePricing::Unavailable,
            input_tokens: None,
            output_tokens: None,
        }
    }
}

/// Usage sink handed to providers (upstream optional `report` callback).
pub type SpeechUsageReporter = Arc<dyn Fn(SpeechUsageEvent) + Send + Sync>;

/// Speech provider failure, mirroring upstream's two error shapes:
/// `SpeechProviderError` (typed, HTTP 400 at the server boundary) and
/// plain `Error`. The plain side splits into `NotConfigured` (missing
/// key, unavailable voice, invalid audio — the messages the server
/// wrapper phrases around) and `Message` (everything else: oversize
/// response, parse failure, wrapped generation failure). `Cancelled`
/// is the caller-cancellation outcome; it wins over wrapped messages.
#[derive(Debug, Error, Clone, PartialEq)]
pub enum SpeechProviderError {
    #[error("{message}")]
    Provider { message: String },
    #[error("{message}")]
    NotConfigured { message: String },
    #[error("{0}")]
    Message(String),
    #[error("The speech request was cancelled.")]
    Cancelled,
}

impl SpeechProviderError {
    pub fn provider(message: impl Into<String>) -> Self {
        Self::Provider {
            message: message.into(),
        }
    }

    pub fn not_configured(message: impl Into<String>) -> Self {
        Self::NotConfigured {
            message: message.into(),
        }
    }

    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    /// The user-visible message, or the cancellation text.
    pub fn message_text(&self) -> &str {
        match self {
            Self::Provider { message } | Self::NotConfigured { message } => message,
            Self::Message(message) => message,
            Self::Cancelled => "The speech request was cancelled.",
        }
    }

    pub fn is_provider(&self) -> bool {
        matches!(self, Self::Provider { .. })
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// Upstream `SpeechProviderError.statusCode = 400`
    /// (`ports/speech.ts:3-5`). Plain errors carry no typed status and
    /// surface through the server wrapper's own mapping (500 here).
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Provider { .. } => 400,
            _ => 500,
        }
    }
}

pub type SpeechResult<T> = Result<T, SpeechProviderError>;

/// The cloud speech provider surface (upstream `SpeechProvider`,
/// `ports/speech.ts:16-38`), with owned catalog getters (plan
/// D-trait-1). Vendors that cannot synthesize or transcribe (the
/// OpenRouter split factories) rely on the defaults below and are
/// never dispatched to for the missing operation.
#[async_trait]
pub trait SpeechProvider: Send + Sync {
    fn id(&self) -> &str;
    fn configured(&self) -> bool;

    /// Upstream falls back to `configured` (`ports/speech.ts:19`).
    fn transcription_configured(&self) -> bool {
        self.configured()
    }

    fn voices(&self) -> Vec<SpeechVoice> {
        Vec::new()
    }

    fn default_voice(&self) -> Option<String> {
        None
    }

    async fn refresh_voices(&self, _signal: CancellationToken, _force: bool) -> SpeechResult<()> {
        Ok(())
    }

    async fn synthesize(
        &self,
        text: &str,
        signal: CancellationToken,
        report: Option<SpeechUsageReporter>,
        options: SpeechSynthesisOptions,
    ) -> SpeechResult<GeneratedAudio>;

    async fn transcribe(
        &self,
        _audio: SpeechAudioInput,
        _signal: CancellationToken,
        _report: Option<SpeechUsageReporter>,
    ) -> SpeechResult<String> {
        Err(SpeechProviderError::message(
            "Speech transcription is not supported by this provider.",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_error_status_and_messages() {
        let provider = SpeechProviderError::provider("typed");
        assert_eq!(provider.status_code(), 400);
        assert!(provider.is_provider());
        assert_eq!(provider.message_text(), "typed");
        assert_eq!(provider.to_string(), "typed");

        let plain = SpeechProviderError::not_configured("Speech is not configured.");
        assert_eq!(plain.status_code(), 500);
        assert!(!plain.is_provider());
        assert_eq!(plain.message_text(), "Speech is not configured.");

        let message = SpeechProviderError::message("The speech response is too large.");
        assert_eq!(message.message_text(), "The speech response is too large.");

        assert!(SpeechProviderError::Cancelled.is_cancelled());
        assert_eq!(
            SpeechProviderError::Cancelled.to_string(),
            "The speech request was cancelled."
        );
    }

    #[test]
    fn usage_event_serializes_with_upstream_names() {
        let mut event = SpeechUsageEvent::new(
            "id-1",
            "openai",
            SpeechUsageOperation::Transcribe,
            "gpt-transcribe",
        );
        event.duration_ms = 12;
        event.status = SpeechUsageStatus::Succeeded;
        event.cost_usd = Some(0.001);
        event.input_tokens = Some(3);
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["id"], "id-1");
        assert_eq!(value["provider"], "openai");
        assert_eq!(value["category"], "agent");
        assert_eq!(value["operation"], "transcribe");
        assert_eq!(value["model"], "gpt-transcribe");
        assert_eq!(value["status"], "succeeded");
        assert_eq!(value["durationMs"], 12);
        assert_eq!(value["costUsd"], 0.001);
        assert_eq!(value["pricing"], "unavailable");
        assert_eq!(value["inputTokens"], 3);
        assert!(value.get("outputTokens").is_none());

        let fresh = SpeechUsageEvent::new(
            "id-2",
            "openrouter",
            SpeechUsageOperation::Synthesize,
            "elevenlabs/eleven-v4-turbo",
        );
        let value = serde_json::to_value(&fresh).unwrap();
        assert!(value["costUsd"].is_null(), "upstream costUsd starts null");
        assert_eq!(value["status"], "failed");
    }

    #[test]
    fn usage_enums_use_upstream_strings() {
        assert_eq!(SpeechUsageCategory::Agent.as_str(), "agent");
        assert_eq!(
            SpeechUsageCategory::TaskClassification.as_str(),
            "task_classification"
        );
        assert_eq!(SpeechUsageOperation::Synthesize.as_str(), "synthesize");
        assert_eq!(SpeechUsageStatus::Cancelled.as_str(), "cancelled");
        assert_eq!(SpeechUsagePricing::SdkEstimate.as_str(), "sdk_estimate");
        assert_eq!(SpeechUsagePricing::Reported.as_str(), "reported");
    }
}
