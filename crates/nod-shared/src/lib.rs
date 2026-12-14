//! Browser-safe contract types shared by the server and the client.
//!
//! Port of the wire shapes in the original `src/shared/contracts.ts`.
//! This crate must stay free of I/O and vendor types so the web client
//! can depend on it without pulling in the server.

use serde::{Deserialize, Serialize};

pub mod speech;

pub use speech::{
    SPEECH_VOICES, SpeechVoice, SpeechVoiceEngine, SpeechVoiceSource, is_speech_voice_id,
};

/// `GET /api/health` response. The original runs `SELECT 1` and returns
/// `{ ok: true }`; failure is a non-200 response, never `{ ok: false }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub ok: bool,
}

/// `GET /api/configuration` response (public, secret-free view).
///
/// Field-for-field port of the `Configuration` interface in the original
/// `src/shared/contracts.ts`. The `Default` impl matches the original
/// `configuration()` fallback: provider/model unconfigured, nothing
/// ready, conversation reset governed by the environment flags that the
/// composition root folds in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Configuration {
    pub provider: String,
    pub model: String,
    pub llm_ready: bool,
    pub model_reconnect: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_checking: Option<bool>,
    pub integrations_ready: bool,
    pub conversation_reset_enabled: bool,
}

impl Default for Configuration {
    fn default() -> Self {
        Self {
            provider: "unconfigured".to_string(),
            model: "Unconfigured".to_string(),
            llm_ready: false,
            model_reconnect: false,
            model_checking: None,
            integrations_ready: false,
            conversation_reset_enabled: false,
        }
    }
}

/// Canonical model effort levels, lowest to highest (upstream
/// `src/shared/models.ts` `ModelEffort`). Model catalogs emit from
/// this list and selection parsing validates against it, so an
/// emitted effort always round-trips. The legacy endpoint spelling
/// `"none"` is not canonical; endpoint catalogs normalize it to
/// `"off"` on ingest.
pub const EFFORT_LEVELS: [&str; 7] = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];

/// Whether `value` is a canonical effort level.
pub fn is_valid_effort(value: &str) -> bool {
    EFFORT_LEVELS.contains(&value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_serialises_with_camel_case_wire_names() {
        let value = serde_json::to_value(Configuration::default()).unwrap();
        assert_eq!(value["provider"], "unconfigured");
        assert_eq!(value["model"], "Unconfigured");
        assert_eq!(value["llmReady"], false);
        assert_eq!(value["modelReconnect"], false);
        assert_eq!(value["integrationsReady"], false);
        assert_eq!(value["conversationResetEnabled"], false);
        assert!(value.get("modelChecking").is_none());
    }

    #[test]
    fn effort_levels_are_the_canonical_seven_in_order() {
        assert_eq!(
            EFFORT_LEVELS,
            ["off", "minimal", "low", "medium", "high", "xhigh", "max"]
        );
        for level in EFFORT_LEVELS {
            assert!(is_valid_effort(level), "{level} must be valid");
        }
        assert!(!is_valid_effort("none"));
        assert!(!is_valid_effort(""));
        assert!(!is_valid_effort("OFF"));
        assert!(!is_valid_effort("high "));
    }

    #[test]
    fn configuration_round_trips() {
        let config = Configuration {
            llm_ready: true,
            ..Configuration::default()
        };
        let parsed: Configuration =
            serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
        assert_eq!(parsed, config);
    }
}
