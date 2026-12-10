//! Speech voice catalog (port of upstream `src/shared/speech.ts`):
//! the static built-in voices, their engines/sources, and the
//! `isSpeechVoiceId` preference check. Data only — no provider in
//! this checkpoint serves the `local:*` rows (plan D-local-1), but
//! including them keeps stored preferences valid and
//! `GET /api/speech` honest.

use std::sync::LazyLock;

use serde::{Deserialize, Serialize};

/// One catalog voice (upstream `SpeechVoice`, `speech.ts:1-8`).
/// `source` is a plain enum here: upstream derives it for every
/// static entry (`speech.ts:108-109`), unlike `language`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeechVoice {
    pub id: String,
    pub name: String,
    pub description: String,
    pub engine: SpeechVoiceEngine,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    pub source: SpeechVoiceSource,
}

/// Voice engine, serialized with the exact upstream strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpeechVoiceEngine {
    ElevenLabs,
    Kokoro,
    OpenAI,
    Local,
}

/// Catalog source, serialized lowercase as upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpeechVoiceSource {
    ElevenLabs,
    OpenRouter,
    OpenAI,
    Local,
}

fn voice(
    id: &str,
    name: &str,
    description: &str,
    engine: SpeechVoiceEngine,
    source: SpeechVoiceSource,
    language: Option<&str>,
) -> SpeechVoice {
    SpeechVoice {
        id: id.to_string(),
        name: name.to_string(),
        description: description.to_string(),
        engine,
        language: language.map(str::to_string),
        source,
    }
}

/// The static catalog (upstream `builtInSpeechVoices` +
/// `localVoices`, `speech.ts:10-102`, with the source derivation of
/// `speech.ts:108-109`: Local→local, OpenAI→openai, else openrouter).
/// Entries are built once behind a lock because the fields own
/// strings; consumers iterate and clone, never mutate.
pub static SPEECH_VOICES: LazyLock<Vec<SpeechVoice>> = LazyLock::new(|| {
    // (bare id, name, description, language) — upstream `localVoices`.
    const LOCAL_VOICES: [(&str, &str, &str, &str); 13] = [
        ("af_heart", "Heart", "American English", "en-US"),
        ("af_bella", "Bella", "American English", "en-US"),
        ("bf_emma", "Emma", "British English", "en-GB"),
        ("bm_george", "George", "British English", "en-GB"),
        ("pf_dora", "Dora", "Brazilian Portuguese", "pt-BR"),
        ("pm_alex", "Alex", "Brazilian Portuguese", "pt-BR"),
        ("ef_dora", "Dora", "Spanish", "es"),
        ("em_alex", "Alex", "Spanish", "es"),
        ("ff_siwis", "Siwis", "French", "fr-FR"),
        ("hf_alpha", "Alpha", "Hindi", "hi-IN"),
        ("hm_omega", "Omega", "Hindi", "hi-IN"),
        ("if_sara", "Sara", "Italian", "it-IT"),
        ("im_nicola", "Nicola", "Italian", "it-IT"),
    ];
    let mut voices: Vec<SpeechVoice> = Vec::with_capacity(47);
    for (id, name, description, language) in LOCAL_VOICES {
        voices.push(voice(
            &format!("local:{id}"),
            name,
            description,
            SpeechVoiceEngine::Local,
            SpeechVoiceSource::Local,
            Some(language),
        ));
    }
    for (id, name, description) in [
        ("sarah", "Sarah", "Warm and conversational"),
        ("brian", "Brian", "Deep and reassuring"),
        ("alice", "Alice", "Clear and engaging"),
        ("george", "George", "Warm and expressive"),
    ] {
        voices.push(voice(
            &format!("elevenlabs:{id}"),
            name,
            description,
            SpeechVoiceEngine::ElevenLabs,
            SpeechVoiceSource::OpenRouter,
            None,
        ));
    }
    for (id, name, description, language) in LOCAL_VOICES {
        voices.push(voice(
            &format!("kokoro:{id}"),
            name,
            description,
            SpeechVoiceEngine::Kokoro,
            SpeechVoiceSource::OpenRouter,
            Some(language),
        ));
    }
    for (id, name, description, language) in [
        ("jf_alpha", "Alpha", "Japanese", "ja-JP"),
        ("jm_kumo", "Kumo", "Japanese", "ja-JP"),
        ("zf_xiaobei", "Xiaobei", "Mandarin Chinese", "zh-CN"),
        ("zm_yunxi", "Yunxi", "Mandarin Chinese", "zh-CN"),
    ] {
        voices.push(voice(
            &format!("kokoro:{id}"),
            name,
            description,
            SpeechVoiceEngine::Kokoro,
            SpeechVoiceSource::OpenRouter,
            Some(language),
        ));
    }
    for (id, name, description) in [
        ("coral", "Coral", "Warm and friendly"),
        ("marin", "Marin", "Clear and natural"),
        ("cedar", "Cedar", "Calm and grounded"),
        ("sage", "Sage", "Gentle and thoughtful"),
        ("alloy", "Alloy", "Multilingual"),
        ("ash", "Ash", "Multilingual"),
        ("ballad", "Ballad", "Multilingual"),
        ("echo", "Echo", "Multilingual"),
        ("fable", "Fable", "Multilingual"),
        ("nova", "Nova", "Multilingual"),
        ("onyx", "Onyx", "Multilingual"),
        ("shimmer", "Shimmer", "Multilingual"),
        ("verse", "Verse", "Multilingual"),
    ] {
        voices.push(voice(
            &format!("openai:{id}"),
            name,
            description,
            SpeechVoiceEngine::OpenAI,
            SpeechVoiceSource::OpenAI,
            None,
        ));
    }
    voices
});

/// Upstream `isSpeechVoiceId` (`speech.ts:113-118`): true for a
/// static catalog id or `elevenlabs-direct:` followed by 1–64 chars
/// of `[A-Za-z0-9_-]`. Hand-checked (no regex dependency here).
pub fn is_speech_voice_id(id: &str) -> bool {
    if SPEECH_VOICES.iter().any(|voice| voice.id == id) {
        return true;
    }
    let Some(rest) = id.strip_prefix("elevenlabs-direct:") else {
        return false;
    };
    !rest.is_empty()
        && rest.len() <= 64
        && rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_has_upstream_shape() {
        assert_eq!(SPEECH_VOICES.len(), 47);
        let count =
            |f: &dyn Fn(&SpeechVoice) -> bool| SPEECH_VOICES.iter().filter(|v| f(v)).count();
        assert_eq!(count(&|v| v.engine == SpeechVoiceEngine::Local), 13);
        assert_eq!(count(&|v| v.engine == SpeechVoiceEngine::Kokoro), 17);
        assert_eq!(count(&|v| v.engine == SpeechVoiceEngine::OpenAI), 13);
        assert_eq!(count(&|v| v.id.starts_with("elevenlabs:")), 4);
        // Source derivation: presets/kokoro route via OpenRouter.
        assert!(
            SPEECH_VOICES
                .iter()
                .filter(|v| v.engine == SpeechVoiceEngine::ElevenLabs)
                .all(|v| v.source == SpeechVoiceSource::OpenRouter)
        );
        assert!(
            SPEECH_VOICES
                .iter()
                .filter(|v| v.engine == SpeechVoiceEngine::Kokoro)
                .all(|v| v.source == SpeechVoiceSource::OpenRouter)
        );
        assert!(
            SPEECH_VOICES
                .iter()
                .filter(|v| v.engine == SpeechVoiceEngine::Local)
                .all(|v| v.source == SpeechVoiceSource::Local)
        );
        assert!(
            SPEECH_VOICES
                .iter()
                .filter(|v| v.engine == SpeechVoiceEngine::OpenAI)
                .all(|v| v.source == SpeechVoiceSource::OpenAI)
        );
        // Ids are unique.
        let mut ids: Vec<&str> = SPEECH_VOICES.iter().map(|v| v.id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 47);
    }

    #[test]
    fn voice_id_boundaries() {
        assert!(is_speech_voice_id("openai:coral"));
        assert!(is_speech_voice_id("local:af_heart"));
        assert!(is_speech_voice_id("kokoro:jf_alpha"));
        assert!(is_speech_voice_id("elevenlabs:sarah"));
        assert!(is_speech_voice_id("elevenlabs-direct:a"));
        assert!(is_speech_voice_id(&format!(
            "elevenlabs-direct:{}",
            "a".repeat(64)
        )));
        assert!(!is_speech_voice_id("elevenlabs-direct:"));
        assert!(!is_speech_voice_id(&format!(
            "elevenlabs-direct:{}",
            "a".repeat(65)
        )));
        assert!(!is_speech_voice_id("elevenlabs-direct:bad id"));
        assert!(!is_speech_voice_id("elevenlabs-direct:bad.id"));
        assert!(!is_speech_voice_id("openai:nope"));
        assert!(!is_speech_voice_id(""));
    }

    #[test]
    fn wire_names_match_upstream() {
        let sarah = SPEECH_VOICES
            .iter()
            .find(|v| v.id == "elevenlabs:sarah")
            .unwrap();
        let value = serde_json::to_value(sarah).unwrap();
        assert_eq!(value["engine"], "ElevenLabs");
        assert_eq!(value["source"], "openrouter");
        assert!(value.get("language").is_none());

        let heart = SPEECH_VOICES
            .iter()
            .find(|v| v.id == "local:af_heart")
            .unwrap();
        let value = serde_json::to_value(heart).unwrap();
        assert_eq!(value["engine"], "Local");
        assert_eq!(value["source"], "local");
        assert_eq!(value["language"], "en-US");
    }
}
