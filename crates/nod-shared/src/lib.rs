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

// ---------------------------------------------------------------------------
// Bots (Plan 06 slice 6E; upstream `src/shared/bots.ts` + `clay-avatar.ts`).
// ---------------------------------------------------------------------------

/// Maximum bot display-name length in characters.
pub const BOT_NAME_LIMIT: usize = 24;
/// Maximum bot job-line length in characters.
pub const BOT_JOB_LIMIT: usize = 80;
/// Maximum bot instructions length in characters.
pub const BOT_INSTRUCTIONS_LIMIT: usize = 2000;
/// Maximum bot greeting length in characters.
pub const BOT_GREETING_LIMIT: usize = 600;
/// First assignable bot workspace uid.
pub const BOT_UID_MIN: i32 = 100_000;

/// Suggested emoji avatars (upstream `botEmojis`).
pub const BOT_EMOJIS: [&str; 9] = ["🧾", "🔭", "🍳", "🗓️", "✈️", "🏡", "🎓", "💪", "🧩"];

/// Suggested bot names (upstream `botNames`).
pub const BOT_NAMES: [&str; 24] = [
    "Scout", "Penny", "Atlas", "Milo", "Juno", "Pip", "Nova", "Theo", "Luna", "Kit", "Ziggy",
    "Bea", "Rocco", "Mabel", "Finn", "Olive", "Arlo", "Wren", "Tess", "Hugo", "Poppy", "Clem",
    "Remy", "Skye",
];

/// Normalize a bot name (upstream `botName`): collapse whitespace runs to
/// single spaces, trim, and require 1..=BOT_NAME_LIMIT characters.
pub fn bot_name(value: &str) -> Option<String> {
    let name = value.split_whitespace().collect::<Vec<_>>().join(" ");
    if name.is_empty() || name.chars().count() > BOT_NAME_LIMIT {
        return None;
    }
    Some(name)
}

/// Pick a suggested bot name not in `used` (case-insensitive); falls back
/// to the head of the list when every suggestion is taken. Upstream picks
/// randomly among the free names; the deterministic head pick keeps the
/// same observable contract (a valid, untaken suggestion).
pub fn pick_bot_name(used: &[String]) -> &'static str {
    let taken: Vec<String> = used.iter().map(|name| name.trim().to_lowercase()).collect();
    BOT_NAMES
        .iter()
        .find(|name| !taken.iter().any(|used| used == &name.to_lowercase()))
        .copied()
        .unwrap_or(BOT_NAMES[0])
}

/// The artifact id of an uploaded avatar (`/api/artifacts/<uuid>`) or
/// `None` for any other shape. The server additionally checks the
/// artifact's mime type before retaining it.
pub fn avatar_upload_id(value: &str) -> Option<&str> {
    let id = value.strip_prefix("/api/artifacts/")?;
    if id.len() == 36
        && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
        && id.matches('-').count() == 4
    {
        Some(id)
    } else {
        None
    }
}

/// Clay avatar characters (upstream `clayCharacters`).
pub const CLAY_CHARACTERS: [&str; 47] = [
    "blob",
    "diamond",
    "pill",
    "bolt",
    "star",
    "ghost",
    "drop",
    "cube",
    "sphere",
    "clover",
    "hexagon",
    "triangle",
    "robot",
    "pet",
    "rover",
    "computer",
    "ufo-2",
    "helmet",
    "bear",
    "dog",
    "penguin-2",
    "duck",
    "mushroom",
    "floppy",
    "owl",
    "elephant",
    "octopus",
    "hedgehog",
    "phone",
    "tv",
    "monitor",
    "handheld",
    "top",
    "unicycle",
    "floppy-bot",
    "cloud",
    "crystal-kite",
    "crystal-scoop-wide",
    "invader",
    "pixel-heart",
    "pixel-skull",
    "pixel-cat",
    "pixel-slime",
    "pixel-rocket",
    "pixel-cactus",
    "pixel-potion",
    "pixel-star",
];
/// Clay avatar colors (upstream `clayColors`).
pub const CLAY_COLORS: [&str; 8] = [
    "pink",
    "tangerine",
    "butter",
    "leaf",
    "mint",
    "sky",
    "iris",
    "ink",
];
/// Clay head accessories (upstream `clayHeadAccessories`).
pub const CLAY_HEAD_ACCESSORIES: [&str; 6] =
    ["none", "cap", "beanie", "headband", "headphones", "pencil"];
/// Clay face accessories (upstream `clayFaceAccessories`).
pub const CLAY_FACE_ACCESSORIES: [&str; 4] = ["none", "goggles", "shades", "cateye"];
/// Clay body accessories (upstream `clayBodyAccessories`).
pub const CLAY_BODY_ACCESSORIES: [&str; 2] = ["none", "bowtie"];

const CLAY_BARE_STYLES: [&str; 22] = [
    "robot",
    "pet",
    "phone",
    "tv",
    "computer",
    "helmet",
    "monitor",
    "rover",
    "handheld",
    "top",
    "unicycle",
    "floppy-bot",
    "ufo-2",
    "invader",
    "pixel-heart",
    "pixel-skull",
    "pixel-cat",
    "pixel-slime",
    "pixel-rocket",
    "pixel-cactus",
    "pixel-potion",
    "pixel-star",
];
const CLAY_CREATURES: [&str; 8] = [
    "bear",
    "dog",
    "penguin-2",
    "owl",
    "duck",
    "elephant",
    "octopus",
    "hedgehog",
];
const CLAY_CREATURE_WEAR: [&str; 4] = ["pencil", "goggles", "shades", "cateye"];

/// A parsed clay avatar configuration (upstream `ClayAvatarConfig`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClayAvatarConfig {
    pub character: String,
    pub color: String,
    pub head: String,
    pub face: String,
    pub body: String,
}

/// Whether a clay character can wear accessories at all.
pub fn clay_can_wear(character: &str) -> bool {
    !CLAY_BARE_STYLES.contains(&character)
}

/// Whether a clay character can wear one accessory item.
pub fn clay_can_wear_item(character: &str, item: &str) -> bool {
    if !clay_can_wear(character) {
        return false;
    }
    !CLAY_CREATURES.contains(&character) || CLAY_CREATURE_WEAR.contains(&item)
}

/// Drop accessories the character cannot wear (upstream
/// `clayFitAccessories`).
pub fn clay_fit_accessories(config: &ClayAvatarConfig) -> ClayAvatarConfig {
    let fits = |item: &str| item == "none" || clay_can_wear_item(&config.character, item);
    ClayAvatarConfig {
        character: config.character.clone(),
        color: config.color.clone(),
        head: if fits(&config.head) {
            config.head.clone()
        } else {
            "none".to_string()
        },
        face: if fits(&config.face) {
            config.face.clone()
        } else {
            "none".to_string()
        },
        body: if fits(&config.body) {
            config.body.clone()
        } else {
            "none".to_string()
        },
    }
}

/// Serialize a clay configuration to its avatar string, fitting
/// accessories first (upstream `formatClayAvatar`).
pub fn format_clay_avatar(config: &ClayAvatarConfig) -> String {
    let fitted = clay_fit_accessories(config);
    let mut parts = vec![format!("clay:{}:{}", fitted.character, fitted.color)];
    if fitted.head != "none" {
        parts.push(format!("h={}", fitted.head));
    }
    if fitted.face != "none" {
        parts.push(format!("f={}", fitted.face));
    }
    if fitted.body != "none" {
        parts.push(format!("b={}", fitted.body));
    }
    parts.join(":")
}

/// Parse a clay avatar string (upstream `parseClayAvatar`).
pub fn parse_clay_avatar(value: &str) -> Option<ClayAvatarConfig> {
    let parts: Vec<&str> = value.split(':').collect();
    if parts.len() < 3 || parts.len() > 6 || parts[0] != "clay" {
        return None;
    }
    let (character, color, rest) = (parts[1], parts[2], &parts[3..]);
    if !CLAY_CHARACTERS.contains(&character) || !CLAY_COLORS.contains(&color) {
        return None;
    }
    if !clay_can_wear(character) && !rest.is_empty() {
        return None;
    }
    let mut config = ClayAvatarConfig {
        character: character.to_string(),
        color: color.to_string(),
        head: "none".to_string(),
        face: "none".to_string(),
        body: "none".to_string(),
    };
    let mut seen: Vec<char> = Vec::new();
    for part in rest {
        let mut chars = part.chars();
        let slot = chars.next()?;
        if chars.next() != Some('=') {
            return None;
        }
        let item: String = chars.collect();
        if item == "none" || seen.contains(&slot) {
            return None;
        }
        seen.push(slot);
        match slot {
            'h' if CLAY_HEAD_ACCESSORIES.contains(&item.as_str()) => config.head = item,
            'f' if CLAY_FACE_ACCESSORIES.contains(&item.as_str()) => config.face = item,
            'b' if CLAY_BODY_ACCESSORIES.contains(&item.as_str()) => config.body = item,
            _ => return None,
        }
    }
    Some(clay_fit_accessories(&config))
}

/// Whether `value` is a valid clay avatar string.
pub fn is_clay_avatar(value: &str) -> bool {
    parse_clay_avatar(value).is_some()
}

/// Default bot clay presets (upstream `defaultBotClayPresets`).
pub const DEFAULT_BOT_CLAY_PRESETS: [&str; 9] = [
    "clay:bear:mint",
    "clay:owl:sky",
    "clay:robot:tangerine",
    "clay:ghost:iris",
    "clay:hedgehog:leaf",
    "clay:star:butter",
    "clay:dog:tangerine",
    "clay:clover:mint",
    "clay:duck:butter",
];

/// Pick a default clay preset not already in use (upstream
/// `pickBotClayAvatar`; deterministic head pick, as `pick_bot_name`).
pub fn pick_bot_clay_avatar(used_avatars: &[String]) -> &'static str {
    DEFAULT_BOT_CLAY_PRESETS
        .iter()
        .find(|preset| !used_avatars.iter().any(|used| used == *preset))
        .copied()
        .unwrap_or(DEFAULT_BOT_CLAY_PRESETS[0])
}

/// A bot's avatar string: `""`, a clay avatar id, one emoji, or
/// `/api/artifacts/<uuid>` (upstream `BotAvatar`). Validation is
/// server-side (`is_valid_bot_avatar` in nod-server), because the
/// emoji branch needs the grapheme-aware reaction validator.
pub type BotAvatar = String;

/// A bot's current activity state (upstream `BotStatus`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BotStatus {
    Idle,
    Working,
    NeedsYou,
    Failed,
}

/// The model choice stored on a bot (upstream `ModelSelection` wire
/// shape; the server converts to and from its internal `Selection`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSelection {
    pub connection_id: String,
    pub model_id: String,
    pub effort: String,
}

/// The last message shown on a bot card (upstream `Bot.lastMessage`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BotLastMessage {
    /// `"owner"` for user messages, `"bot"` otherwise.
    pub from: String,
    pub text: String,
    pub at: String,
}

/// The newest assistant reply on a bot card (upstream `Bot.latestReply`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BotLatestReply {
    pub id: String,
    pub at: String,
}

/// A bot as presented to clients (upstream `Bot` in `shared/bots.ts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bot {
    pub id: String,
    pub name: String,
    pub job: String,
    pub instructions: String,
    pub avatar: BotAvatar,
    pub model: ModelSelection,
    pub created_at: String,
    pub status: BotStatus,
    pub question: Option<String>,
    pub last_message: Option<BotLastMessage>,
    pub latest_reply: Option<BotLatestReply>,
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
    fn bot_name_normalizes_and_bounds() {
        assert_eq!(
            bot_name("  Scout   the  fox ").as_deref(),
            Some("Scout the fox")
        );
        assert_eq!(bot_name("   "), None);
        assert_eq!(bot_name(&"x".repeat(BOT_NAME_LIMIT + 1)), None);
        assert!(pick_bot_name(&["Scout".to_string()]).starts_with("Penny"));
    }

    #[test]
    fn clay_avatar_parses_and_fits() {
        assert!(is_clay_avatar("clay:bear:mint"));
        assert!(is_clay_avatar("clay:blob:pink:h=cap"));
        assert!(!is_clay_avatar("clay:robot:tangerine:h=cap"));
        assert!(!is_clay_avatar("clay:nope:pink"));
        assert!(!is_clay_avatar("clay:bear:mint:h=none"));
        assert!(!is_clay_avatar("clay:bear:mint:h=cap:h=beanie"));
        let fitted = parse_clay_avatar("clay:bear:sky:h=cap").unwrap();
        assert_eq!(fitted.head, "none");
        assert_eq!(
            format_clay_avatar(&ClayAvatarConfig {
                character: "blob".to_string(),
                color: "pink".to_string(),
                head: "cap".to_string(),
                face: "none".to_string(),
                body: "none".to_string(),
            }),
            "clay:blob:pink:h=cap"
        );
        assert_eq!(
            pick_bot_clay_avatar(&["clay:bear:mint".to_string()]),
            "clay:owl:sky"
        );
    }

    #[test]
    fn bot_serializes_camel_case_and_status_snake_case() {
        let bot = Bot {
            id: "b1".to_string(),
            name: "Scout".to_string(),
            job: "".to_string(),
            instructions: "".to_string(),
            avatar: "clay:bear:mint".to_string(),
            model: ModelSelection {
                connection_id: "c1".to_string(),
                model_id: "m1".to_string(),
                effort: "high".to_string(),
            },
            created_at: "2026-12-14T00:00:00.000Z".to_string(),
            status: BotStatus::NeedsYou,
            question: None,
            last_message: None,
            latest_reply: None,
        };
        let value = serde_json::to_value(&bot).unwrap();
        assert_eq!(value["status"], "needs_you");
        assert_eq!(value["createdAt"], "2026-12-14T00:00:00.000Z");
        assert_eq!(value["model"]["connectionId"], "c1");
        assert_eq!(value["lastMessage"], serde_json::Value::Null);
        assert_eq!(
            avatar_upload_id("/api/artifacts/12345678-1234-1234-1234-123456789abc"),
            Some("12345678-1234-1234-1234-123456789abc")
        );
        assert_eq!(avatar_upload_id("/api/artifacts/nope"), None);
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
