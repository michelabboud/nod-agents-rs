//! Telegram Bot API provider (port of upstream
//! `src/providers/chat-sdk/telegram.ts` and the Telegram parts of
//! `chat-sdk/index.ts`): update parsing, attachment download,
//! pairing extraction, text chunking, and raw Bot API calls.
//!
//! Upstream routes sends through the Chat SDK's Telegram adapter;
//! this port calls the Bot API directly with the same observable
//! payloads (MarkdownV2 text, link previews disabled, inline
//! approval keyboards). Thread ids are internal to the port
//! (`telegram:{chat_id}`) — both sides of the port agree on the
//! format, where upstream's adapter encoding is opaque.
//!
//! Grapheme segmentation uses `unicode-segmentation`, matching
//! upstream's `Intl.Segmenter` grapheme granularity. Length caps
//! count UTF-16 code units, as zod `.max()` and JS string length
//! do upstream. The emoji variation-selector normalization
//! approximates the Unicode Extended_Pictographic /
//! Emoji_Presentation properties with range tables.

use std::time::Duration;

use serde_json::{Value, json};
use unicode_segmentation::UnicodeSegmentation;

pub const TELEGRAM_FILE_BYTES: usize = 50 * 1024 * 1024;
pub const TELEGRAM_ATTACHMENT_BYTES: usize = 20 * 1024 * 1024;
pub const TELEGRAM_TEXT_LIMIT: usize = 3500;
pub const TELEGRAM_UPDATE_TYPES: [&str; 3] = ["message", "message_reaction", "callback_query"];
pub const APPROVE_CALLBACK_DATA: &str = "nod:approval:yes";
pub const DECLINE_CALLBACK_DATA: &str = "nod:approval:no";
pub const INTERACTION_PREFIX: &str = "nod:pick:";
pub const APPROVAL_REPLY_HINT: &str = "Reply directly to this message with yes or no.";

const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const DEFAULT_API_URL: &str = "https://api.telegram.org";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(60);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(60);

/// Bot API error envelope (upstream `throwTelegramApiError` +
/// `telegramRefusal` classification).
#[derive(Debug, Clone)]
pub struct TelegramApiError {
    pub status: u16,
    pub code: Option<i64>,
    pub description: Option<String>,
    /// Set when Telegram refused the request with a 4xx other
    /// than 401/403/404/429 (upstream `refusal`).
    pub refusal: Option<String>,
    pub retry_after: Option<i64>,
}

impl std::fmt::Display for TelegramApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(description) = &self.description {
            write!(f, "{description}")
        } else if let Some(code) = self.code {
            write!(f, "Telegram refused it with status {code}.")
        } else {
            write!(f, "Telegram request failed with status {}.", self.status)
        }
    }
}

impl std::error::Error for TelegramApiError {}

/// Upstream `MessagingAttachmentError`.
#[derive(Debug, Clone)]
pub struct TelegramAttachmentTooLarge {
    pub max_bytes: usize,
}

impl std::fmt::Display for TelegramAttachmentTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "The channel file is too large.")
    }
}

impl std::error::Error for TelegramAttachmentTooLarge {}

#[derive(Debug)]
pub enum TelegramError {
    Api(TelegramApiError),
    AttachmentTooLarge(TelegramAttachmentTooLarge),
    /// Upstream `MessagingConnectionError` situations and other
    /// unavailable-file failures, with upstream's messages.
    Unavailable(String),
    Http(String),
}

impl std::fmt::Display for TelegramError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TelegramError::Api(error) => write!(f, "{error}"),
            TelegramError::AttachmentTooLarge(error) => write!(f, "{error}"),
            TelegramError::Unavailable(message) | TelegramError::Http(message) => {
                write!(f, "{message}")
            }
        }
    }
}

impl std::error::Error for TelegramError {}

impl From<TelegramAttachmentTooLarge> for TelegramError {
    fn from(error: TelegramAttachmentTooLarge) -> Self {
        TelegramError::AttachmentTooLarge(error)
    }
}

fn too_large() -> TelegramAttachmentTooLarge {
    TelegramAttachmentTooLarge {
        max_bytes: TELEGRAM_ATTACHMENT_BYTES,
    }
}

/// Port of the `TELEGRAM_*` validation in upstream's
/// `channelConfiguration` (patterns from `ports/channel-settings.ts`).
pub fn telegram_missing(
    token: Option<&str>,
    webhook_secret: Option<&str>,
    allowed_user_id: Option<&str>,
    pairing_expires_at_set: bool,
) -> Vec<String> {
    let mut required = vec!["TELEGRAM_BOT_TOKEN", "TELEGRAM_WEBHOOK_SECRET_TOKEN"];
    if !pairing_expires_at_set {
        required.push("TELEGRAM_ALLOWED_USER_ID");
    }
    let present = |key: &str| {
        match key {
            "TELEGRAM_BOT_TOKEN" => token,
            "TELEGRAM_WEBHOOK_SECRET_TOKEN" => webhook_secret,
            _ => allowed_user_id,
        }
        .is_some_and(|value| !value.is_empty())
    };
    let mut missing: Vec<String> = required
        .into_iter()
        .filter(|key| !present(key))
        .map(str::to_string)
        .collect();
    if let Some(user_id) = allowed_user_id
        && !user_id.is_empty()
        && !valid_user_id(user_id)
    {
        missing.push("TELEGRAM_ALLOWED_USER_ID".to_string());
    }
    if let Some(secret) = webhook_secret
        && !secret.is_empty()
        && !valid_secret(secret)
    {
        missing.push("TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string());
    }
    if let Some(token) = token
        && !token.is_empty()
        && !valid_token(token)
    {
        missing.push("TELEGRAM_BOT_TOKEN".to_string());
    }
    missing
}

/// `telegramUserId`: `/^[1-9]\d{0,15}$/`
pub fn valid_user_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 16
        && value.as_bytes()[0] != b'0'
        && value.bytes().all(|byte| byte.is_ascii_digit())
}

/// `telegramSecret`: `/^[A-Za-z0-9_-]{16,256}$/`
pub fn valid_secret(value: &str) -> bool {
    (16..=256).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Bot token shape: `/^\d+:[A-Za-z0-9_-]+$/`
pub fn valid_token(value: &str) -> bool {
    let Some((digits, rest)) = value.split_once(':') else {
        return false;
    };
    !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && !rest.is_empty()
        && rest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

pub fn account_id(token: &str) -> &str {
    token.split(':').next().unwrap_or(token)
}

/// Constant-time secret comparison (upstream `sameSecret`).
pub fn secret_matches(actual: Option<&str>, expected: &str) -> bool {
    let Some(actual) = actual else {
        return false;
    };
    let (actual, expected) = (actual.as_bytes(), expected.as_bytes());
    if actual.len() != expected.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in actual.iter().zip(expected) {
        difference |= a ^ b;
    }
    difference == 0
}

/// JS string length (UTF-16 code units), as zod `.max()` counts.
pub fn utf16_len(value: &str) -> usize {
    value.chars().map(char::len_utf16).sum()
}

fn bounded_string(value: &Value, max_units: usize) -> Option<String> {
    let text = value.as_str()?;
    (utf16_len(text) <= max_units).then(|| text.to_string())
}

fn json_int(value: &Value) -> Option<i64> {
    if let Some(int) = value.as_i64() {
        return Some(int);
    }
    let float = value.as_f64()?;
    if float.is_finite()
        && float.fract() == 0.0
        && float >= i64::MIN as f64
        && float <= i64::MAX as f64
    {
        Some(float as i64)
    } else {
        None
    }
}

fn telegram_id(value: &Value) -> Option<i64> {
    let id = json_int(value)?;
    (id > 0 && id <= MAX_SAFE_INTEGER).then_some(id)
}

// ---- Message schema (telegram.ts `telegramMessage`) ------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct SharedLocation {
    pub latitude: f64,
    pub longitude: f64,
    pub name: Option<String>,
    pub address: Option<String>,
}

fn parse_location(value: &Value) -> Option<SharedLocation> {
    let map = value.as_object()?;
    let latitude = map.get("latitude")?.as_f64()?;
    let longitude = map.get("longitude")?.as_f64()?;
    if !latitude.is_finite() || !(-90.0..=90.0).contains(&latitude) {
        return None;
    }
    if !longitude.is_finite() || !(-180.0..=180.0).contains(&longitude) {
        return None;
    }
    let name = match map.get("name") {
        None => None,
        Some(item) => Some(bounded_string(item, 200)?),
    };
    let address = match map.get("address") {
        None => None,
        Some(item) => Some(bounded_string(item, 500)?),
    };
    Some(SharedLocation {
        latitude,
        longitude,
        name,
        address,
    })
}

/// JS `JSON.stringify` number formatting: integral values print
/// without a fraction.
fn js_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 9_007_199_254_740_992.0 {
        format!("{}", value as i64)
    } else {
        serde_json::Number::from_f64(value)
            .map(|number| number.to_string())
            .unwrap_or_else(|| value.to_string())
    }
}

fn location_bytes(location: &SharedLocation) -> Vec<u8> {
    let mut text = format!(
        "{{\"latitude\":{},\"longitude\":{}",
        js_number(location.latitude),
        js_number(location.longitude)
    );
    if let Some(name) = &location.name {
        text.push_str(&format!(
            ",\"name\":{}",
            serde_json::to_string(name).unwrap()
        ));
    }
    if let Some(address) = &location.address {
        text.push_str(&format!(
            ",\"address\":{}",
            serde_json::to_string(address).unwrap()
        ));
    }
    text.push('}');
    text.into_bytes()
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramFile {
    pub file_id: String,
    pub file_size: Option<i64>,
    pub file_name: Option<String>,
    pub mime_type: Option<String>,
}

fn parse_file(value: &Value) -> Option<TelegramFile> {
    let map = value.as_object()?;
    let file_id = bounded_string(map.get("file_id")?, 512)?;
    if file_id.is_empty() {
        return None;
    }
    let file_size = match map.get("file_size") {
        None => None,
        Some(item) => Some(json_int(item).filter(|size| *size >= 0)?),
    };
    let file_name = match map.get("file_name") {
        None => None,
        Some(item) => {
            let name = bounded_string(item, 255)?;
            if name.is_empty() {
                return None;
            }
            Some(name)
        }
    };
    let mime_type = match map.get("mime_type") {
        None => None,
        Some(item) => {
            let mime = bounded_string(item, 200)?;
            if mime.is_empty() {
                return None;
            }
            Some(mime)
        }
    };
    Some(TelegramFile {
        file_id,
        file_size,
        file_name,
        mime_type,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramSticker {
    pub file: TelegramFile,
    pub is_animated: bool,
    pub is_video: bool,
    pub thumbnail: Option<Box<TelegramFile>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramVenue {
    pub location: SharedLocation,
    pub title: String,
    pub address: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramContact {
    pub first_name: String,
    pub last_name: Option<String>,
    pub phone_number: String,
    pub vcard: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramMessage {
    pub message_id: i64,
    pub reply_to_message_id: Option<i64>,
    pub date: i64,
    pub text: String,
    pub caption: Option<String>,
    pub photo: Vec<TelegramFile>,
    pub document: Option<TelegramFile>,
    pub video: Option<TelegramFile>,
    pub audio: Option<TelegramFile>,
    pub voice: Option<TelegramFile>,
    pub animation: Option<TelegramFile>,
    pub video_note: Option<TelegramFile>,
    pub sticker: Option<TelegramSticker>,
    pub location: Option<SharedLocation>,
    pub venue: Option<TelegramVenue>,
    pub contact: Option<TelegramContact>,
    pub from_id: i64,
    pub from_first_name: String,
    pub from_last_name: Option<String>,
    pub from_username: Option<String>,
    pub chat_id: i64,
}

/// `telegramMessage.safeParse` equivalent: `None` on any schema
/// violation (upstream drops such updates silently).
pub fn parse_message(value: &Value) -> Option<TelegramMessage> {
    let map = value.as_object()?;
    let message_id = json_int(map.get("message_id")?).filter(|id| *id >= 0)?;
    let date = json_int(map.get("date")?).filter(|day| *day > 0)?;
    let text = match map.get("text") {
        None => String::new(),
        Some(item) => {
            let raw = item.as_str()?;
            let trimmed = raw.trim();
            if utf16_len(trimmed) > 100_000 {
                return None;
            }
            trimmed.to_string()
        }
    };
    let caption = match map.get("caption") {
        None => None,
        Some(item) => Some(bounded_string(item, 100_000)?),
    };
    let files = |key: &str| -> Option<Option<TelegramFile>> {
        match map.get(key) {
            None => Some(None),
            Some(item) => parse_file(item).map(Some),
        }
    };
    let photo = match map.get("photo") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            if items.len() > 32 {
                return None;
            }
            items.iter().map(parse_file).collect::<Option<Vec<_>>>()?
        }
        Some(_) => return None,
    };
    let sticker = match map.get("sticker") {
        None => None,
        Some(item) => {
            let sticker_map = item.as_object()?;
            let flag = |key: &str| -> Option<bool> {
                match sticker_map.get(key) {
                    None => Some(false),
                    Some(Value::Bool(flag)) => Some(*flag),
                    Some(_) => None,
                }
            };
            let thumbnail = match sticker_map.get("thumbnail") {
                None => None,
                Some(thumb) => Some(Box::new(parse_file(thumb)?)),
            };
            Some(TelegramSticker {
                file: parse_file(item)?,
                is_animated: flag("is_animated")?,
                is_video: flag("is_video")?,
                thumbnail,
            })
        }
    };
    let location = match map.get("location") {
        None => None,
        Some(item) => Some(parse_location(item)?),
    };
    let venue = match map.get("venue") {
        None => None,
        Some(item) => {
            let venue_map = item.as_object()?;
            Some(TelegramVenue {
                location: parse_location(venue_map.get("location")?)?,
                title: bounded_string(venue_map.get("title")?, 200)?,
                address: bounded_string(venue_map.get("address")?, 500)?,
            })
        }
    };
    let contact = match map.get("contact") {
        None => None,
        Some(item) => {
            let contact_map = item.as_object()?;
            Some(TelegramContact {
                first_name: bounded_string(contact_map.get("first_name")?, 200)?,
                last_name: match contact_map.get("last_name") {
                    None => None,
                    Some(text) => Some(bounded_string(text, 200)?),
                },
                phone_number: bounded_string(contact_map.get("phone_number")?, 100)?,
                vcard: match contact_map.get("vcard") {
                    None => None,
                    Some(Value::String(text)) => Some(text.clone()),
                    Some(_) => return None,
                },
            })
        }
    };
    let from = map.get("from")?.as_object()?;
    if from.get("is_bot") != Some(&Value::Bool(false)) {
        return None;
    }
    let from_id = telegram_id(from.get("id")?)?;
    let from_first_name = from.get("first_name")?.as_str()?.to_string();
    let from_last_name = match from.get("last_name") {
        None => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let from_username = match from.get("username") {
        None => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return None,
    };
    let chat = map.get("chat")?.as_object()?;
    if chat.get("type") != Some(&json!("private")) {
        return None;
    }
    let chat_id = telegram_id(chat.get("id")?)?;
    let reply_to_message_id = match map.get("reply_to_message") {
        None => None,
        Some(item) => {
            let reply = item.as_object()?;
            Some(json_int(reply.get("message_id")?).filter(|id| *id >= 0)?)
        }
    };
    Some(TelegramMessage {
        message_id,
        reply_to_message_id,
        date,
        text,
        caption,
        photo,
        document: files("document")?,
        video: files("video")?,
        audio: files("audio")?,
        voice: files("voice")?,
        animation: files("animation")?,
        video_note: files("video_note")?,
        sticker,
        location,
        venue,
        contact,
        from_id,
        from_first_name,
        from_last_name,
        from_username,
        chat_id,
    })
}

// ---- Attachments (telegram.ts `telegramAttachments`) -----------------------

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramAttachment {
    pub name: String,
    pub mime_type: String,
    pub size: i64,
    pub voice: bool,
    pub source: Option<&'static str>,
    /// Telegram file to download via `getFile`, when file-backed.
    pub file: Option<TelegramFile>,
    /// Precomputed bytes for location/contact attachments.
    pub inline_bytes: Option<Vec<u8>>,
}

/// Upstream `telegramContactCard`.
pub fn telegram_contact_card(contact: &TelegramContact) -> String {
    if let Some(vcard) = &contact.vcard {
        return vcard.clone();
    }
    let escape = |value: &str| {
        let mut out = String::with_capacity(value.len());
        let mut chars = value.chars().peekable();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    out.push_str("\\n");
                }
                '\n' => out.push_str("\\n"),
                ',' => out.push_str("\\,"),
                ';' => out.push_str("\\;"),
                other => out.push(other),
            }
        }
        out
    };
    let name = [
        Some(contact.first_name.as_str()),
        contact.last_name.as_deref(),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(" ");
    format!(
        "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:{}\r\nTEL:{}\r\nEND:VCARD",
        escape(&name),
        escape(&contact.phone_number)
    )
}

fn contact_attachment(cards: &[String]) -> Option<TelegramAttachment> {
    let text = cards
        .iter()
        .filter(|card| !card.trim().is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join("\r\n");
    if text.is_empty() {
        return None;
    }
    Some(TelegramAttachment {
        name: "contact.vcf".to_string(),
        mime_type: "text/vcard".to_string(),
        size: text.len() as i64,
        voice: false,
        source: Some("contact"),
        file: None,
        inline_bytes: Some(text.into_bytes()),
    })
}

fn location_attachment(location: &SharedLocation) -> TelegramAttachment {
    let bytes = location_bytes(location);
    TelegramAttachment {
        name: "location.json".to_string(),
        mime_type: "application/json".to_string(),
        size: bytes.len() as i64,
        voice: false,
        source: Some("location"),
        file: None,
        inline_bytes: Some(bytes),
    }
}

/// Upstream `telegramAttachments` (metadata only; bytes are
/// fetched with [`TelegramClient::download`]).
pub fn telegram_attachments(message: &TelegramMessage) -> Vec<TelegramAttachment> {
    if let Some(venue) = &message.venue {
        let mut location = venue.location.clone();
        location.name = Some(venue.title.clone());
        location.address = Some(venue.address.clone());
        return vec![location_attachment(&location)];
    }
    if let Some(location) = &message.location {
        return vec![location_attachment(location)];
    }
    if let Some(contact) = &message.contact {
        return contact_attachment(&[telegram_contact_card(contact)])
            .into_iter()
            .collect();
    }
    let sticker = message.sticker.clone();
    let picked: Option<TelegramFile> = message
        .photo
        .last()
        .cloned()
        .or_else(|| message.document.clone())
        .or_else(|| message.video.clone())
        .or_else(|| message.audio.clone())
        .or_else(|| message.voice.clone())
        .or_else(|| message.animation.clone())
        .or_else(|| message.video_note.clone())
        .or_else(|| sticker.as_ref().map(|item| item.file.clone()));
    let Some(file) = picked else {
        return Vec::new();
    };
    let image = !message.photo.is_empty();
    let video =
        message.video.is_some() || message.video_note.is_some() || message.animation.is_some();
    let voice = message.voice.is_some();
    let mime_type = if image {
        "image/jpeg".to_string()
    } else if let Some(mime) = &file.mime_type {
        mime.clone()
    } else if let Some(sticker) = &sticker {
        if sticker.is_video {
            "video/webm".to_string()
        } else if sticker.is_animated {
            "application/x-tgsticker".to_string()
        } else {
            "image/webp".to_string()
        }
    } else if voice {
        "audio/ogg".to_string()
    } else if video {
        "video/mp4".to_string()
    } else {
        "application/octet-stream".to_string()
    };
    let name = file.file_name.clone().unwrap_or_else(|| {
        if let Some(sticker) = &sticker {
            if sticker.is_video {
                "sticker.webm"
            } else if sticker.is_animated {
                "sticker.tgs"
            } else {
                "sticker.webp"
            }
            .to_string()
        } else if image {
            "photo.jpg".to_string()
        } else if voice {
            "voice.ogg".to_string()
        } else if video {
            "video.mp4".to_string()
        } else {
            "file".to_string()
        }
    });
    let mut attachments = vec![TelegramAttachment {
        name,
        mime_type,
        size: file.file_size.unwrap_or(0),
        voice,
        source: sticker.as_ref().map(|_| "sticker"),
        file: Some(file),
        inline_bytes: None,
    }];
    if let Some(sticker) = &message.sticker
        && (sticker.is_animated || sticker.is_video)
        && let Some(thumbnail) = &sticker.thumbnail
    {
        // Upstream recurses with photo=[thumbnail], then renames.
        attachments.push(TelegramAttachment {
            name: "sticker-preview.jpg".to_string(),
            mime_type: "image/jpeg".to_string(),
            size: thumbnail.file_size.unwrap_or(0),
            voice: false,
            source: Some("sticker-preview"),
            file: Some((**thumbnail).clone()),
            inline_bytes: None,
        });
    }
    attachments
}

// ---- Bot API client (index.ts `telegramRequest` / adapter calls) ----------

pub struct TelegramClient {
    http: reqwest::Client,
    token: String,
    api_url: String,
}

fn percent_encode_component(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

impl TelegramClient {
    pub fn new(token: String) -> Self {
        Self::with_api_url(token, DEFAULT_API_URL)
    }

    pub fn with_api_url(token: String, api_url: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap_or_default(),
            token,
            api_url: api_url.into().trim_end_matches('/').to_string(),
        }
    }

    pub fn account_id(&self) -> &str {
        account_id(&self.token)
    }

    fn redact(&self, text: &str) -> String {
        text.replace(&self.token, "[redacted]")
            .replace(&percent_encode_component(&self.token), "[redacted]")
    }

    fn build_call(&self, method: &str, mut payload: Value) -> (String, Value) {
        if let Some(map) = payload.as_object_mut()
            && map.contains_key("text")
        {
            map.insert(
                "link_preview_options".to_string(),
                json!({ "is_disabled": true }),
            );
        }
        (
            format!("{}/bot{}/{method}", self.api_url, self.token),
            payload,
        )
    }

    fn interpret(&self, status: u16, body: Value) -> Result<Value, TelegramError> {
        if body.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(body.get("result").cloned().unwrap_or(Value::Null));
        }
        let code = body.get("error_code").and_then(json_int);
        let description = body
            .get("description")
            .and_then(Value::as_str)
            .map(|text| self.redact(text));
        let retry_after = body.pointer("/parameters/retry_after").and_then(json_int);
        let effective = code.unwrap_or(i64::from(status));
        let refusal =
            if (400..500).contains(&effective) && ![401, 403, 404, 429].contains(&effective) {
                Some(
                    description
                        .clone()
                        .unwrap_or_else(|| format!("Telegram refused it with status {effective}.")),
                )
            } else {
                None
            };
        Err(TelegramError::Api(TelegramApiError {
            status,
            code,
            description,
            refusal,
            retry_after,
        }))
    }

    async fn call_timeout(
        &self,
        method: &str,
        payload: Value,
        timeout: Duration,
    ) -> Result<Value, TelegramError> {
        let (url, payload) = self.build_call(method, payload);
        let response = self
            .http
            .post(&url)
            .json(&payload)
            .timeout(timeout)
            .send()
            .await
            .map_err(|error| TelegramError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        self.interpret(status, body)
    }

    async fn call(&self, method: &str, payload: Value) -> Result<Value, TelegramError> {
        self.call_timeout(method, payload, REQUEST_TIMEOUT).await
    }

    fn message_id_of(result: &Value) -> Result<i64, TelegramError> {
        result.get("message_id").and_then(json_int).ok_or_else(|| {
            TelegramError::Unavailable("Telegram send response had no message_id.".to_string())
        })
    }

    /// `sendMessage` with MarkdownV2 text (already formatted by
    /// the caller) and optional reply target / inline keyboard.
    pub async fn send_message(
        &self,
        chat_id: &str,
        text: &str,
        reply_to_message_id: Option<i64>,
        inline_keyboard: Option<&Value>,
    ) -> Result<i64, TelegramError> {
        let mut payload = json!({
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "MarkdownV2",
        });
        if let Some(reply_to) = reply_to_message_id {
            payload["reply_parameters"] = json!({ "message_id": reply_to });
        }
        if let Some(keyboard) = inline_keyboard {
            payload["reply_markup"] = keyboard.clone();
        }
        let result = self.call("sendMessage", payload).await?;
        Self::message_id_of(&result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_media(
        &self,
        method: &str,
        field: &str,
        chat_id: &str,
        bytes: &[u8],
        file_name: &str,
        mime_type: &str,
        caption: Option<&str>,
        reply_to_message_id: Option<i64>,
    ) -> Result<i64, TelegramError> {
        let part = reqwest::multipart::Part::bytes(bytes.to_vec())
            .file_name(file_name.to_string())
            .mime_str(mime_type)
            .map_err(|error| TelegramError::Http(error.to_string()))?;
        let mut form = reqwest::multipart::Form::new()
            .text("chat_id", chat_id.to_string())
            .part(field.to_string(), part);
        if let Some(caption) = caption {
            form = form
                .text("caption", caption.to_string())
                .text("parse_mode", "MarkdownV2");
        }
        if let Some(reply_to) = reply_to_message_id {
            form = form.text(
                "reply_parameters",
                json!({ "message_id": reply_to }).to_string(),
            );
        }
        let url = format!("{}/bot{}/{method}", self.api_url, self.token);
        let response = self
            .http
            .post(&url)
            .multipart(form)
            .timeout(UPLOAD_TIMEOUT)
            .send()
            .await
            .map_err(|error| TelegramError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        let result = self.interpret(status, body)?;
        Self::message_id_of(&result)
    }

    pub async fn send_photo(
        &self,
        chat_id: &str,
        bytes: &[u8],
        file_name: &str,
        caption: Option<&str>,
        reply_to_message_id: Option<i64>,
    ) -> Result<i64, TelegramError> {
        self.send_media(
            "sendPhoto",
            "photo",
            chat_id,
            bytes,
            file_name,
            "image/jpeg",
            caption,
            reply_to_message_id,
        )
        .await
    }

    pub async fn send_document(
        &self,
        chat_id: &str,
        bytes: &[u8],
        file_name: &str,
        mime_type: &str,
        caption: Option<&str>,
        reply_to_message_id: Option<i64>,
    ) -> Result<i64, TelegramError> {
        self.send_media(
            "sendDocument",
            "document",
            chat_id,
            bytes,
            file_name,
            mime_type,
            caption,
            reply_to_message_id,
        )
        .await
    }

    /// `sendVoice` for Ogg/Opus voice notes (upstream audio
    /// special-case in `post`).
    pub async fn send_voice(
        &self,
        chat_id: &str,
        bytes: &[u8],
        caption: Option<&str>,
        reply_to_message_id: Option<i64>,
    ) -> Result<i64, TelegramError> {
        self.send_media(
            "sendVoice",
            "voice",
            chat_id,
            bytes,
            "voice.ogg",
            "audio/ogg",
            caption,
            reply_to_message_id,
        )
        .await
    }

    /// `sendAudio` for non-Ogg audio files (upstream audio
    /// special-case in `post`).
    pub async fn send_audio(
        &self,
        chat_id: &str,
        bytes: &[u8],
        file_name: &str,
        mime_type: &str,
        caption: Option<&str>,
        reply_to_message_id: Option<i64>,
    ) -> Result<i64, TelegramError> {
        self.send_media(
            "sendAudio",
            "audio",
            chat_id,
            bytes,
            file_name,
            mime_type,
            caption,
            reply_to_message_id,
        )
        .await
    }

    fn edit_swallowed(error: &TelegramError) -> bool {
        let TelegramError::Api(api) = error else {
            return false;
        };
        let description = api.description.as_deref().unwrap_or_default();
        let lowered = description.to_ascii_lowercase();
        lowered.contains("message is not modified") || lowered.contains("message to edit not found")
    }

    /// `editMessageText`; `false` when Telegram reports the
    /// message unmodified or missing (upstream progress path).
    pub async fn edit_message_text(
        &self,
        chat_id: &str,
        message_id: i64,
        text: &str,
    ) -> Result<bool, TelegramError> {
        match self
            .call(
                "editMessageText",
                json!({
                    "chat_id": chat_id,
                    "message_id": message_id,
                    "text": text,
                    "parse_mode": "MarkdownV2",
                }),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(error) if Self::edit_swallowed(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub async fn edit_message_reply_markup(
        &self,
        chat_id: &str,
        message_id: i64,
        inline_keyboard: &Value,
    ) -> Result<(), TelegramError> {
        self.call(
            "editMessageReplyMarkup",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reply_markup": { "inline_keyboard": inline_keyboard },
            }),
        )
        .await?;
        Ok(())
    }

    pub fn empty_inline_keyboard() -> Value {
        json!([])
    }

    /// `answerCallbackQuery`; `true` when Telegram confirms with
    /// `result: true`.
    pub async fn answer_callback_query(
        &self,
        callback_id: &str,
        text: &str,
    ) -> Result<bool, TelegramError> {
        let result = self
            .call(
                "answerCallbackQuery",
                json!({ "callback_query_id": callback_id, "text": text }),
            )
            .await?;
        Ok(result == Value::Bool(true))
    }

    pub async fn send_chat_action(&self, chat_id: &str, action: &str) -> Result<(), TelegramError> {
        self.call(
            "sendChatAction",
            json!({ "chat_id": chat_id, "action": action }),
        )
        .await?;
        Ok(())
    }

    pub async fn typing(&self, chat_id: &str) -> Result<(), TelegramError> {
        self.send_chat_action(chat_id, "typing").await
    }

    /// `setMessageReaction`; `None` removes the bot's reaction.
    pub async fn set_message_reaction(
        &self,
        chat_id: &str,
        message_id: i64,
        emoji: Option<&str>,
    ) -> Result<(), TelegramError> {
        let reaction = match emoji {
            Some(emoji) => json!([{ "type": "emoji", "emoji": emoji }]),
            None => json!([]),
        };
        self.call(
            "setMessageReaction",
            json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reaction": reaction,
            }),
        )
        .await?;
        Ok(())
    }

    /// Long poll; 35 s request budget for a 25 s server timeout,
    /// as upstream's polling loop uses.
    pub async fn get_updates(
        &self,
        offset: i64,
        limit: u32,
        timeout_secs: u32,
    ) -> Result<Vec<Value>, TelegramError> {
        let result = self
            .call_timeout(
                "getUpdates",
                json!({
                    "offset": offset,
                    "limit": limit,
                    "timeout": timeout_secs,
                    "allowed_updates": TELEGRAM_UPDATE_TYPES,
                }),
                Duration::from_secs(35),
            )
            .await?;
        match result {
            Value::Array(items) => Ok(items),
            _ => Err(TelegramError::Unavailable(
                "Telegram getUpdates response was malformed.".to_string(),
            )),
        }
    }

    pub async fn set_webhook(&self, url: &str, secret_token: &str) -> Result<(), TelegramError> {
        self.call(
            "setWebhook",
            json!({
                "url": url,
                "secret_token": secret_token,
                "allowed_updates": TELEGRAM_UPDATE_TYPES,
            }),
        )
        .await?;
        Ok(())
    }

    pub async fn delete_webhook(&self, drop_pending_updates: bool) -> Result<(), TelegramError> {
        self.call(
            "deleteWebhook",
            json!({ "drop_pending_updates": drop_pending_updates }),
        )
        .await?;
        Ok(())
    }

    pub async fn get_me(&self) -> Result<Value, TelegramError> {
        self.call("getMe", json!({})).await
    }

    pub async fn get_webhook_info(&self) -> Result<Value, TelegramError> {
        self.call("getWebhookInfo", json!({})).await
    }

    /// Whether the registered webhook accepts callback queries
    /// (upstream `supportsApprovalButtons` webhookInfo check).
    pub fn webhook_allows_callbacks(info: &Value) -> bool {
        let updates = info.get("allowed_updates").and_then(Value::as_array);
        match updates {
            None => true,
            Some(items) => {
                items.is_empty()
                    || items
                        .iter()
                        .any(|item| item.as_str() == Some("callback_query"))
            }
        }
    }

    /// Attachment download (`telegramAttachments` read):
    /// `getFile`, path-segment validation, then a capped read.
    pub async fn download(&self, file: &TelegramFile) -> Result<Vec<u8>, TelegramError> {
        if file.file_size.unwrap_or(0) > TELEGRAM_ATTACHMENT_BYTES as i64 {
            return Err(too_large().into());
        }
        let info = match self
            .call_timeout(
                "getFile",
                json!({ "file_id": file.file_id }),
                DOWNLOAD_TIMEOUT,
            )
            .await
        {
            Ok(info) => info,
            Err(TelegramError::Api(api))
                if api
                    .description
                    .as_deref()
                    .is_some_and(|text| text.to_ascii_lowercase().contains("file is too big")) =>
            {
                return Err(too_large().into());
            }
            Err(error) => return Err(error),
        };
        let file_path = info
            .get("file_path")
            .and_then(Value::as_str)
            .filter(|path| utf16_len(path) <= 2048)
            .ok_or_else(|| {
                TelegramError::Unavailable("The Telegram file is unavailable.".to_string())
            })?;
        if info.get("file_size").and_then(json_int).unwrap_or(0) > TELEGRAM_ATTACHMENT_BYTES as i64
        {
            return Err(too_large().into());
        }
        let segments: Vec<&str> = file_path.split('/').collect();
        let segments_ok = segments.iter().all(|segment| {
            !segment.is_empty()
                && *segment != "."
                && *segment != ".."
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
        });
        if !segments_ok {
            return Err(TelegramError::Unavailable(
                "The Telegram file is unavailable.".to_string(),
            ));
        }
        let url = format!(
            "{}/file/bot{}/{}",
            self.api_url,
            self.token,
            segments.join("/")
        );
        let mut response = self
            .http
            .get(&url)
            .timeout(DOWNLOAD_TIMEOUT)
            .send()
            .await
            .map_err(|error| TelegramError::Http(self.redact(&error.to_string())))?;
        let status = response.status().as_u16();
        if status != 200 {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            return Err(self.interpret(status, body).unwrap_err());
        }
        if response.content_length().unwrap_or(0) > TELEGRAM_ATTACHMENT_BYTES as u64 {
            return Err(too_large().into());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| TelegramError::Http(self.redact(&error.to_string())))?
        {
            if bytes.len() + chunk.len() > TELEGRAM_ATTACHMENT_BYTES {
                return Err(too_large().into());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    /// Bytes for an attachment: inline payloads directly, file
    /// attachments through the capped download.
    pub async fn attachment_bytes(
        &self,
        attachment: &TelegramAttachment,
    ) -> Result<Vec<u8>, TelegramError> {
        if let Some(bytes) = &attachment.inline_bytes {
            return Ok(bytes.clone());
        }
        match &attachment.file {
            Some(file) => self.download(file).await,
            None => Err(TelegramError::Unavailable(
                "The Telegram file is unavailable.".to_string(),
            )),
        }
    }

    /// Upstream `acknowledgeApproval`: answer the callback, then
    /// clear the buttons except for unavailable/retry outcomes.
    pub async fn acknowledge_callback(
        &self,
        callback_id: &str,
        chat_id: i64,
        message_id: i64,
        result: TapResult,
    ) -> Result<(), TelegramError> {
        let answered = self.answer_callback_query(callback_id, result.text()).await;
        match answered {
            Ok(true) => {}
            Ok(false) => {
                return Err(TelegramError::Unavailable(
                    "Telegram approval acknowledgement failed.".to_string(),
                ));
            }
            Err(TelegramError::Api(api)) => return Err(TelegramError::Api(api)),
            Err(_) => {
                return Err(TelegramError::Unavailable(
                    "Telegram could not acknowledge the approval tap.".to_string(),
                ));
            }
        }
        if matches!(result, TapResult::Unavailable | TapResult::Retry) {
            return Ok(());
        }
        match self
            .edit_message_reply_markup(
                &chat_id.to_string(),
                message_id,
                &Self::empty_inline_keyboard(),
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if Self::edit_swallowed(&error) => Ok(()),
            Err(TelegramError::Api(api)) => Err(TelegramError::Api(api)),
            Err(_) => Err(TelegramError::Unavailable(
                "Telegram could not update the approval buttons.".to_string(),
            )),
        }
    }
}

// ---- Updates: reactions, callbacks, pairing -------------------------------

/// Upstream `TapResult` acknowledgement outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TapResult {
    Recorded,
    Answered,
    Expired,
    Unavailable,
    Retry,
}

impl TapResult {
    pub fn text(self) -> &'static str {
        match self {
            TapResult::Recorded => "Answer recorded.",
            TapResult::Answered => "This was already answered.",
            TapResult::Expired => "This request expired. Ask Nod again if you still want it.",
            TapResult::Unavailable => "No answer was recorded for this tap.",
            TapResult::Retry => "Nod is still processing this chat. Try tapping again.",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramReactionUpdate {
    pub message_id: i64,
    pub user_id: i64,
    pub chat_id: i64,
    /// `(type, emoji)` per `new_reaction` entry, in order.
    pub new_reaction: Vec<(String, Option<String>)>,
}

/// `telegramReaction.safeParse` equivalent.
pub fn parse_reaction(value: &Value) -> Option<TelegramReactionUpdate> {
    let map = value.as_object()?;
    let message_id = json_int(map.get("message_id")?).filter(|id| *id >= 0)?;
    let user = map.get("user")?.as_object()?;
    if user.get("is_bot") != Some(&Value::Bool(false)) {
        return None;
    }
    let user_id = telegram_id(user.get("id")?)?;
    let chat = map.get("chat")?.as_object()?;
    if chat.get("type") != Some(&json!("private")) {
        return None;
    }
    let chat_id = telegram_id(chat.get("id")?)?;
    let items = map.get("new_reaction")?.as_array()?;
    if items.len() > 10 {
        return None;
    }
    let mut new_reaction = Vec::new();
    for item in items {
        let item_map = item.as_object()?;
        let kind = item_map.get("type")?.as_str()?.to_string();
        let emoji = match item_map.get("emoji") {
            None => None,
            Some(text) => {
                let emoji = bounded_string(text, 64)?;
                if emoji.is_empty() {
                    // zod min(1): present-but-empty invalidates only
                    // when the entry is used as an emoji reaction;
                    // the schema rejects the whole update.
                    return None;
                }
                Some(emoji)
            }
        };
        new_reaction.push((kind, emoji));
    }
    Some(TelegramReactionUpdate {
        message_id,
        user_id,
        chat_id,
        new_reaction,
    })
}

fn extended_pictographic(ch: char) -> bool {
    matches!(ch as u32,
        0x00A9 | 0x00AE | 0x203C | 0x2049 | 0x2122 | 0x2139
        | 0x2194..=0x2199 | 0x21A9..=0x21AA | 0x231A..=0x231B | 0x2328 | 0x2388
        | 0x23CF | 0x23E9..=0x23F3 | 0x23F8..=0x23FA | 0x24C2 | 0x25AA | 0x25AB
        | 0x25B6 | 0x25C0 | 0x25FB..=0x25FE | 0x2600..=0x27BF | 0x2934 | 0x2935
        | 0x2B05..=0x2B07 | 0x2B1B..=0x2B1C | 0x2B50 | 0x2B55 | 0x3030 | 0x303D
        | 0x3297 | 0x3299 | 0x1F000..=0x1FAFF)
}

fn emoji_presentation(ch: char) -> bool {
    matches!(ch as u32,
        0x231A | 0x231B | 0x23E9..=0x23EC | 0x23F0 | 0x23F3 | 0x25FD | 0x25FE
        | 0x2614 | 0x2615 | 0x2648..=0x2653 | 0x267F | 0x2693 | 0x26A1 | 0x26AA
        | 0x26AB | 0x26BD | 0x26BE | 0x26C4 | 0x26C5 | 0x26CE | 0x26D1 | 0x26EA
        | 0x26F2 | 0x26F3 | 0x26F5 | 0x26FA | 0x26FD | 0x2705 | 0x270A | 0x270B
        | 0x2728 | 0x274C | 0x274E | 0x2753..=0x2755 | 0x2757 | 0x2795..=0x2797
        | 0x27B0 | 0x27BF | 0x2B1B | 0x2B1C | 0x2B50 | 0x2B55
        | 0x1F000..=0x1FAFF)
}

/// Upstream: append U+FE0F after Extended_Pictographic code
/// points lacking it, except after Emoji_Presentation ones.
pub fn normalize_reaction_emoji(emoji: &str) -> String {
    let chars: Vec<char> = emoji.chars().collect();
    let mut out = String::new();
    for (index, ch) in chars.iter().enumerate() {
        out.push(*ch);
        let next = chars.get(index + 1);
        if extended_pictographic(*ch)
            && next != Some(&'\u{FE0F}')
            && !(index > 0 && emoji_presentation(chars[index - 1]))
        {
            out.push('\u{FE0F}');
        }
    }
    out
}

/// The emoji Telegram accepts for `setMessageReaction`
/// (upstream `telegramReactions` set, verbatim).
pub const TELEGRAM_REACTIONS: &[&str] = &[
    "❤",
    "👍",
    "👎",
    "🔥",
    "🥰",
    "👏",
    "😁",
    "🤔",
    "🤯",
    "😱",
    "🤬",
    "😢",
    "🎉",
    "🤩",
    "🤮",
    "💩",
    "🙏",
    "👌",
    "🕊",
    "🤡",
    "🥱",
    "🥴",
    "😍",
    "🐳",
    "❤‍🔥",
    "🌚",
    "🌭",
    "💯",
    "🤣",
    "⚡",
    "🍌",
    "🏆",
    "💔",
    "🤨",
    "😐",
    "🍓",
    "🍾",
    "💋",
    "🖕",
    "😈",
    "😴",
    "😭",
    "🤓",
    "👻",
    "👨‍💻",
    "👀",
    "🎃",
    "🙈",
    "😇",
    "😨",
    "🤝",
    "✍",
    "🤗",
    "🫡",
    "🎅",
    "🎄",
    "☃",
    "💅",
    "🤪",
    "🗿",
    "🆒",
    "💘",
    "🙉",
    "🦄",
    "😘",
    "💊",
    "🙊",
    "😎",
    "👾",
    "🤷‍♂",
    "🤷",
    "🤷‍♀",
    "😡",
];

/// Transport react path: strip variation selectors, then only
/// the supported set is sent (upstream `react`).
pub fn reaction_supported(emoji: &str) -> bool {
    let stripped: String = emoji.chars().filter(|ch| *ch != '\u{FE0F}').collect();
    TELEGRAM_REACTIONS.contains(&stripped.as_str())
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramCallback {
    pub id: String,
    pub data: String,
    pub from_id: i64,
    pub message_from_id: i64,
    pub chat_id: i64,
    pub message_id: i64,
}

/// `telegramCallback.safeParse` equivalent.
pub fn parse_callback(value: &Value) -> Option<TelegramCallback> {
    let map = value.as_object()?;
    let id = bounded_string(map.get("id")?, 128).filter(|text| !text.is_empty())?;
    let data = bounded_string(map.get("data")?, 128).filter(|text| !text.is_empty())?;
    let from = map.get("from")?.as_object()?;
    if from.get("is_bot") != Some(&Value::Bool(false)) {
        return None;
    }
    let from_id = telegram_id(from.get("id")?)?;
    let message = map.get("message")?.as_object()?;
    let message_id = telegram_id(message.get("message_id")?)?;
    let _date = telegram_id(message.get("date")?)?;
    let message_from = message.get("from")?.as_object()?;
    if message_from.get("is_bot") != Some(&Value::Bool(true)) {
        return None;
    }
    let message_from_id = telegram_id(message_from.get("id")?)?;
    let chat = message.get("chat")?.as_object()?;
    if chat.get("type") != Some(&json!("private")) {
        return None;
    }
    let chat_id = telegram_id(chat.get("id")?)?;
    Some(TelegramCallback {
        id,
        data,
        from_id,
        message_from_id,
        chat_id,
        message_id,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum CallbackAction {
    Approval {
        approved: bool,
    },
    Interaction {
        interaction_id: String,
        option_index: usize,
    },
}

/// Transport callback guards + data decoding: bot-authored
/// message, allowed sender only, private chat with the sender,
/// then approval/interaction payload decoding.
pub fn callback_action(
    callback: &TelegramCallback,
    account_id: &str,
    allowed_user_id: Option<&str>,
) -> Option<CallbackAction> {
    if callback.message_from_id.to_string() != account_id
        || Some(callback.from_id.to_string()).as_deref() != allowed_user_id
        || callback.chat_id != callback.from_id
    {
        return None;
    }
    if callback.data == APPROVE_CALLBACK_DATA {
        return Some(CallbackAction::Approval { approved: true });
    }
    if callback.data == DECLINE_CALLBACK_DATA {
        return Some(CallbackAction::Approval { approved: false });
    }
    let rest = callback.data.strip_prefix(INTERACTION_PREFIX)?;
    let (hex, index) = rest.split_once(':')?;
    if hex.len() != 32
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || index.is_empty()
        || !index.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let option_index = index.parse::<usize>().ok()?;
    let interaction_id = format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    );
    Some(CallbackAction::Interaction {
        interaction_id,
        option_index,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct TelegramPairing {
    pub account_id: String,
    pub sender_id: String,
    pub sender_name: String,
    pub sender_username: Option<String>,
    pub message_id: i64,
    pub chat_id: i64,
    pub code: String,
    pub date: i64,
}

/// Upstream `telegramPairing`: `/start <code>` from the chat
/// owner in a private chat.
pub fn telegram_pairing(message: &TelegramMessage, account_id: &str) -> Option<TelegramPairing> {
    if message.from_id != message.chat_id {
        return None;
    }
    let rest = message.text.strip_prefix("/start")?;
    if !rest.starts_with(|ch: char| ch.is_whitespace()) {
        return None;
    }
    let code = rest.trim_start();
    if code.is_empty()
        || !(16..=64).contains(&code.chars().count())
        || !code
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    {
        return None;
    }
    let joined = [
        Some(message.from_first_name.as_str()),
        message.from_last_name.as_deref(),
    ]
    .into_iter()
    .flatten()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join(" ");
    let trimmed = joined.trim();
    let sender_name = if trimmed.is_empty() {
        "your Telegram account".to_string()
    } else {
        let mut truncated = String::new();
        let mut units = 0;
        for ch in trimmed.chars() {
            let len = ch.len_utf16();
            if units + len > 200 {
                break;
            }
            units += len;
            truncated.push(ch);
        }
        truncated
    };
    let sender_username = message.from_username.as_ref().filter(|username| {
        (1..=64).contains(&username.chars().count())
            && username
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    });
    Some(TelegramPairing {
        account_id: account_id.to_string(),
        sender_id: message.from_id.to_string(),
        sender_name,
        sender_username: sender_username.cloned(),
        message_id: message.message_id,
        chat_id: message.chat_id,
        code: code.to_string(),
        date: message.date,
    })
}

pub fn thread_id(chat_id: i64) -> String {
    format!("telegram:{chat_id}")
}

pub fn parse_thread_id(value: &str) -> Option<i64> {
    value.strip_prefix("telegram:")?.parse().ok()
}

pub fn composite_message_id(chat_id: i64, message_id: i64) -> String {
    format!("{chat_id}:{message_id}")
}

pub fn parse_composite_message_id(value: &str) -> Option<(i64, i64)> {
    let (chat, message) = value.split_once(':')?;
    Some((chat.parse().ok()?, message.parse().ok()?))
}

// ---- Keyboards, shorten, chunking ------------------------------------------

pub fn approval_keyboard(approve_label: &str, decline_label: &str) -> Value {
    json!({
        "inline_keyboard": [[
            { "text": approve_label, "callback_data": APPROVE_CALLBACK_DATA },
            { "text": decline_label, "callback_data": DECLINE_CALLBACK_DATA },
        ]],
    })
}

/// Upstream `postInteraction` keyboard: at most six numbered
/// options with shortened labels.
pub fn interaction_keyboard(interaction_id: &str, options: &[String]) -> Value {
    let compact: String = interaction_id.chars().filter(|ch| *ch != '-').collect();
    let rows: Vec<Value> = options
        .iter()
        .take(6)
        .enumerate()
        .map(|(index, label)| {
            json!([{
                "text": shorten(&format!("{}. {}", index + 1, label), 60),
                "callback_data": format!("{INTERACTION_PREFIX}{compact}:{index}"),
            }])
        })
        .collect();
    json!({ "inline_keyboard": rows })
}

/// Upstream `shorten` (shared/text.ts): grapheme-aware
/// truncation to `limit` UTF-16 units with an ellipsis.
pub fn shorten(text: &str, limit: usize) -> String {
    if utf16_len(text) <= limit {
        return text.to_string();
    }
    let mut cut = 0usize;
    for (count, (index, _grapheme)) in text.grapheme_indices(true).enumerate() {
        if count + 1 == limit {
            cut = index;
        }
        if count == limit {
            return format!("{}…", text[..cut].trim_end());
        }
    }
    text.to_string()
}

/// Upstream `chunks` (chat-sdk/index.ts): split at paragraph,
/// then line boundaries past half the limit, else a hard cut at
/// a grapheme boundary; pieces are trimmed at both ends.
pub fn telegram_chunks(text: &str, limit: usize) -> Vec<String> {
    if limit == 0 {
        return if text.is_empty() {
            Vec::new()
        } else {
            vec![text.to_string()]
        };
    }
    let mut parts = Vec::new();
    let mut rest = text;
    while utf16_len(rest) > limit {
        // UTF-16 prefix of `rest` covering at most `limit` units
        // (down to a char boundary; surrogate splits cannot occur
        // inside the searched prefix in ways that affect cuts).
        let mut prefix_units = 0usize;
        let mut prefix_bytes = 0usize;
        for ch in rest.chars() {
            let units = ch.len_utf16();
            if prefix_units + units > limit {
                break;
            }
            prefix_units += units;
            prefix_bytes += ch.len_utf8();
        }
        let slice = &rest[..prefix_bytes];
        let mut cut = slice.rfind("\n\n").map(|index| utf16_len(&slice[..index]));
        if cut.is_none_or(|value| value < limit / 2) {
            cut = slice.rfind('\n').map(|index| utf16_len(&slice[..index]));
        }
        let cut = if cut.is_none_or(|value| value < limit / 2) {
            limit
        } else {
            cut.unwrap()
        };
        // Largest grapheme boundary at or before `cut` (UTF-16 units).
        let mut boundary_units = 0usize;
        let mut boundary_bytes = 0usize;
        for (index, grapheme) in rest.grapheme_indices(true) {
            let units = utf16_len(grapheme);
            if boundary_units + units > cut {
                break;
            }
            boundary_units += units;
            boundary_bytes = index + grapheme.len();
        }
        let cut_bytes = if boundary_bytes > 0 {
            boundary_bytes
        } else {
            // Single grapheme wider than the limit: fall back to
            // the first grapheme end so progress is guaranteed
            // (upstream keeps the raw cut in this corner).
            rest.grapheme_indices(true)
                .next()
                .map(|(_, grapheme)| grapheme.len())
                .unwrap_or(0)
        };
        if cut_bytes == 0 {
            break;
        }
        let (head, tail) = rest.split_at(cut_bytes);
        parts.push(head.trim_end().to_string());
        rest = tail.trim_start();
    }
    if !rest.is_empty() {
        parts.push(rest.to_string());
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_message() -> Value {
        json!({
            "message_id": 42,
            "date": 1_700_000_000,
            "text": "  hello nod  ",
            "from": { "id": 12345, "is_bot": false, "first_name": "Ada", "username": "ada_l" },
            "chat": { "id": 12345, "type": "private" },
            "photo": [
                { "file_id": "small-id", "file_size": 100 },
                { "file_id": "big-id", "file_size": 2000, "file_name": "pic.jpg", "mime_type": "image/jpeg" }
            ]
        })
    }

    #[test]
    fn config_missing_matrix() {
        assert!(
            telegram_missing(
                Some("123:abc"),
                Some("s".repeat(16).as_str()),
                Some("42"),
                false
            )
            .is_empty()
        );
        // Pairing-pending removes the allowed-user requirement.
        assert!(
            telegram_missing(Some("123:abc"), Some("s".repeat(16).as_str()), None, true).is_empty()
        );
        let missing = telegram_missing(None, None, None, false);
        assert_eq!(
            missing,
            [
                "TELEGRAM_BOT_TOKEN",
                "TELEGRAM_WEBHOOK_SECRET_TOKEN",
                "TELEGRAM_ALLOWED_USER_ID"
            ]
        );
        // Invalid formats are reported by name.
        let missing = telegram_missing(Some("nope"), Some("short"), Some("0123"), true);
        assert!(missing.contains(&"TELEGRAM_BOT_TOKEN".to_string()));
        assert!(missing.contains(&"TELEGRAM_WEBHOOK_SECRET_TOKEN".to_string()));
        assert!(missing.contains(&"TELEGRAM_ALLOWED_USER_ID".to_string()));
        // Empty strings count as missing, not invalid.
        let missing = telegram_missing(Some(""), Some(""), Some(""), false);
        assert_eq!(missing.len(), 3);
    }

    #[test]
    fn validators() {
        assert!(valid_user_id("1"));
        assert!(valid_user_id("1234567890123456"));
        assert!(!valid_user_id("0"));
        assert!(!valid_user_id("0123"));
        assert!(!valid_user_id("12345678901234567"));
        assert!(!valid_user_id("12a"));
        assert!(valid_secret(&"a".repeat(16)));
        assert!(valid_secret(&"a".repeat(256)));
        assert!(!valid_secret(&"a".repeat(15)));
        assert!(!valid_secret(&"a".repeat(257)));
        assert!(valid_token("123:AAEabc_-1"));
        assert!(!valid_token("abc:123"));
        assert!(!valid_token("123:"));
        assert!(!valid_token(":abc"));
        assert_eq!(account_id("123456:AAE"), "123456");
        assert!(secret_matches(Some("s3cr3t"), "s3cr3t"));
        assert!(!secret_matches(Some("s3cr3t"), "s3cr3x"));
        assert!(!secret_matches(None, "s3cr3t"));
    }

    #[test]
    fn message_parsing_happy_and_rejections() {
        let parsed = parse_message(&sample_message()).expect("sample parses");
        assert_eq!(parsed.message_id, 42);
        assert_eq!(parsed.text, "hello nod");
        assert_eq!(parsed.photo.len(), 2);
        assert_eq!(parsed.from_id, 12345);

        let mut bot = sample_message();
        bot["from"]["is_bot"] = json!(true);
        assert!(parse_message(&bot).is_none());

        let mut group = sample_message();
        group["chat"]["type"] = json!("group");
        assert!(parse_message(&group).is_none());

        let mut no_name = sample_message();
        no_name["from"]
            .as_object_mut()
            .unwrap()
            .remove("first_name");
        assert!(parse_message(&no_name).is_none());

        let mut long_text = sample_message();
        long_text["text"] = json!("a".repeat(100_001));
        assert!(parse_message(&long_text).is_none());

        let mut many_photos = sample_message();
        many_photos["photo"] = json!(vec![json!({"file_id": "x"}); 33]);
        assert!(parse_message(&many_photos).is_none());
    }

    #[test]
    fn attachments_pick_largest_photo() {
        let parsed = parse_message(&sample_message()).unwrap();
        let attachments = telegram_attachments(&parsed);
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].file.as_ref().unwrap().file_id, "big-id");
        assert_eq!(attachments[0].name, "pic.jpg");
        assert_eq!(attachments[0].mime_type, "image/jpeg");
        assert_eq!(attachments[0].size, 2000);

        let mut bare = sample_message();
        bare["photo"] = json!([{ "file_id": "only" }]);
        bare.as_object_mut().unwrap().remove("text");
        let parsed = parse_message(&bare).unwrap();
        let attachments = telegram_attachments(&parsed);
        assert_eq!(attachments[0].name, "photo.jpg");
        assert_eq!(attachments[0].size, 0);
    }

    #[test]
    fn attachments_sticker_thumbnail_and_contact_and_location() {
        let mut sticker_msg = sample_message();
        sticker_msg.as_object_mut().unwrap().remove("photo");
        sticker_msg["sticker"] = json!({
            "file_id": "stk", "is_animated": true,
            "thumbnail": { "file_id": "thumb", "file_size": 50 }
        });
        let parsed = parse_message(&sticker_msg).unwrap();
        let attachments = telegram_attachments(&parsed);
        assert_eq!(attachments.len(), 2);
        assert_eq!(attachments[0].name, "sticker.tgs");
        assert_eq!(attachments[0].mime_type, "application/x-tgsticker");
        assert_eq!(attachments[0].source, Some("sticker"));
        assert_eq!(attachments[1].name, "sticker-preview.jpg");
        assert_eq!(attachments[1].source, Some("sticker-preview"));

        let mut venue_msg = sample_message();
        venue_msg.as_object_mut().unwrap().remove("photo");
        venue_msg["venue"] = json!({
            "location": { "latitude": 52.0, "longitude": 13.5 },
            "title": "Cafe", "address": "Main 1"
        });
        let parsed = parse_message(&venue_msg).unwrap();
        let attachments = telegram_attachments(&parsed);
        assert_eq!(attachments[0].source, Some("location"));
        assert_eq!(
            String::from_utf8(attachments[0].inline_bytes.clone().unwrap()).unwrap(),
            "{\"latitude\":52,\"longitude\":13.5,\"name\":\"Cafe\",\"address\":\"Main 1\"}"
        );

        let mut contact_msg = sample_message();
        contact_msg.as_object_mut().unwrap().remove("photo");
        contact_msg["contact"] = json!({
            "first_name": "Ada, A", "last_name": "By;ron", "phone_number": "+49 30"
        });
        let parsed = parse_message(&contact_msg).unwrap();
        let attachments = telegram_attachments(&parsed);
        assert_eq!(attachments[0].source, Some("contact"));
        assert_eq!(
            String::from_utf8(attachments[0].inline_bytes.clone().unwrap()).unwrap(),
            "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Ada\\, A By\\;ron\r\nTEL:+49 30\r\nEND:VCARD"
        );
    }

    #[test]
    fn pairing_extraction() {
        let mut msg = sample_message();
        msg["text"] = json!("/start abcdefghijklmnop");
        let parsed = parse_message(&msg).unwrap();
        let pairing = telegram_pairing(&parsed, "999").expect("pairing");
        assert_eq!(pairing.code, "abcdefghijklmnop");
        assert_eq!(pairing.sender_name, "Ada");
        assert_eq!(pairing.sender_username.as_deref(), Some("ada_l"));
        assert_eq!(pairing.sender_id, "12345");

        let mut short = sample_message();
        short["text"] = json!("/start short");
        assert!(telegram_pairing(&parse_message(&short).unwrap(), "999").is_none());

        let mut other_chat = sample_message();
        other_chat["text"] = json!("/start abcdefghijklmnop");
        other_chat["chat"]["id"] = json!(777);
        assert!(telegram_pairing(&parse_message(&other_chat).unwrap(), "999").is_none());
    }

    #[test]
    fn reaction_parsing_and_normalization() {
        let value = json!({
            "message_id": 7,
            "user": { "id": 5, "is_bot": false },
            "chat": { "id": 5, "type": "private" },
            "new_reaction": [{ "type": "emoji", "emoji": "👍" }]
        });
        let parsed = parse_reaction(&value).unwrap();
        assert_eq!(parsed.new_reaction.len(), 1);
        assert_eq!(normalize_reaction_emoji("👍"), "👍\u{FE0F}");
        assert_eq!(normalize_reaction_emoji("👍\u{FE0F}"), "👍\u{FE0F}");
        assert_eq!(normalize_reaction_emoji("❤"), "❤\u{FE0F}");
        assert!(reaction_supported("👍"));
        assert!(reaction_supported("👍\u{FE0F}"));
        assert!(!reaction_supported("🚀"));
    }

    #[test]
    fn callback_actions_and_guards() {
        let value = json!({
            "id": "cb1",
            "data": "nod:approval:yes",
            "from": { "id": 55, "is_bot": false },
            "message": {
                "message_id": 9, "date": 1_700_000_000,
                "from": { "id": 999, "is_bot": true },
                "chat": { "id": 55, "type": "private" }
            }
        });
        let callback = parse_callback(&value).unwrap();
        assert_eq!(
            callback_action(&callback, "999", Some("55")),
            Some(CallbackAction::Approval { approved: true })
        );
        assert_eq!(callback_action(&callback, "999", Some("56")), None);
        assert_eq!(callback_action(&callback, "111", Some("55")), None);

        let mut pick = value.clone();
        pick["data"] = json!("nod:pick:0123456789abcdef0123456789abcdef:2");
        let callback = parse_callback(&pick).unwrap();
        assert_eq!(
            callback_action(&callback, "999", Some("55")),
            Some(CallbackAction::Interaction {
                interaction_id: "01234567-89ab-cdef-0123-456789abcdef".to_string(),
                option_index: 2,
            })
        );
    }

    #[test]
    fn keyboards_and_shorten() {
        let keyboard = approval_keyboard("Yes", "No");
        assert_eq!(
            keyboard["inline_keyboard"][0][0]["callback_data"],
            "nod:approval:yes"
        );
        assert_eq!(keyboard["inline_keyboard"][0][1]["text"], "No");

        let options: Vec<String> = (0..8).map(|i| format!("option-{i}")).collect();
        let keyboard = interaction_keyboard("01234567-89ab-cdef-0123-456789abcdef", &options);
        let rows = keyboard["inline_keyboard"].as_array().unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[0][0]["text"], "1. option-0");
        assert_eq!(
            rows[0][0]["callback_data"],
            "nod:pick:0123456789abcdef0123456789abcdef:0"
        );

        assert_eq!(shorten("short", 60), "short");
        let shortened = shorten(&"x".repeat(100), 60);
        assert_eq!(utf16_len(&shortened), 60);
        assert!(shortened.ends_with('…'));
        // Three flag graphemes fit under the UTF-16 cap as
        // graphemes but exceed it as units: upstream falls
        // through and returns the full text.
        assert_eq!(shorten("🇩🇪🇩🇪🇩🇪", 5), "🇩🇪🇩🇪🇩🇪");
    }

    #[test]
    fn chunks_split_rules() {
        assert_eq!(telegram_chunks("", 10), Vec::<String>::new());
        assert_eq!(telegram_chunks("hello", 10), vec!["hello".to_string()]);

        let text = format!("{}\n\n{}", "a".repeat(10), "b".repeat(10));
        assert_eq!(
            telegram_chunks(&text, 15),
            vec!["a".repeat(10), "b".repeat(10)]
        );

        let text = "a".repeat(30);
        assert_eq!(
            telegram_chunks(&text, 10),
            vec!["a".repeat(10), "a".repeat(10), "a".repeat(10)]
        );

        // Line-boundary preference past half the limit.
        let text = format!("{}\n{}", "a".repeat(9), "b".repeat(20));
        let parts = telegram_chunks(&text, 15);
        assert_eq!(parts[0], "a".repeat(9));
    }

    #[test]
    fn refusal_classification_and_call_building() {
        let client = TelegramClient::new("123456:secretTOKEN".to_string());
        let refused = client
            .interpret(
                400,
                json!({ "ok": false, "error_code": 400, "description": "Bad Request: chat not found" }),
            )
            .unwrap_err();
        match refused {
            TelegramError::Api(api) => {
                assert_eq!(api.refusal.as_deref(), Some("Bad Request: chat not found"));
            }
            other => panic!("expected api error, got {other:?}"),
        }
        let unauthorized = client
            .interpret(
                401,
                json!({ "ok": false, "error_code": 401, "description": "Unauthorized" }),
            )
            .unwrap_err();
        match unauthorized {
            TelegramError::Api(api) => assert_eq!(api.refusal, None),
            other => panic!("expected api error, got {other:?}"),
        }
        let limited = client
            .interpret(
                429,
                json!({ "ok": false, "error_code": 429, "description": "Too Many Requests", "parameters": { "retry_after": 7 } }),
            )
            .unwrap_err();
        match limited {
            TelegramError::Api(api) => {
                assert_eq!(api.retry_after, Some(7));
                assert_eq!(api.refusal, None);
            }
            other => panic!("expected api error, got {other:?}"),
        }

        let (url, payload) = client.build_call("sendMessage", json!({ "text": "hi" }));
        assert_eq!(
            url,
            "https://api.telegram.org/bot123456:secretTOKEN/sendMessage"
        );
        assert_eq!(payload["link_preview_options"]["is_disabled"], true);
        let (_, payload) = client.build_call("getMe", json!({}));
        assert!(payload.get("link_preview_options").is_none());

        // Secrets are redacted from error descriptions.
        let leaked = client
            .interpret(
                400,
                json!({ "ok": false, "error_code": 400, "description": "bad token 123456:secretTOKEN here" }),
            )
            .unwrap_err();
        match leaked {
            TelegramError::Api(api) => {
                assert!(!api.description.unwrap().contains("secretTOKEN"));
            }
            other => panic!("expected api error, got {other:?}"),
        }
    }

    #[test]
    fn webhook_allows_callbacks_rules() {
        assert!(TelegramClient::webhook_allows_callbacks(&json!({})));
        assert!(TelegramClient::webhook_allows_callbacks(
            &json!({ "allowed_updates": [] })
        ));
        assert!(!TelegramClient::webhook_allows_callbacks(
            &json!({ "allowed_updates": ["message"] })
        ));
        assert!(TelegramClient::webhook_allows_callbacks(
            &json!({ "allowed_updates": ["message", "callback_query"] })
        ));
        assert_eq!(thread_id(55), "telegram:55");
        assert_eq!(parse_thread_id("telegram:55"), Some(55));
        assert_eq!(parse_composite_message_id("55:9"), Some((55, 9)));
    }
}
